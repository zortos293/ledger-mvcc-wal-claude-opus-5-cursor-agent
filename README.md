# ledgerdb

An embedded transactional key-value store with snapshot-isolated transactions, a checksummed
write-ahead log, and crash recovery. It speaks newline-delimited JSON on stdin/stdout and needs
nothing but a CPython 3.11+ standard library.

Once `commit` returns `ok`, the data survives immediate process death. Uncommitted work never
appears after a crash, and a half-written trailing log record is discarded at recovery without
taking the records before it down with it.

## Running

```sh
python -m ledgerdb --data ./mydata
```

The data directory is created if it does not exist. On a successful open the server prints exactly
one line and flushes:

```json
{"ok": true, "op": "ready", "seq": 0}
```

If another live process already holds the directory it prints `{"ok": false, "error": "locked"}` and
exits with code `2`. A directory left behind by a killed process is *not* locked — the kernel drops
the lock with the process, so the next opener gets in.

Send one JSON request per line; you get exactly one response line per request, in request order,
flushed immediately. Diagnostics go to stderr, so stdout stays parseable. EOF on stdin exits `0`.

```sh
printf '%s\n' \
  '{"op":"begin"}' \
  '{"op":"put","tx":1,"key":"greeting","value":"hello"}' \
  '{"op":"commit","tx":1}' \
  '{"op":"close"}' | python -m ledgerdb --data ./mydata
```

## Requests

| Request | Success response |
| --- | --- |
| `{"op":"begin"}` / `{"op":"begin","readonly":true}` | `{"ok":true,"tx":<int>,"snapshot":<seq>}` |
| `{"op":"get","tx":T,"key":K}` | `{"ok":true,"value":<string or null>}` |
| `{"op":"put","tx":T,"key":K,"value":V}` | `{"ok":true}` |
| `{"op":"delete","tx":T,"key":K}` | `{"ok":true,"existed":<bool>}` |
| `{"op":"scan","tx":T,"start":K,"end":K,"limit":N}` | `{"ok":true,"entries":[{"key":K,"value":V},...]}` |
| `{"op":"commit","tx":T}` | `{"ok":true,"seq":<seq>}` |
| `{"op":"abort","tx":T}` | `{"ok":true}` |
| `{"op":"checkpoint"}` | `{"ok":true,"seq":<seq>,"wal_bytes":<int>}` |
| `{"op":"stats"}` | `{"ok":true,"seq":<seq>,"keys":<int>,"open_tx":<int>,"wal_bytes":<int>,"snapshot_bytes":<int>}` |
| `{"op":"crash"}` | none — the process dies on the spot |
| `{"op":"close"}` | `{"ok":true}`, then exit `0` |

Transaction ids start at `1`, increase by one per `begin`, and reset with each process.

Anything that is not a success is `{"ok": false, "error": "<code>"}`, where the code is one of
`invalid_request`, `unknown_op`, `no_such_tx`, `readonly_tx`, `invalid_key`, `invalid_value`,
`conflict` or `locked`. A bad request never takes the process down.

Keys are non-empty UTF-8 strings of at most 512 bytes; values are UTF-8 strings of at most 65536
bytes. `scan` orders ascending by UTF-8 bytes, takes `start` inclusive and `end` exclusive (either
may be `null` or omitted for an unbounded side), and defaults `limit` to `1000` with a valid range
of `1`–`10000`.

## Transaction semantics

A transaction reads committed state as of the `seq` it captured at `begin`; commits made by others
after that point stay invisible to it, for `get` and `scan` alike. Its own writes are visible to
itself, including in scans, and vanish on `abort`.

Conflict detection is write-write only, at commit time, first committer wins: if any key in the
write set was written by a transaction that committed after this one's snapshot, the commit fails
with `conflict`. Reads never cause aborts, so write skew is allowed — two transactions that each
overwrite what the other read both commit, as snapshot isolation intends. Read-only transactions
never conflict.

A commit that writes at least one key advances `seq` by exactly one and returns the new value. A
commit with an empty write set leaves `seq` alone and returns the current one. After a commit
(successful or not) or an abort, the transaction id is spent: further operations on it return
`no_such_tx`.

`delete` writes a tombstone, so deleted keys are invisible to `get`, absent from `scan`, and conflict
with a concurrent `put` on the same key.

## Data directory layout

| Path | Contents |
| --- | --- |
| `wal.log` | Write-ahead log: one length-prefixed, CRC32-checksummed record per commit |
| `snapshot.json` | Checkpointed state — every live key with its value and version |
| `snapshot.json.tmp` | Transient; the checkpoint writes here and atomically renames over the snapshot |
| `LOCK` | Empty file carrying the single-writer byte-range lock |

Each WAL record is a little-endian `uint32` payload length, a little-endian `uint32` CRC32 of the
payload, then the payload: UTF-8 JSON of the form
`{"seq": <int>, "writes": [[key, value-or-null], ...]}`, where `null` is a tombstone. `commit`
appends its record and `fsync`s it before answering `ok`.

Recovery loads the snapshot, then replays WAL records whose `seq` is above the snapshot's, stopping
at the first record that is incomplete, fails its checksum, or does not decode. The log is then
truncated to the end of the last valid record, so writes made after recovering from a torn log are
themselves durable.

`checkpoint` folds committed state into `snapshot.json` and truncates the WAL, which is what makes
`wal_bytes` drop sharply. The snapshot is written to a temp file, `fsync`ed and renamed into place
*before* the log is truncated, so dying mid-checkpoint leaves either the old snapshot plus the whole
log, or the new snapshot plus a log whose records it already contains. Neither loses data.

`crash` calls `os._exit` and so skips every flush, close and cleanup handler. It exists purely to
make durability testable without racing a real kill.

## Tests

From the repository root:

```sh
pytest -q
```

The suite is offline and spawns real `python -m ledgerdb` subprocesses, killing and reopening them
to exercise crash recovery. It covers the protocol and its error codes, snapshot isolation,
write-write conflicts and permitted write skew, scan ordering and bounds, durability across
`crash`, recovery from torn and corrupted logs, checkpointing, and directory locking.

## Layout

```
ledgerdb/
  __main__.py   entry point and argument parsing
  server.py     JSONL protocol loop, request validation, error codes
  store.py      MVCC version chains, commit and conflict detection, checkpointing
  wal.py        record framing, checksums, replay
  lock.py       single-writer directory lock
  errors.py     wire error codes
tests/          pytest suite
```
