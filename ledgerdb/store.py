"""MVCC key-value store backed by a write-ahead log and a checkpoint snapshot.

Keys are held internally as UTF-8 bytes so that ordering and range bounds are
byte-wise everywhere. Each key owns a version chain of ``(seq, value)`` pairs in
ascending ``seq`` order, where ``value is None`` is a tombstone. A transaction
reads the newest version whose ``seq`` is at or below the snapshot it captured
at ``begin``, so concurrent commits are invisible to it.
"""

from __future__ import annotations

import json
import os
import sys
from bisect import bisect_left, bisect_right, insort

from . import wal
from .errors import CONFLICT, LedgerError
from .lock import AlreadyLocked, DirectoryLock

WAL_FILENAME = "wal.log"
SNAPSHOT_FILENAME = "snapshot.json"
SNAPSHOT_TMP_FILENAME = "snapshot.json.tmp"

MAX_KEY_BYTES = 512
MAX_VALUE_BYTES = 65536


class Locked(Exception):
    """The data directory is held by another live process."""


class Transaction:
    __slots__ = ("txid", "snapshot", "readonly", "writes", "finished")

    def __init__(self, txid: int, snapshot: int, readonly: bool):
        self.txid = txid
        self.snapshot = snapshot
        self.readonly = readonly
        # key bytes -> value, or None for a tombstone
        self.writes: dict[bytes, str | None] = {}
        self.finished = False


class Store:
    def __init__(self, directory: str):
        self.dir = directory
        self.wal_path = os.path.join(directory, WAL_FILENAME)
        self.snapshot_path = os.path.join(directory, SNAPSHOT_FILENAME)
        self.snapshot_tmp_path = os.path.join(directory, SNAPSHOT_TMP_FILENAME)

        self.seq = 0
        self.versions: dict[bytes, list[tuple[int, str | None]]] = {}
        self.sorted_keys: list[bytes] = []
        self.live_keys = 0

        self.transactions: dict[int, Transaction] = {}
        self._next_txid = 1

        self._lock = DirectoryLock(directory)
        self._wal: wal.WriteAheadLog | None = None

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def open(self) -> None:
        os.makedirs(self.dir, exist_ok=True)
        try:
            self._lock.acquire()
        except AlreadyLocked as exc:
            raise Locked(self.dir) from exc

        self._load_snapshot()
        self._replay_wal()

    def close(self) -> None:
        if self._wal is not None:
            self._wal.close()
            self._wal = None
        self._lock.release()

    def _load_snapshot(self) -> None:
        try:
            with open(self.snapshot_path, "rb") as fh:
                raw = fh.read()
        except FileNotFoundError:
            return
        try:
            obj = json.loads(raw.decode("utf-8"))
            seq = obj["seq"]
            raw_entries = obj["entries"]
            if not isinstance(seq, int) or not isinstance(raw_entries, list):
                raise ValueError("bad snapshot shape")
            entries = []
            for key, value, key_seq in raw_entries:
                if not isinstance(key, str) or not isinstance(value, str):
                    raise ValueError("bad snapshot entry")
                entries.append((key.encode("utf-8"), int(key_seq), value))
        except (UnicodeDecodeError, ValueError, KeyError, TypeError) as exc:
            # An atomic rename means we should never see this. Rather than
            # refuse to open, fall back to whatever the WAL still holds.
            print(f"ledgerdb: ignoring unreadable snapshot: {exc}", file=sys.stderr)
            return

        for kb, key_seq, value in entries:
            self._append_version(kb, key_seq, value)
        self.seq = seq

    def _replay_wal(self) -> None:
        if not os.path.exists(self.wal_path):
            with open(self.wal_path, "wb"):
                pass
            _fsync_dir(self.dir)
            self._wal = wal.WriteAheadLog(self.wal_path)
            return

        valid_end = 0
        for record, offset in wal.read_records(self.wal_path):
            valid_end = offset
            if record.seq <= self.seq:
                # Already folded into the snapshot by a checkpoint that was
                # interrupted before it could truncate the log.
                continue
            for key, value in record.writes:
                self._append_version(key.encode("utf-8"), record.seq, value)
            self.seq = record.seq

        self._wal = wal.WriteAheadLog(self.wal_path)
        if valid_end != self._wal.size:
            # Drop the torn tail so subsequent appends start from a clean edge.
            print(
                f"ledgerdb: truncating wal from {self._wal.size} to {valid_end} bytes",
                file=sys.stderr,
            )
            self._wal.truncate(valid_end)

    # ------------------------------------------------------------------
    # version chains
    # ------------------------------------------------------------------

    def _append_version(self, kb: bytes, seq: int, value: str | None) -> None:
        chain = self.versions.get(kb)
        if chain is None:
            chain = self.versions[kb] = []
            insort(self.sorted_keys, kb)
            previous = None
        else:
            previous = chain[-1][1]
        chain.append((seq, value))
        if previous is None and value is not None:
            self.live_keys += 1
        elif previous is not None and value is None:
            self.live_keys -= 1

    def _visible(self, kb: bytes, snapshot: int) -> str | None:
        chain = self.versions.get(kb)
        if not chain:
            return None
        index = bisect_right(chain, snapshot, key=lambda version: version[0])
        if index == 0:
            return None
        return chain[index - 1][1]

    # ------------------------------------------------------------------
    # transactions
    # ------------------------------------------------------------------

    def begin(self, readonly: bool) -> Transaction:
        tx = Transaction(self._next_txid, self.seq, readonly)
        self._next_txid += 1
        self.transactions[tx.txid] = tx
        return tx

    def get_transaction(self, txid: int) -> Transaction | None:
        return self.transactions.get(txid)

    def _finish(self, tx: Transaction) -> None:
        tx.finished = True
        self.transactions.pop(tx.txid, None)

    def abort(self, tx: Transaction) -> None:
        self._finish(tx)

    def get(self, tx: Transaction, kb: bytes) -> str | None:
        if kb in tx.writes:
            return tx.writes[kb]
        return self._visible(kb, tx.snapshot)

    def put(self, tx: Transaction, kb: bytes, value: str) -> None:
        tx.writes[kb] = value

    def delete(self, tx: Transaction, kb: bytes) -> bool:
        existed = self.get(tx, kb) is not None
        tx.writes[kb] = None
        return existed

    def scan(
        self,
        tx: Transaction,
        start: bytes | None,
        end: bytes | None,
        limit: int,
    ) -> list[dict[str, str]]:
        """Merge the committed keys visible at the snapshot with own writes."""
        lo = bisect_left(self.sorted_keys, start) if start is not None else 0
        hi = (
            bisect_left(self.sorted_keys, end)
            if end is not None
            else len(self.sorted_keys)
        )
        overlay = sorted(
            kb
            for kb in tx.writes
            if (start is None or kb >= start) and (end is None or kb < end)
        )

        entries: list[dict[str, str]] = []
        i, j = lo, 0
        while len(entries) < limit and (i < hi or j < len(overlay)):
            if j >= len(overlay):
                kb = self.sorted_keys[i]
                value = self._visible(kb, tx.snapshot)
                i += 1
            elif i >= hi:
                kb = overlay[j]
                value = tx.writes[kb]
                j += 1
            else:
                committed_key = self.sorted_keys[i]
                overlay_key = overlay[j]
                if committed_key < overlay_key:
                    kb = committed_key
                    value = self._visible(kb, tx.snapshot)
                    i += 1
                else:
                    if committed_key == overlay_key:
                        i += 1
                    kb = overlay_key
                    value = tx.writes[kb]
                    j += 1
            if value is not None:
                entries.append({"key": kb.decode("utf-8"), "value": value})
        return entries

    def commit(self, tx: Transaction) -> int:
        """Commit ``tx``; returns the resulting seq. Raises on conflict.

        The transaction is finished either way: a loser of a write-write race
        cannot be retried under the same id.
        """
        if not tx.writes:
            self._finish(tx)
            return self.seq

        for kb in tx.writes:
            chain = self.versions.get(kb)
            if chain and chain[-1][0] > tx.snapshot:
                self._finish(tx)
                raise LedgerError(CONFLICT)

        new_seq = self.seq + 1
        writes = [(kb.decode("utf-8"), value) for kb, value in tx.writes.items()]
        self._wal.append(new_seq, writes)  # durable before we acknowledge
        for kb, value in tx.writes.items():
            self._append_version(kb, new_seq, value)
        self.seq = new_seq
        self._finish(tx)
        return new_seq

    # ------------------------------------------------------------------
    # checkpoint / stats
    # ------------------------------------------------------------------

    def checkpoint(self) -> tuple[int, int]:
        """Fold committed state into the snapshot and truncate the WAL.

        The snapshot is written first, so a crash in the middle leaves either
        the previous snapshot plus the full WAL, or the new snapshot plus a WAL
        whose records are all already contained in it.
        """
        entries = []
        for kb in self.sorted_keys:
            seq, value = self.versions[kb][-1]
            if value is not None:
                entries.append([kb.decode("utf-8"), value, seq])

        payload = json.dumps(
            {"seq": self.seq, "entries": entries},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")

        with open(self.snapshot_tmp_path, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(self.snapshot_tmp_path, self.snapshot_path)
        _fsync_dir(self.dir)

        self._wal.truncate(0)
        self._prune()
        return self.seq, self._wal.size

    def _prune(self) -> None:
        """Drop versions no open transaction can still reach."""
        horizon = self.seq
        for tx in self.transactions.values():
            horizon = min(horizon, tx.snapshot)

        for kb in list(self.versions):
            chain = self.versions[kb]
            cut = bisect_right(chain, horizon, key=lambda version: version[0])
            if cut == len(chain) and chain[-1][1] is None:
                # Only a tombstone remains and nobody can observe the key's
                # earlier life, so the key can go entirely. No open or future
                # transaction has a snapshot below the tombstone's seq, so
                # forgetting it cannot mask a write-write conflict.
                del self.versions[kb]
                index = bisect_left(self.sorted_keys, kb)
                del self.sorted_keys[index]
            elif cut > 1:
                del chain[: cut - 1]

    def stats(self) -> dict[str, int]:
        try:
            snapshot_bytes = os.path.getsize(self.snapshot_path)
        except OSError:
            snapshot_bytes = 0
        return {
            "seq": self.seq,
            "keys": self.live_keys,
            "open_tx": len(self.transactions),
            "wal_bytes": self._wal.size,
            "snapshot_bytes": snapshot_bytes,
        }

    @property
    def wal_bytes(self) -> int:
        return self._wal.size


def _fsync_dir(path: str) -> None:
    """Make a rename or creation in ``path`` durable. A no-op on Windows."""
    if os.name == "nt":  # pragma: no cover - platform specific
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
