"""Length-prefixed, CRC32-checksummed write-ahead log.

Each record is::

    +----------------+----------------+---------------------+
    | payload length | CRC32(payload) | payload (JSON, utf8)|
    |   uint32 LE    |   uint32 LE    |   `length` bytes    |
    +----------------+----------------+---------------------+

The payload decodes to ``{"seq": <int>, "writes": [[key, value|null], ...]}``
where a ``null`` value is a tombstone.

A record is only trusted when its header is complete, its payload is fully
present, the checksum matches, and the JSON has the expected shape. The first
record that fails any of those checks marks the torn tail of the log: recovery
stops there and the file is truncated to the end of the last good record.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from typing import Iterator, NamedTuple

HEADER = struct.Struct("<II")
HEADER_SIZE = HEADER.size

# A payload larger than this is treated as a corrupt length prefix rather than
# an allocation request. A single commit cannot legitimately reach it: keys are
# capped at 512 bytes and values at 64 KiB.
MAX_PAYLOAD = 64 * 1024 * 1024

READ_CHUNK = 1 << 20


class Record(NamedTuple):
    seq: int
    writes: list[tuple[str, str | None]]


def encode(seq: int, writes: list[tuple[str, str | None]]) -> bytes:
    payload = json.dumps(
        {"seq": seq, "writes": [[k, v] for k, v in writes]},
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return HEADER.pack(len(payload), zlib.crc32(payload)) + payload


def _decode_payload(payload: bytes) -> Record | None:
    try:
        obj = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(obj, dict):
        return None
    seq = obj.get("seq")
    raw_writes = obj.get("writes")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
        return None
    if not isinstance(raw_writes, list):
        return None
    writes: list[tuple[str, str | None]] = []
    for item in raw_writes:
        if not isinstance(item, list) or len(item) != 2:
            return None
        key, value = item
        if not isinstance(key, str) or not (value is None or isinstance(value, str)):
            return None
        writes.append((key, value))
    return Record(seq, writes)


def read_records(path: str) -> Iterator[tuple[Record, int]]:
    """Yield ``(record, offset_after_record)`` for every intact leading record.

    Iteration simply stops at the first damaged or incomplete record; callers
    truncate to the last yielded offset.
    """
    with open(path, "rb") as fh:
        offset = 0
        while True:
            header = _read_exactly(fh, HEADER_SIZE)
            if len(header) != HEADER_SIZE:
                return
            length, crc = HEADER.unpack(header)
            if length > MAX_PAYLOAD:
                return
            payload = _read_exactly(fh, length)
            if len(payload) != length:
                return
            if zlib.crc32(payload) != crc:
                return
            record = _decode_payload(payload)
            if record is None:
                return
            offset += HEADER_SIZE + length
            yield record, offset


def _read_exactly(fh, size: int) -> bytes:
    """Read exactly ``size`` bytes, tolerating short reads from the OS."""
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = fh.read(min(remaining, READ_CHUNK))
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


class WriteAheadLog:
    """Append-only handle on ``wal.log`` with explicit fsync points."""

    def __init__(self, path: str):
        self.path = path
        self._fh = open(path, "r+b")
        self._fh.seek(0, os.SEEK_END)
        self.size = self._fh.tell()

    def append(self, seq: int, writes: list[tuple[str, str | None]]) -> int:
        """Append one record and fsync it. Returns the new log size."""
        blob = encode(seq, writes)
        self._fh.write(blob)
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self.size += len(blob)
        return self.size

    def truncate(self, size: int) -> None:
        self._fh.flush()
        self._fh.truncate(size)
        self._fh.seek(size, os.SEEK_SET)
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self.size = size

    def close(self) -> None:
        try:
            self._fh.flush()
        except (OSError, ValueError):
            pass
        try:
            self._fh.close()
        except (OSError, ValueError):
            pass
