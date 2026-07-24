"""Recovery from torn, truncated and corrupted write-ahead logs."""

from __future__ import annotations

import os
import struct
import zlib

import pytest

from ledgerdb import wal


def wal_path(data_dir):
    return data_dir / "wal.log"


def append_bytes(data_dir, blob: bytes) -> None:
    with open(wal_path(data_dir), "ab") as fh:
        fh.write(blob)


def chop(data_dir, keep: int) -> None:
    with open(wal_path(data_dir), "r+b") as fh:
        fh.truncate(keep)


def test_garbage_tail_is_discarded_and_earlier_commits_survive(spawn, db, data_dir):
    db.put_committed("a", "1")
    db.put_committed("b", "2")
    good_size = os.path.getsize(wal_path(data_dir))
    db.close()

    append_bytes(data_dir, b"\xde\xad\xbe\xef" * 32)

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 2
    tx = reopened.begin()
    assert reopened.get(tx, "a")["value"] == "1"
    assert reopened.get(tx, "b")["value"] == "2"
    # The torn tail is physically gone, not merely ignored.
    assert reopened.request("stats")["wal_bytes"] == good_size
    assert os.path.getsize(wal_path(data_dir)) == good_size


def test_writes_after_recovering_from_garbage_are_durable(spawn, db, data_dir):
    db.put_committed("a", "1")
    db.close()
    append_bytes(data_dir, b"garbage garbage garbage")

    recovered = spawn(data_dir)
    assert recovered.ready["seq"] == 1
    assert recovered.put_committed("b", "2") == 2
    recovered.crash()

    final = spawn(data_dir)
    assert final.ready["seq"] == 2
    tx = final.begin()
    assert final.get(tx, "a")["value"] == "1"
    assert final.get(tx, "b")["value"] == "2"


@pytest.mark.parametrize("cut", [1, 2, 4, 7, 8, 9, 15])
def test_wal_truncated_mid_record_still_opens(spawn, db, data_dir, cut):
    db.put_committed("a", "1")
    intact = os.path.getsize(wal_path(data_dir))
    db.put_committed("b", "2")
    torn = os.path.getsize(wal_path(data_dir))
    db.close()

    # Keep the first record whole and only part of the second.
    chop(data_dir, min(intact + cut, torn - 1))

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    tx = reopened.begin()
    assert reopened.get(tx, "a")["value"] == "1"
    assert reopened.get(tx, "b")["value"] is None
    assert os.path.getsize(wal_path(data_dir)) == intact

    # And it is still a working store.
    assert reopened.put_committed("c", "3") == 2
    reopened.close()
    final = spawn(data_dir)
    assert final.ready["seq"] == 2
    assert final.get(final.begin(), "c")["value"] == "3"


def test_partial_header_is_discarded(spawn, db, data_dir):
    db.put_committed("a", "1")
    intact = os.path.getsize(wal_path(data_dir))
    db.close()
    append_bytes(data_dir, b"\x10\x00\x00")

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert os.path.getsize(wal_path(data_dir)) == intact


def test_flipped_checksum_bit_discards_the_record(spawn, db, data_dir):
    db.put_committed("a", "1")
    intact = os.path.getsize(wal_path(data_dir))
    db.put_committed("b", "2")
    db.close()

    # Corrupt one payload byte of the second record, leaving its length intact.
    with open(wal_path(data_dir), "r+b") as fh:
        fh.seek(intact + wal.HEADER_SIZE)
        original = fh.read(1)
        fh.seek(intact + wal.HEADER_SIZE)
        fh.write(bytes([original[0] ^ 0xFF]))

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert reopened.get(reopened.begin(), "b")["value"] is None
    assert os.path.getsize(wal_path(data_dir)) == intact


def test_corruption_in_the_middle_drops_everything_after_it(spawn, db, data_dir):
    db.put_committed("a", "1")
    first = os.path.getsize(wal_path(data_dir))
    db.put_committed("b", "2")
    db.put_committed("c", "3")
    db.close()

    with open(wal_path(data_dir), "r+b") as fh:
        fh.seek(first + wal.HEADER_SIZE)
        fh.write(b"\x00")

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    tx = reopened.begin()
    assert reopened.get(tx, "b")["value"] is None
    assert reopened.get(tx, "c")["value"] is None
    assert os.path.getsize(wal_path(data_dir)) == first


def test_absurd_length_prefix_is_not_trusted(spawn, db, data_dir):
    db.put_committed("a", "1")
    intact = os.path.getsize(wal_path(data_dir))
    db.close()
    append_bytes(data_dir, struct.pack("<II", 0xFFFFFFF0, 0) + b"\x00" * 4)

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert os.path.getsize(wal_path(data_dir)) == intact


def test_record_with_valid_crc_but_broken_json_is_rejected(spawn, db, data_dir):
    db.put_committed("a", "1")
    intact = os.path.getsize(wal_path(data_dir))
    db.close()

    payload = b'{"seq": 2, "writes": "not a list"}'
    append_bytes(
        data_dir, struct.pack("<II", len(payload), zlib.crc32(payload)) + payload
    )

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert os.path.getsize(wal_path(data_dir)) == intact


def test_handcrafted_records_are_replayed(spawn, data_dir):
    data_dir.mkdir(parents=True)
    with open(wal_path(data_dir), "wb") as fh:
        fh.write(wal.encode(1, [("x", "1"), ("y", "2")]))
        fh.write(wal.encode(2, [("x", None)]))

    client = spawn(data_dir)
    assert client.ready["seq"] == 2
    tx = client.begin()
    assert client.get(tx, "x")["value"] is None
    assert client.get(tx, "y")["value"] == "2"


def test_empty_wal_opens_at_seq_zero(spawn, data_dir):
    data_dir.mkdir(parents=True)
    wal_path(data_dir).write_bytes(b"")
    client = spawn(data_dir)
    assert client.ready == {"ok": True, "op": "ready", "seq": 0}
    assert client.put_committed("k", "v") == 1


def test_wal_of_pure_garbage_opens_empty(spawn, data_dir):
    data_dir.mkdir(parents=True)
    wal_path(data_dir).write_bytes(b"this was never a log" * 10)
    client = spawn(data_dir)
    assert client.ready["seq"] == 0
    assert os.path.getsize(wal_path(data_dir)) == 0
    assert client.put_committed("k", "v") == 1
    client.crash()

    reopened = spawn(data_dir)
    assert reopened.get(reopened.begin(), "k")["value"] == "v"


def test_reopen_reports_the_same_state_repeatedly(spawn, db, data_dir):
    db.put_committed("a", "1")
    db.close()
    for _ in range(3):
        client = spawn(data_dir)
        assert client.ready["seq"] == 1
        assert client.get(client.begin(), "a")["value"] == "1"
        client.close()
