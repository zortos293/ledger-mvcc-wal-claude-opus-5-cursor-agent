"""Checkpointing: WAL compaction that never makes the store unreadable."""

from __future__ import annotations

import os
import shutil


def fill(db, count: int, prefix: str = "k") -> None:
    for index in range(count):
        db.put_committed(f"{prefix}{index:03d}", f"value-{index}" * 20)


def test_checkpoint_shrinks_the_wal(db, data_dir):
    fill(db, 40)
    before = db.stats()["wal_bytes"]
    assert before > 0

    response = db.request("checkpoint")
    assert response["ok"] is True
    assert response["seq"] == 40
    assert response["wal_bytes"] < before

    stats = db.stats()
    assert stats["wal_bytes"] == response["wal_bytes"]
    assert stats["snapshot_bytes"] > 0
    assert os.path.getsize(data_dir / "wal.log") == response["wal_bytes"]


def test_checkpoint_leaves_data_unchanged(db):
    fill(db, 20)
    before = db.request("scan", tx=db.begin(), limit=10000)["entries"]

    db.request("checkpoint")

    after = db.request("scan", tx=db.begin(), limit=10000)["entries"]
    assert after == before
    assert db.stats()["keys"] == 20
    assert db.stats()["seq"] == 20


def test_checkpoint_drops_tombstoned_keys_from_the_snapshot(db):
    db.put_committed("keep", "1")
    db.put_committed("drop", "2")
    tx = db.begin()
    db.request("delete", tx=tx, key="drop")
    db.commit(tx)

    db.request("checkpoint")
    assert db.stats()["keys"] == 1
    assert db.request("scan", tx=db.begin())["entries"] == [
        {"key": "keep", "value": "1"}
    ]


def test_store_reopens_after_a_checkpoint(spawn, db, data_dir):
    fill(db, 10)
    checkpoint = db.request("checkpoint")
    db.close()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == checkpoint["seq"]
    tx = reopened.begin()
    assert reopened.get(tx, "k000")["value"] == "value-0" * 20
    assert reopened.request("stats")["keys"] == 10


def test_store_recovers_after_a_crash_following_a_checkpoint(spawn, db, data_dir):
    fill(db, 10)
    db.request("checkpoint")
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 10
    assert reopened.request("stats")["keys"] == 10
    assert reopened.get(reopened.begin(), "k009")["value"] == "value-9" * 20


def test_commits_after_a_checkpoint_survive_a_crash(spawn, db, data_dir):
    fill(db, 5)
    db.request("checkpoint")
    assert db.put_committed("after", "1") == 6
    assert db.put_committed("after2", "2") == 7
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 7
    tx = reopened.begin()
    assert reopened.get(tx, "after")["value"] == "1"
    assert reopened.get(tx, "after2")["value"] == "2"
    assert reopened.get(tx, "k000")["value"] == "value-0" * 20


def test_deletes_after_a_checkpoint_survive_a_crash(spawn, db, data_dir):
    db.put_committed("gone", "v")
    db.put_committed("stays", "v")
    db.request("checkpoint")
    tx = db.begin()
    db.request("delete", tx=tx, key="gone")
    db.commit(tx)
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.get(reopened.begin(), "gone")["value"] is None
    assert reopened.request("stats")["keys"] == 1


def test_repeated_checkpoints_are_idempotent(spawn, db, data_dir):
    fill(db, 5)
    first = db.request("checkpoint")
    second = db.request("checkpoint")
    assert first["seq"] == second["seq"] == 5
    assert second["wal_bytes"] == first["wal_bytes"]
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 5
    assert reopened.request("stats")["keys"] == 5


def test_checkpoint_of_an_empty_store(spawn, db, data_dir):
    assert db.request("checkpoint") == {"ok": True, "seq": 0, "wal_bytes": 0}
    db.crash()
    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 0
    assert reopened.put_committed("k", "v") == 1


def test_checkpoint_preserves_open_transaction_snapshots(db):
    db.put_committed("k", "old")
    reader = db.begin()
    db.put_committed("k", "new")

    db.request("checkpoint")

    assert db.get(reader, "k")["value"] == "old"
    assert db.request("scan", tx=reader)["entries"] == [{"key": "k", "value": "old"}]


def test_checkpoint_does_not_break_conflict_detection(db):
    db.put_committed("k", "v0")
    stale = db.begin()
    db.put_committed("k", "v1")
    db.request("checkpoint")

    db.put(stale, "k", "v2")
    assert db.commit(stale) == {"ok": False, "error": "conflict"}


def test_checkpoint_leaves_no_temp_file_behind(db, data_dir):
    fill(db, 3)
    db.request("checkpoint")
    names = {entry.name for entry in data_dir.iterdir()}
    assert "snapshot.json" in names
    assert "wal.log" in names
    assert not any(name.endswith(".tmp") for name in names)


def test_dying_between_snapshot_and_truncation_is_safe(spawn, db, data_dir, tmp_path):
    """Recovery must ignore WAL records already folded into the snapshot."""
    fill(db, 6)
    stale_wal = tmp_path / "wal-before-checkpoint.log"
    shutil.copyfile(data_dir / "wal.log", stale_wal)

    db.request("checkpoint")
    db.crash()

    # Put back the pre-checkpoint log, as if the truncation never happened.
    shutil.copyfile(stale_wal, data_dir / "wal.log")

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 6
    assert reopened.request("stats")["keys"] == 6
    assert reopened.get(reopened.begin(), "k005")["value"] == "value-5" * 20


def test_dying_before_the_snapshot_rename_is_safe(spawn, db, data_dir, tmp_path):
    """A snapshot that never landed leaves the previous snapshot plus the WAL."""
    fill(db, 3)
    db.request("checkpoint")
    db.put_committed("later", "1")
    db.crash()

    # An abandoned temp file from an interrupted checkpoint must be ignored.
    (data_dir / "snapshot.json.tmp").write_bytes(b'{"seq": 99, "entries": [')

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 4
    tx = reopened.begin()
    assert reopened.get(tx, "later")["value"] == "1"
    assert reopened.get(tx, "k000")["value"] == "value-0" * 20
