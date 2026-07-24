"""Snapshot isolation: stable reads, private writes, read-only transactions."""

from __future__ import annotations


def test_snapshot_hides_later_commits_from_get(db):
    db.put_committed("k", "first")

    reader = db.begin()
    assert db.get(reader, "k") == {"ok": True, "value": "first"}

    db.put_committed("k", "second")

    assert db.get(reader, "k") == {"ok": True, "value": "first"}
    fresh = db.begin()
    assert db.get(fresh, "k") == {"ok": True, "value": "second"}


def test_snapshot_hides_later_commits_from_scan(db):
    db.put_committed("a", "1")

    reader = db.begin()
    db.put_committed("b", "2")
    db.put_committed("a", "1-new")

    entries = db.request("scan", tx=reader)["entries"]
    assert entries == [{"key": "a", "value": "1"}]


def test_snapshot_hides_later_deletes(db):
    db.put_committed("k", "v")
    reader = db.begin()

    writer = db.begin()
    db.request("delete", tx=writer, key="k")
    assert db.commit(writer)["ok"]

    assert db.get(reader, "k")["value"] == "v"
    assert db.get(db.begin(), "k")["value"] is None


def test_snapshot_seq_is_recorded_at_begin(db):
    assert db.begin() and db.request("stats")["seq"] == 0
    db.put_committed("k", "v")
    response = db.request("begin")
    assert response["snapshot"] == 1
    db.put_committed("k2", "v")
    assert db.request("begin")["snapshot"] == 2


def test_own_writes_are_visible_to_the_writer(db):
    tx = db.begin()
    db.put(tx, "k", "mine")
    assert db.get(tx, "k") == {"ok": True, "value": "mine"}
    assert db.request("scan", tx=tx)["entries"] == [{"key": "k", "value": "mine"}]


def test_own_writes_are_invisible_to_others_before_commit(db):
    writer = db.begin()
    db.put(writer, "k", "pending")

    other = db.begin()
    assert db.get(other, "k")["value"] is None
    assert db.request("scan", tx=other)["entries"] == []


def test_own_writes_overwrite_the_snapshot_value(db):
    db.put_committed("k", "old")
    tx = db.begin()
    db.put(tx, "k", "new")
    assert db.get(tx, "k")["value"] == "new"
    assert db.request("scan", tx=tx)["entries"] == [{"key": "k", "value": "new"}]


def test_own_delete_hides_the_key_from_itself(db):
    db.put_committed("k", "v")
    tx = db.begin()
    assert db.request("delete", tx=tx, key="k")["existed"] is True
    assert db.get(tx, "k")["value"] is None
    assert db.request("scan", tx=tx)["entries"] == []


def test_abort_discards_writes(db):
    db.put_committed("k", "committed")

    tx = db.begin()
    db.put(tx, "k", "doomed")
    db.put(tx, "brand-new", "doomed")
    db.request("delete", tx=tx, key="k")
    assert db.request("abort", tx=tx) == {"ok": True}

    after = db.begin()
    assert db.get(after, "k")["value"] == "committed"
    assert db.get(after, "brand-new")["value"] is None
    assert db.request("stats")["seq"] == 1


def test_abort_does_not_advance_seq(db):
    tx = db.begin()
    db.put(tx, "k", "v")
    db.request("abort", tx=tx)
    assert db.request("stats")["seq"] == 0


def test_empty_write_set_commit_does_not_advance_seq(db):
    db.put_committed("k", "v")
    tx = db.begin()
    assert db.get(tx, "k")["ok"]
    assert db.commit(tx) == {"ok": True, "seq": 1}
    assert db.request("stats")["seq"] == 1


def test_commit_advances_seq_by_exactly_one_per_transaction(db):
    for expected in (1, 2, 3):
        tx = db.begin()
        db.put(tx, f"k{expected}", "v")
        db.put(tx, f"k{expected}b", "v")
        db.put(tx, f"k{expected}c", "v")
        assert db.commit(tx) == {"ok": True, "seq": expected}


def test_readonly_transaction_commit_returns_current_seq(db):
    tx = db.begin(readonly=True)
    db.put_committed("k", "v")
    # The read-only transaction still sees its own older snapshot ...
    assert db.get(tx, "k")["value"] is None
    # ... but commit reports the store's current seq and does not advance it.
    assert db.commit(tx) == {"ok": True, "seq": 1}
    assert db.request("stats")["seq"] == 1


def test_readonly_transaction_never_conflicts(db):
    db.put_committed("k", "v0")
    reader = db.begin(readonly=True)
    for index in range(5):
        db.put_committed("k", f"v{index + 1}")
        assert db.get(reader, "k")["value"] == "v0"
    assert db.commit(reader) == {"ok": True, "seq": 6}


def test_many_overlapping_transactions_each_see_their_own_snapshot(db):
    readers = []
    for index in range(10):
        readers.append((index, db.begin()))
        db.put_committed("k", f"v{index}")

    for index, tx in readers:
        expected = None if index == 0 else f"v{index - 1}"
        assert db.get(tx, "k")["value"] == expected
    assert db.request("stats")["open_tx"] == 10
