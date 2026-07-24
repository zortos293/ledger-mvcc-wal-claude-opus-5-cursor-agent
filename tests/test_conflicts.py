"""Commit-time write-write conflict detection. First committer wins."""

from __future__ import annotations


def test_same_key_produces_one_winner_and_one_conflict(db):
    first = db.begin()
    second = db.begin()
    db.put(first, "k", "from-first")
    db.put(second, "k", "from-second")

    assert db.commit(first) == {"ok": True, "seq": 1}
    assert db.commit(second) == {"ok": False, "error": "conflict"}

    assert db.get(db.begin(), "k")["value"] == "from-first"
    assert db.request("stats")["seq"] == 1


def test_conflict_finishes_the_loser(db):
    first, second = db.begin(), db.begin()
    db.put(first, "k", "1")
    db.put(second, "k", "2")
    db.commit(first)
    assert db.commit(second)["error"] == "conflict"

    assert db.get(second, "k")["error"] == "no_such_tx"
    assert db.commit(second)["error"] == "no_such_tx"
    assert db.request("abort", tx=second)["error"] == "no_such_tx"


def test_exactly_one_winner_among_many_racers(db):
    racers = [db.begin() for _ in range(8)]
    for index, tx in enumerate(racers):
        db.put(tx, "hot", f"v{index}")

    outcomes = [db.commit(tx) for tx in racers]
    winners = [r for r in outcomes if r["ok"]]
    losers = [r for r in outcomes if not r["ok"]]

    assert len(winners) == 1
    assert winners[0]["seq"] == 1
    assert all(r["error"] == "conflict" for r in losers)
    assert db.get(db.begin(), "hot")["value"] == "v0"


def test_disjoint_keys_never_conflict(db):
    transactions = [db.begin() for _ in range(5)]
    for index, tx in enumerate(transactions):
        db.put(tx, f"key{index}", str(index))

    for index, tx in enumerate(transactions):
        assert db.commit(tx) == {"ok": True, "seq": index + 1}

    reader = db.begin()
    for index in range(5):
        assert db.get(reader, f"key{index}")["value"] == str(index)


def test_overlapping_write_sets_conflict_on_any_shared_key(db):
    first, second = db.begin(), db.begin()
    db.put(first, "shared", "1")
    db.put(first, "only-first", "1")
    db.put(second, "only-second", "2")
    db.put(second, "shared", "2")

    assert db.commit(first)["ok"]
    assert db.commit(second)["error"] == "conflict"
    reader = db.begin()
    assert db.get(reader, "only-second")["value"] is None


def test_delete_conflicts_with_concurrent_put(db):
    db.put_committed("k", "v")
    deleter, putter = db.begin(), db.begin()
    db.request("delete", tx=deleter, key="k")
    db.put(putter, "k", "updated")

    assert db.commit(deleter) == {"ok": True, "seq": 2}
    assert db.commit(putter) == {"ok": False, "error": "conflict"}
    assert db.get(db.begin(), "k")["value"] is None


def test_put_conflicts_with_concurrent_delete(db):
    db.put_committed("k", "v")
    putter, deleter = db.begin(), db.begin()
    db.put(putter, "k", "updated")
    db.request("delete", tx=deleter, key="k")

    assert db.commit(putter) == {"ok": True, "seq": 2}
    assert db.commit(deleter) == {"ok": False, "error": "conflict"}
    assert db.get(db.begin(), "k")["value"] == "updated"


def test_delete_conflicts_with_concurrent_delete(db):
    db.put_committed("k", "v")
    first, second = db.begin(), db.begin()
    db.request("delete", tx=first, key="k")
    db.request("delete", tx=second, key="k")

    assert db.commit(first)["ok"]
    assert db.commit(second)["error"] == "conflict"


def test_sequential_transactions_on_the_same_key_do_not_conflict(db):
    for index in range(4):
        tx = db.begin()
        db.put(tx, "k", str(index))
        assert db.commit(tx) == {"ok": True, "seq": index + 1}


def test_write_skew_is_allowed(db):
    """Both transactions read what the other writes; snapshot isolation permits it."""
    db.put_committed("on-call-a", "yes")
    db.put_committed("on-call-b", "yes")

    first, second = db.begin(), db.begin()
    assert db.get(first, "on-call-b")["value"] == "yes"
    assert db.get(second, "on-call-a")["value"] == "yes"
    db.put(first, "on-call-a", "no")
    db.put(second, "on-call-b", "no")

    assert db.commit(first) == {"ok": True, "seq": 3}
    assert db.commit(second) == {"ok": True, "seq": 4}

    reader = db.begin()
    assert db.get(reader, "on-call-a")["value"] == "no"
    assert db.get(reader, "on-call-b")["value"] == "no"


def test_reading_a_key_someone_else_writes_does_not_conflict(db):
    db.put_committed("read-me", "v")
    reader_writer = db.begin()
    assert db.get(reader_writer, "read-me")["value"] == "v"

    other = db.begin()
    db.put(other, "read-me", "changed")
    assert db.commit(other)["ok"]

    db.put(reader_writer, "unrelated", "v")
    assert db.commit(reader_writer)["ok"]


def test_readonly_transaction_commits_across_conflicting_writes(db):
    reader = db.begin(readonly=True)
    for index in range(3):
        db.put_committed("k", str(index))
        assert db.request("scan", tx=reader)["entries"] == []
    assert db.commit(reader)["ok"]


def test_conflict_is_relative_to_the_snapshot_not_wall_clock(db):
    # A transaction that starts after the competing commit sees it and wins.
    first = db.begin()
    db.put(first, "k", "1")
    assert db.commit(first)["ok"]

    later = db.begin()
    db.put(later, "k", "2")
    assert db.commit(later) == {"ok": True, "seq": 2}
