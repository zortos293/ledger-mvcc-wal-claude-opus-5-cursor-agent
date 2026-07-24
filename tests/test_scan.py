"""Range scans: byte ordering, bounds, limits, tombstones and snapshots."""

from __future__ import annotations

import pytest

# Deliberately mixes case and scripts: ordering is by UTF-8 bytes, so every
# uppercase ASCII key sorts before every lowercase one, and both sort before
# anything non-ASCII.
MIXED_KEYS = ["b", "A", "\uff11", "z", "\u00f1", "B", "\u65e5\u672c", "a", "Z", "\u00e9"]
MIXED_ORDER = ["A", "B", "Z", "a", "b", "z", "\u00e9", "\u00f1", "\u65e5\u672c", "\uff11"]


def load(db, pairs):
    tx = db.begin()
    for key, value in pairs:
        assert db.put(tx, key, value)["ok"]
    response = db.commit(tx)
    assert response["ok"], response
    return response["seq"]


def keys_of(response):
    assert response["ok"], response
    return [entry["key"] for entry in response["entries"]]


def test_ascending_utf8_byte_order(db):
    load(db, [(key, key.upper()) for key in MIXED_KEYS])
    assert keys_of(db.request("scan", tx=db.begin())) == MIXED_ORDER


def test_entries_carry_key_and_value(db):
    load(db, [("a", "1"), ("b", "2")])
    entries = db.request("scan", tx=db.begin())["entries"]
    assert entries == [{"key": "a", "value": "1"}, {"key": "b", "value": "2"}]


def test_start_is_inclusive_and_end_is_exclusive(db):
    load(db, [(k, k) for k in ["a", "b", "c", "d", "e"]])
    tx = db.begin()
    assert keys_of(db.request("scan", tx=tx, start="b", end="d")) == ["b", "c"]
    assert keys_of(db.request("scan", tx=tx, start="a", end="a")) == []
    assert keys_of(db.request("scan", tx=tx, start="e", end="a")) == []


def test_bounds_land_between_existing_keys(db):
    load(db, [(k, k) for k in ["aa", "ac", "ae"]])
    tx = db.begin()
    assert keys_of(db.request("scan", tx=tx, start="ab", end="ad")) == ["ac"]
    assert keys_of(db.request("scan", tx=tx, start="ab")) == ["ac", "ae"]


def test_unbounded_sides_via_null_and_omission(db):
    load(db, [(k, k) for k in ["a", "b", "c"]])
    tx = db.begin()
    assert keys_of(db.request("scan", tx=tx)) == ["a", "b", "c"]
    assert keys_of(db.request("scan", tx=tx, start=None, end=None)) == ["a", "b", "c"]
    assert keys_of(db.request("scan", tx=tx, start="b", end=None)) == ["b", "c"]
    assert keys_of(db.request("scan", tx=tx, start=None, end="c")) == ["a", "b"]


def test_prefix_scan_with_exclusive_upper_bound(db):
    load(db, [(k, k) for k in ["user:1", "user:2", "user:3", "uses", "tool"]])
    tx = db.begin()
    assert keys_of(db.request("scan", tx=tx, start="user:", end="user;")) == [
        "user:1",
        "user:2",
        "user:3",
    ]


def test_limit_truncates_to_the_first_n_in_order(db):
    load(db, [(f"k{index:03d}", str(index)) for index in range(50)])
    tx = db.begin()
    assert keys_of(db.request("scan", tx=tx, limit=1)) == ["k000"]
    assert keys_of(db.request("scan", tx=tx, limit=5)) == [f"k{i:03d}" for i in range(5)]
    assert len(db.request("scan", tx=tx, limit=10000)["entries"]) == 50
    assert keys_of(db.request("scan", tx=tx, start="k010", limit=3)) == [
        "k010",
        "k011",
        "k012",
    ]


def test_limit_defaults_to_1000(db):
    load(db, [(f"k{index:05d}", "v") for index in range(1200)])
    tx = db.begin()
    assert len(db.request("scan", tx=tx)["entries"]) == 1000
    assert len(db.request("scan", tx=tx, limit=1200)["entries"]) == 1200


def test_tombstones_are_excluded(db):
    load(db, [(k, k) for k in ["a", "b", "c"]])
    tx = db.begin()
    assert db.request("delete", tx=tx, key="b")["existed"] is True
    assert db.commit(tx)["ok"]
    assert keys_of(db.request("scan", tx=db.begin())) == ["a", "c"]


def test_uncommitted_tombstone_hides_the_key_from_its_own_scan_only(db):
    load(db, [(k, k) for k in ["a", "b", "c"]])
    deleter = db.begin()
    other = db.begin()
    db.request("delete", tx=deleter, key="b")
    assert keys_of(db.request("scan", tx=deleter)) == ["a", "c"]
    assert keys_of(db.request("scan", tx=other)) == ["a", "b", "c"]


def test_scan_respects_the_snapshot(db):
    load(db, [("a", "1"), ("c", "3")])
    reader = db.begin()
    load(db, [("b", "2"), ("a", "1-new")])

    assert db.request("scan", tx=reader)["entries"] == [
        {"key": "a", "value": "1"},
        {"key": "c", "value": "3"},
    ]
    assert keys_of(db.request("scan", tx=db.begin())) == ["a", "b", "c"]


def test_scan_merges_own_writes_in_order(db):
    load(db, [(k, k) for k in ["a", "c", "e"]])
    tx = db.begin()
    db.put(tx, "b", "new-b")
    db.put(tx, "d", "new-d")
    db.put(tx, "c", "updated-c")
    db.request("delete", tx=tx, key="a")

    assert db.request("scan", tx=tx)["entries"] == [
        {"key": "b", "value": "new-b"},
        {"key": "c", "value": "updated-c"},
        {"key": "d", "value": "new-d"},
        {"key": "e", "value": "e"},
    ]


def test_limit_applies_after_merging_own_writes(db):
    load(db, [(k, k) for k in ["a", "c"]])
    tx = db.begin()
    db.put(tx, "b", "b")
    assert keys_of(db.request("scan", tx=tx, limit=2)) == ["a", "b"]


def test_limit_counts_visible_entries_not_tombstones(db):
    load(db, [(k, k) for k in ["a", "b", "c", "d"]])
    tx = db.begin()
    db.request("delete", tx=tx, key="a")
    db.request("delete", tx=tx, key="b")
    assert keys_of(db.request("scan", tx=tx, limit=2)) == ["c", "d"]


def test_scan_on_empty_store(db):
    assert db.request("scan", tx=db.begin()) == {"ok": True, "entries": []}


def test_scan_bounds_are_compared_as_bytes(db):
    load(db, [(k, k) for k in MIXED_KEYS])
    tx = db.begin()
    # Everything from the first lowercase ASCII key onwards.
    assert keys_of(db.request("scan", tx=tx, start="a")) == MIXED_ORDER[3:]
    # ASCII only.
    assert keys_of(db.request("scan", tx=tx, end="\u0080")) == MIXED_ORDER[:6]


@pytest.mark.parametrize("bound", [5, True, ["a"], {"a": 1}])
def test_non_string_bounds_are_invalid_keys(db, bound):
    tx = db.begin()
    assert db.request("scan", tx=tx, start=bound)["error"] == "invalid_key"
    assert db.request("scan", tx=tx, end=bound)["error"] == "invalid_key"


def test_oversized_bounds_are_invalid_keys(db):
    tx = db.begin()
    assert db.request("scan", tx=tx, start="k" * 513)["error"] == "invalid_key"


def test_scan_works_for_readonly_transactions(db):
    load(db, [("a", "1")])
    tx = db.begin(readonly=True)
    assert db.request("scan", tx=tx)["entries"] == [{"key": "a", "value": "1"}]


def test_scan_survives_a_reopen(spawn, db, data_dir):
    load(db, [(key, key.upper()) for key in MIXED_KEYS])
    db.close()

    second = spawn(data_dir)
    assert keys_of(second.request("scan", tx=second.begin())) == MIXED_ORDER
