"""Protocol framing, validation and error codes."""

from __future__ import annotations

import json

import pytest


def test_ready_line_reports_empty_store(db):
    assert db.ready == {"ok": True, "op": "ready", "seq": 0}


def test_data_directory_is_created(db, data_dir):
    assert data_dir.is_dir()
    assert (data_dir / "wal.log").exists()


def test_one_response_per_request_in_order_under_pipelining(db):
    requests = [{"op": "begin"} for _ in range(20)]
    requests += [{"op": "stats"}, {"op": "nope"}, {"op": "begin", "readonly": True}]
    responses = db.pipeline(requests)

    assert len(responses) == len(requests)
    for index, response in enumerate(responses[:20]):
        assert response == {"ok": True, "tx": index + 1, "snapshot": 0}
    assert responses[20]["ok"] and responses[20]["open_tx"] == 20
    assert responses[21] == {"ok": False, "error": "unknown_op"}
    assert responses[22] == {"ok": True, "tx": 21, "snapshot": 0}


def test_transaction_ids_start_at_one_and_increment(db):
    assert db.begin() == 1
    assert db.begin() == 2
    assert db.begin(readonly=True) == 3


def test_transaction_ids_reset_per_process(spawn, db, data_dir):
    db.put_committed("k", "v")
    assert db.begin() == 2
    db.close()

    second = spawn(data_dir)
    assert second.ready["seq"] == 1
    assert second.begin() == 1


@pytest.mark.parametrize(
    "line",
    [
        "not json at all",
        "{",
        '{"op": "begin"',
        "",
        "   ",
        "[1, 2, 3]",
        '"begin"',
        "null",
        "42",
    ],
)
def test_malformed_lines_are_invalid_request(db, line):
    assert db.raw_request(line) == {"ok": False, "error": "invalid_request"}


def test_process_survives_a_burst_of_garbage(db):
    for _ in range(50):
        assert db.raw_request("}{ nonsense")["error"] == "invalid_request"
    assert db.put_committed("still", "alive") == 1
    assert db.proc.poll() is None


@pytest.mark.parametrize("op", ["", "GET", "put_", "insert", "select", "beginn"])
def test_unknown_ops(db, op):
    assert db.request(op) == {"ok": False, "error": "unknown_op"}


@pytest.mark.parametrize("request_body", [{}, {"opp": "begin"}, {"op": 7}, {"op": None}])
def test_missing_or_non_string_op_is_invalid_request(db, request_body):
    assert db.raw_request(json.dumps(request_body)) == {
        "ok": False,
        "error": "invalid_request",
    }


@pytest.mark.parametrize("op", ["get", "put", "delete", "scan", "commit", "abort"])
def test_missing_tx_field_is_invalid_request(db, op):
    assert db.request(op, key="k", value="v") == {
        "ok": False,
        "error": "invalid_request",
    }


@pytest.mark.parametrize("txid", ["1", 1.5, None, True, [1]])
def test_non_integer_tx_is_invalid_request(db, txid):
    assert db.request("get", tx=txid, key="k") == {
        "ok": False,
        "error": "invalid_request",
    }


def test_unknown_tx(db):
    assert db.request("get", tx=999, key="k") == {"ok": False, "error": "no_such_tx"}
    assert db.request("commit", tx=0) == {"ok": False, "error": "no_such_tx"}


def test_tx_is_gone_after_commit(db):
    tx = db.begin()
    db.put(tx, "k", "v")
    assert db.commit(tx)["ok"]
    for request in (
        {"op": "get", "tx": tx, "key": "k"},
        {"op": "put", "tx": tx, "key": "k", "value": "v"},
        {"op": "delete", "tx": tx, "key": "k"},
        {"op": "scan", "tx": tx},
        {"op": "commit", "tx": tx},
        {"op": "abort", "tx": tx},
    ):
        assert db.raw_request(json.dumps(request))["error"] == "no_such_tx"


def test_tx_is_gone_after_abort(db):
    tx = db.begin()
    assert db.request("abort", tx=tx) == {"ok": True}
    assert db.get(tx, "k")["error"] == "no_such_tx"
    assert db.request("abort", tx=tx)["error"] == "no_such_tx"


@pytest.mark.parametrize("key", ["", None, 5, True, ["k"], {"k": 1}])
def test_invalid_keys_rejected(db, key):
    tx = db.begin()
    assert db.get(tx, key)["error"] == "invalid_key"
    assert db.put(tx, key, "v")["error"] == "invalid_key"
    assert db.request("delete", tx=tx, key=key)["error"] == "invalid_key"


def test_missing_key_field_is_invalid_request(db):
    tx = db.begin()
    assert db.request("get", tx=tx)["error"] == "invalid_request"


def test_key_length_boundary(db):
    tx = db.begin()
    assert db.put(tx, "k" * 512, "v") == {"ok": True}
    assert db.put(tx, "k" * 513, "v")["error"] == "invalid_key"


def test_key_length_is_measured_in_utf8_bytes(db):
    tx = db.begin()
    # Two bytes per character in UTF-8.
    assert db.put(tx, "é" * 256, "v") == {"ok": True}
    assert db.put(tx, "é" * 257, "v")["error"] == "invalid_key"


@pytest.mark.parametrize("value", [None, 5, True, ["v"], {"v": 1}])
def test_invalid_values_rejected(db, value):
    tx = db.begin()
    assert db.put(tx, "k", value)["error"] == "invalid_value"


def test_missing_value_field_is_invalid_request(db):
    tx = db.begin()
    assert db.request("put", tx=tx, key="k")["error"] == "invalid_request"


def test_value_length_boundary(db):
    tx = db.begin()
    assert db.put(tx, "big", "v" * 65536) == {"ok": True}
    assert db.put(tx, "big", "v" * 65537)["error"] == "invalid_value"


def test_value_length_is_measured_in_utf8_bytes(db):
    tx = db.begin()
    assert db.put(tx, "k", "é" * 32768) == {"ok": True}
    assert db.put(tx, "k", "é" * 32769)["error"] == "invalid_value"


@pytest.mark.parametrize("limit", [0, -1, 10001, "10", 1.0, True, [5]])
def test_bad_limits_are_invalid_request(db, limit):
    tx = db.begin()
    assert db.request("scan", tx=tx, limit=limit) == {
        "ok": False,
        "error": "invalid_request",
    }


@pytest.mark.parametrize("limit", [1, 2, 10000])
def test_limit_boundaries_accepted(db, limit):
    tx = db.begin()
    assert db.request("scan", tx=tx, limit=limit)["ok"]


def test_readonly_transaction_rejects_writes(db):
    tx = db.begin(readonly=True)
    assert db.put(tx, "k", "v") == {"ok": False, "error": "readonly_tx"}
    assert db.request("delete", tx=tx, key="k") == {"ok": False, "error": "readonly_tx"}
    # Still usable for reads afterwards.
    assert db.get(tx, "k") == {"ok": True, "value": None}


def test_readonly_flag_must_be_boolean(db):
    assert db.request("begin", readonly="yes")["error"] == "invalid_request"
    assert db.request("begin", readonly=1)["error"] == "invalid_request"


def test_get_returns_null_for_missing_key(db):
    tx = db.begin()
    assert db.get(tx, "absent") == {"ok": True, "value": None}


def test_delete_reports_existence(db):
    db.put_committed("here", "1")
    tx = db.begin()
    assert db.request("delete", tx=tx, key="here") == {"ok": True, "existed": True}
    assert db.request("delete", tx=tx, key="here") == {"ok": True, "existed": False}
    assert db.request("delete", tx=tx, key="never") == {"ok": True, "existed": False}


def test_stats_shape(db):
    db.put_committed("a", "1")
    db.begin()
    stats = db.stats()
    assert stats["ok"] is True
    assert stats["seq"] == 1
    assert stats["keys"] == 1
    assert stats["open_tx"] == 1
    assert stats["wal_bytes"] > 0
    assert stats["snapshot_bytes"] == 0


def test_close_acknowledges_then_exits_zero(db):
    assert db.close() == 0


def test_eof_exits_zero(db):
    assert db.eof() == 0


def test_stderr_carries_no_protocol_output(db, data_dir):
    db.put_committed("k", "v")
    db.close()
    assert b'"ok"' not in db.proc.stderr.read()
