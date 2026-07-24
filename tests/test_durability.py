"""Acknowledged commits survive process death; open transactions do not."""

from __future__ import annotations


def test_committed_value_survives_a_crash(spawn, db, data_dir):
    seq = db.put_committed("k", "v")
    assert seq == 1
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready == {"ok": True, "op": "ready", "seq": seq}
    assert reopened.get(reopened.begin(), "k")["value"] == "v"


def test_crash_leaves_no_exit_status_of_zero(db):
    assert db.crash() != 0


def test_every_acknowledged_commit_survives(spawn, db, data_dir):
    for index in range(25):
        assert db.put_committed(f"k{index:02d}", f"v{index}") == index + 1
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 25
    tx = reopened.begin()
    for index in range(25):
        assert reopened.get(tx, f"k{index:02d}")["value"] == f"v{index}"
    assert reopened.request("stats")["keys"] == 25


def test_open_transaction_writes_are_absent_after_a_crash(spawn, db, data_dir):
    db.put_committed("committed", "yes")
    doomed = db.begin()
    db.put(doomed, "pending", "no")
    db.put(doomed, "committed", "overwritten")
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    tx = reopened.begin()
    assert reopened.get(tx, "pending")["value"] is None
    assert reopened.get(tx, "committed")["value"] == "yes"
    assert reopened.request("stats")["keys"] == 1


def test_last_commit_before_crash_is_the_reported_seq(spawn, db, data_dir):
    db.put_committed("a", "1")
    db.put_committed("b", "2")
    open_tx = db.begin()
    db.put(open_tx, "c", "3")
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 2
    assert reopened.request("stats")["seq"] == 2


def test_deletes_survive_a_crash(spawn, db, data_dir):
    db.put_committed("k", "v")
    tx = db.begin()
    db.request("delete", tx=tx, key="k")
    assert db.commit(tx)["seq"] == 2
    db.crash()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 2
    assert reopened.get(reopened.begin(), "k")["value"] is None
    assert reopened.request("scan", tx=reopened.begin())["entries"] == []
    assert reopened.request("stats")["keys"] == 0


def test_non_ascii_payloads_survive_a_crash(spawn, db, data_dir):
    pairs = {"\u65e5\u672c": "\u3053\u3093\u306b\u3061\u306f", "emoji": "\U0001f600"}
    for key, value in pairs.items():
        db.put_committed(key, value)
    db.crash()

    reopened = spawn(data_dir)
    tx = reopened.begin()
    for key, value in pairs.items():
        assert reopened.get(tx, key)["value"] == value


def test_repeated_crash_and_reopen_cycles_accumulate(spawn, data_dir):
    for round_index in range(4):
        client = spawn(data_dir)
        assert client.ready["seq"] == round_index
        assert client.put_committed(f"k{round_index}", "v") == round_index + 1
        client.crash()

    final = spawn(data_dir)
    tx = final.begin()
    for round_index in range(4):
        assert final.get(tx, f"k{round_index}")["value"] == "v"


def test_clean_close_is_also_durable(spawn, db, data_dir):
    db.put_committed("k", "v")
    assert db.close() == 0

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert reopened.get(reopened.begin(), "k")["value"] == "v"


def test_eof_shutdown_is_durable(spawn, db, data_dir):
    db.put_committed("k", "v")
    assert db.eof() == 0

    reopened = spawn(data_dir)
    assert reopened.get(reopened.begin(), "k")["value"] == "v"


def test_commit_pipelined_with_crash_is_still_durable(spawn, db, data_dir):
    """The crash arrives in the same write as the commit, so nothing can settle late."""
    db.proc.stdin.write(
        b'{"op":"begin"}\n'
        b'{"op":"put","tx":1,"key":"k","value":"v"}\n'
        b'{"op":"commit","tx":1}\n'
        b'{"op":"crash"}\n'
    )
    db.proc.stdin.flush()

    assert db.readline()["ok"]
    assert db.readline() == {"ok": True}
    assert db.readline() == {"ok": True, "seq": 1}
    assert db.proc.wait(timeout=15) != 0

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert reopened.get(reopened.begin(), "k")["value"] == "v"


def test_kill_without_crash_op_is_also_durable(spawn, db, data_dir):
    db.put_committed("k", "v")
    db.kill()

    reopened = spawn(data_dir)
    assert reopened.ready["seq"] == 1
    assert reopened.get(reopened.begin(), "k")["value"] == "v"
