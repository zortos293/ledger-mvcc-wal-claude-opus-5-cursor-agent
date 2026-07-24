"""Single-writer locking, released by the kernel when a process dies."""

from __future__ import annotations

import time

from conftest import Client


def open_until_unlocked(spawn, data_dir, timeout: float = 10.0) -> Client:
    """Retry opening until the kernel has reclaimed a dead process's lock."""
    deadline = time.time() + timeout
    while True:
        client = spawn(data_dir, wait_ready=False)
        response = client.readline()
        if response.get("ok"):
            client.ready = response
            return client
        assert response == {"ok": False, "error": "locked"}
        assert client.proc.wait(timeout=15) == 2
        if time.time() > deadline:
            raise AssertionError("directory stayed locked after the holder died")
        time.sleep(0.05)


def test_second_process_reports_locked_and_exits_two(spawn, db, data_dir):
    second = spawn(data_dir, wait_ready=False)
    assert second.readline() == {"ok": False, "error": "locked"}
    assert second.proc.wait(timeout=15) == 2
    # The original process is untouched.
    assert db.put_committed("k", "v") == 1


def test_third_process_opens_after_the_holder_is_killed(spawn, db, data_dir):
    db.put_committed("k", "v")

    second = spawn(data_dir, wait_ready=False)
    assert second.readline() == {"ok": False, "error": "locked"}
    assert second.proc.wait(timeout=15) == 2

    db.kill()

    third = open_until_unlocked(spawn, data_dir)
    assert third.ready == {"ok": True, "op": "ready", "seq": 1}
    assert third.get(third.begin(), "k")["value"] == "v"


def test_directory_left_by_a_crashed_process_is_not_locked(spawn, db, data_dir):
    db.put_committed("k", "v")
    db.crash()

    reopened = open_until_unlocked(spawn, data_dir)
    assert reopened.ready["seq"] == 1


def test_lock_is_released_on_clean_close(spawn, db, data_dir):
    assert db.close() == 0
    second = spawn(data_dir)
    assert second.ready["ok"] is True


def test_lock_is_released_on_eof(spawn, db, data_dir):
    assert db.eof() == 0
    second = spawn(data_dir)
    assert second.ready["ok"] is True


def test_different_directories_do_not_contend(spawn, tmp_path):
    first = spawn(tmp_path / "one")
    second = spawn(tmp_path / "two")
    assert first.ready["ok"] and second.ready["ok"]
    assert first.put_committed("k", "1") == 1
    assert second.put_committed("k", "2") == 1
    assert first.get(first.begin(), "k")["value"] == "1"
    assert second.get(second.begin(), "k")["value"] == "2"


def test_locked_process_writes_nothing_else_to_stdout(spawn, db, data_dir):
    second = spawn(data_dir, wait_ready=False)
    assert second.proc.wait(timeout=15) == 2
    remaining = second.proc.stdout.read()
    assert remaining == b'{"ok": false, "error": "locked"}\n'


def test_lock_survives_a_serialized_handoff_chain(spawn, tmp_path):
    data_dir = tmp_path / "chain"
    for index in range(3):
        client = spawn(data_dir)
        assert client.ready["seq"] == index
        assert client.put_committed(f"k{index}", "v") == index + 1
        blocked = spawn(data_dir, wait_ready=False)
        assert blocked.readline() == {"ok": False, "error": "locked"}
        assert blocked.proc.wait(timeout=15) == 2
        client.close()
