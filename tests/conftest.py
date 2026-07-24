"""Shared fixtures: a subprocess client speaking the JSONL protocol."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


class Client:
    """A running ``python -m ledgerdb`` process plus request/response helpers."""

    def __init__(self, data_dir: os.PathLike[str] | str, wait_ready: bool = True):
        self.data_dir = Path(data_dir)
        # Binary pipes: the protocol is bytes, and text mode would rewrite \n
        # as \r\n on Windows.
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "ledgerdb", "--data", str(self.data_dir)],
            cwd=str(REPO_ROOT),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.ready = self.readline() if wait_ready else None

    # -- raw plumbing ---------------------------------------------------

    def write_raw(self, line: str) -> None:
        self.proc.stdin.write(line.encode("utf-8") + b"\n")
        self.proc.stdin.flush()

    def readline(self) -> dict:
        line = self.proc.stdout.readline()
        if line == b"":
            raise AssertionError(
                f"server closed stdout early; stderr={self.stderr_text()!r}"
            )
        assert line.endswith(b"\n"), line
        assert b"\r" not in line, line
        return json.loads(line.decode("utf-8"))

    def stderr_text(self) -> str:
        try:
            self.proc.stdin.close()
        except (OSError, ValueError):
            pass
        return (self.proc.stderr.read() or b"").decode("utf-8", "replace")

    # -- request helpers ------------------------------------------------

    def request(self, op: str, **fields) -> dict:
        self.write_raw(json.dumps({"op": op, **fields}))
        return self.readline()

    def raw_request(self, line: str) -> dict:
        self.write_raw(line)
        return self.readline()

    def pipeline(self, requests: list[dict]) -> list[dict]:
        """Send every request before reading any response."""
        payload = "".join(json.dumps(request) + "\n" for request in requests)
        self.proc.stdin.write(payload.encode("utf-8"))
        self.proc.stdin.flush()
        return [self.readline() for _ in requests]

    # -- convenience ----------------------------------------------------

    def begin(self, readonly: bool = False) -> int:
        response = self.request("begin", readonly=readonly)
        assert response["ok"], response
        return response["tx"]

    def put(self, tx: int, key: str, value: str) -> dict:
        return self.request("put", tx=tx, key=key, value=value)

    def get(self, tx: int, key: str) -> dict:
        return self.request("get", tx=tx, key=key)

    def commit(self, tx: int) -> dict:
        return self.request("commit", tx=tx)

    def put_committed(self, key: str, value: str) -> int:
        """One-shot write; returns the commit seq."""
        tx = self.begin()
        assert self.put(tx, key, value)["ok"]
        response = self.commit(tx)
        assert response["ok"], response
        return response["seq"]

    def stats(self) -> dict:
        return self.request("stats")

    # -- lifecycle ------------------------------------------------------

    def crash(self) -> int:
        """Kill the server the way a power cut would, and wait for the corpse."""
        try:
            self.write_raw(json.dumps({"op": "crash"}))
        except (OSError, ValueError):
            pass
        return self.proc.wait(timeout=15)

    def close(self) -> int:
        response = self.request("close")
        assert response == {"ok": True}, response
        return self.proc.wait(timeout=15)

    def eof(self) -> int:
        self.proc.stdin.close()
        return self.proc.wait(timeout=15)

    def kill(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=15)

    def cleanup(self) -> None:
        self.kill()
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            try:
                stream.close()
            except (OSError, ValueError):
                pass


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    return tmp_path / "data"


@pytest.fixture
def spawn(request):
    """Factory that starts servers and guarantees they are reaped."""
    clients: list[Client] = []

    def _spawn(directory, wait_ready: bool = True) -> Client:
        client = Client(directory, wait_ready=wait_ready)
        clients.append(client)
        return client

    yield _spawn

    for client in clients:
        client.cleanup()


@pytest.fixture
def db(spawn, data_dir) -> Client:
    return spawn(data_dir)
