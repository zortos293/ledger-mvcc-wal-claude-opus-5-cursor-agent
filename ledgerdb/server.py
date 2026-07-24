"""Newline-delimited JSON protocol over stdin/stdout.

One request per line in, exactly one response line out, in request order,
flushed before the next line is read. Everything diagnostic goes to stderr so
the protocol stream stays parseable.
"""

from __future__ import annotations

import json
import os
import sys
import traceback
from typing import Any, TextIO

from .errors import (
    INVALID_KEY,
    INVALID_REQUEST,
    INVALID_VALUE,
    NO_SUCH_TX,
    READONLY_TX,
    UNKNOWN_OP,
    LedgerError,
)
from .store import MAX_KEY_BYTES, MAX_VALUE_BYTES, Store, Transaction

DEFAULT_LIMIT = 1000
MAX_LIMIT = 10000

_MISSING = object()


class CloseRequested(Exception):
    """Raised by the ``close`` handler once its response has been sent."""


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _required(request: dict[str, Any], field: str) -> Any:
    value = request.get(field, _MISSING)
    if value is _MISSING:
        raise LedgerError(INVALID_REQUEST, f"missing field {field!r}")
    return value


def _key_bytes(value: Any) -> bytes:
    if not isinstance(value, str) or value == "":
        raise LedgerError(INVALID_KEY)
    encoded = value.encode("utf-8")
    if len(encoded) > MAX_KEY_BYTES:
        raise LedgerError(INVALID_KEY)
    return encoded


def _bound_bytes(value: Any) -> bytes | None:
    """Validate a scan bound. ``None``/absent means unbounded on that side."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise LedgerError(INVALID_KEY)
    encoded = value.encode("utf-8")
    if len(encoded) > MAX_KEY_BYTES:
        raise LedgerError(INVALID_KEY)
    return encoded


def _value_str(value: Any) -> str:
    if not isinstance(value, str):
        raise LedgerError(INVALID_VALUE)
    if len(value.encode("utf-8")) > MAX_VALUE_BYTES:
        raise LedgerError(INVALID_VALUE)
    return value


def _limit(value: Any) -> int:
    if value is None:
        return DEFAULT_LIMIT
    if not _is_int(value) or not (1 <= value <= MAX_LIMIT):
        raise LedgerError(INVALID_REQUEST)
    return value


class Server:
    def __init__(self, store: Store, stdin: TextIO, stdout: TextIO):
        self.store = store
        self.stdin = stdin
        self.stdout = stdout

    # ------------------------------------------------------------------
    # loop
    # ------------------------------------------------------------------

    def serve(self) -> int:
        self._send({"ok": True, "op": "ready", "seq": self.store.seq})
        while True:
            line = self.stdin.readline()
            if line == "":
                return 0
            try:
                response = self._handle_line(line)
            except CloseRequested:
                return 0
            if response is not None:
                self._send(response)

    def _send(self, payload: dict[str, Any]) -> None:
        self.stdout.write(json.dumps(payload, ensure_ascii=True) + "\n")
        self.stdout.flush()

    def _handle_line(self, line: str) -> dict[str, Any] | None:
        try:
            request = json.loads(line)
        except ValueError:
            return {"ok": False, "error": INVALID_REQUEST}
        if not isinstance(request, dict):
            return {"ok": False, "error": INVALID_REQUEST}
        try:
            return self._dispatch(request)
        except LedgerError as exc:
            return {"ok": False, "error": exc.code}
        except CloseRequested:
            raise
        except Exception:
            # A request must never be able to take the server down, however
            # exotic its shape. Report it and keep serving.
            traceback.print_exc(file=sys.stderr)
            return {"ok": False, "error": INVALID_REQUEST}

    def _dispatch(self, request: dict[str, Any]) -> dict[str, Any] | None:
        op = _required(request, "op")
        if not isinstance(op, str):
            raise LedgerError(INVALID_REQUEST, "op must be a string")
        handler = self._HANDLERS.get(op)
        if handler is None:
            raise LedgerError(UNKNOWN_OP)
        return handler(self, request)

    # ------------------------------------------------------------------
    # handlers
    # ------------------------------------------------------------------

    def _transaction(self, request: dict[str, Any]) -> Transaction:
        txid = _required(request, "tx")
        if not _is_int(txid):
            raise LedgerError(INVALID_REQUEST, "tx must be an integer")
        tx = self.store.get_transaction(txid)
        if tx is None:
            raise LedgerError(NO_SUCH_TX)
        return tx

    def _op_begin(self, request: dict[str, Any]) -> dict[str, Any]:
        readonly = request.get("readonly", False)
        if readonly is None:
            readonly = False
        if not isinstance(readonly, bool):
            raise LedgerError(INVALID_REQUEST)
        tx = self.store.begin(readonly)
        return {"ok": True, "tx": tx.txid, "snapshot": tx.snapshot}

    def _op_get(self, request: dict[str, Any]) -> dict[str, Any]:
        tx = self._transaction(request)
        kb = _key_bytes(_required(request, "key"))
        return {"ok": True, "value": self.store.get(tx, kb)}

    def _op_put(self, request: dict[str, Any]) -> dict[str, Any]:
        tx = self._transaction(request)
        if tx.readonly:
            raise LedgerError(READONLY_TX)
        kb = _key_bytes(_required(request, "key"))
        value = _value_str(_required(request, "value"))
        self.store.put(tx, kb, value)
        return {"ok": True}

    def _op_delete(self, request: dict[str, Any]) -> dict[str, Any]:
        tx = self._transaction(request)
        if tx.readonly:
            raise LedgerError(READONLY_TX)
        kb = _key_bytes(_required(request, "key"))
        return {"ok": True, "existed": self.store.delete(tx, kb)}

    def _op_scan(self, request: dict[str, Any]) -> dict[str, Any]:
        tx = self._transaction(request)
        start = _bound_bytes(request.get("start"))
        end = _bound_bytes(request.get("end"))
        limit = _limit(request.get("limit"))
        return {"ok": True, "entries": self.store.scan(tx, start, end, limit)}

    def _op_commit(self, request: dict[str, Any]) -> dict[str, Any]:
        tx = self._transaction(request)
        return {"ok": True, "seq": self.store.commit(tx)}

    def _op_abort(self, request: dict[str, Any]) -> dict[str, Any]:
        self.store.abort(self._transaction(request))
        return {"ok": True}

    def _op_checkpoint(self, request: dict[str, Any]) -> dict[str, Any]:
        seq, wal_bytes = self.store.checkpoint()
        return {"ok": True, "seq": seq, "wal_bytes": wal_bytes}

    def _op_stats(self, request: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True, **self.store.stats()}

    def _op_crash(self, request: dict[str, Any]) -> None:
        # Deliberately skip every flush, close and atexit hook: this is the
        # power-cord test, and anything we tidy up here would weaken it.
        os._exit(1)

    def _op_close(self, request: dict[str, Any]) -> None:
        self._send({"ok": True})
        raise CloseRequested

    _HANDLERS = {
        "begin": _op_begin,
        "get": _op_get,
        "put": _op_put,
        "delete": _op_delete,
        "scan": _op_scan,
        "commit": _op_commit,
        "abort": _op_abort,
        "checkpoint": _op_checkpoint,
        "stats": _op_stats,
        "crash": _op_crash,
        "close": _op_close,
    }
