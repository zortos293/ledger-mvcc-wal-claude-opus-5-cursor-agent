"""Error codes returned to clients over the wire."""

INVALID_REQUEST = "invalid_request"
UNKNOWN_OP = "unknown_op"
NO_SUCH_TX = "no_such_tx"
READONLY_TX = "readonly_tx"
INVALID_KEY = "invalid_key"
INVALID_VALUE = "invalid_value"
CONFLICT = "conflict"
LOCKED = "locked"


class LedgerError(Exception):
    """An error with a wire-level error code.

    Raising this anywhere while handling a request produces
    ``{"ok": false, "error": <code>}`` and never terminates the process.
    """

    def __init__(self, code: str, detail: str = ""):
        super().__init__(detail or code)
        self.code = code
        self.detail = detail
