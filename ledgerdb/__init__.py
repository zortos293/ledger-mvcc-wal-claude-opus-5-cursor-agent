"""ledgerdb: a crash-safe, snapshot-isolated embedded key-value store."""

from .errors import LedgerError
from .store import Locked, Store

__all__ = ["LedgerError", "Locked", "Store"]
__version__ = "1.0.0"
