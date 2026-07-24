"""Entry point: ``python -m ledgerdb --data <dir>``."""

from __future__ import annotations

import argparse
import json
import sys

from .errors import LOCKED
from .server import Server
from .store import Locked, Store

EXIT_LOCKED = 2
EXIT_ERROR = 1


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ledgerdb",
        description="Crash-safe MVCC key-value store speaking JSONL on stdio.",
    )
    parser.add_argument(
        "--data",
        required=True,
        metavar="DIR",
        help="data directory; created if it does not exist",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    # Pin the protocol streams to UTF-8 with plain \n endings so that non-ASCII
    # keys survive and Windows does not rewrite line terminators.
    sys.stdin.reconfigure(encoding="utf-8", errors="replace")
    sys.stdout.reconfigure(encoding="utf-8", newline="\n")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    store = Store(args.data)
    try:
        store.open()
    except Locked:
        sys.stdout.write(json.dumps({"ok": False, "error": LOCKED}) + "\n")
        sys.stdout.flush()
        return EXIT_LOCKED
    except OSError as exc:
        print(f"ledgerdb: cannot open {args.data!r}: {exc}", file=sys.stderr)
        return EXIT_ERROR

    try:
        return Server(store, sys.stdin, sys.stdout).serve()
    except KeyboardInterrupt:
        return 0
    except BrokenPipeError:
        return 0
    finally:
        store.close()


if __name__ == "__main__":
    sys.exit(main())
