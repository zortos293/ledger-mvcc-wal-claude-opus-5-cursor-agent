"""Single-writer lock over a data directory.

The lock is an advisory byte-range lock held on ``LOCK`` inside the data
directory. Both backends (``fcntl.flock`` on POSIX, ``msvcrt.locking`` on
Windows) are released by the kernel when the owning process dies, so a
directory left behind by a killed process is immediately available again.
"""

from __future__ import annotations

import os

if os.name == "nt":  # pragma: no cover - platform specific
    import msvcrt
else:  # pragma: no cover - platform specific
    import fcntl

LOCK_FILENAME = "LOCK"


class AlreadyLocked(Exception):
    """Raised when another live process holds the directory."""


class DirectoryLock:
    def __init__(self, directory: str):
        self.path = os.path.join(directory, LOCK_FILENAME)
        self._fd: int | None = None

    def acquire(self) -> None:
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            self._lock(fd)
        except OSError as exc:
            os.close(fd)
            raise AlreadyLocked(self.path) from exc
        self._fd = fd

    def release(self) -> None:
        fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            self._unlock(fd)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass

    @staticmethod
    def _lock(fd: int) -> None:
        if os.name == "nt":  # pragma: no cover - platform specific
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:  # pragma: no cover - platform specific
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    @staticmethod
    def _unlock(fd: int) -> None:
        if os.name == "nt":  # pragma: no cover - platform specific
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:  # pragma: no cover - platform specific
            fcntl.flock(fd, fcntl.LOCK_UN)

    def __enter__(self) -> "DirectoryLock":
        self.acquire()
        return self

    def __exit__(self, *exc_info) -> None:
        self.release()
