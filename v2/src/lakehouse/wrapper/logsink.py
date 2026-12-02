"""The wrapper's task log: an append-only file with a size bound that holds for a process that runs for weeks
(local-install spec §5).

`RotatingLog` is the byte sink of the wrapper's masking streams. It checks the file's size after each write; above the
cap it renames the file with a numeric suffix (`.1` is the newest old file) and opens a new one, and it keeps `keep` old
files. A write never raises and never blocks the child: when the file cannot be written (a full disk), the bytes are
counted and dropped, one line goes to the native capture, and the count goes into the log when writes succeed again.
"""

from __future__ import annotations

import contextlib
import os
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import IO, Final

__all__ = ["LOG_CAP_BYTES", "LOG_KEEP", "NATIVE_LOG_ENV", "WRAPPER_LOG_PREFIX", "RotatingLog", "rotate_native_log"]

# The start of each line that the wrapper writes itself; doctor check 8 reads its restart lines back.
WRAPPER_LOG_PREFIX: Final = "[lakehouse.mask]"
LOG_CAP_BYTES: Final = 10 * 1024 * 1024
LOG_KEEP: Final = 5
# The definition's native capture (launchd StandardOutPath/StandardErrorPath): the wrapper rotates it at its start.
NATIVE_LOG_ENV: Final = "LAKEHOUSE_NATIVE_LOG"
NATIVE_CAP_BYTES: Final = 1024 * 1024
NATIVE_KEEP: Final = 2


def _open_append(path: Path) -> IO[bytes]:
    return path.open("ab")


def _to_native_stderr(line: str) -> None:
    """The wrapper's own stderr: the definition's native capture (never the task log that failed)."""
    if sys.__stderr__ is not None:
        sys.__stderr__.write(line + "\n")
        sys.__stderr__.flush()


def _shift(path: Path, keep: int) -> None:
    """`path` becomes `path.1`, `path.1` becomes `path.2`, and so on; the file beyond `keep` goes."""
    oldest = path.with_name(f"{path.name}.{keep}")
    if oldest.exists():
        oldest.unlink()
    for index in range(keep - 1, 0, -1):
        older = path.with_name(f"{path.name}.{index}")
        if older.exists():
            os.replace(older, path.with_name(f"{path.name}.{index + 1}"))
    if path.exists():
        os.replace(path, path.with_name(f"{path.name}.1"))


def rotate_native_log(path: Path, *, cap_bytes: int = NATIVE_CAP_BYTES, keep: int = NATIVE_KEEP) -> None:
    """At the wrapper's start: rotate the native capture when it passed its cap, so a crash loop cannot grow it."""
    if path.exists() and path.stat().st_size > cap_bytes:
        _shift(path, keep)


class RotatingLog:
    """An append-only log file with a size bound, safe for the two pump threads of one wrapper."""

    def __init__(
        self,
        path: Path,
        *,
        cap_bytes: int = LOG_CAP_BYTES,
        keep: int = LOG_KEEP,
        opener: Callable[[Path], IO[bytes]] = _open_append,
        native: Callable[[str], None] = _to_native_stderr,
    ) -> None:
        self._path = path
        self._cap = cap_bytes
        self._keep = keep
        self._opener = opener
        self._native = native
        self._lock = threading.Lock()
        self._file: IO[bytes] | None = None
        self._size = 0
        self._failing = False
        self.lost_bytes = 0

    def _open(self) -> IO[bytes]:
        if self._file is None:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._file = self._opener(self._path)
            self._size = self._path.stat().st_size if self._path.exists() else 0
        return self._file

    def _rotate(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None
        _shift(self._path, self._keep)

    def _write_locked(self, data: bytes) -> None:
        if self._failing and self.lost_bytes:
            notice = f"{WRAPPER_LOG_PREFIX} {self.lost_bytes} bytes were lost while the task log could not be written\n"
            self._open().write(notice.encode("utf-8"))
            self._size += len(notice)
        self._open().write(data)
        self._size += len(data)
        self._failing = False
        self.lost_bytes = 0
        if self._size > self._cap:
            self._rotate()

    def write(self, data: bytes) -> object:
        with self._lock:
            try:
                self._write_locked(data)
            except OSError as exc:
                self.lost_bytes += len(data)
                if not self._failing:
                    self._failing = True
                    self._native(
                        f"{WRAPPER_LOG_PREFIX} the task log {self._path} cannot be written ({exc}): bytes are dropped"
                    )
                if self._file is not None:
                    with contextlib.suppress(OSError):  # the handle is broken; the next write opens a new one
                        self._file.close()
                    self._file = None
        return None

    def flush(self) -> object:
        with self._lock, contextlib.suppress(OSError):  # a failed flush shows in the next write's failure
            if self._file is not None:
                self._file.flush()
        return None

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                try:
                    self._file.close()
                finally:
                    self._file = None
