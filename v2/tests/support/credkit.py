"""Test helpers for credentials files (local-install plan Tasks 2 and 3): a file that only the current user can read,
made the real way on each OS, so a test exercises the loader's own checks instead of a stub."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

import lakehouse.credentials as credentials


def make_owner_only(path: Path) -> None:
    """POSIX: mode 0600. Windows: an access list that grants the current user alone (no inherited grants)."""
    if sys.platform == "win32":
        user = subprocess.run(["whoami"], capture_output=True, text=True, check=True).stdout.strip()  # noqa: S607
        subprocess.run(  # noqa: S603 - a fixed system tool, an argument list, the test's own temp file
            ["icacls", str(path), "/inheritance:r", "/grant:r", f"{user}:F"],  # noqa: S607
            capture_output=True,
            text=True,
            check=True,
        )
    else:
        path.chmod(0o600)


def write_credentials(path: Path, text: str) -> Path:
    """Write `text` as a credentials file that only the current user can read; return its path."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text.encode("utf-8"))
    make_owner_only(path)
    return path


def _swap_at_open(monkeypatch: pytest.MonkeyPatch, swap: Callable[[], None], *, after: bool) -> None:
    """Run `swap` at the open of the credentials file, right before or right after the real open. The opener is
    replaced with `raising=True`, so a rename of it fails these tests loudly."""
    real_open = credentials._open_no_follow  # pyright: ignore[reportPrivateUsage] - the one seam of the open

    def open_with_the_swap(path: Path) -> int:
        if not after:
            swap()
        fd = real_open(path)
        if after:
            swap()
        return fd

    monkeypatch.setattr(credentials, "_open_no_follow", open_with_the_swap)


def swap_before_open(monkeypatch: pytest.MonkeyPatch, swap: Callable[[], None]) -> None:
    """Run `swap` when the credentials file is opened: after every look at its path and right before the real open.
    This is the state of a path that changed between a look and the open (a file or a link put in its place). Only a
    check of the open file catches it, whatever reads the path before the open (owner decision O13; review A23: a fake
    of one look function let a look under another name pass)."""
    _swap_at_open(monkeypatch, swap, after=False)


def swap_after_open(monkeypatch: pytest.MonkeyPatch, swap: Callable[[], None]) -> None:
    """Run `swap` right after the credentials file is opened, before its checks and its read. This is a file or a link
    put at the path while the file is open, which POSIX allows (Windows refuses it while the file is open). The checks
    of the open file bind only when the read is of that same file, so a read by the path gets the swapped file (review
    A24)."""
    _swap_at_open(monkeypatch, swap, after=True)
