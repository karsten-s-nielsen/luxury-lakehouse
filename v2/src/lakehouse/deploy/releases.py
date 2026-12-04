"""The release folders of an install (local-install spec §12.2): `releases/<v2-tree-hash>/` and the `current` link.

A release is named by the hash of its `v2` tree, so a name is 40 hex digits (64 in a SHA-256 repository). A name in
any other form is refused before it becomes a path: it comes from a command line.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Final

from lakehouse.wrapper.release import CURRENT_LINK, resolve_release

__all__ = ["RELEASES", "check_release_name", "current_release", "release_path", "release_python"]

RELEASES: Final = "releases"
_TREE_HASH: Final = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")


def check_release_name(release: str) -> str:
    if not _TREE_HASH.match(release):
        raise ValueError(f"{release!r} is not a tree hash: a release is named by the hash of its v2 tree")
    return release


def release_path(install_root: Path, release: str) -> Path:
    return install_root / RELEASES / check_release_name(release)


def release_python(release: Path, *, platform: str | None = None) -> Path:
    """The interpreter of the release's own virtual environment."""
    if (platform or sys.platform) == "win32":
        return release / ".venv" / "Scripts" / "python.exe"
    return release / ".venv" / "bin" / "python"


def current_release(install_root: Path) -> str | None:
    """The name of the release that `current` links to; None when the install has no `current` link."""
    link = install_root / CURRENT_LINK
    if not (link.is_symlink() or link.is_junction()):
        return None
    name = resolve_release(link).name
    return name if _TREE_HASH.match(name) else None
