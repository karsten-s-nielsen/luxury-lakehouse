"""The build stamp of a new release, written on the install (local-install spec §12.2-12.4).

`lakehouse deploy-stamp` runs in the new release's own interpreter after `uv sync --locked` ended, so the stamp is the
last file of a release: a release folder without it is a deploy that stopped, which the next deploy builds again. The
stamp names the build that `current` holds now (`previous`); a release with no stamped release before it is the
rollback floor. A release that a rollback must not cross says why in `deploy/rollback-note.txt` of its own tree.
"""

from __future__ import annotations

import tomllib
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Final

from lakehouse.deploy.releases import current_release, release_path
from lakehouse.install.stamp import BuildStamp, read_stamp, release_digest, write_stamp

__all__ = ["ROLLBACK_NOTE_FILE", "release_version", "stamp_release"]

ROLLBACK_NOTE_FILE: Final = "deploy/rollback-note.txt"


def release_version(release: Path) -> str:
    """The `v2` version of the release: `[project] version` of its `pyproject.toml`."""
    data = tomllib.loads((release / "pyproject.toml").read_text(encoding="utf-8"))
    return str(data["project"]["version"])


def _rollback_note(release: Path) -> str | None:
    note = release / ROLLBACK_NOTE_FILE
    text = note.read_text(encoding="utf-8").strip() if note.is_file() else ""
    return text or None


def stamp_release(
    install_root: Path,
    release: str,
    *,
    commit: str | None,
    root_tree: str | None,
    clock: Callable[[], datetime],
) -> BuildStamp:
    """Write the stamp of `releases/<release>`, whose environment `uv sync --locked` built."""
    folder = release_path(install_root, release)
    current = current_release(install_root)
    current_stamp = read_stamp(release_path(install_root, current)) if current is not None else None
    if current == release and current_stamp is not None:  # the release in use, built again: its place in the chain
        previous, floor = current_stamp.previous, current_stamp.floor
    else:
        previous = None if current_stamp is None else current_stamp.build_ref()
        floor = previous is None
    stamp = BuildStamp(
        stamp_version=1,
        commit=commit,
        tree=release,
        root_tree=root_tree,
        version=release_version(folder),
        deployed_at=clock(),
        files_digest=release_digest(folder),
        previous=previous,
        floor=floor,
        rollback_note=_rollback_note(folder),
    )
    write_stamp(folder, stamp)
    return stamp
