"""The build stamp `BUILD.json` of a release (local-install spec §12.2, §12.4; plan amendment PA-2).

A deploy writes it on the install, after `uv sync --locked` in the new release: the commit (None for a build deployed
from a tree), the `v2` tree hash, the root tree hash, the `v2` version, the deploy time, the digest of the release's
files, the build that it replaced (`previous`), whether it is the rollback floor, and the rollback note of a release
that a rollback must not cross. Git ignores it. `doctor` and `status` read it; the install manifest records its build.
The digest covers every file of the release except the virtual environment, caches and the stamp itself, so a changed
or partial release (a deploy that a network drop cut) never matches its stamp.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Final, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError

from lakehouse.install.manifest import BuildRef

__all__ = ["BUILD_FILE", "BuildStamp", "read_stamp", "release_digest", "write_stamp"]

BUILD_FILE: Final = "BUILD.json"
# Folders that a release holds but that are not its code: the venv that uv builds there, and caches.
_NOT_CODE: Final = frozenset({".venv", "__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache"})


class BuildStamp(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    stamp_version: Literal[1]
    commit: str | None
    tree: str
    root_tree: str | None
    version: str
    deployed_at: AwareDatetime
    files_digest: str
    #: The build that this release replaced; None on the first stamped release, the rollback floor.
    previous: BuildRef | None
    #: True on a release that has no stamped release before it: `--rollback` never goes below it (spec §12.2).
    floor: bool
    #: Why a rollback across this release is not safe; None when the rollback contract holds (spec §12.2).
    rollback_note: str | None

    def build_ref(self) -> BuildRef:
        return BuildRef(commit=self.commit, tree=self.tree, version=self.version, root_tree=self.root_tree)


def release_digest(release: Path) -> str:
    """One digest of the release's files: each relative path with the SHA-256 of its content, in path order."""
    entries: list[tuple[str, str]] = []
    for folder, names, files in os.walk(release):
        names[:] = sorted(name for name in names if name not in _NOT_CODE)
        for name in files:
            path = Path(folder) / name
            relative = path.relative_to(release).as_posix()
            if relative == BUILD_FILE or name.endswith(".pyc"):
                continue
            entries.append((relative, hashlib.sha256(path.read_bytes()).hexdigest()))
    digest = hashlib.sha256()
    for relative, content in sorted(entries):
        digest.update(f"{relative}\0{content}\n".encode())
    return digest.hexdigest()


def write_stamp(release: Path, stamp: BuildStamp) -> None:
    (release / BUILD_FILE).write_text(stamp.model_dump_json(indent=2) + "\n", encoding="utf-8")


def read_stamp(release: Path) -> BuildStamp | None:
    """The release's stamp, or None when it has none or the file is not a stamp."""
    try:
        return BuildStamp.model_validate_json((release / BUILD_FILE).read_bytes())
    except (OSError, ValidationError):  # missing or broken: doctor says the release has no readable stamp
        return None
