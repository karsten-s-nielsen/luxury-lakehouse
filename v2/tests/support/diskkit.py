"""What a piece of work wrote to disk (delegation spec G8, U7, U17): the files that are new or changed under some
folders, and whether one holds bytes of a payload.

The live test of the delegation (`tests/hf/test_delegate_job_hf_live.py`) takes a snapshot before its uploads and one
after each part of its work. A file holds a payload when it has one of the payload's probes: short windows of bytes
over the whole length of the payload. So a copy of the payload, a file with the payload inside it and a piece of an
eighth of it are all found. A client that keeps the bytes in another form (compressed or encrypted) is not found by
its bytes: the caller records the name and the size of each new file for that case.

A file that is made and removed between two snapshots is in no snapshot. It changes the time of its folder, so a
snapshot keeps the time of each folder too, and `changed_folders` names the folders that changed.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final

__all__ = ["NewFile", "Snapshot", "changed", "changed_folders", "new_files", "probes", "snapshot"]

#: The length of a probe, and the number of probes of one payload.
_WINDOW: Final = 32
_PROBES: Final = 17
#: A probe has at least this many different bytes: a run of one byte (the padding of an archive) is in many files.
_DIFFERENT_BYTES: Final = 8


@dataclass(frozen=True)
class NewFile:
    """A file that is new or changed. `holds` says whether it has a probe; None means that it could not be read."""

    path: str
    size: int
    holds: bool | None


@dataclass(frozen=True)
class Snapshot:
    """What some folders hold at one time: the size and the change time (ns) of each file, and the change time (ns)
    of each folder, the folders of the call included."""

    files: Mapping[Path, tuple[int, int]]
    folders: Mapping[Path, int]


def snapshot(roots: Iterable[Path]) -> Snapshot:
    """The files and the folders below each folder of `roots`. A folder that does not exist has nothing. A link is
    not followed, and a file or a folder that goes away during the walk is left out."""
    files: dict[Path, tuple[int, int]] = {}
    folders: dict[Path, int] = {}
    for root in roots:
        for folder, _folders, names in os.walk(root, followlinks=False):
            try:
                folders[Path(folder)] = os.lstat(folder).st_mtime_ns
            except OSError:  # the folder went away: it is no folder of the snapshot
                continue
            for name in names:
                file = Path(folder, name)
                try:
                    facts = file.lstat()
                except OSError:  # the file went away, or its folder refuses the read: it is no file of the snapshot
                    continue
                files[file] = (facts.st_size, facts.st_mtime_ns)
    return Snapshot(files, folders)


def changed[T](before: Mapping[Path, T], after: Mapping[Path, T]) -> list[Path]:
    """The paths of `after` that `before` does not have, or has with other facts."""
    return sorted(path for path, facts in after.items() if before.get(path) != facts)


def changed_folders(before: Snapshot, after: Snapshot) -> list[str]:
    """The folders that are new or that changed: a file or a folder was made, removed or renamed in each."""
    return [str(folder) for folder in changed(before.folders, after.folders)]


def probes(payloads: Iterable[bytes]) -> frozenset[bytes]:
    """The probes of some payloads: windows of `_WINDOW` bytes at even steps from the start to the end of each."""
    found: set[bytes] = set()
    for payload in payloads:
        last = len(payload) - _WINDOW
        if last < 0:
            continue
        for number in range(_PROBES):
            start = number * last // (_PROBES - 1)
            window = payload[start : start + _WINDOW]
            if len(set(window)) >= _DIFFERENT_BYTES:
                found.add(window)
    return frozenset(found)


def new_files(before: Snapshot, after: Snapshot, found_probes: frozenset[bytes]) -> list[NewFile]:
    """Each new or changed file with its size, and whether it holds a probe."""
    found: list[NewFile] = []
    for file in changed(before.files, after.files):
        size = after.files[file][0]
        try:
            data = file.read_bytes()
        except OSError:
            found.append(NewFile(str(file), size, None))
            continue
        found.append(NewFile(str(file), size, any(window in data for window in found_probes)))
    return found


def file_hashes(*folders: Path) -> dict[str, str]:
    """The SHA-256 of each file below the folders."""
    return {
        str(path): hashlib.sha256(path.read_bytes()).hexdigest()
        for folder in folders
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }
