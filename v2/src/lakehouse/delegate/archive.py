"""The code archive of a fan-out (delegation spec D20).

A job runs the code and the locked packages of its coordinator, so no image is deployed for it. The coordinator
makes one archive: the `lakehouse` package, and the `pyproject.toml` and the `uv.lock` of its release. The SHA-256
of the archive is the code id. A stored result is taken only under the code id of the run that reads it (spec D13),
so a change of one byte of the package ends the use of every stored result.

The archive is a tar file with no compression, a fixed file order and fixed times, owners and modes. So the same
files give the same bytes on each call and on each system.

The two release files have two places. A source tree has them beside `src/` (`docs/ops/deploy.md`). A wheel has
them as package data in `lakehouse/_release/` (the `force-include` of `pyproject.toml`).
"""

from __future__ import annotations

import functools
import hashlib
import io
import tarfile
from pathlib import Path
from typing import Final

__all__ = ["RELEASE_FILES", "code_archive"]

#: The two files of a release that a job needs to install its packages. They are at the root of the archive.
RELEASE_FILES: Final = ("pyproject.toml", "uv.lock")

#: The folder of the two release files in an installed package.
_RELEASE_FOLDER: Final = "_release"
#: The folder of the package in the archive, as in a source tree.
_PACKAGE_PREFIX: Final = "src/lakehouse/"
#: What the interpreter writes beside a module.
_CACHE_FOLDER: Final = "__pycache__"
_COMPILED: Final = frozenset({".pyc", ".pyo"})
_MODE: Final = 0o644


def _release_file(package: Path, name: str) -> Path:
    """The release file `name` of the package in `package`: that of a wheel, or that of a source tree."""
    places = (package / _RELEASE_FOLDER / name, package.parents[1] / name)
    for place in places:
        if place.is_file():
            return place
    raise FileNotFoundError(f"no {name} for the code archive: not at {places[0]} and not at {places[1]}")


def _package_files(package: Path) -> list[tuple[str, Path]]:
    """Each file of the package with its name in the archive, in the order of the names. A cache file of the
    interpreter and the folder of the release files are left out."""
    found: list[tuple[str, Path]] = []
    for file in package.rglob("*"):
        parts = file.relative_to(package).parts
        if _CACHE_FOLDER in parts or parts[0] == _RELEASE_FOLDER or file.suffix in _COMPILED or not file.is_file():
            continue
        found.append((_PACKAGE_PREFIX + "/".join(parts), file))
    return sorted(found)


def _archive(package: Path) -> tuple[bytes, str]:
    files = [(name, _release_file(package, name)) for name in RELEASE_FILES]
    files.extend(_package_files(package))
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name, file in files:
            data = file.read_bytes()
            member = tarfile.TarInfo(name)  # its time, its owner and its owner names are 0 and empty
            member.size = len(data)
            member.mode = _MODE
            tar.addfile(member, io.BytesIO(data))
    data = buffer.getvalue()
    return data, hashlib.sha256(data).hexdigest()


@functools.cache
def _own() -> tuple[bytes, str]:
    """The archive of the package of this process, made one time."""
    return _archive(Path(__file__).resolve().parents[1])


def code_archive(root: Path | None = None) -> tuple[bytes, str]:
    """The code archive and its code id, the SHA-256 of the archive as hex text.

    `root` is the folder of a `lakehouse` package. With None it is the package of this process, and the archive is
    made one time for the process: a run uses one code id from its first fan-out to its last."""
    return _own() if root is None else _archive(root)
