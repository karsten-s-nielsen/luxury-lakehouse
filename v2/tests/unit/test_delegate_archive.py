"""The code archive of a fan-out (delegation spec D20, T22; plan Task 9).

A job runs the code and the locked packages of its coordinator. The coordinator makes one archive of its own
`lakehouse` package with its `pyproject.toml` and its `uv.lock`, and the SHA-256 of that archive is the code id. So
the archive has a fixed file order and fixed times: the same files give the same code id on each call.
"""

from __future__ import annotations

import hashlib
import io
import os
import tarfile
import tomllib
from pathlib import Path

import pytest

import lakehouse
from lakehouse.delegate.archive import code_archive

#: The folder of the release that the tests run in: `pyproject.toml` and `uv.lock` are beside `src/`.
RELEASE = Path(__file__).resolve().parents[2]
PYPROJECT = b"[project]\nname = 'lakehouse'\n"
LOCK = b"version = 1\n"
FILES = {
    "__init__.py": b'"""the package"""\n',
    "delegate/__init__.py": b"",
    "delegate/worker.py": b"VALUE = 1\n",
    "ui/site.css": b"body {}\n",
    "ui/.taipyignore": b"*\n",
}
NAMES = [
    "pyproject.toml",
    "uv.lock",
    "src/lakehouse/__init__.py",
    "src/lakehouse/delegate/__init__.py",
    "src/lakehouse/delegate/worker.py",
    "src/lakehouse/ui/.taipyignore",
    "src/lakehouse/ui/site.css",
]


def _tree(root: Path, *, installed: bool = False, order: int = 1) -> Path:
    """A small package: a source tree, with the two release files beside `src/`, or the layout of an installed
    wheel, with the two files in `lakehouse/_release/`. It gives the folder of the package. Each folder has a cache
    folder of the interpreter."""
    package = root / "site" / "lakehouse" if installed else root / "src" / "lakehouse"
    for name, data in list(FILES.items())[::order]:
        file = package.joinpath(*name.split("/"))
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(data)
        cache = file.parent / "__pycache__"
        cache.mkdir(exist_ok=True)
        (cache / f"{file.stem}.cpython-312.pyc").write_bytes(b"\x00compiled")
    release = package / "_release" if installed else root
    release.mkdir(exist_ok=True)
    (release / "pyproject.toml").write_bytes(PYPROJECT)
    (release / "uv.lock").write_bytes(LOCK)
    return package


def _members(data: bytes) -> list[tarfile.TarInfo]:
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
        return tar.getmembers()


def _file(data: bytes, name: str) -> bytes:
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
        found = tar.extractfile(name)
        assert found is not None
        return found.read()


def test_archive_is_stable(tmp_path: Path) -> None:
    """T22: two calls on one tree give the same bytes, and the code id is the SHA-256 of the bytes. The archive holds
    the two release files and each file of the package, in a fixed order with fixed times, and no cache file."""
    package = _tree(tmp_path / "one")
    data, code_id = code_archive(package)
    assert code_archive(package) == (data, code_id)
    assert code_id == hashlib.sha256(data).hexdigest()
    members = _members(data)
    assert [member.name for member in members] == NAMES
    for member in members:
        assert member.isfile(), member.name
        assert (member.mtime, member.mode, member.uid, member.gid) == (0, 0o644, 0, 0), member.name
        assert (member.uname, member.gname) == ("", ""), member.name
    assert _file(data, "pyproject.toml") == PYPROJECT
    assert _file(data, "uv.lock") == LOCK
    assert _file(data, "src/lakehouse/delegate/worker.py") == FILES["delegate/worker.py"]
    # the time of a file and the order in which the files were made change nothing
    os.utime(package / "delegate" / "worker.py", (1_000_000_000, 1_000_000_000))
    assert code_archive(package) == (data, code_id)
    assert code_archive(_tree(tmp_path / "other", order=-1)) == (data, code_id)
    # one changed byte of one module gives another code id, and so does each other change of a file
    seen = {code_id}
    module = package / "delegate" / "worker.py"
    for change in (
        lambda: module.write_bytes(b"VALUE = 2\n"),
        lambda: (package / "delegate" / "more.py").write_bytes(b""),
        lambda: (package / "ui" / "site.css").unlink(),
        lambda: (package.parents[1] / "uv.lock").write_bytes(b"version = 2\n"),
        lambda: (package.parents[1] / "pyproject.toml").write_bytes(PYPROJECT + b"\n"),
    ):
        change()
        changed, other_id = code_archive(package)
        assert other_id == hashlib.sha256(changed).hexdigest()
        assert other_id not in seen
        seen.add(other_id)


def test_archive_needs_the_two_release_files(tmp_path: Path) -> None:
    """A tree with no `pyproject.toml` or no `uv.lock` gives no archive: a job could not install its packages."""
    for missing in ("pyproject.toml", "uv.lock"):
        package = _tree(tmp_path / missing.replace(".", "-"))
        (package.parents[1] / missing).unlink()
        with pytest.raises(FileNotFoundError, match=missing.replace(".", r"\.")):
            code_archive(package)


def test_release_files_are_package_data(tmp_path: Path) -> None:
    """A wheel has the two release files as package data, in `lakehouse/_release/` (spec D20): the build puts them
    there, and the archive of an installed package finds them there."""
    project = tomllib.loads((RELEASE / "pyproject.toml").read_text(encoding="utf-8"))
    included = project["tool"]["hatch"]["build"]["targets"]["wheel"]["force-include"]
    assert included["pyproject.toml"] == "lakehouse/_release/pyproject.toml"
    assert included["uv.lock"] == "lakehouse/_release/uv.lock"
    assert (RELEASE / "uv.lock").is_file()
    data, code_id = code_archive(_tree(tmp_path / "wheel", installed=True))
    assert [member.name for member in _members(data)] == NAMES  # the two files are at the root, and one time
    # the same files give the same code id in both layouts
    assert code_archive(_tree(tmp_path / "source")) == (data, code_id)


def test_archive_of_the_process_is_kept() -> None:
    """With no folder, the archive is that of the package of the process, and one process makes it one time."""
    first = code_archive()
    assert code_archive() is first
    data, code_id = first
    assert code_id == hashlib.sha256(data).hexdigest()
    package = Path(lakehouse.__file__).resolve().parent
    assert code_archive(package) == first
    names = [member.name for member in _members(data)]
    assert names[:2] == ["pyproject.toml", "uv.lock"]
    assert names[2:] == sorted(names[2:]) and len(set(names)) == len(names)
    assert "src/lakehouse/delegate/worker.py" in names
    assert not [name for name in names if "__pycache__" in name or name.endswith(".pyc")]
    assert package.parents[1] == RELEASE
    assert _file(data, "uv.lock") == (RELEASE / "uv.lock").read_bytes()
