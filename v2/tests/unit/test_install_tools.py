"""How `lakehouse init` finds a tool on the PATH (local-install spec §9; owner decision O13).

The break these catch: a lookup that searches the current folder. Windows searches it first for a bare name, and an
empty PATH entry means it on POSIX, so a file there hid the real tool and stopped `init` with a relative path (the
security review of PR #676).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from lakehouse.install.tools import find_tool, find_tool_on_path

PATHEXT = ".COM;.EXE" if sys.platform == "win32" else None
POSIX = pytest.mark.skipif(sys.platform == "win32", reason="POSIX execute bits")


def _tool(folder: Path, name: str = "uv") -> Path:
    """An executable file that the lookup takes as `name` on this OS."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / (f"{name}.exe" if sys.platform == "win32" else name)
    path.write_bytes(b"")
    path.chmod(0o755)
    return path


def test_a_tool_in_the_current_folder_is_never_found(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _tool(tmp_path / "here")
    monkeypatch.chdir(tmp_path / "here")
    assert find_tool("uv", path=str(tmp_path / "empty"), pathext=PATHEXT) is None


def test_empty_dot_and_relative_entries_are_skipped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    here = tmp_path / "here"
    _tool(here)
    _tool(here / "bin")
    real = _tool(tmp_path / "real")
    monkeypatch.chdir(here)
    found = find_tool("uv", path=os.pathsep.join(["", ".", "bin", str(real.parent)]), pathext=PATHEXT)
    assert found is not None and Path(found).is_absolute() and Path(found).samefile(real)


def test_the_first_absolute_folder_that_holds_the_tool_wins(tmp_path: Path) -> None:
    first, second = _tool(tmp_path / "first"), _tool(tmp_path / "second")
    path = os.pathsep.join([str(tmp_path / "absent"), str(first.parent), str(second.parent)])
    found = find_tool("uv", path=path, pathext=PATHEXT)
    assert found is not None and Path(found).samefile(first)


def test_a_folder_with_the_name_of_the_tool_is_not_the_tool(tmp_path: Path) -> None:
    (tmp_path / "decoy" / ("uv.exe" if sys.platform == "win32" else "uv")).mkdir(parents=True)
    real = _tool(tmp_path / "real")
    found = find_tool("uv", path=os.pathsep.join([str(tmp_path / "decoy"), str(real.parent)]), pathext=PATHEXT)
    assert found is not None and Path(found).samefile(real)


@POSIX
def test_a_file_that_may_not_run_is_not_the_tool(tmp_path: Path) -> None:
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "uv").write_bytes(b"")  # mode 0644 from the umask: no execute bit
    real = _tool(tmp_path / "real")
    found = find_tool("uv", path=os.pathsep.join([str(tmp_path / "data"), str(real.parent)]), pathext=None)
    assert found is not None and Path(found).samefile(real)


def test_the_lookup_of_an_environment_reads_pathext_only_on_windows(tmp_path: Path) -> None:
    """The CLI's lookup takes the platform as a value, so pyright for macOS and Linux sees every name used (the CI of
    c19da0fa failed on a name used only under `sys.platform == "win32"`)."""
    folder = tmp_path / "bin"
    folder.mkdir()
    (folder / "uv.EXE").write_bytes(b"")
    (folder / "uv.EXE").chmod(0o755)
    found = str(folder / "uv.EXE")
    assert find_tool_on_path("uv", {"PATH": str(folder), "PATHEXT": ".EXE"}, windows=True) == found
    assert find_tool_on_path("uv", {"PATH": str(folder)}, windows=True) == found  # PATHEXT unset: WINDOWS_PATHEXT
    assert find_tool_on_path("uv", {"PATH": str(folder), "PATHEXT": ".EXE"}, windows=False) is None  # the bare name
    assert find_tool_on_path("uv", {}, windows=True) is None  # no PATH: init asks for --tool


def test_the_extensions_are_tried_in_the_order_of_pathext(tmp_path: Path) -> None:
    folder = tmp_path / "bin"
    folder.mkdir()
    for name in ("uv.BAT", "uv.EXE"):
        (folder / name).write_bytes(b"")
        (folder / name).chmod(0o755)
    assert find_tool("uv", path=str(folder), pathext=".EXE;.BAT") == str(folder / "uv.EXE")
