"""How `lakehouse init` finds a tool that the install manifest records by its absolute path (local-install spec §9).

Only the absolute folders of the PATH are searched. The current folder never is: Windows searches it first for a bare
name, and an empty PATH entry means it on POSIX, so a file there could stand in for the tool (owner decision O13; the
security review of PR #676). Standard library only.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Final

__all__ = ["WINDOWS_PATHEXT", "find_tool", "find_tool_on_path"]

#: The extensions that Windows tries for a bare name when PATHEXT is not set: the first four of its own default list.
WINDOWS_PATHEXT: Final = ".COM;.EXE;.BAT;.CMD"


def find_tool(name: str, *, path: str, pathext: str | None = None) -> str | None:
    """The first `name` in the absolute folders of `path` (a PATH value, in its order), or None.

    An empty, `.` or relative entry is skipped. `pathext` (Windows' PATHEXT, separated by `;`) gives the extensions to
    try, in its order; None tries the name as it is (POSIX). A candidate is a file that may run (`os.X_OK`), not a
    folder.
    """
    extensions = [ext for ext in (pathext or "").split(";") if ext]
    if not extensions or os.path.splitext(name)[1].upper() in {ext.upper() for ext in extensions}:
        names = [name]
    else:
        names = [name + ext for ext in extensions]
    for folder in path.split(os.pathsep):
        if not folder or not Path(folder).is_absolute():
            continue
        for candidate in names:
            full = os.path.join(folder, candidate)
            if os.path.isfile(full) and os.access(full, os.X_OK):
                return full
    return None


def find_tool_on_path(name: str, env: Mapping[str, str], *, windows: bool) -> str | None:
    """`find_tool` over the PATH of `env`; on Windows with its PATHEXT, or `WINDOWS_PATHEXT` when it is not set. The
    platform is a value, not a `sys.platform` branch, so pyright for every OS sees each name used."""
    pathext = env.get("PATHEXT", WINDOWS_PATHEXT) if windows else None
    return find_tool(name, path=env.get("PATH", ""), pathext=pathext)
