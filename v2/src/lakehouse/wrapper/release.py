"""The child starts from the resolved release (local-install spec §5, §7, §12.2).

A deploy switches the install's `current` link from one release folder to another. A process started through the link
resolves later imports through it, so after a switch it would load the new release's modules (Task 0, check 4 on the
Mac). The wrapper therefore starts its child with the release folder that `current` names at that moment. It resolves
the `current` folder link only, never the interpreter's own link: a venv's `bin/python` links to the base interpreter,
and starting that would leave the venv.

The child command `python` (the form of the task and Run-button commands, spec §6.3 and §7) and the wrapper's own
interpreter path both mean "this interpreter": the child gets the wrapper's own interpreter from the resolved release,
so it never depends on the PATH (launchd's is `/usr/bin:/bin:/usr/sbin:/sbin`). A Windows task runs the wrapper with
`pythonw.exe`, which has no console; its child gets `python.exe` beside it, a console program whose console (without a
window, wrapper/child.py) its own console programs share (spec §8, owner decision O8). Any other command stays as it
is, so the HF Job's `lakehouse` command behaves as today.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Final

__all__ = ["CHILD_PYTHON", "CURRENT_LINK", "SAFE_PATH", "child_command", "child_environment", "resolve_release"]

CURRENT_LINK: Final = "current"
# The child command that means the wrapper's own interpreter (spec §6.3, §7).
CHILD_PYTHON: Final = "python"
# Python's flag (3.11+) that keeps the working folder off `sys.path`. launchd starts a job in `/` and Task Scheduler in
# `C:\Windows\System32`, and `python -m` puts that folder first on `sys.path`. dbt's plugin scan
# (`pkgutil.iter_modules()`) then listed each folder in `/`; on macOS `/home` is an autofs mount, so the nightly of
# 2026-12-05 waited on a privacy dialog that nobody answered (owner decision O16). Every Python command of a task, the
# web service, a Run-button run and their children starts with it, right after the interpreter.
SAFE_PATH: Final = "-P"
# Windows: the interpreter without a console (a task's wrapper) and the console interpreter beside it (its child).
_WINDOWLESS: Final = "pythonw.exe"
_CONSOLE: Final = "python.exe"
# Windows gives a junction's target in the extended-length form; the plain form compares and runs the same way.
_EXTENDED: Final = "\\\\?\\"
_EXTENDED_UNC: Final = "\\\\?\\UNC\\"


def _plain(target: str) -> str:
    if target.startswith(_EXTENDED_UNC):
        return "\\\\" + target[len(_EXTENDED_UNC) :]
    return target.removeprefix(_EXTENDED)


def resolve_release(interpreter: Path) -> Path:
    """`interpreter` with its `current` folder link replaced by the release folder it names, else unchanged."""
    parts = interpreter.parts
    for index, part in enumerate(parts):
        if part != CURRENT_LINK or index == 0:
            continue
        link = Path(*parts[: index + 1])
        if link.is_symlink() or link.is_junction():
            target = Path(_plain(os.readlink(link)))
            folder = target if target.is_absolute() else link.parent / target
            return Path(os.path.normpath(folder)).joinpath(*parts[index + 1 :])
    return interpreter


def child_command(command: Sequence[str], *, own: Path | None) -> tuple[str, ...]:
    """The child's argv: `python`, or the wrapper's own interpreter path `own`, becomes `own` from the resolved
    release (its console form, when `own` is `pythonw.exe`); any other command stays as it is."""
    first, rest = command[0], tuple(command[1:])
    if own is not None and (first == CHILD_PYTHON or Path(first) == own):
        console = own.with_name(_CONSOLE) if own.name.lower() == _WINDOWLESS else own
        return (str(resolve_release(console)), *rest)
    return (first, *rest)


def child_environment(env: Mapping[str, str], loaded: frozenset[str]) -> dict[str, str]:
    """The wrapper's environment without the names that it read from the credentials file: the child's own start
    function loads them from the file (spec §4.4), so an edit of the file never meets a stale inherited value."""
    return {name: value for name, value in env.items() if name not in loaded}
