"""The wrapper starts each child from the resolved release (local-install spec §5, §7, §12.2; plan Task 4).

The breaks: a child started through the `current` link imports later modules from whichever release the link names at
that moment (Task 0, check 4 on the Mac), so a deploy's switch would mix two releases in one process; a bare `python`
child (the command form of spec §6.3 and §7) found on the PATH instead, which under launchd's minimal PATH is no
v2 interpreter at all; resolving the interpreter's own link, which would start the base interpreter outside the venv;
and touching any other command (the HF Job's `lakehouse` command must behave as today).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from lakehouse.wrapper.release import SAFE_PATH, child_command, resolve_release

POSIX = pytest.mark.skipif(sys.platform == "win32", reason="a symlinked venv; the Windows service test covers Windows")


def test_safe_path_keeps_the_working_folder_off_sys_path(tmp_path: Path) -> None:
    """Owner decision O16: `python -m` puts the working folder first on `sys.path`. launchd starts a job in `/`, so a
    module scan (dbt's plugin scan) listed each folder there; on macOS `/home` is an autofs mount, and the nightly of
    2026-12-05 waited on a privacy dialog. With `SAFE_PATH` a module in the working folder is not found."""
    (tmp_path / "planted_probe.py").write_text("print('planted')\n", encoding="utf-8")
    env = {name: value for name, value in os.environ.items() if name != "PYTHONSAFEPATH"}

    def run(*flags: str) -> subprocess.CompletedProcess[str]:
        argv = [sys.executable, *flags, "-m", "planted_probe"]
        return subprocess.run(argv, cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)  # noqa: S603

    plain = run()
    assert plain.returncode == 0 and plain.stdout.strip() == "planted", plain.stderr
    safe = run(SAFE_PATH)
    assert safe.returncode != 0 and "No module named planted_probe" in safe.stderr, safe.stdout


def _link(link: Path, target: Path) -> None:
    if sys.platform == "win32":
        subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)], check=True, capture_output=True)  # noqa: S603, S607
    else:
        link.symlink_to(target.relative_to(link.parent), target_is_directory=True)


def test_resolve_release_replaces_the_current_link_only(tmp_path: Path) -> None:
    release = tmp_path / "releases" / "a"
    bin_dir = release / ".venv" / ("Scripts" if sys.platform == "win32" else "bin")
    bin_dir.mkdir(parents=True)
    interpreter = bin_dir / ("python.exe" if sys.platform == "win32" else "python")
    if sys.platform == "win32":
        interpreter.write_bytes(b"")
    else:
        interpreter.symlink_to(sys.executable)  # the venv's own link, which must stay as it is
    _link(tmp_path / "current", release)
    through = tmp_path / "current" / bin_dir.relative_to(release) / interpreter.name
    assert resolve_release(through) == interpreter
    assert resolve_release(interpreter) == interpreter  # no `current` in the path: unchanged
    assert resolve_release(Path("python")) == Path("python")


def test_child_command_starts_python_from_the_resolved_release(tmp_path: Path) -> None:
    release = tmp_path / "releases" / "a"
    (release / "bin").mkdir(parents=True)
    _link(tmp_path / "current", release)
    own = tmp_path / "current" / "bin" / "python"  # the wrapper's own interpreter, as the definition starts it
    resolved = str(release / "bin" / "python")
    assert child_command(("python", "-m", "x"), own=own) == (resolved, "-m", "x")  # spec §6.3 and §7
    assert child_command((str(own), "-c", "y"), own=own) == (resolved, "-c", "y")
    assert child_command(("lakehouse", "run"), own=own) == ("lakehouse", "run")  # the HF Job's command, as today
    other = str(tmp_path / "current" / "bin" / "tool")  # through `current`, but not the wrapper's interpreter
    assert child_command((other,), own=own) == (other,)


def test_a_windowless_wrapper_starts_its_child_with_the_console_interpreter(tmp_path: Path) -> None:
    """Windows (spec §8, owner decision O8): a task runs the wrapper with `pythonw.exe`, so no console window opens. Its
    child gets `python.exe` beside it: a console program, whose console (one without a window, wrapper/child.py) its own
    console programs share, so none of them opens a window either."""
    release = tmp_path / "releases" / "a"
    (release / "Scripts").mkdir(parents=True)
    _link(tmp_path / "current", release)
    own = tmp_path / "current" / "Scripts" / "pythonw.exe"
    console = str(release / "Scripts" / "python.exe")
    assert child_command(("python", "-m", "lakehouse.web"), own=own) == (console, "-m", "lakehouse.web")
    assert child_command((str(own), "-c", "y"), own=own) == (console, "-c", "y")


@POSIX
@pytest.mark.parametrize("first", ["own", "python"])
def test_the_wrapper_starts_the_child_from_the_resolved_release(tmp_path: Path, first: str) -> None:
    real = Path(sys.prefix)  # this test's own venv: its site-packages hold lakehouse
    venv = tmp_path / "releases" / "a" / ".venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").symlink_to(sys.executable)
    (venv / "lib").symlink_to(real / "lib", target_is_directory=True)
    shutil.copy(real / "pyvenv.cfg", venv / "pyvenv.cfg")
    _link(tmp_path / "current", tmp_path / "releases" / "a")
    through = tmp_path / "current" / ".venv" / "bin" / "python"  # how a task definition starts the wrapper
    log = tmp_path / "task.log"
    child = str(through) if first == "own" else "python"
    code = "import sys; print('started', sys.executable)"  # sys.executable keeps the path it was started with
    done = subprocess.run(  # noqa: S603 - a test interpreter
        [str(through), "-m", "lakehouse.mask", "--log", str(log), "--", child, "-c", code],
        capture_output=True,
        text=True,
        env=dict(os.environ),
        timeout=120,
    )
    assert done.returncode == 0, done.stderr
    text = log.read_text(encoding="utf-8")
    assert f"started {venv / 'bin' / 'python'}" in text, text
