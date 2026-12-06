"""The web service's OS tests' parts (a helper module, not a test): a tiny heartbeat child in place of the web app,
started by the real wrapper, and the polls that watch it (local-install spec §8; plan Task 9)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import psutil
from credkit import write_credentials

from lakehouse.wrapper.release import SAFE_PATH

# The child: it writes what it sees of its console window once (`none`, `hidden` or `visible`; a Windows task opens
# no window, spec §8), then its process id every half second, so a test sees which child runs now. A script file, not
# `-c`: Task Scheduler's arguments hold no line breaks.
HEART = """import os, sys, time
def window():
    if sys.platform != "win32":
        return "none"
    import ctypes
    handle = ctypes.windll.kernel32.GetConsoleWindow()
    if not handle:
        return "none"
    return "visible" if ctypes.windll.user32.IsWindowVisible(handle) else "hidden"
with open(sys.argv[1] + ".window", "w") as state:
    state.write(window())
while True:
    with open(sys.argv[1], "w") as beat:
        beat.write(str(os.getpid()))
    time.sleep(0.5)
"""


def service_parts(folder: Path) -> tuple[list[str], Path, dict[str, str]]:
    """The wrapper command with the heartbeat child, the heartbeat file, and an environment with an empty credentials
    file of the test's own (never the operator's). Each interpreter starts with `-P`, as the product's do (O16)."""
    heart = folder / "heart.py"
    heart.write_text(HEART, encoding="utf-8")
    beat = folder / "beat"
    command = [sys.executable, SAFE_PATH, "-m", "lakehouse.mask", "--log", str(folder / "web.log"), "--keep-alive"]
    command += ["--hold-file", str(folder / "web.hold"), "--", sys.executable, SAFE_PATH, str(heart), str(beat)]
    credentials = write_credentials(folder / "credentials.env", "")
    return command, beat, {"LAKEHOUSE_CREDENTIALS_FILE": str(credentials)}


def beat_pid(beat: Path, *, other_than: int | None = None, within: float = 30.0) -> int:
    """The process id that the heartbeat file names, once it names one other than `other_than`."""
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        try:
            text = beat.read_text(encoding="utf-8").strip()
        except OSError:  # not written yet, or written at this moment (Windows)
            text = ""
        if text.isdigit() and int(text) != other_than:
            return int(text)
        time.sleep(0.2)
    raise AssertionError(f"no heartbeat of a child other than {other_than} within {within:g} s")


def console_window(beat: Path) -> str:
    """What the heartbeat child saw of its console window: `none`, `hidden` or `visible`."""
    return beat.with_name(beat.name + ".window").read_text(encoding="utf-8").strip()


def alive(pid: int) -> bool:
    if sys.platform == "win32":
        listing = subprocess.run(  # noqa: S603 - a fixed system tool
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],  # noqa: S607 - Windows' own tool, on its PATH
            capture_output=True,
            text=True,
            check=True,
        )
        return str(pid) in listing.stdout
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # it exists, as another user's process
        return True
    return True


def wait_gone(pid: int, *, within: float) -> None:
    deadline = time.monotonic() + within
    while alive(pid):
        if time.monotonic() >= deadline:
            raise AssertionError(f"process {pid} still runs after {within:g} s: an orphan")
        time.sleep(0.2)


def wrapper_pid(child: int) -> int:
    """The wrapper of a heartbeat child: its nearest ancestor that runs `lakehouse.mask`. Not simply the parent: on
    Windows a venv's `python.exe` is a launcher that runs the interpreter as its own child, so the parent of the child's
    interpreter is the child's launcher (a test that killed it killed no wrapper)."""
    for ancestor in psutil.Process(child).parents():
        try:
            if "lakehouse.mask" in ancestor.cmdline():
                return ancestor.pid
        except (psutil.NoSuchProcess, psutil.AccessDenied):  # gone, or another user's process: not this wrapper
            continue
    raise AssertionError(f"no ancestor of process {child} runs lakehouse.mask")


def kill(pid: int) -> None:
    """End a process at once, with no handler run: SIGKILL, or TerminateProcess on Windows."""
    if sys.platform == "win32":
        subprocess.run(["taskkill", "/F", "/PID", str(pid)], capture_output=True, check=True)  # noqa: S603, S607
    else:
        os.kill(pid, signal.SIGKILL)
