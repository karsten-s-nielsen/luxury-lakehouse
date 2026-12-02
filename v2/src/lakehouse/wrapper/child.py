"""One child process of the wrapper, with its two pump threads (local-install spec §5, §8).

The pumps read the child's stdout and stderr pipes into the given streams (the masker's, in the wrapper) until the
pipes close. `wait` gives the exit code only after both pumps have drained their pipe, so nothing that reached a pipe
is lost. `stop` asks the child to end (SIGTERM; on Windows the only way, TerminateProcess) and kills it when it has not
ended within the timeout, so a child that ignores SIGTERM cannot block a hold. Standard library only.

On Windows a console program that starts without a console gets a console window of its own, which takes the focus.
A wrapper without a console window (a task under `pythonw.exe`, or a Run-button run, which starts with a console
without a window) therefore starts its child with a console that has no window; the child's own console programs
share it (spec §8, owner decision O8).
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
from collections.abc import Mapping, Sequence
from typing import IO, Final, Protocol

from lakehouse.wrapper.winjob import KillOnCloseJob

__all__ = ["CREATE_NO_WINDOW", "Child", "Feed", "creation_flags", "exit_code", "pump"]

# The process creation flag that gives a console program a console without a window (Windows).
CREATE_NO_WINDOW: Final = 0x08000000

if sys.platform == "win32":
    import ctypes

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.GetConsoleWindow.restype = ctypes.c_void_p
    _kernel32.GetConsoleWindow.argtypes = ()

    def _console_window() -> int:
        """The handle of this process's console window; 0 when it has no console or one without a window."""
        return int(_kernel32.GetConsoleWindow() or 0)

else:

    def _console_window() -> int:
        return 0


def creation_flags(*, platform: str, console_window: int) -> int:
    """The child's creation flags: on Windows, a console without a window when the wrapper has no console window, so
    no window opens. A wrapper in a terminal (`console_window` set) shares its console, so Ctrl+C reaches the child."""
    return CREATE_NO_WINDOW if platform == "win32" and console_window == 0 else 0


class Feed(Protocol):
    """Where a pump puts the bytes that it reads: the wrapper's masking stream."""

    def feed(self, data: bytes, /) -> None: ...

    def close(self) -> None: ...


def pump(source: IO[bytes], stream: Feed) -> None:
    """Copy a pipe into a stream until the pipe closes, then close the stream (it writes its last partial line)."""
    fd = source.fileno()
    while chunk := os.read(fd, 65536):
        stream.feed(chunk)
    stream.close()


def exit_code(returncode: int) -> int:
    """A child's exit code the shell way: on POSIX a child killed by signal `n` has return code `-n`, so `128 + n`."""
    return 128 - returncode if returncode < 0 else returncode


class Child:
    """A started child process and the two threads that pump its output."""

    def __init__(self, proc: subprocess.Popen[bytes], pumps: Sequence[threading.Thread]) -> None:
        self._proc = proc
        self._pumps = tuple(pumps)

    @classmethod
    def start(
        cls,
        command: Sequence[str],
        *,
        env: Mapping[str, str],
        stdout: Feed,
        stderr: Feed,
        job: KillOnCloseJob | None = None,
    ) -> Child:
        """Start `command` (an argument list, never a shell). An `OSError` means that it could not start."""
        proc = subprocess.Popen(  # noqa: S603 - the operator's own command, an argument list
            list(command),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=dict(env),
            creationflags=creation_flags(platform=sys.platform, console_window=_console_window()),
        )
        if job is not None:
            try:
                job.assign(proc.pid)
            except OSError:  # no child runs outside the job, or with nobody reading its pipes
                proc.kill()
                proc.wait()
                raise
        if proc.stdout is None or proc.stderr is None:
            raise RuntimeError("the child process has no stdout or stderr pipe")
        pumps = (
            threading.Thread(target=pump, args=(proc.stdout, stdout), daemon=True),
            threading.Thread(target=pump, args=(proc.stderr, stderr), daemon=True),
        )
        for thread in pumps:
            thread.start()
        return cls(proc, pumps)

    @property
    def pid(self) -> int:
        return self._proc.pid

    def wait(self, timeout: float | None = None) -> int | None:
        """The exit code once the child has ended and both pipes are drained; None when `timeout` passes first."""
        try:
            returncode = self._proc.wait(timeout)
        except subprocess.TimeoutExpired:
            return None
        for thread in self._pumps:
            thread.join()
        return exit_code(returncode)

    def signal(self, signum: int) -> None:
        """Pass a signal on to the child while it runs (on Windows: end it, the only signal that Windows has)."""
        if self._proc.poll() is not None:
            return
        if sys.platform == "win32":
            self._proc.terminate()
        else:
            self._proc.send_signal(signum)

    def stop(self, timeout_s: float) -> int:
        """End the child: SIGTERM, then SIGKILL when it has not ended within `timeout_s`. Its exit code."""
        self.signal(signal.SIGTERM)
        code = self.wait(timeout_s)
        if code is None:
            self._proc.kill()
            self._proc.wait()
            code = self.wait()
        if code is None:  # unreachable: the process has ended, so wait(None) returns its code
            raise RuntimeError("the child did not end after SIGKILL")
        return code
