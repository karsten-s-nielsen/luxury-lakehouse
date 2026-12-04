"""The wrapper's loop: one start, or keep-alive with backoff, and the hold (local-install spec §5, §8, §12.3).

Once mode (a scheduled run, a Run-button run, an HF Job) starts the child once and gives its exit code. Keep-alive mode
(the web service) starts the child again after an abnormal end (a non-zero code, a signal, a start that failed) with a
backoff, and stops after a normal end or after the OS manager stopped the wrapper. Before each start it reads the
credentials file again (`load`), so a restart uses the file's current values (spec §4.5).

While the hold file exists, no child runs: the wrapper stops the running one (SIGTERM, then SIGKILL after
`HOLD_STOP_TIMEOUT_S`), writes the holder's token into the acknowledgement file, and waits. When the hold file is gone,
the child starts again from `current`. On POSIX the wrapper first re-executes itself in place (`reexec`: the same
process id, so the OS manager keeps tracking it). On Windows (`reexec` None) the same wrapper starts the child again
with a fresh backoff: Task Scheduler does not start a task again that ended itself (spec §8, owner decision O6).

SIGTERM and SIGINT go on to the running child (Windows: the console gives Ctrl+C to the child itself). Standard library
and `lakehouse` modules only, every import at module level (spec §5).
"""

from __future__ import annotations

import re
import signal
import sys
import time
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from types import FrameType
from typing import Final, NoReturn, Protocol

from lakehouse.credentials import CredentialsError, LoadedCredentials
from lakehouse.wrapper.hold import read_hold, write_ack
from lakehouse.wrapper.logsink import WRAPPER_LOG_PREFIX

__all__ = [
    "CANNOT_START",
    "CREDENTIALS_ERROR",
    "HEALTHY_S",
    "HOLD_STOP_TIMEOUT_S",
    "POLL_S",
    "RESTART_BACKOFF_S",
    "LogSink",
    "RunningChild",
    "restart_delay",
    "restart_note",
    "supervise",
]

# The pauses before the 1st, 2nd, ... restart; the last one repeats.
RESTART_BACKOFF_S: Final = (1.0, 2.0, 5.0, 10.0, 30.0)
# The wrapper's restart line in its log; doctor check 8 reads the delay back to find a restart loop (spec §10.2).
_RESTART_LINE: Final = re.compile(
    "^" + re.escape(WRAPPER_LOG_PREFIX) + r" the child ended with code -?\d+; it starts again in ([0-9.]+) s$"
)
# A child that ran this long before it ended was healthy: the next restart pauses for the first step again.
HEALTHY_S: Final = 600.0
# How long a held child gets for its SIGTERM before SIGKILL; well below the hold writer's 60 s.
HOLD_STOP_TIMEOUT_S: Final = 30.0
# A child that cannot start (the shell's code for a command that it cannot find).
CANNOT_START: Final = 127
# A credentials file that cannot be used (the usage-error code of the CLI).
CREDENTIALS_ERROR: Final = 2
# How often the wrapper looks at the hold file and at a stop request.
POLL_S: Final = 0.5


class LogSink(Protocol):
    """Where the wrapper writes its own lines: the task log, or its stderr without `--log`."""

    def write(self, data: bytes, /) -> object: ...

    def flush(self) -> object: ...


class RunningChild(Protocol):
    """A started child (`wrapper.child.Child`)."""

    def wait(self, timeout: float | None = None) -> int | None: ...

    def stop(self, timeout_s: float) -> int: ...

    def signal(self, signum: int) -> None: ...


def restart_note(code: int, delay: float) -> str:
    """The wrapper's log line for a restart: the child's exit code and the pause before the next start."""
    return f"the child ended with code {code}; it starts again in {delay:g} s"


def restart_delay(line: str) -> float | None:
    """The pause of a wrapper restart line of the log, else None (doctor check 8: the longest pause is a loop)."""
    match = _RESTART_LINE.match(line.rstrip())
    return float(match.group(1)) if match else None


class _Outcome(Enum):
    HELD = "held"
    STOP = "stop"


class _Supervisor:
    def __init__(
        self,
        command: Sequence[str],
        *,
        log: LogSink,
        keep_alive: bool,
        hold_file: Path | None,
        load: Callable[[], LoadedCredentials],
        start: Callable[[Sequence[str], LoadedCredentials], RunningChild],
        reexec: Callable[[], NoReturn] | None,
        sleep: Callable[[float], None],
        clock: Callable[[], float],
    ) -> None:
        self._command = tuple(command)
        self._log = log
        self._keep_alive = keep_alive
        self._hold_file = hold_file
        self._load = load
        self._start = start
        self._reexec = reexec
        self._sleep = sleep
        self._clock = clock
        self._child: RunningChild | None = None
        self._signalled: RunningChild | None = None
        self._pending: int | None = None

    def on_signal(self, signum: int, _frame: FrameType | None) -> None:
        """A stop request: remember it, and pass it on to the running child."""
        self._pending = signum
        child = self._child
        if child is not None:
            self._signalled = child
            child.signal(signum)

    def _say(self, text: str) -> None:
        """One line of the wrapper's own; it holds no secret value (codes, paths, the loader's value-free errors)."""
        self._log.write(f"{WRAPPER_LOG_PREFIX} {text}\n".encode())
        self._log.flush()

    def _held(self) -> bool:
        return self._hold_file is not None and self._hold_file.exists()

    def loop(self) -> int:
        step = 0
        held = False
        while True:
            if held or self._held():
                stopped = self._wait_for_release()
                if stopped is not None:
                    return stopped
                held, step = False, 0  # started again in place: the new release's child gets a fresh backoff
                continue
            if self._keep_alive and self._pending is not None:
                return 0
            began = self._clock()
            outcome = self._run_once()
            if outcome is _Outcome.HELD:
                held = True
                continue
            if not isinstance(outcome, int):
                raise TypeError(outcome)  # unreachable: one start ends in a code or a hold
            if not self._keep_alive:
                return outcome
            if self._pending is not None or outcome == 0:
                return 0
            if self._clock() - began >= HEALTHY_S:
                step = 0
            delay = RESTART_BACKOFF_S[min(step, len(RESTART_BACKOFF_S) - 1)]
            step += 1
            self._say(restart_note(outcome, delay))
            paused = self._pause(delay)
            if paused is _Outcome.STOP:
                return 0
            held = paused is _Outcome.HELD

    def _run_once(self) -> int | _Outcome:
        try:
            loaded = self._load()
        except CredentialsError as exc:  # the message names the line or the file and the fix, never a value
            self._say(str(exc))
            return CREDENTIALS_ERROR
        try:
            child = self._start(self._command, loaded)
        except OSError as exc:  # a missing or broken interpreter: the reason stays where the child's output goes
            self._say(f"cannot start {self._command[0]}: {exc}")
            return CANNOT_START
        self._child = child
        try:
            return self._watch(child)
        finally:
            self._child = None

    def _watch(self, child: RunningChild) -> int | _Outcome:
        while True:
            code = child.wait(POLL_S)
            if code is not None:
                return code
            if self._pending is not None and self._signalled is not child:  # a signal between the start and now
                self._signalled = child
                child.signal(self._pending)
            if self._held():
                self._say("a hold: the child stops")
                child.stop(HOLD_STOP_TIMEOUT_S)
                return _Outcome.HELD

    def _pause(self, delay: float) -> _Outcome | None:
        end = self._clock() + delay
        while (left := end - self._clock()) > 0:
            if self._pending is not None:
                return _Outcome.STOP
            if self._held():
                return _Outcome.HELD
            self._sleep(min(POLL_S, left))
        return None

    def _wait_for_release(self) -> int | None:
        """Acknowledge each hold while the hold file exists. A stop request gives 0. Once the file is gone, POSIX
        re-executes the wrapper (`reexec`); without `reexec` (Windows) it gives None, and the loop starts the child
        again in this process."""
        hold_file = self._hold_file
        if hold_file is None:
            raise TypeError("no hold file")  # unreachable: only a hold file brings the loop here
        acked = ""
        failed = ""
        while (record := read_hold(hold_file)) is not None:
            if record.token and record.token != acked:
                try:
                    write_ack(hold_file, record.token)
                except OSError as exc:  # the next poll writes it again; the reason is logged once per hold
                    if failed != record.token:
                        failed = record.token
                        self._say(f"cannot acknowledge the hold ({exc}); trying again")
                else:
                    acked = record.token
                    self._say(f"held by {record.holder} since {record.since}: no child runs until the hold ends")
            if self._pending is not None:
                return 0
            self._sleep(POLL_S)
        if self._reexec is None:
            self._say("the hold ended: the web process starts again from current")
            return None
        self._say("the hold ended: the wrapper starts again from current")
        self._reexec()


@contextmanager
def _forwarded_signals(run: _Supervisor) -> Generator[None, None, None]:
    previous = {signal.SIGTERM: signal.signal(signal.SIGTERM, run.on_signal)}
    if sys.platform == "win32":
        # The console already delivers Ctrl+C to the child; the wrapper only waits for it.
        previous[signal.SIGINT] = signal.signal(signal.SIGINT, signal.SIG_IGN)
    else:
        previous[signal.SIGINT] = signal.signal(signal.SIGINT, run.on_signal)
    try:
        yield
    finally:
        for signum, handler in previous.items():
            if handler is not None:
                signal.signal(signum, handler)


def supervise(
    command: Sequence[str],
    *,
    log: LogSink,
    keep_alive: bool,
    hold_file: Path | None,
    load: Callable[[], LoadedCredentials],
    start: Callable[[Sequence[str], LoadedCredentials], RunningChild],
    reexec: Callable[[], NoReturn] | None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> int:
    """Run `command` under the wrapper: once (its exit code), or kept alive with the hold. `load` reads the
    credentials file before each start; `start` starts one child with them; `reexec` replaces the wrapper after a hold
    (POSIX), and None starts the child again in this process (Windows, spec §8 O6)."""
    run = _Supervisor(
        command,
        log=log,
        keep_alive=keep_alive,
        hold_file=hold_file,
        load=load,
        start=start,
        reexec=reexec,
        sleep=sleep,
        clock=clock,
    )
    with _forwarded_signals(run):
        return run.loop()
