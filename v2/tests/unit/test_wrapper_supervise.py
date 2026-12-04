"""The process wrapper's service mode: keep-alive and the hold (local-install spec §8, §12.3; plan Task 5).

The breaks these catch: a web process that stays down after a crash, a restart storm without backoff, a backoff that
never resets after a long healthy run, a restart that keeps stale credentials, a wrapper that restarts after a normal
exit or after the OS manager stopped it, a hold that never stops the web process or never gives the wrapper the new
release, a child that ignores SIGTERM and blocks a hold, and (on Windows) a web process that outlives its wrapper, or
that stays down after a hold because the wrapper ended itself (Task Scheduler does not start it again; spec §8, O6).
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Generator, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import NoReturn

import pytest

import lakehouse.wrapper.hold as hold_module
import lakehouse.wrapper.supervise as supervise_module
from lakehouse.credentials import CredentialsError, LoadedCredentials
from lakehouse.mask import main
from lakehouse.wrapper.child import CREATE_NO_WINDOW, Child, creation_flags
from lakehouse.wrapper.hold import HoldBusyError, HoldTimeoutError, hold_service, release_hold
from lakehouse.wrapper.logsink import RotatingLog
from lakehouse.wrapper.supervise import RESTART_BACKOFF_S, restart_delay, restart_note, supervise

POSIX = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
READY = "import os, sys, time\nprint('ready', os.getpid(), flush=True)\ntime.sleep(120)\n"


class _Clock:
    """A clock that only the fake children and the fake sleep move."""

    def __init__(self) -> None:
        self.now = 0.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class _Fake:
    """A child that exits with `code` after `runtime` clock seconds, or (code None) runs until it is stopped."""

    def __init__(self, code: int | None, clock: _Clock | None = None, runtime: float = 0.0) -> None:
        self.code = code
        self.clock = clock
        self.runtime = runtime
        self.stopped = False
        self.ended = threading.Event()

    def wait(self, timeout: float | None = None) -> int | None:
        if self.code is not None:
            if self.clock is not None:
                self.clock.now += self.runtime
            return self.code
        return 143 if self.ended.wait(timeout) else None

    def stop(self, timeout_s: float) -> int:
        self.stopped = True
        self.ended.set()
        return 143

    def signal(self, signum: int) -> None:
        self.stop(0.0)


class _ReexecError(Exception):
    """Stands in for the re-execution, which never returns."""


def _reexec() -> NoReturn:
    raise _ReexecError


def _loaded(name: str = "") -> LoadedCredentials:
    return LoadedCredentials(Path(name) if name else None, MappingProxyType({}), frozenset(), ())


@pytest.fixture
def log(tmp_path: Path) -> Generator[RotatingLog, None, None]:
    """The service log of one test (`web.log` in its folder), closed at its end."""
    sink = RotatingLog(tmp_path / "web.log")
    yield sink
    sink.close()


def _run(log: RotatingLog, children: Sequence[_Fake], clock: _Clock, **kwargs: object) -> tuple[int, list[float]]:
    pending = iter(children)
    starts: list[float] = []

    def start(command: Sequence[str], loaded: LoadedCredentials) -> _Fake:
        starts.append(clock.now)
        return next(pending)

    options: dict[str, object] = {"load": _loaded, "hold_file": None, "reexec": _reexec, **kwargs}
    code = supervise(
        ("python", "-m", "lakehouse.web"),
        log=log,
        keep_alive=True,
        start=start,
        sleep=clock.sleep,
        clock=clock.time,
        **options,  # type: ignore[arg-type] - the test's keyword overrides
    )
    return code, starts


def test_keep_alive_restarts_after_an_abnormal_exit_with_backoff(tmp_path: Path, log: RotatingLog) -> None:
    clock = _Clock()
    code, starts = _run(log, [_Fake(1, clock), _Fake(1, clock), _Fake(0, clock)], clock)
    assert code == 0
    assert starts == [0.0, 1.0, 3.0]  # pauses of 1 s, then 2 s
    text = (tmp_path / "web.log").read_text(encoding="utf-8")
    assert "starts again in 1 s" in text and "starts again in 2 s" in text


def test_keep_alive_stops_after_a_normal_exit(log: RotatingLog) -> None:
    clock = _Clock()
    assert _run(log, [_Fake(0, clock)], clock) == (0, [0.0])


def test_keep_alive_resets_the_backoff_after_600_s_of_health(log: RotatingLog) -> None:
    clock = _Clock()
    children = [_Fake(1, clock), _Fake(1, clock), _Fake(1, clock, runtime=700.0), _Fake(0, clock)]
    assert _run(log, children, clock)[1] == [0.0, 1.0, 3.0, 704.0]


def test_keep_alive_rereads_the_credentials_before_each_start(log: RotatingLog) -> None:
    clock = _Clock()
    loads = iter([_loaded("first"), _loaded("second")])
    seen: list[Path | None] = []
    pending = iter([_Fake(1, clock), _Fake(0, clock)])

    def start(command: Sequence[str], loaded: LoadedCredentials) -> _Fake:
        seen.append(loaded.path)
        return next(pending)

    code = supervise(
        ("python",),
        log=log,
        keep_alive=True,
        hold_file=None,
        load=lambda: next(loads),
        start=start,
        reexec=_reexec,
        sleep=clock.sleep,
        clock=clock.time,
    )
    assert code == 0 and seen == [Path("first"), Path("second")]


@pytest.mark.parametrize("failure", ["credentials", "start"])
def test_keep_alive_retries_a_start_that_failed(tmp_path: Path, log: RotatingLog, failure: str) -> None:
    clock = _Clock()
    attempts = {"n": 0}

    def load() -> LoadedCredentials:
        attempts["n"] += 1
        if failure == "credentials" and attempts["n"] == 1:
            raise CredentialsError("line 1: an unknown name")
        return _loaded()

    def start(command: Sequence[str], loaded: LoadedCredentials) -> _Fake:
        if failure == "start" and attempts["n"] == 1:
            raise FileNotFoundError(2, "No such file or directory")
        return _Fake(0, clock)

    code = supervise(
        ("python",),
        log=log,
        keep_alive=True,
        hold_file=None,
        load=load,
        start=start,
        reexec=_reexec,
        sleep=clock.sleep,
        clock=clock.time,
    )
    text = (tmp_path / "web.log").read_text(encoding="utf-8")
    assert code == 0 and attempts["n"] == 2 and clock.now == 1.0
    assert ("line 1: an unknown name" if failure == "credentials" else "cannot start python") in text


@pytest.fixture
def fast_hold(monkeypatch: pytest.MonkeyPatch) -> None:
    """The wrapper and the hold writer poll every 10 ms."""
    monkeypatch.setattr(supervise_module, "POLL_S", 0.01)
    monkeypatch.setattr(hold_module, "POLL_S", 0.01)


def _holder(hold: Path, child: _Fake, running: threading.Event, problems: list[BaseException]) -> threading.Thread:
    """A deploy in a thread: once `child` runs, hold the service (the ack comes after the child stopped), then
    release it. A problem goes to `problems`."""

    def run() -> None:
        try:
            assert running.wait(10)
            hold_service(hold, holder="deploy test", timeout_s=10)
            assert child.stopped, "the ack came before the web process stopped"
            release_hold(hold)
        except (AssertionError, HoldBusyError, HoldTimeoutError) as exc:
            problems.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    return thread


def test_hold_stops_the_child_writes_the_ack_and_reexecutes_after_the_release(
    tmp_path: Path, log: RotatingLog, fast_hold: None
) -> None:
    """POSIX: after the release the wrapper replaces itself (`reexec`), so its own code comes from the new release."""
    hold = tmp_path / "run" / "web.hold"
    child = _Fake(None)
    running = threading.Event()
    problems: list[BaseException] = []

    def start(command: Sequence[str], loaded: LoadedCredentials) -> _Fake:
        running.set()
        return child

    thread = _holder(hold, child, running, problems)
    with pytest.raises(_ReexecError):
        supervise(("python",), log=log, keep_alive=True, hold_file=hold, load=_loaded, start=start, reexec=_reexec)
    thread.join(10)
    assert problems == [] and child.stopped


def test_without_reexec_the_wrapper_starts_the_web_process_again_in_place(
    tmp_path: Path, log: RotatingLog, fast_hold: None
) -> None:
    """Windows (spec §8, owner decision O6): Task Scheduler does not start a wrapper again that ended itself. So after
    the release the same wrapper starts the web process again, with a fresh backoff; each start resolves `current`
    (wrapper/release.py), so the web process runs the new release."""
    clock = _Clock()
    hold = tmp_path / "run" / "web.hold"
    held = _Fake(None)
    children = iter([_Fake(1, clock), held, _Fake(1, clock), _Fake(0, clock)])
    running = threading.Event()
    starts: list[float] = []
    problems: list[BaseException] = []

    def start(command: Sequence[str], loaded: LoadedCredentials) -> _Fake:
        starts.append(clock.now)
        child = next(children)
        if child is held:
            running.set()
        return child

    def nap(seconds: float) -> None:
        clock.sleep(seconds)
        time.sleep(0.001)  # the deploy's thread runs meanwhile

    thread = _holder(hold, held, running, problems)
    code = supervise(
        ("python",),
        log=log,
        keep_alive=True,
        hold_file=hold,
        load=_loaded,
        start=start,
        reexec=None,
        sleep=nap,
        clock=clock.time,
    )
    thread.join(10)
    text = (tmp_path / "web.log").read_text(encoding="utf-8")
    assert problems == [] and held.stopped and code == 0
    assert len(starts) == 4  # two starts before the hold, two after the release: all in this one wrapper
    assert text.count("starts again in 1 s") == 2 and "starts again in 2 s" not in text  # the backoff starts afresh
    assert "the hold ended: the web process starts again from current" in text


def test_the_service_options_need_their_partners(tmp_path: Path) -> None:
    command = ["--", sys.executable, "-c", "pass"]
    assert main(["--keep-alive", *command]) == 2  # a service always keeps a log
    assert main(["--log", str(tmp_path / "a.log"), "--hold-file", str(tmp_path / "h"), *command]) == 2


@POSIX
def test_stop_kills_a_child_that_ignores_sigterm() -> None:
    code = (
        "import signal, sys, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "print('ready', flush=True)\n"
        "time.sleep(60)\n"
    )
    lines: list[bytes] = []

    class _Lines:
        def feed(self, data: bytes, /) -> None:
            lines.append(data)

        def close(self) -> None:
            pass

    child = Child.start([sys.executable, "-c", code], env=dict(os.environ), stdout=_Lines(), stderr=_Lines())
    deadline = time.monotonic() + 30
    while b"ready" not in b"".join(lines) and time.monotonic() < deadline:
        time.sleep(0.05)
    began = time.monotonic()
    assert child.stop(0.5) == 137  # SIGKILL after the timeout
    assert time.monotonic() - began < 10


def _wait_ready(log: Path, count: int = 1, timeout_s: float = 60.0) -> int:
    """The process id in the `count`-th `ready <pid>` line of the log."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        text = log.read_text(encoding="utf-8") if log.exists() else ""
        pids = [int(line.split()[1]) for line in text.splitlines() if line.startswith("ready ")]
        if len(pids) >= count:
            return pids[count - 1]
        time.sleep(0.1)
    raise AssertionError(f"no ready line {count} in {log}")


def _alive(pid: int) -> bool:
    if sys.platform == "win32":
        listing = subprocess.run(  # noqa: S603 - a fixed system tool
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],  # noqa: S607 - Windows' own tool, found on its PATH
            capture_output=True,
            text=True,
            check=True,
        )
        return str(pid) in listing.stdout
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _service(tmp_path: Path, *extra: str) -> tuple[subprocess.Popen[bytes], Path]:
    log = tmp_path / "web.log"
    argv = [sys.executable, "-m", "lakehouse.mask", "--log", str(log), "--keep-alive", *extra]
    argv += ["--", sys.executable, "-c", READY]
    return subprocess.Popen(argv, env=dict(os.environ)), log  # noqa: S603 - this interpreter


def _end(wrapper: subprocess.Popen[bytes]) -> None:
    if wrapper.poll() is None:
        if sys.platform == "win32":
            wrapper.kill()
        else:
            wrapper.send_signal(signal.SIGTERM)
    wrapper.wait(30)


@POSIX
def test_sigterm_to_the_wrapper_stops_the_child_and_exits_zero(tmp_path: Path) -> None:
    wrapper, log = _service(tmp_path)
    try:
        pid = _wait_ready(log)
        wrapper.send_signal(signal.SIGTERM)
        assert wrapper.wait(30) == 0
        assert not _alive(pid)
    finally:
        _end(wrapper)


@pytest.mark.windows
def test_the_child_dies_with_the_wrapper_on_windows(tmp_path: Path) -> None:
    wrapper, log = _service(tmp_path)
    try:
        pid = _wait_ready(log)
        wrapper.kill()  # TerminateProcess: no handler runs, as when the wrapper crashes
        wrapper.wait(30)
        deadline = time.monotonic() + 10
        while _alive(pid) and time.monotonic() < deadline:
            time.sleep(0.2)
        assert not _alive(pid)
    finally:
        _end(wrapper)


def test_a_hold_restarts_the_real_wrapper(tmp_path: Path) -> None:
    """POSIX re-executes the wrapper in place; Windows starts the web process again in the same wrapper (spec §8)."""
    hold = tmp_path / "run" / "web.hold"
    wrapper, log = _service(tmp_path, "--hold-file", str(hold))
    try:
        first = _wait_ready(log)
        hold_service(hold, holder="test", timeout_s=40)
        assert not _alive(first)
        release_hold(hold)
        assert _wait_ready(log, count=2) != first
        assert wrapper.poll() is None  # the same wrapper process: its OS manager keeps tracking it
    finally:
        _end(wrapper)


def test_a_wrapper_without_a_console_window_opens_none_for_its_child() -> None:
    """Windows (spec §8, owner decision O8): a console program started without a console gets a window of its own,
    which takes the focus. A wrapper without a console window (a task under `pythonw.exe`, a Run-button run) starts its
    child with a console without a window. A wrapper in a terminal shares the terminal's console, so Ctrl+C reaches
    the child. POSIX has no such flag."""
    assert creation_flags(platform="win32", console_window=0) == CREATE_NO_WINDOW
    assert creation_flags(platform="win32", console_window=4242) == 0
    assert creation_flags(platform="darwin", console_window=0) == 0


def test_a_restart_line_reads_back_its_delay() -> None:
    """Doctor check 8 finds a wrapper restart loop by the newest restart line of the log (the longest backoff)."""
    longest = RESTART_BACKOFF_S[-1]
    assert restart_delay(f"[lakehouse.mask] {restart_note(-15, longest)}") == longest
    assert restart_delay(f"[lakehouse.mask] {restart_note(1, 2.0)}") == 2.0
    assert restart_delay("[lakehouse.mask] a hold: the child stops") is None
    assert restart_delay(f"web: {restart_note(1, 2.0)}") is None  # only the wrapper's own lines
