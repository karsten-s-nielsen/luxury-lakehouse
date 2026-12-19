"""A launchd job loads again only after launchd has removed the old one (plan Task 26; owner, 2026-12-14).

The break this catches: `launchctl bootout` returns before launchd has removed the job. launchd sends SIGTERM and
removes the job when its process has ended, up to the job's `ExitTimeOut`. A `bootstrap` in that window fails. On the
Mac on 2026-12-14 the re-stage's bootout started at 21:07:09.763, the bootstrap at 21:07:09.774 failed (launchd: "37:
Operation already in progress"; launchctl: "Bootstrap failed: 5: Input/output error"), and launchd removed the web
service at 21:07:09.921. The root steps stopped there, and the web service stayed down until the owner ran them again.
So the user-mode installs wait until `launchctl print` no longer finds the job, for at most the job's stop time plus a
margin, and only then run `bootstrap`. On macOS system mode the root helper waits the same way (owner decision O19;
`test_root_helper.py` scans its text, and the CI macOS OS test runs it).
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from lakehouse.schedule.base import STOP_GRACE_SECONDS
from lakehouse.schedule.launchctl import UNLOAD_MARGIN_SECONDS
from lakehouse.schedule.launchd import LaunchdBackend
from lakehouse.service.base import SERVICE_STOP_SECONDS
from lakehouse.service.launchd import LaunchdService

COMMAND = ["/inst/current/.venv/bin/python", "-P", "-m", "lakehouse.cli", "run", "--trigger", "schedule"]
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake"}
# The wait: the job's own ExitTimeOut (SIGTERM to SIGKILL), plus the margin in which launchd removes the ended job.
WAIT = {"schedule": STOP_GRACE_SECONDS + UNLOAD_MARGIN_SECONDS, "service": SERVICE_STOP_SECONDS + UNLOAD_MARGIN_SECONDS}


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class _Launchd:
    """A `subprocess.run` stand-in for launchctl: a booted-out job stays for `polls` more `print` calls."""

    def __init__(self, polls: int, *, loaded: bool = True) -> None:
        self.polls, self.loaded = polls, loaded
        self.calls: list[str] = []

    def __call__(self, args: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert kwargs.get("shell", False) is False
        argv = list(args)
        self.calls.append(argv[1])
        if argv[1] == "print":
            if self.polls <= 0:
                self.loaded = False
            self.polls -= 1
            return subprocess.CompletedProcess(argv, 0 if self.loaded else 113, "", "")
        if argv[1] == "bootout" and not self.loaded:
            return subprocess.CompletedProcess(argv, 5, "", "Boot-out failed: 5: Input/output error")
        if argv[1] == "bootstrap" and self.loaded:
            raise subprocess.CalledProcessError(5, argv, "", "Bootstrap failed: 5: Input/output error")
        return subprocess.CompletedProcess(argv, 0, "", "")


Install = Callable[[_Launchd, _Clock, Path], None]


def _schedule(run: _Launchd, clock: _Clock, home: Path) -> None:
    backend = LaunchdBackend(
        command=COMMAND, run=run, tool=str, home=home, uid=501, sleep=clock.sleep, clock=clock.time
    )
    backend.install("0 3 * * *", system=False, env=ENV)


def _service(run: _Launchd, clock: _Clock, home: Path) -> None:
    service = LaunchdService(
        command=COMMAND, run=run, tool=str, home=home, uid=501, sleep=clock.sleep, clock=clock.time
    )
    service.install_user(env=ENV)


INSTALLS = pytest.mark.parametrize(("install", "kind"), [(_schedule, "schedule"), (_service, "service")])


@INSTALLS
def test_a_user_install_loads_the_job_after_launchd_removed_the_old_one(
    install: Install, kind: str, tmp_path: Path
) -> None:
    run, clock = _Launchd(polls=2), _Clock()
    install(run, clock, tmp_path)
    assert run.calls == ["bootout", "print", "print", "print", "bootstrap"]
    assert clock.now == 1.0  # two polls of 0.5 s


@INSTALLS
def test_a_first_user_install_does_not_wait(install: Install, kind: str, tmp_path: Path) -> None:
    run, clock = _Launchd(polls=0, loaded=False), _Clock()
    install(run, clock, tmp_path)
    assert run.calls == ["bootout", "print", "bootstrap"] and clock.now == 0.0


@INSTALLS
def test_a_user_install_stops_with_launchds_error_when_the_old_job_never_goes(
    install: Install, kind: str, tmp_path: Path
) -> None:
    run, clock = _Launchd(polls=10_000), _Clock()
    with pytest.raises(subprocess.CalledProcessError, match="bootstrap"):
        install(run, clock, tmp_path)
    assert WAIT[kind] <= clock.now < WAIT[kind] + 1 and run.calls[-1] == "bootstrap"
