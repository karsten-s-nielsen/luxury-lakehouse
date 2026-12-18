"""A launchd job loads again only after launchd has removed the old one (plan Task 26; owner, 2026-12-14).

The break this catches: `launchctl bootout` returns before launchd has removed the job. launchd sends SIGTERM and
removes the job when its process has ended, up to the job's `ExitTimeOut`. A `bootstrap` in that window fails. On the
Mac on 2026-12-14 the re-stage's bootout started at 21:07:09.763, the bootstrap at 21:07:09.774 failed (launchd: "37:
Operation already in progress"; launchctl: "Bootstrap failed: 5: Input/output error"), and launchd removed the web
service at 21:07:09.921. The root steps stopped there, and the web service stayed down until the owner ran them again.
So the root steps and the user-mode installs wait until `launchctl print` no longer finds the job, for at most the
job's stop time plus a margin, and only then run `bootstrap`.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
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

# A launchctl that, like launchd, keeps a booted-out job for a while: `print` finds it for $LOADED_FOR more calls, and
# a `bootstrap` while it is there fails as on the Mac. `sudo` and `sleep` are stand-ins that only run or count.
_LAUNCHCTL = """#!/bin/sh
echo "$1" >> "$STATE/calls"
case "$1" in
  print)
    n=$(($(cat "$STATE/count") + 1)); echo "$n" > "$STATE/count"
    if [ "$n" -gt "$LOADED_FOR" ]; then rm -f "$STATE/loaded"; fi
    if [ -e "$STATE/loaded" ]; then exit 0; fi
    echo "Could not find service" >&2; exit 113 ;;
  bootstrap)
    if [ -e "$STATE/loaded" ]; then echo "Bootstrap failed: 5: Input/output error" >&2; exit 5; fi ;;
esac
exit 0
"""
_SUDO = '#!/bin/sh\nexec "$@"\n'
_SLEEP = '#!/bin/sh\necho sleep >> "$STATE/calls"\n'


def _stubs(folder: Path) -> Path:
    folder.mkdir()
    for name, text in (("launchctl", _LAUNCHCTL), ("sudo", _SUDO), ("sleep", _SLEEP)):
        (folder / name).write_text(text, encoding="utf-8", newline="\n")
        (folder / name).chmod(0o755)
    return folder


def _reload_steps(kind: str, tmp_path: Path) -> tuple[str, ...]:
    """The steps after the checked copies: the stop, the wait and the load, as `stage_system` prints them."""
    if kind == "schedule":
        steps = LaunchdBackend(command=COMMAND, home=tmp_path / "home").stage_system(
            "0 3 * * *", env=ENV, run_as="ops", folder=tmp_path / "staged"
        )
    else:
        steps = LaunchdService(command=COMMAND, home=tmp_path / "home").stage_system(
            env=ENV, run_as="ops", folder=tmp_path / "staged"
        )
    return tuple(c for c in steps.commands if "launchctl" in c)


def _run_steps(shell: str, steps: Sequence[str], tmp_path: Path, *, loaded_for: int) -> tuple[int, list[str]]:
    state = tmp_path / "state"
    state.mkdir()
    (state / "count").write_text("0\n", encoding="utf-8")
    (state / "loaded").touch()
    (state / "calls").touch()
    env = {
        **os.environ,
        "PATH": f"{_stubs(tmp_path / 'bin')}{os.pathsep}{os.environ['PATH']}",
        "STATE": str(state),
        "LOADED_FOR": str(loaded_for),
    }
    script = "set -e\n" + "\n".join(steps) + "\n"  # one shell, stopped by a failed step
    done = subprocess.run([shell, "-c", script], capture_output=True, check=False, env=env)  # noqa: S603
    return done.returncode, (state / "calls").read_text(encoding="utf-8").split()


def _shell(name: str) -> str:
    found = shutil.which(name)
    if sys.platform == "win32" or found is None or shutil.which("seq") is None:
        pytest.skip(f"a POSIX system with {name} and seq")
    return found


@pytest.mark.parametrize("kind", ["schedule", "service"])
@pytest.mark.parametrize("shell", ["sh", "zsh"])  # POSIX sh here (bash in the macOS OS test); the owner pastes in zsh
def test_the_root_steps_load_the_job_after_launchd_removed_the_old_one(kind: str, shell: str, tmp_path: Path) -> None:
    """launchd holds the old job for three polls: the steps wait, then `bootstrap` succeeds."""
    code, calls = _run_steps(_shell(shell), _reload_steps(kind, tmp_path), tmp_path, loaded_for=3)
    assert code == 0
    assert calls == ["bootout", "print", "sleep", "print", "sleep", "print", "sleep", "print", "bootstrap"]


@pytest.mark.parametrize("kind", ["schedule", "service"])
def test_the_root_steps_stop_with_launchds_error_when_the_old_job_never_goes(kind: str, tmp_path: Path) -> None:
    """A job that launchd still holds after its stop time plus the margin: the wait ends, and `bootstrap` fails with
    launchd's own error, so `set -e` stops the steps there (never a wait without end)."""
    code, calls = _run_steps(_shell("sh"), _reload_steps(kind, tmp_path), tmp_path, loaded_for=10_000)
    assert code != 0
    assert calls.count("print") == WAIT[kind] and calls[-1] == "bootstrap"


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
