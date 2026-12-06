"""The web service under Task Scheduler for real (marker `windows`; local-install spec §8; plan Task 9): a user-level
task under a test-only name, the real wrapper, and a tiny heartbeat child in place of the web app.

What it proves (spec §8): no console window opens (the wrapper runs under `pythonw.exe`, its child has a console
without a window; owner decision O8); the wrapper starts a killed child again; the watchdog trigger starts a killed
wrapper again, and the job object ends the child with it (no orphan; Task Scheduler's restart settings alone do not,
O8); after a hold release the same wrapper starts the web process again (O6: Task Scheduler does not start a task
again that ended itself); `install` ends a running wrapper and runs a new one; and `uninstall` stops the service for
good (the watchdog starts a task again that was only ended).
"""

from __future__ import annotations

import subprocess
import sys
import time
import uuid
from collections.abc import Generator
from pathlib import Path
from typing import NamedTuple

import psutil
import pytest
from credkit import write_credentials
from servicekit import HEART, alive, beat_pid, console_window, kill, service_parts, wait_gone, wrapper_pid

from lakehouse.schedule.base import resolve_tool
from lakehouse.service.windows import WindowsService
from lakehouse.wrapper.hold import hold_service, release_hold
from lakehouse.wrapper.release import SAFE_PATH

pytestmark = pytest.mark.windows

# The watchdog starts the task every minute: a restart can take up to about two.
RESTART_WITHIN_S = 150.0


class _Service(NamedTuple):
    backend: WindowsService
    beat: Path
    hold: Path
    env: dict[str, str]


@pytest.fixture
def service(tmp_path: Path) -> Generator[_Service, None, None]:
    command, beat, env = service_parts(tmp_path)
    backend = WindowsService(name=f"lakehouse-v2-test-web-{uuid.uuid4().hex[:8]}", command=command)
    backend.install_user(env=env)
    try:
        yield _Service(backend, beat, tmp_path / "web.hold", env)
    finally:
        backend.uninstall()


def _task_state(name: str) -> str:
    """Task Scheduler's own view of the task (its status, last run, last result, next run): the evidence of a restart
    that did not come (spec §8)."""
    schtasks = resolve_tool("schtasks")
    done = subprocess.run([schtasks, "/Query", "/TN", name, "/V", "/FO", "LIST"], capture_output=True, text=True)  # noqa: S603
    keep = ("Status", "Last Run Time", "Last Result", "Next Run Time", "Scheduled Task State", "Number of")
    return "; ".join(line.strip() for line in done.stdout.splitlines() if line.strip().startswith(keep))


def test_install_status_uninstall(service: _Service) -> None:
    child = beat_pid(service.beat)
    status = service.backend.status()
    assert (status.installed, status.running) == (True, True)
    assert psutil.Process(wrapper_pid(child)).name().lower() == "pythonw.exe"  # no console, so no window
    assert console_window(service.beat) != "visible"  # the child's console has no window either


def test_a_killed_child_is_restarted_by_the_wrapper(service: _Service) -> None:
    child = beat_pid(service.beat)
    kill(child)
    assert beat_pid(service.beat, other_than=child, within=30) != child


def test_a_killed_wrapper_is_restarted_by_the_os_and_leaves_no_orphan(service: _Service) -> None:
    child = beat_pid(service.beat)
    wrapper = wrapper_pid(child)
    kill(wrapper)
    wait_gone(child, within=30)  # the job object ended the child with the wrapper
    try:
        restarted = beat_pid(service.beat, other_than=child, within=RESTART_WITHIN_S)
    except AssertionError as exc:
        raise AssertionError(f"{exc}. Task Scheduler: {_task_state(service.backend.name)}") from exc
    assert wrapper_pid(restarted) != wrapper  # Task Scheduler started a new wrapper


def test_a_hold_release_starts_the_web_process_again_in_place(service: _Service) -> None:
    child = beat_pid(service.beat)
    wrapper = wrapper_pid(child)
    hold_service(service.hold, holder="test", timeout_s=60)
    wait_gone(child, within=30)
    release_hold(service.hold)
    restarted = beat_pid(service.beat, other_than=child, within=30)
    assert wrapper_pid(restarted) == wrapper  # the same wrapper, which Task Scheduler still tracks
    assert service.backend.status().running


def test_install_again_ends_the_wrapper_and_runs_a_new_one(service: _Service) -> None:
    """The wrapper's own code changes at its next start: `install` ends the running wrapper, waits until the task no
    longer runs, and runs it again (Task Scheduler drops a `/Run` while the task runs)."""
    child = beat_pid(service.beat)
    wrapper = wrapper_pid(child)
    service.backend.install_user(env=service.env)
    wait_gone(wrapper, within=30)
    restarted = beat_pid(service.beat, other_than=child, within=60)
    assert wrapper_pid(restarted) != wrapper
    assert service.backend.status().running


def test_uninstall_stops_the_service_for_good(service: _Service) -> None:
    """The lasting stop on Windows is `uninstall`: the watchdog starts a task again that was only ended."""
    child = beat_pid(service.beat)
    wrapper = wrapper_pid(child)
    service.backend.uninstall()
    wait_gone(wrapper, within=30)
    wait_gone(child, within=30)
    time.sleep(RESTART_WITHIN_S)
    assert service.beat.read_text(encoding="utf-8").strip() == str(child)  # no new child
    assert not service.backend.status().installed


# A web stand-in: once (a marker file), it starts a Run-button run through the production trigger, whose child is a
# heartbeat; then it beats itself. Arguments: its beat file, the run's beat file, the run's log, the heartbeat script.
WEB_WITH_A_BUTTON_RUN = """import os, sys, time
from pathlib import Path
from lakehouse.services.runs import LocalRunTrigger
beat, button, log, heart = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], sys.argv[4]
marker = button.with_name(button.name + ".started")
if not marker.exists():
    marker.write_text("started", encoding="utf-8")
    command = [sys.executable, "-m", "lakehouse.mask", "--log", log, "--", sys.executable, heart, str(button)]
    LocalRunTrigger(command=command).start()
while True:
    with open(beat, "w") as state:
        state.write(str(os.getpid()))
    time.sleep(0.5)
"""


def test_a_button_run_survives_a_hold_and_a_new_wrapper(tmp_path: Path) -> None:
    """The Run button's run leaves the service's job objects (`CREATE_BREAKAWAY_FROM_JOB`), so neither a hold, which
    ends the web process, nor a new wrapper ends it (spec §6.3, §8; review A02). A run that stayed in a job would die
    mid-run and keep its lease until the lease expires."""
    web, heart = tmp_path / "web.py", tmp_path / "heart.py"
    web.write_text(WEB_WITH_A_BUTTON_RUN, encoding="utf-8")
    heart.write_text(HEART, encoding="utf-8")
    beat, button, hold = tmp_path / "beat", tmp_path / "button", tmp_path / "web.hold"
    command = [sys.executable, SAFE_PATH, "-m", "lakehouse.mask", "--log", str(tmp_path / "web.log"), "--keep-alive"]
    command += ["--hold-file", str(hold), "--", sys.executable, str(web), str(beat), str(button)]
    command += [str(tmp_path / "button-runs.log"), str(heart)]
    env = {"LAKEHOUSE_CREDENTIALS_FILE": str(write_credentials(tmp_path / "credentials.env", ""))}
    backend = WindowsService(name=f"lakehouse-v2-test-web-{uuid.uuid4().hex[:8]}", command=command)
    backend.install_user(env=env)
    run: int | None = None
    try:
        web_child = beat_pid(beat, within=60)
        run = beat_pid(button, within=60)
        hold_service(hold, holder="test", timeout_s=60)
        wait_gone(web_child, within=30)
        assert alive(run), "the hold ended the button run"
        release_hold(hold)
        restarted = beat_pid(beat, other_than=web_child, within=30)
        old_wrapper = wrapper_pid(restarted)
        backend.install_user(env=env)  # a new wrapper: the old one and its job object end
        wait_gone(old_wrapper, within=30)
        assert alive(run), "the end of the old wrapper ended the button run"
        assert console_window(button) != "visible"
    finally:
        backend.uninstall()
        if run is not None and alive(run):
            kill(wrapper_pid(run))  # the run is outside every job of the service: end it here
