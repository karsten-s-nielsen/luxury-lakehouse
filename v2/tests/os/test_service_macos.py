"""The web service under launchd for real (marker `macos`; local-install spec §8; plan Task 9): a LaunchAgent under a
test-only label, the real wrapper, and a tiny heartbeat child in place of the web app.

What it proves: the wrapper starts a killed child again; launchd starts a killed wrapper again and its process group
dies with it (no orphan); a normal stop (`launchctl kill SIGTERM`) is not started again.
"""

from __future__ import annotations

import subprocess
import time
import uuid
from collections.abc import Generator
from pathlib import Path

import pytest
from servicekit import beat_pid, kill, service_parts, wait_gone, wrapper_pid

from lakehouse.schedule.base import resolve_tool
from lakehouse.service.launchd import LaunchdService

pytestmark = pytest.mark.macos


@pytest.fixture
def service(tmp_path: Path) -> Generator[tuple[LaunchdService, Path], None, None]:
    command, beat, env = service_parts(tmp_path)
    name = f"com.lakehouse.v2-test-web-{uuid.uuid4().hex[:8]}"
    backend = LaunchdService(name=name, command=command, native_log=tmp_path / "native.log")
    backend.install_user(env=env)
    try:
        yield backend, beat
    finally:
        backend.uninstall()


def _job_state(backend: LaunchdService) -> str:
    """launchd's own view of the job (its state, pid, last exit code, runs, program): the evidence of a job that does
    not start its program."""
    launchctl = resolve_tool("launchctl")
    done = subprocess.run([launchctl, "print", backend.service_target()], capture_output=True, text=True)  # noqa: S603
    keep = ("state =", "pid =", "last exit", "runs =", "program =", "spawn", "job state", "stderr path", "domain")
    lines = [line.strip() for line in (done.stdout + done.stderr).splitlines() if line.strip().startswith(keep)]
    return "; ".join(lines) or f"launchctl print gave nothing (exit {done.returncode})"


def test_install_status_uninstall(service: tuple[LaunchdService, Path]) -> None:
    backend, beat = service
    try:
        child = beat_pid(beat)
    except AssertionError as exc:
        raise AssertionError(f"{exc}; launchd: {_job_state(backend)}") from exc
    status = backend.status()
    assert (status.installed, status.running) == (True, True)
    assert status.pid == wrapper_pid(child)  # launchd's pid of the job is the wrapper's


def test_a_killed_child_is_restarted_by_the_wrapper(service: tuple[LaunchdService, Path]) -> None:
    _backend, beat = service
    child = beat_pid(beat)
    kill(child)
    assert beat_pid(beat, other_than=child, within=30) != child


def test_a_killed_wrapper_is_restarted_by_the_os_and_leaves_no_orphan(service: tuple[LaunchdService, Path]) -> None:
    backend, beat = service
    child = beat_pid(beat)
    wrapper = wrapper_pid(child)
    kill(wrapper)
    wait_gone(child, within=30)  # the job's process group died with the wrapper
    beat_pid(beat, other_than=child, within=60)  # launchd started a new wrapper, which started a new child
    assert backend.status().pid not in (None, wrapper)


def test_a_normal_stop_is_not_restarted(service: tuple[LaunchdService, Path]) -> None:
    backend, beat = service
    child = beat_pid(beat)
    launchctl = resolve_tool("launchctl")
    subprocess.run([launchctl, "kill", "SIGTERM", backend.service_target()], check=True, capture_output=True)  # noqa: S603
    wait_gone(child, within=30)
    time.sleep(15)  # longer than launchd's 10 s throttle of a restart
    assert beat.read_text(encoding="utf-8").strip() == str(child)  # no new child
    assert not backend.status().running
