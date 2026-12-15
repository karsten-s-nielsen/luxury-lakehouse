"""The web service under launchd for real (marker `macos`; local-install spec §8; plan Task 9): a LaunchAgent under a
test-only label, the real wrapper, and a tiny heartbeat child in place of the web app.

What it proves: the wrapper starts a killed child again; launchd starts a killed wrapper again and its process group
dies with it (no orphan); a normal stop (`launchctl kill SIGTERM`) is not started again; launchd makes its native
capture where the product puts it; and launchd starts the wrapper, and so its child, in the working folder that the
definition names, not in `/` (owner decision O16); and a reinstall of the running service loads the new one, after
launchd has removed the old (owner decision O18). On the Mac the tier tree and `tmp_path` are on the external
`Development` disk, as the install is: a capture there stopped launchd from starting the job (exit 78, owner decision
O15).
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import psutil
import pytest
from servicekit import beat_pid, kill, service_parts, wait_gone, wrapper_pid

from lakehouse.schedule.base import resolve_tool
from lakehouse.service.launchd import LaunchdService

pytestmark = pytest.mark.macos


@contextmanager
def _installed(folder: Path) -> Generator[tuple[LaunchdService, Path, dict[str, str]], None, None]:
    """The service as an install puts it: launchd's native capture in this account's ~/Library/Logs/lakehouse (the
    product's place), the program and its own logs in `folder`. It removes its own capture file only."""
    command, beat, env = service_parts(folder)
    name = f"com.lakehouse.v2-test-web-{uuid.uuid4().hex[:8]}"
    backend = LaunchdService(name=name, command=command, native_log=True, working_dir=folder)
    native = backend.native_log_path(system=False, run_as=None)
    backend.install_user(env=env)
    try:
        yield backend, beat, env
    finally:
        backend.uninstall()
        if native is not None:
            native.unlink(missing_ok=True)


@pytest.fixture
def service(tmp_path: Path) -> Generator[tuple[LaunchdService, Path], None, None]:
    with _installed(tmp_path) as (backend, beat, _env):
        yield backend, beat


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
    assert sys.platform == "darwin"  # the module runs on macOS only; this also tells pyright on the other platforms
    native = backend.native_log_path(system=False, run_as=None)
    assert native is not None and native.is_file()  # launchd made its capture where the product puts it (O15)
    assert native.stat().st_uid == os.getuid()  # as this account, not as root


def test_launchd_starts_the_wrapper_and_its_child_in_the_working_folder(
    service: tuple[LaunchdService, Path], tmp_path: Path
) -> None:
    """Owner decision O16: without a working folder launchd starts a job in `/`, and the nightly of 2026-12-05 waited
    on a privacy dialog there. The definition names the folder; the wrapper starts in it and its child inherits it."""
    _backend, beat = service
    child = beat_pid(beat)
    expected = tmp_path.resolve()
    assert Path(psutil.Process(wrapper_pid(child)).cwd()).resolve() == expected
    assert Path(psutil.Process(child).cwd()).resolve() == expected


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


def test_a_reinstall_of_the_running_service_loads_the_new_one(tmp_path: Path) -> None:
    """Owner decision O18: a reinstall while the wrapper runs returns, and launchd runs a new wrapper with a new child.
    The user-mode install stops the job with the path form of `bootout`, which on the Mac waited until the removal,
    and it waits as well; so this passes on afb9da44 too. The race itself (the label form of the printed root steps)
    is proven red and green in `test_launchd_reload_macos.py`."""
    with _installed(tmp_path) as (backend, beat, env):
        child = beat_pid(beat)
        wrapper = wrapper_pid(child)
        backend.install_user(env=env)  # at once, while the old wrapper and its child still run
        try:
            beat_pid(beat, other_than=child, within=60)
        except AssertionError as exc:
            raise AssertionError(f"{exc}; launchd: {_job_state(backend)}") from exc
        status = backend.status()
        assert status.running and status.pid not in (None, wrapper)
        assert not psutil.pid_exists(wrapper)
