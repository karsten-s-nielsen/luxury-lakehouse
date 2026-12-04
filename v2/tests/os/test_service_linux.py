"""The web service under systemd for real (marker `linux`; local-install spec §8; plan Task 9): a user unit under a
test-only name, the real wrapper, and a tiny heartbeat child in place of the web app.

What it proves: the wrapper starts a killed child again; systemd starts a killed wrapper again and its control group
dies with it (no orphan); a normal stop (`systemctl --user stop`) is not started again. The service needs systemd (cron
cannot keep a process running): a host without a user manager fails here with the reason, it does not pass by skipping.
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
from lakehouse.service.systemd import SystemdService

pytestmark = pytest.mark.linux


def _user_manager() -> str:
    systemctl = resolve_tool("systemctl")
    shown = subprocess.run([systemctl, "--user", "show-environment"], check=False, capture_output=True, text=True)  # noqa: S603
    if shown.returncode != 0:
        pytest.fail(f"this host has no user systemd manager ({shown.stderr.strip()}): the service test needs one")
    return systemctl


@pytest.fixture
def service(tmp_path: Path) -> Generator[tuple[SystemdService, Path, str], None, None]:
    systemctl = _user_manager()
    command, beat, env = service_parts(tmp_path)
    backend = SystemdService(name=f"lakehouse-v2-test-web-{uuid.uuid4().hex[:8]}", command=command)
    backend.install_user(env=env)
    try:
        yield backend, beat, systemctl
    finally:
        backend.uninstall()


def test_install_status_uninstall(service: tuple[SystemdService, Path, str]) -> None:
    backend, beat, _systemctl = service
    child = beat_pid(beat)
    status = backend.status()
    assert (status.installed, status.running, status.pid) == (True, True, wrapper_pid(child))


def test_a_killed_child_is_restarted_by_the_wrapper(service: tuple[SystemdService, Path, str]) -> None:
    _backend, beat, _systemctl = service
    child = beat_pid(beat)
    kill(child)
    assert beat_pid(beat, other_than=child, within=30) != child


def test_a_killed_wrapper_is_restarted_by_the_os_and_leaves_no_orphan(
    service: tuple[SystemdService, Path, str],
) -> None:
    backend, beat, _systemctl = service
    child = beat_pid(beat)
    wrapper = wrapper_pid(child)
    kill(wrapper)
    wait_gone(child, within=30)  # the unit's control group died with the wrapper
    beat_pid(beat, other_than=child, within=60)
    assert backend.status().pid not in (None, wrapper)


def test_a_normal_stop_is_not_restarted(service: tuple[SystemdService, Path, str]) -> None:
    backend, beat, systemctl = service
    child = beat_pid(beat)
    subprocess.run([systemctl, "--user", "stop", backend.unit], check=True, capture_output=True)  # noqa: S603
    wait_gone(child, within=30)
    time.sleep(10)  # longer than RestartSec
    assert beat.read_text(encoding="utf-8").strip() == str(child)
    assert not backend.status().running
