"""launchd's reload premise against the real launchd (marker `macos`; plan Task 26, owner decision O18; Task 28, O19).

`launchctl bootout <domain>/<label>` returns before launchd has removed the job, and a `bootstrap` in that window
fails. The root helper of O19 (and the user-mode installs) wait until `launchctl print` no longer finds the job; the
printed root steps of O18 that first carried this wait are retired on macOS, so the steps below are this test's own,
in the user domain without `sudo`. The job takes `SLOW_STOP` seconds to end after SIGTERM, as the web service's wrapper
does while it stops its child. The control, without the wait line, must fail as the Mac's re-stage of 2026-12-14 did;
with the wait line, in bash and in zsh, the new job loads.
"""

from __future__ import annotations

import os
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
import time
import uuid
from collections.abc import Generator
from pathlib import Path

import pytest

from lakehouse.schedule.base import resolve_tool
from lakehouse.schedule.launchctl import UNLOAD_MARGIN_SECONDS

pytestmark = pytest.mark.macos

SLOW_STOP = 2  # seconds from SIGTERM to the job's end
_PID = re.compile(r"^\s*pid = (\d+)", re.MULTILINE)


def reload_commands(label: str, plist: Path, *, stop_seconds: int, domain: str) -> tuple[str, str, str]:
    """The stop, the wait and the load, as the retired printed root steps of O18 had them, without `sudo`."""
    seconds = stop_seconds + UNLOAD_MARGIN_SECONDS
    return (
        f"launchctl bootout {domain}/{label} || true",
        f"for i in $(seq 1 {seconds}); do launchctl print {domain}/{label} >/dev/null 2>&1 || break; sleep 1; done",
        f"launchctl bootstrap {domain} {shlex.quote(str(plist))}",
    )


def _pid(target: str) -> int | None:
    """The job's process id, or None when launchd does not hold the job or runs no process for it."""
    shown = subprocess.run([resolve_tool("launchctl"), "print", target], capture_output=True, text=True)  # noqa: S603
    found = _PID.search(shown.stdout) if shown.returncode == 0 else None
    return int(found.group(1)) if found else None


def _running(target: str, *, within: float = 15.0) -> int:
    deadline = time.monotonic() + within
    while (pid := _pid(target)) is None:
        assert time.monotonic() < deadline, f"launchd runs no process for {target} after {within:g} s"
        time.sleep(0.2)
    return pid


def _ready(marker: Path, *, within: float = 15.0) -> None:
    """Wait until the job has set its trap: a SIGTERM before it ends the job at once, with no window to race."""
    deadline = time.monotonic() + within
    while not marker.exists():
        assert time.monotonic() < deadline, f"the job did not set its trap within {within:g} s"
        time.sleep(0.1)


@pytest.fixture
def agent() -> Generator[tuple[str, Path, str], None, None]:
    """A LaunchAgent under a test-only label that takes `SLOW_STOP` seconds to end after SIGTERM, running with its
    trap set. Its marker is on the internal disk: a launchd job cannot write on the Mac's external `Development` disk,
    where `tmp_path` is (owner decision O15)."""
    label = f"com.lakehouse.v2-test-reload-{uuid.uuid4().hex[:8]}"
    plist = Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"
    marker = Path.home() / "Library" / "Caches" / f"{label}.ready"
    script = f'trap "/bin/sleep {SLOW_STOP}; exit 0" TERM; : > "{marker}"; while :; do /bin/sleep 0.2; done'
    document = {
        "Label": label,
        "ProgramArguments": ["/bin/sh", "-c", script],
        "RunAtLoad": True,
        "ExitTimeOut": 20,
    }
    plist.parent.mkdir(parents=True, exist_ok=True)
    plist.write_bytes(plistlib.dumps(document))
    assert sys.platform == "darwin"  # the module runs on macOS only; this also tells pyright on the other platforms
    domain = f"gui/{os.getuid()}"
    launchctl = resolve_tool("launchctl")
    subprocess.run([launchctl, "bootstrap", domain, str(plist)], check=True, capture_output=True)  # noqa: S603
    try:
        _running(f"{domain}/{label}")
        _ready(marker)
        yield label, plist, domain
    finally:
        subprocess.run([launchctl, "bootout", domain, str(plist)], capture_output=True)  # noqa: S603
        plist.unlink(missing_ok=True)
        marker.unlink(missing_ok=True)


def _run(shell: str, steps: tuple[str, ...]) -> subprocess.CompletedProcess[str]:
    script = "set -e\n" + "\n".join(steps) + "\n"
    return subprocess.run([shell, "-c", script], capture_output=True, text=True, timeout=120)  # noqa: S603


def test_the_steps_without_the_wait_fail_on_a_job_that_is_still_stopping(agent: tuple[str, Path, str]) -> None:
    """The control: the stop and the load of afb9da44, at once. A test that cannot see this failure cannot prove the
    wait (the review of Task 26, LR-1)."""
    label, plist, domain = agent
    stop, _wait, load = reload_commands(label, plist, stop_seconds=SLOW_STOP, domain=domain)
    done = _run("/bin/bash", (stop, load))
    assert done.returncode != 0 and "Bootstrap failed: 5" in done.stderr, (done.returncode, done.stderr)


@pytest.mark.parametrize("shell", ["/bin/bash", "/bin/zsh"])
def test_the_steps_load_the_new_job_after_launchd_removed_the_old_one(agent: tuple[str, Path, str], shell: str) -> None:
    label, plist, domain = agent
    if shutil.which(shell) is None:
        pytest.skip(f"no {shell}")
    old = _running(f"{domain}/{label}")
    done = _run(shell, reload_commands(label, plist, stop_seconds=SLOW_STOP, domain=domain))
    assert done.returncode == 0, done.stderr
    assert _running(f"{domain}/{label}") != old
