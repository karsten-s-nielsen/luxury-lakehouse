"""A system-mode task without Python as root (local-install spec §7; plan Task 8; owner decision O12).

The breaks this catches: an install that tries to write `/Library/LaunchDaemons` (or `/etc/systemd/system`,
`/etc/cron.d`, a SYSTEM-level task) as the operator, fails, and leaves the nightly as it was; a staged file that is not
the one the command then puts in place; and a root step that installs a staged file that the operator's account changed
after the render. The operator renders the files into the install's folder; the owner runs the printed commands with
`sudo` (Windows: in an elevated PowerShell). Root checks the SHA-256 of the rendered bytes on a copy that only root can
write, and only then puts it in place (the security review of PR #676).
"""

from __future__ import annotations

import hashlib
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from lakehouse.schedule.base import TASK_NAME, WINDOWS_SCHTASKS, resolve_tool, verified_root_copy, verified_task_step
from lakehouse.schedule.cron import CronBackend
from lakehouse.schedule.launchd import LaunchdBackend
from lakehouse.schedule.systemd import SystemdBackend
from lakehouse.schedule.windows import WindowsBackend
from lakehouse.wrapper.release import SAFE_PATH

WRAPPED = [
    *("/inst/current/.venv/bin/python", SAFE_PATH, "-m", "lakehouse.mask", "--log", "/inst/logs/schedule.log", "--"),
    *("python", SAFE_PATH, "-m", "lakehouse.cli", "run", "--trigger", "schedule"),
]
CRON = "0 3 * * *"
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake"}


def _q(path: Path) -> str:
    return shlex.quote(str(path))


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_system_mode_stages_the_files_and_prints_the_exact_commands(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    daemons = Path("/Library/LaunchDaemons")
    launchd = LaunchdBackend(command=WRAPPED, home=tmp_path / "home", system_dir=daemons)
    steps = launchd.stage_system(CRON, env=ENV, run_as="ops", folder=staged)
    plist, side = staged / f"{TASK_NAME}.plist", staged / f"{TASK_NAME}.cron"
    rendered = launchd.render(CRON, system=True, env=ENV, run_as="ops")
    assert steps.files == (plist, side)
    assert (plist.read_bytes(), side.read_bytes()) == (rendered[plist.name], rendered[side.name])
    shasum = {"group": "wheel", "sha256": "shasum -a 256"}
    assert steps.commands == (
        verified_root_copy(plist, daemons / plist.name, digest=_digest(plist), **shasum),
        verified_root_copy(side, daemons / side.name, digest=_digest(side), **shasum),
        f"sudo launchctl bootout system/{TASK_NAME} || true",
        # bootout returns before launchd removes the job; a bootstrap before that fails (Task 26)
        f"for i in $(seq 1 75); do launchctl print system/{TASK_NAME} >/dev/null 2>&1 || break; sleep 1; done",
        f"sudo launchctl bootstrap system {_q(daemons / plist.name)}",
    )

    units = Path("/etc/systemd/system")
    systemd = SystemdBackend(command=WRAPPED, home=tmp_path / "home", system_dir=units).stage_system(
        CRON, env=ENV, run_as="ops", folder=staged
    )
    sha256sum = {"group": "root", "sha256": "sha256sum"}
    assert systemd.commands == (
        *(verified_root_copy(path, units / path.name, digest=_digest(path), **sha256sum) for path in systemd.files),
        "sudo systemctl daemon-reload",
        f"sudo systemctl enable --now {TASK_NAME}.timer",
    )

    cron_d = Path("/etc/cron.d")
    cron = CronBackend(command=WRAPPED, system_dir=cron_d).stage_system(CRON, env=ENV, run_as="ops", folder=staged)
    entry = staged / TASK_NAME
    assert cron.commands == (verified_root_copy(entry, cron_d / TASK_NAME, digest=_digest(entry), **sha256sum),)
    assert not any("sudo cp" in command for command in (*steps.commands, *systemd.commands, *cron.commands))

    windows = WindowsBackend(command=WRAPPED, user="host\\ops").stage_system(
        CRON, env=ENV, run_as="host\\ops", folder=staged
    )
    xml = staged / f"{TASK_NAME}.xml"
    assert windows.files == (xml,)
    register = f"{WINDOWS_SCHTASKS} /Create /TN {TASK_NAME} /XML $t /F"
    assert windows.commands == (verified_task_step(xml, digest=_digest(xml), register=register),)
    assert WindowsBackend(command=WRAPPED, user="host\\ops").system_removal() == (
        f"{WINDOWS_SCHTASKS} /Delete /TN {TASK_NAME} /F",
    )


def test_a_root_step_installs_the_rendered_bytes_and_leaves_no_copy_behind(tmp_path: Path) -> None:
    """The printed step without its privileges (no `sudo`, no owner change), in a real shell: the rendered bytes reach
    the target; a staged file that changed after the render, or a staged path that names another file (a root-only
    one, under sudo), stops the step before the target, and the step leaves no copy in the temporary folder (review
    R14-S01: a failed step left a copy that all users could read)."""
    tool = "shasum -a 256" if shutil.which("shasum") else "sha256sum" if shutil.which("sha256sum") else None
    if sys.platform == "win32" or tool is None:
        pytest.skip("a POSIX shell with shasum or sha256sum")
    temp = tmp_path / "tmp"
    temp.mkdir()
    env = {**os.environ, "TMPDIR": str(temp)}

    def run(step: str) -> int:
        return subprocess.run(["sh", "-c", step], capture_output=True, check=False, env=env).returncode  # noqa: S603, S607

    staged, target = tmp_path / "staged.plist", tmp_path / "daemons" / "task.plist"
    target.parent.mkdir()
    staged.write_bytes(b"rendered")
    digest = hashlib.sha256(b"rendered").hexdigest()
    step = verified_root_copy(staged, target, digest=digest, group="wheel", sha256=tool, sudo="")
    assert run(step) == 0 and target.read_bytes() == b"rendered" and list(temp.iterdir()) == []
    staged.write_bytes(b"changed by the operator's account")
    assert run(step) != 0 and target.read_bytes() == b"rendered" and list(temp.iterdir()) == []
    secret, fresh = tmp_path / "root-only", tmp_path / "daemons" / "other.plist"
    secret.write_bytes(b"ROOT-ONLY-CONTENT")
    other = verified_root_copy(secret, fresh, digest=digest, group="wheel", sha256=tool, sudo="")
    assert run(other) != 0 and not fresh.exists() and list(temp.iterdir()) == []


def test_an_elevated_windows_step_registers_only_the_rendered_xml(tmp_path: Path) -> None:
    """The printed PowerShell step with a marker in place of `schtasks /Create`, unelevated: the rendered XML is
    registered from a checked copy; a staged XML that changed after the render stops the step before it."""
    if sys.platform != "win32":
        pytest.skip("Windows PowerShell")
    staged, marker = tmp_path / "task.xml", tmp_path / "registered.txt"
    staged.write_bytes(b"<Task/>")
    step = verified_task_step(
        staged, digest=hashlib.sha256(b"<Task/>").hexdigest(), register=f"Set-Content -LiteralPath '{marker}' -Value 1"
    )
    command = [resolve_tool("powershell"), "-NoProfile", "-NonInteractive", "-Command", step]
    assert subprocess.run(command, capture_output=True, check=False).returncode == 0  # noqa: S603
    assert marker.is_file()
    marker.unlink()
    staged.write_bytes(b"<Task>changed</Task>")
    assert subprocess.run(command, capture_output=True, check=False).returncode != 0  # noqa: S603
    assert not marker.exists()
