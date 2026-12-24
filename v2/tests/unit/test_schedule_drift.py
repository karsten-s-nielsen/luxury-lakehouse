"""Drift: the installed OS task against the one that the current code renders (local-install spec §7; plan Task 8).

The break this catches: a task definition that an older release installed (the Mac's nightly runs a command without
the wrapper and without the credentials file) and that nothing reports, so the operator never learns that it is
stale. Each backend reports `missing` before an install, `current` after it, and `stale` with the key that changed.
"""

from __future__ import annotations

import plistlib
import subprocess
from pathlib import Path
from typing import Any

import pytest

from lakehouse.schedule.base import TASK_NAME, Drift, ScheduleBackend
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
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake", "TMPDIR": "/inst/tmp"}
CHANGED = {**ENV, "TMPDIR": "/inst/other-tmp"}


class _FakeSystem:
    """The OS tools in one place: the crontab and the Task Scheduler keep what was given; launchd holds a job from its
    `bootstrap` to its `bootout`; the others answer 0."""

    def __init__(self) -> None:
        self.crontab = ""
        self.task: str | None = None
        self.loaded = False

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        tool, args = Path(argv[0]).name, argv[1:]
        out, code = "", 0
        if tool == "crontab" and args == ["-l"]:
            out = self.crontab
        elif tool == "crontab" and args == ["-"]:
            self.crontab = str(kwargs.get("input", ""))
        elif tool == "schtasks" and args[0] == "/Create":
            self.task = Path(args[args.index("/XML") + 1]).read_text(encoding="utf-16")
        elif tool == "schtasks" and args[0] == "/Query":
            out, code = (self.task, 0) if self.task is not None else ("", 1)
        elif tool == "launchctl" and args[0] in ("bootstrap", "bootout"):
            self.loaded = args[0] == "bootstrap"
        elif tool == "launchctl" and args[0] == "print":
            code = 0 if self.loaded else 113  # launchctl: "Could not find service"
        return subprocess.CompletedProcess(argv, code, out, "")


def tool(name: str) -> str:
    """A fixed tool path for the fake system."""
    return f"/usr/bin/{name}"


def _backend(kind: str, tmp_path: Path, system: _FakeSystem, working_dir: Path | None = None) -> ScheduleBackend:
    if kind == "launchd":
        return LaunchdBackend(command=WRAPPED, run=system, tool=tool, home=tmp_path, uid=501, working_dir=working_dir)
    if kind == "systemd":
        return SystemdBackend(command=WRAPPED, run=system, tool=tool, home=tmp_path, working_dir=working_dir)
    if kind == "cron":
        return CronBackend(command=WRAPPED, run=system, tool=tool, system_dir=tmp_path / "cron.d")
    return WindowsBackend(command=WRAPPED, run=system, tool=tool, user="host\\ops", working_dir=working_dir)


# The ids name the backends' managers: the id `windows` would read as the conftest's OS-test marker.
CHANGED_KEY = {
    "launchd": f"{TASK_NAME}.plist:EnvironmentVariables",
    "systemd": f"{TASK_NAME}.service:[Service]Environment",
    "cron": "crontab:line",
    "task_scheduler": f"{TASK_NAME}.xml:arguments",
}


@pytest.mark.parametrize("kind", sorted(CHANGED_KEY))
def test_drift_reports_current_stale_with_keys_and_missing(tmp_path: Path, kind: str) -> None:
    backend = _backend(kind, tmp_path, _FakeSystem())
    assert backend.drift(CRON, system=False, env=ENV) == Drift("missing")
    backend.install(CRON, system=False, env=ENV)
    assert backend.drift(CRON, system=False, env=ENV) == Drift("current")
    stale = backend.drift(CRON, system=False, env=CHANGED)
    assert stale.state == "stale" and CHANGED_KEY[kind] in stale.differing


WORKING_DIR_KEY = {
    "launchd": f"{TASK_NAME}.plist:WorkingDirectory",
    "systemd": f"{TASK_NAME}.service:[Service]WorkingDirectory",
    "task_scheduler": f"{TASK_NAME}.xml:working_directory",
}


@pytest.mark.parametrize("kind", sorted(WORKING_DIR_KEY))
def test_a_task_without_its_working_folder_is_stale(tmp_path: Path, kind: str) -> None:
    """Owner decision O16: a task that an older release installed starts in `/` or `C:\\Windows\\System32`, and
    `doctor` must say so: the definition with the install root as its working folder differs in that key."""
    system = _FakeSystem()
    _backend(kind, tmp_path, system).install(CRON, system=False, env=ENV)
    stale = _backend(kind, tmp_path, system, working_dir=tmp_path / "install").drift(CRON, system=False, env=ENV)
    assert stale.state == "stale" and WORKING_DIR_KEY[kind] in stale.differing


@pytest.mark.parametrize("system", [False, True], ids=["user_mode", "system_mode"])
def test_an_installed_background_plist_is_stale_with_its_key(tmp_path: Path, system: bool) -> None:
    """Owner decision O20: the plist that an older release installed has `ProcessType` `Background`, which makes the
    nightly about 4.7 times as slow. After the deploy `doctor` must say so, with the key, so that the operator runs
    `lakehouse schedule install`. The installed file here differs from the rendered one in that key only."""
    run_as = "ops" if system else None
    backend = LaunchdBackend(
        command=WRAPPED, run=_FakeSystem(), tool=tool, home=tmp_path, uid=501, system_dir=tmp_path / "daemons"
    )
    rendered = backend.render(CRON, system=system, env=ENV, run_as=run_as)
    folder = (tmp_path / "daemons") if system else (tmp_path / "Library" / "LaunchAgents")
    folder.mkdir(parents=True)
    for name, data in rendered.items():
        if name.endswith(".plist"):
            older = plistlib.loads(data)
            older["ProcessType"] = "Background"
            data = plistlib.dumps(older, sort_keys=True)
        (folder / name).write_bytes(data)
    stale = backend.drift(CRON, system=system, env=ENV, run_as=run_as)
    assert stale.state == "stale" and stale.differing == (f"{TASK_NAME}.plist:ProcessType",)
