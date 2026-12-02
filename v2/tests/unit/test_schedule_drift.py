"""Drift: the installed OS task against the one that the current code renders (local-install spec §7; plan Task 8).

The break this catches: a task definition that an older release installed (the Mac's nightly runs a command without
the wrapper and without the credentials file) and that nothing reports, so the operator never learns that it is
stale. Each backend reports `missing` before an install, `current` after it, and `stale` with the key that changed.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest

from lakehouse.schedule.base import TASK_NAME, Drift, ScheduleBackend
from lakehouse.schedule.cron import CronBackend
from lakehouse.schedule.launchd import LaunchdBackend
from lakehouse.schedule.systemd import SystemdBackend
from lakehouse.schedule.windows import WindowsBackend

WRAPPED = [
    *("/inst/current/.venv/bin/python", "-m", "lakehouse.mask", "--log", "/inst/logs/schedule.log", "--"),
    *("python", "-m", "lakehouse.cli", "run", "--trigger", "schedule"),
]
CRON = "0 3 * * *"
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake", "TMPDIR": "/inst/tmp"}
CHANGED = {**ENV, "TMPDIR": "/inst/other-tmp"}


class _FakeSystem:
    """The OS tools in one place: the crontab and the Task Scheduler keep what was given; the others answer 0."""

    def __init__(self) -> None:
        self.crontab = ""
        self.task: str | None = None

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
        return subprocess.CompletedProcess(argv, code, out, "")


def tool(name: str) -> str:
    """A fixed tool path for the fake system."""
    return f"/usr/bin/{name}"


def _backend(kind: str, tmp_path: Path, system: _FakeSystem) -> ScheduleBackend:
    if kind == "launchd":
        return LaunchdBackend(command=WRAPPED, run=system, tool=tool, home=tmp_path, uid=501)
    if kind == "systemd":
        return SystemdBackend(command=WRAPPED, run=system, tool=tool, home=tmp_path)
    if kind == "cron":
        return CronBackend(command=WRAPPED, run=system, tool=tool, system_dir=tmp_path / "cron.d")
    return WindowsBackend(command=WRAPPED, run=system, tool=tool, user="host\\ops")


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
