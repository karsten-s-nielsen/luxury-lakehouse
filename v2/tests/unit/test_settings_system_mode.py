"""The Settings page on a system-mode install (local-install spec §7; plan Task 8).

The breaks this catches: a page that tries to install the system task from the web process (it runs as the operator,
so it cannot write `/Library/LaunchDaemons`) and fails, or that quietly installs a second, user-level task instead; and
a page that saves the schedule but never says that the OS task still runs the old definition.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from lakekit import LakeKit
from runkit import active, save_settings

from lakehouse.config.model import ScheduleConfig
from lakehouse.schedule.base import TASK_NAME
from lakehouse.schedule.launchd import LaunchdBackend
from lakehouse.services.schedule import ScheduleService
from lakehouse.services.settings import SettingsService
from lakehouse.storage.roots import ResolvedRoots
from lakehouse.ui.pages.schedule import schedule_view

WRAPPED = ["/inst/current/.venv/bin/python", "-m", "lakehouse.mask", "--log", "/inst/logs/schedule.log", "--", "python"]
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake"}


def _tool(name: str) -> str:
    return f"/bin/{name}"


def test_the_settings_page_on_a_system_install_saves_reports_stale_and_installs_no_user_task(
    kit: LakeKit, tmp_path: Path
) -> None:
    calls: list[list[str]] = []

    def run(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(argv))
        return subprocess.CompletedProcess(argv, 1, "", "")  # `launchctl print`: no such task is loaded

    home, daemons, staged = tmp_path / "home", tmp_path / "LaunchDaemons", tmp_path / "staged"
    backend = LaunchdBackend(command=WRAPPED, run=run, tool=_tool, home=home, system_dir=daemons, uid=501)
    save_settings(kit.storage, [active("idsse_public")])
    settings = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="env"))
    service = ScheduleService(settings, backend, env=ENV, system=True, run_as="ops", stage_folder=staged)
    service.set(ScheduleConfig(enabled=True, cron="0 3 * * *"), expected_version=settings.load()[1], operator="ops")
    saved = settings.load()[0].schedule
    assert (saved.enabled, saved.cron) == (True, "0 3 * * *")
    assert not (home / "Library" / "LaunchAgents").exists()  # never a second, user-level task
    assert not any("bootstrap" in argv for argv in calls)  # nothing installed from Python
    view = schedule_view(SimpleNamespace(settings=settings, schedule=service))  # type: ignore[arg-type]
    assert "The OS task is missing" in view.drift_note
    assert "sudo launchctl bootstrap system" in view.drift_note
    assert (staged / f"{TASK_NAME}.plist").is_file()
