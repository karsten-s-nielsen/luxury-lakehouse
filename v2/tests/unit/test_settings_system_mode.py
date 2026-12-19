"""The Settings page on a system-mode install (local-install spec §7; plan Task 8; owner decision O19, plan Task 28).

The breaks this catches: a page that tries to install the system task from the web process as the operator and fails,
or that quietly installs a second, user-level task instead; a page that saves the schedule but never says that the OS
task still runs the old definition; and, on macOS, a page that does not apply the saved schedule through the root
helper at once, or hides launchd's error or the one setup command.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from helperkit import BROKEN, HelperWorld, launchctl
from lakekit import LakeKit
from runkit import active, save_settings

from lakehouse.config.model import ScheduleConfig
from lakehouse.schedule.base import TASK_NAME
from lakehouse.schedule.launchd import LaunchdBackend
from lakehouse.schedule.roothelper import HELPER_PATH, setup_hint
from lakehouse.schedule.systemd import SystemdBackend
from lakehouse.services.schedule import ScheduleSaved, ScheduleService
from lakehouse.services.settings import SettingsService
from lakehouse.storage.roots import ResolvedRoots
from lakehouse.ui.actions import ACTION_OUTCOMES
from lakehouse.ui.pages.schedule import schedule_view

WRAPPED = ["/inst/current/.venv/bin/python", "-m", "lakehouse.mask", "--log", "/inst/logs/schedule.log", "--", "python"]
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake"}
CRON = "0 3 * * *"


def _tool(name: str) -> str:
    return f"/bin/{name}"


def _macos(kit: LakeKit, tmp_path: Path, world: HelperWorld) -> tuple[ScheduleService, SettingsService, Path]:
    home, daemons = tmp_path / "home", tmp_path / "LaunchDaemons"
    backend = LaunchdBackend(
        command=WRAPPED, run=launchctl(loaded=False), tool=_tool, home=home, system_dir=daemons, uid=501
    )
    save_settings(kit.storage, [active("idsse_public")])
    settings = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="env"))
    service = ScheduleService(settings, backend, env=ENV, system=True, run_as="ops", helper=world.helper())
    return service, settings, home


def _save(service: ScheduleService, settings: SettingsService, *, enabled: bool = True) -> ScheduleSaved:
    cfg = ScheduleConfig(enabled=enabled, cron=CRON)
    return service.set(cfg, expected_version=settings.load()[1], operator="ops")


def _notice(result: ScheduleSaved) -> str:
    return ACTION_OUTCOMES["on_save_schedule"](SimpleNamespace(), result)


def test_the_settings_page_on_macos_applies_the_saved_schedule_through_the_root_helper(
    kit: LakeKit, tmp_path: Path
) -> None:
    world = HelperWorld()
    service, settings, home = _macos(kit, tmp_path, world)
    saved = _save(service, settings)
    assert (settings.load()[0].schedule.enabled, settings.load()[0].schedule.cron) == (True, CRON)
    assert saved.applied is not None and saved.applied.state == "applied"
    [(argv, plist)] = world.runs()
    assert argv == ["/usr/bin/sudo", "-n", str(HELPER_PATH), "install", TASK_NAME, CRON] and plist is not None
    assert b"<key>UserName</key>" in plist
    assert not (home / "Library" / "LaunchAgents").exists()  # never a second, user-level task
    assert "launchd loaded" in _notice(saved)
    (tmp_path / "LaunchDaemons").mkdir()
    (tmp_path / "LaunchDaemons" / f"{TASK_NAME}.plist").write_bytes(plist)  # what the helper installed
    off = _save(service, settings, enabled=False)
    assert off.applied is not None and world.runs()[-1][0][3:] == ["remove", TASK_NAME]


def test_the_settings_page_on_macos_shows_launchds_error(kit: LakeKit, tmp_path: Path) -> None:
    world = HelperWorld()
    world.answer = (5, "", "Bootstrap failed: 5: Input/output error\n")
    service, settings, _home = _macos(kit, tmp_path, world)
    saved = _save(service, settings)
    assert saved.applied is not None and saved.applied.state == "stale"
    assert "Bootstrap failed: 5: Input/output error" in _notice(saved)


def test_the_settings_page_on_macos_without_the_helper_shows_the_setup_command(kit: LakeKit, tmp_path: Path) -> None:
    world = HelperWorld()
    next(change for case, change, _ in BROKEN if case == "no helper")(world)
    service, settings, _home = _macos(kit, tmp_path, world)
    saved = _save(service, settings)
    assert saved.applied is not None and (saved.applied.state, saved.applied.setup) == ("stale", setup_hint(None))
    assert world.runs() == [] and setup_hint(None) in _notice(saved)
    view = schedule_view(SimpleNamespace(settings=settings, schedule=service))  # type: ignore[arg-type]
    assert "The OS task is missing" in view.drift_note and setup_hint(None) in view.drift_note
    assert "sudo" not in view.drift_note  # never the long root steps on macOS


def test_the_settings_page_on_a_systemd_system_install_saves_reports_stale_and_installs_nothing(
    kit: LakeKit, tmp_path: Path
) -> None:
    calls: list[list[str]] = []

    def run(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(argv))
        return subprocess.CompletedProcess(argv, 1, "", "")

    home, units, staged = tmp_path / "home", tmp_path / "units", tmp_path / "staged"
    backend = SystemdBackend(command=WRAPPED, run=run, tool=_tool, home=home, system_dir=units)
    save_settings(kit.storage, [active("idsse_public")])
    settings = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="env"))
    service = ScheduleService(settings, backend, env=ENV, system=True, run_as="ops", stage_folder=staged)
    saved = _save(service, settings)
    assert saved.applied is None and _notice(saved) == "the schedule is saved"
    assert not (home / ".config").exists() and not any("enable" in argv for argv in calls)
    view = schedule_view(SimpleNamespace(settings=settings, schedule=service))  # type: ignore[arg-type]
    assert "The OS task is missing" in view.drift_note
    assert "sudo systemctl enable --now" in view.drift_note
    assert (staged / f"{TASK_NAME}.timer").is_file()
