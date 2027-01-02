"""The schedule status + edit logic (spec §17.5, §18, §19; audit F8): the one schedule for all active data sources,
off by default, with the backend, whether it is installed, the cron and the next run.

Audit F8 folded the schedule into the Settings page (`settings.py`) as a section. This module is therefore a helper
(no `page`/`CONFIG`): it gives the view of the schedule, and `settings.refresh` writes that view to the state of the
page. A helper writes no state of a page: Taipy binds a state name in the module of the function that writes it
(`taipy/gui/state.py`, `_set_context`), and a module with no page has no context of its own, so its write lands in
the context that is current, which is the shell's on a navigation. The schedule edit controls + actions live on the
Settings page.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from lakehouse.formats import utc_text
from lakehouse.services.schedule import ScheduleState, last_result_text
from lakehouse.ui.template import table_columns

if TYPE_CHECKING:
    from lakehouse.ui.shell import Services

__all__ = ["SCHEDULE_HEADERS", "ScheduleView", "schedule_view", "unavailable_view"]

SCHEDULE_HEADERS = ("Backend", "State", "Installed", "Cron", "Next run", "Last result")


@dataclass(frozen=True)
class ScheduleView:
    """What the Schedule section shows: the status table, the draft (the cron and whether the schedule is on), and the
    version of the saved config that the schedule actions check (optimistic concurrency)."""

    rows: dict[str, list[str]]
    cron: str
    enabled: bool
    version: int
    #: Why the OS task is not current, and the exact commands of a system-mode install, or on macOS the one setup
    #: command of the root helper (local-install spec §7, owner decision O19).
    drift_note: str = ""


def _drift_note(state: ScheduleState) -> str:
    """The OS task against the saved schedule, in words. A system-mode task needs an administrator: the note gives the
    exact commands (the web process runs as the operator and cannot install it). On macOS the root helper applies it
    when the schedule is saved; without a healthy helper the note gives the one setup command (O19)."""
    drift = state.drift
    if drift is None or drift.state == "current":
        return ""
    what = "missing" if drift.state == "missing" else f"stale ({', '.join(drift.differing)})"
    if state.setup is not None:
        return (
            f"The OS task is {what}. The root helper of this Mac is not set up, so saving the schedule cannot apply "
            f"it. On the workstation, run: {state.setup}"
        )
    if state.commands:
        lines = "\n".join(state.commands)
        return (
            f"The OS task is {what}. This is a system-mode install: an administrator runs these commands to make it "
            f"match the saved schedule:\n\n```\n{lines}\n```"
        )
    return f"The OS task is {what}: save the schedule again to install it."


def unavailable_view(services: Services) -> ScheduleView:
    """The schedule status could not be read (for example the job-control token lacks job access). An empty status
    table, so the Settings page still renders its config section (settings.refresh). The draft is the saved setting, so
    each button sends what the operator asked for. The setting and its version load from the lake, not from the
    schedule backend, so this fails loudly if the lake itself is unreachable."""
    saved, version = services.settings.load()
    return ScheduleView(
        table_columns([], SCHEDULE_HEADERS), saved.schedule.cron or "", saved.schedule.enabled, int(version)
    )


def schedule_view(services: Services) -> ScheduleView:
    """The status table, the draft, the optimistic-concurrency version and the drift note, from the services (§4)."""
    state = services.schedule.state()
    status = state.status
    state_label = "on" if status.enabled else "off"
    installed = "installed" if status.installed else "not installed"
    cron = status.cron or "—"
    next_run = "—" if status.next_run is None else utc_text(status.next_run)
    last = last_result_text(status)  # words, not the raw code of the backend
    row = {
        "Backend": status.backend,
        "State": state_label,
        "Installed": installed,
        "Cron": cron,
        "Next run": next_run,
        "Last result": last,
    }
    _settings, version = services.settings.load()
    return ScheduleView(
        table_columns([row], SCHEDULE_HEADERS),
        status.cron or "",
        bool(status.enabled),
        int(version),
        _drift_note(state),
    )
