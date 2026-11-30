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
from lakehouse.services.schedule import last_result_text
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


def unavailable_view(services: Services) -> ScheduleView:
    """The schedule status could not be read (for example the job-control token lacks job access). An empty status
    table and a safe draft, so the Settings page still renders its config section (settings.refresh). The
    optimistic-concurrency version still loads from the lake — a lake read, not the schedule backend — so it fails
    loudly if the lake itself is unreachable."""
    _settings, version = services.settings.load()
    return ScheduleView(table_columns([], SCHEDULE_HEADERS), "", False, int(version))


def schedule_view(services: Services) -> ScheduleView:
    """The status table, the draft and the optimistic-concurrency version, from the services (§4)."""
    status = services.schedule.get()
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
    return ScheduleView(table_columns([row], SCHEDULE_HEADERS), status.cron or "", bool(status.enabled), int(version))
