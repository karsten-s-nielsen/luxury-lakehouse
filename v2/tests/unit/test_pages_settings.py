"""The Settings page as a bound Taipy page (page-binding PB4; audit F8): the schedule section (folded in from its own
page) plus the read-only config view. `settings` owns `draft_cron`, `draft_enabled` and `schedule_version` (the exact
names `_collect` reads for the schedule actions); `schedule.schedule_view` (a helper) gives the status and the draft,
and `settings.refresh` writes that, the read-only config texts and the history to the state of the page."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from lakehouse.errors import HttpStatusError, NoAnswerError
from lakehouse.runs.run import EXIT_CODES
from lakehouse.ui.pages import schedule, settings
from lakehouse.ui.template import Prose, Section, Table, Text, action_names, iter_elements


def _cells(columns: dict[str, list[str]]) -> list[str]:
    return [cell for column in columns.values() for cell in column]


def _schedule_services(
    *,
    enabled: bool,
    cron: str | None,
    version: int,
    next_run: datetime | None = None,
    backend: str = "cron",
    last_result: str | None = "ok",
) -> Any:
    status = SimpleNamespace(
        backend=backend, enabled=enabled, installed=True, cron=cron, next_run=next_run, last_result=last_result
    )

    class _Schedule:
        def get(self) -> Any:
            return status

        def state(self) -> Any:
            return SimpleNamespace(status=status, drift=None, commands=())

    class _Settings:
        def load(self) -> tuple[Any, int]:
            return (SimpleNamespace(), version)

    return SimpleNamespace(schedule=_Schedule(), settings=_Settings())


def test_the_schedule_helper_gives_the_status_and_the_draft() -> None:
    view = schedule.schedule_view(_schedule_services(enabled=True, cron="@daily", version=7))
    cells = _cells(view.rows)
    assert any("@daily" in c for c in cells) and "on" in cells
    assert (view.cron, view.enabled) == ("@daily", True)
    assert view.version == 7  # the optimistic-concurrency version for the save


def test_the_settings_page_writes_the_schedule_to_its_own_state() -> None:
    """Taipy binds a state name in the module that writes it, so the page module writes the four names of its
    schedule, and the helper writes none (`test_a_module_with_no_page_writes_only_the_names_of_the_shell`)."""
    state = SimpleNamespace()
    services = _full_settings_services(version=7)
    services.schedule = _schedule_services(enabled=True, cron="@daily", version=7).schedule
    settings.refresh(state, services)
    assert any("@daily" in cell for cell in _cells(state.schedule_rows))
    assert (state.draft_cron, state.draft_enabled, state.schedule_version) == ("@daily", True, 7)
    assert state.schedule_status_note == ""


def test_settings_defaults_and_actions() -> None:
    assert settings.draft_cron == "" and settings.draft_enabled is False and settings.schedule_version == 0
    # the schedule actions fold onto the Settings page (audit F8), in first-seen order.
    assert action_names(settings.CONFIG) == (
        "on_save_schedule",
        "on_pause_schedule",
        "on_resume_schedule",
        "on_run_now",
    )


def _full_settings_services(version: int) -> Any:
    settings_obj = SimpleNamespace(
        modules=[SimpleNamespace(active=True), SimpleNamespace(active=False)],
        retention=SimpleNamespace(version_days=30, snapshot_days=7),
        caps=SimpleNamespace(threads=4, memory_limit="8GB"),
        checkpoint=SimpleNamespace(minutes=10, matches=50, grace_minutes=5, move_batch=100),
        maintenance=SimpleNamespace(merge_budget_seconds=60),
        raw_archive=True,
        auto_accept_recommended=False,
        schedule=SimpleNamespace(enabled=True, cron="0 3 * * *"),
    )
    roots = SimpleNamespace(
        lake=SimpleNamespace(local_path=Path("/lake"), hf_bucket=None),
        restricted=SimpleNamespace(local_path=Path("/restricted"), hf_bucket=None),
    )
    resolved = SimpleNamespace(roots=roots, source="cli")
    status = SimpleNamespace(
        backend="cron", enabled=False, installed=True, cron="@daily", next_run=None, last_result="ok"
    )
    history = [
        SimpleNamespace(version=1, saved_by="ops", saved_at=datetime(2026, 10, 28, tzinfo=UTC), changes=["init"])
    ]

    class _Settings:
        def load(self) -> tuple[Any, int]:
            return (settings_obj, version)

        def storage_roots(self) -> Any:
            return resolved

        def history(self, limit: int = 10) -> list[Any]:
            return history

    class _Schedule:
        def get(self) -> Any:
            return status

        def state(self) -> Any:
            return SimpleNamespace(status=status, drift=None, commands=())

    return SimpleNamespace(settings=_Settings(), schedule=_Schedule())


def test_settings_refresh_fills_schedule_and_config() -> None:
    state = SimpleNamespace()
    settings.refresh(state, _full_settings_services(version=3))
    assert any("@daily" in c for c in _cells(state.schedule_rows))  # the schedule section
    assert state.schedule_version == 3
    assert "Config version **3**" in state.cfg_prose  # the read-only config prose
    assert any("init" in c for c in _cells(state.cfg_history_rows))  # the config history


def test_settings_page_builds() -> None:
    from taipy.gui import Markdown  # pyright: ignore[reportMissingTypeStubs]

    assert isinstance(settings.page, Markdown)


# --- one pattern on every page (telemetry spec C9.7, O9) --------------------------------------------------------------


def test_each_title_of_the_settings_page_is_a_section_title() -> None:
    """Spec C9.7: the page wrote "## Where the lake lives", "## Retention and compute" and "## Recent config
    changes" as Markdown inside one text value. Each is the title of a `Section` now."""
    sections = [part for part in settings.CONFIG.body if isinstance(part, Section)]
    assert [part.subtitle for part in sections] == [
        "Schedule",
        "Where the lake lives",
        "Retention and compute",
        "Recent config changes",
    ]
    assert [[getattr(item, "var", "") for item in part.items] for part in sections[1:]] == [
        ["cfg_roots"],
        ["cfg_retention"],
        ["cfg_history_rows"],
    ]
    assert isinstance(sections[1].items[0], Text) and isinstance(sections[3].items[0], Table)
    for name in ("cfg_prose", "cfg_roots", "cfg_retention"):
        assert getattr(settings, name) == "", name  # declared at module scope, and empty before a refresh

    state = SimpleNamespace()
    settings.refresh(state, _full_settings_services(version=3))
    assert state.cfg_prose == "Config version **3**, 1 of 2 sources active."
    assert state.cfg_roots.splitlines() == [
        "Resolved from the --lake option.",
        "",
        f"- Lake root: `{Path('/lake')}`",
        f"- Restricted root: `{Path('/restricted')}`",
    ]
    retention = state.cfg_retention.splitlines()
    assert retention[0] == "- Keep run-end versions 30 days, snapshots 7 days."
    assert retention[1] == "- DuckDB 4 threads, 8GB memory."
    assert len(retention) == 5 and all(line.startswith("- ") for line in retention)
    for name in ("cfg_prose", "cfg_roots", "cfg_retention"):
        assert "#" not in getattr(state, name), name


def test_the_settings_times_have_the_one_form_of_a_time() -> None:
    """Spec O9: the config history had "2026-10-28 00:00" and the schedule "2026-10-29 03:00": the hour of a zone
    that the page did not name."""
    state = SimpleNamespace()
    settings.refresh(state, _full_settings_services(version=3))
    assert state.cfg_history_rows["When"] == ["2026-10-28 00:00 UTC"]
    local = datetime(2026, 10, 29, 3, 0, tzinfo=timezone(timedelta(hours=-4)))  # the next run, in the local zone
    planned = schedule.schedule_view(_schedule_services(enabled=True, cron="0 3 * * *", version=1, next_run=local))
    assert planned.rows["Next run"] == ["2026-10-29 07:00 UTC"]
    unplanned = schedule.schedule_view(_schedule_services(enabled=False, cron=None, version=1))
    assert unplanned.rows["Next run"] == ["—"]  # no next run: the cell says so, as before


def _refreshed_with(error: Exception) -> Any:
    """The state of the Settings page after the read of the schedule status failed with `error`."""

    def state_of_the_schedule() -> Any:
        raise error

    services = _full_settings_services(version=3)
    services.schedule = SimpleNamespace(state=state_of_the_schedule)
    state = SimpleNamespace()
    settings.refresh(state, services)
    return state


def test_a_missing_answer_of_the_schedule_does_not_blame_the_token() -> None:
    """T9 (Hub client limits spec D7). With no answer of the Hub, the page says so and keeps the rest. The draft holds
    the saved setting, so a button of the section sends what the operator asked for. The break: an empty draft, which
    a later "Save schedule" writes over the saved schedule."""
    state = _refreshed_with(NoAnswerError("scheduled job s1: status: ReadTimeout"))
    assert state.schedule_status_note == (
        "> **Schedule status unavailable.** Hugging Face gave no answer. The saved settings below are complete. Load "
        "the page again in a few minutes."
    )
    assert (state.draft_cron, state.draft_enabled, state.schedule_version) == ("0 3 * * *", True, 3)
    assert "1 of 2 sources active" in state.cfg_prose


def test_the_unavailable_note_shows_the_error_text_as_it_is_written() -> None:
    """Spec O11: the error text of the schedule backend holds a name from outside (a job, a URL). The note is a
    Markdown quote, so the text is made inert."""
    note: str = _refreshed_with(HttpStatusError(403, "https://hf.example/jobs/my_job_*1*")).schedule_status_note
    assert note.startswith(
        "> **Schedule status unavailable** (HTTP 403 from https://hf.example/jobs/my\\_job\\_\\*1\\*)."
    )
    assert "`LAKEHOUSE_HF_JOBS_TOKEN`" in note  # the fixed words of the note keep their marks


def test_the_schedule_says_its_last_result_in_words_and_the_section_explains_it() -> None:
    """The owner's decision after the A/B review (CALT-AM1-IMPL-A-03): the "Last result" cell showed the raw exit code
    of the nightly start (`2`), which an operator cannot read with no outside knowledge. The cell gives words, and the
    text of the Schedule section says what each exit code of `lakehouse run` means."""
    services = _schedule_services(enabled=True, cron="0 3 * * *", version=1, backend="launchd", last_result="2")
    assert schedule.schedule_view(services).rows["Last result"] == ["failed (exit 2)"]
    [section] = [
        part
        for part in iter_elements(settings.CONFIG.body)
        if isinstance(part, Section) and part.subtitle == "Schedule"
    ]
    help_text = " ".join(part.markdown for part in section.items if isinstance(part, Prose))
    assert "Last result" in help_text
    # the codes that the text explains are those of the CLI: a run gives 0, 1 or 3, a command that cannot run gives 2
    assert EXIT_CODES == {"ok": 0, "failed": 1, "skipped": 3}
    for code in ("exit 1", "exit 2", "exit 3"):
        assert code in help_text, code
    # `cli.main` gives 2 for an error of the whole command, also after the run wrote some of its work, so the text
    # says what 2 means and claims nothing about what was ingested (reviewer A, round 2, C8)
    assert "exit 2: the command could not run as given" in help_text
    assert "ingested" not in help_text
