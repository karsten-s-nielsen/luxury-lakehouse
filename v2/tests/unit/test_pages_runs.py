"""The Runs page as a bound Taipy page (page-binding PB6; audit F6): the run history, a non-blocking Run now, and the
run-detail drill-down — the selected run's steps, spend, dependencies and logs. The log view folds in the former Logs
page: `refresh` selects the latest run and caches its records; `on_log_filter` re-filters the cache client-side; and
`on_pick_run` reloads the detail for a newly picked run."""

from __future__ import annotations

import ast
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from lakekit import LakeKit
from pagekit import SpendReads, run_row
from workflowkit import publish_release_before

from lakehouse.observability import DependencyView, JobSpend, LogRecord
from lakehouse.runs.run import RunCounts
from lakehouse.services.runs import LocalRunTrigger, RunService, RunSummary
from lakehouse.ui.pages import runs
from lakehouse.ui.pages._monitoring_data import DBT_MODELS_TITLE, STEP_HEADERS, STEPS_NOTE
from lakehouse.ui.template import Prose, Section, Table, action_names, iter_elements

_NOW = datetime(2026, 10, 28, 9, 0, tzinfo=UTC)


def _cells(columns: dict[str, list[str]]) -> list[str]:
    return [cell for column in columns.values() for cell in column]


def _log(level: str, msg: str) -> LogRecord:
    return LogRecord(
        ts="2026-10-28T09:00:00",
        level=level,
        logger="lakehouse.run",
        msg=msg,
        trace_id=None,
        span_id=None,
        visibility="public",
        extra={},
    )


class _Runs(SpendReads):
    def __init__(self, logs: list[LogRecord], *, jobs: JobSpend | None = None) -> None:
        super().__init__(jobs)
        self._logs = logs

    def history(self, limit: int = 500) -> list[RunSummary]:
        return [RunSummary("r1", "schedule", "ok", _NOW, _NOW, RunCounts(), 0)]

    def unfolded_failures(self) -> int:
        return 0

    def task_rows(self, run_id: str) -> list[Any]:
        return []

    def dependency(self, run_id: str) -> DependencyView:
        return DependencyView(run_edges=[], dbt_edges=[], note=None)

    def logs(self, run_id: str, *, limit: int = 200, level: str | None = None, text: str | None = None) -> list[Any]:
        return self._logs


def _services(logs: list[LogRecord]) -> Any:
    return SimpleNamespace(runs=_Runs(logs))


def _state() -> Any:
    return SimpleNamespace(runs_selected="", runs_log_level="", runs_log_text="")


def test_runs_defaults() -> None:
    from lakehouse.ui import filter_state

    # the sidebar Run selector binds the shared default scope (the sidebar binds no page module), not pages/runs.py
    assert filter_state.runs_selected == "" and filter_state.runs_run_lov == [] and not hasattr(runs, "runs_selected")
    assert runs.runs_log_level == ""
    assert action_names(runs.CONFIG) == ("on_run_now",)  # only the Run now button, derived from the Button


def test_runs_refresh_selects_latest_and_fills_logs() -> None:
    state = _state()
    runs.refresh(state, _services([_log("INFO", "started run"), _log("ERROR", "write failed")]))
    assert state.runs_selected == "r1" and state.runs_has_detail is True  # defaults to the latest run
    cells = _cells(state.runs_logs_rows)
    assert any("write failed" in c for c in cells) and any("started run" in c for c in cells)


def test_runs_history_shows_duration_not_end_time() -> None:
    """The history table shows how long each run took (wall-clock), not an end clock time; a still-running run reads
    "in flight"."""
    from datetime import timedelta

    class _Hist(_Runs):
        def history(self, limit: int = 500) -> list[RunSummary]:
            done = RunSummary("r1", "schedule", "ok", _NOW, _NOW + timedelta(seconds=83), RunCounts(), 0)
            flight = RunSummary("r2", "button", "running", _NOW, None, RunCounts(), 0)
            return [done, flight]

        def progress(self, run_id: str) -> Any:  # the in-flight run drives the progress line
            return SimpleNamespace(module_id="statsbomb", step="fetch", done=1, total=3)

    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=_Hist([]))))
    assert "Duration" in state.runs_rows and "Ended" not in state.runs_rows
    cells = _cells(state.runs_rows)
    assert "83.0 s" in cells  # 83 s of wall-clock time, stated as a duration in the one form of a duration
    assert "in flight" in cells  # the still-running run


def test_an_interrupted_run_is_not_shown_in_flight() -> None:
    """A killed job has no end time and it is not running. The page gives it its own duration text and no progress
    line, and the page says what the status means (telemetry spec B10)."""

    class _Hist(_Runs):
        def history(self, limit: int = 500) -> list[RunSummary]:
            return [RunSummary("r3", "schedule", "interrupted", _NOW, None, RunCounts(), 0)]

        def progress(self, run_id: str) -> Any:
            raise AssertionError("an interrupted run is not in flight: it has no progress line")

    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=_Hist([]))))
    cells = _cells(state.runs_rows)
    assert "interrupted" in cells and "in flight" not in cells
    assert "not known" in cells  # the duration: the job stopped before it wrote its end
    assert state.runs_progress == ""
    [prose] = [part.markdown for part in runs.CONFIG.body if isinstance(part, Prose)][:1]
    assert "interrupted" in prose and "stopped before it ended" in prose  # the status is explained on the page


def test_runs_on_log_filter_filters_cache() -> None:
    state = _state()
    runs.refresh(state, _services([_log("INFO", "started run"), _log("ERROR", "write failed")]))
    state.runs_log_level = "ERROR"
    runs.on_log_filter(state, None, "ERROR")  # the shared (state, services, value) handler shape
    cells = _cells(state.runs_logs_rows)
    assert any("write failed" in c for c in cells)  # the ERROR row
    assert all("started run" not in c for c in cells)  # the INFO row filtered out


def test_runs_on_pick_run_reloads_detail() -> None:
    state = _state()
    runs.on_pick_run(state, _services([_log("INFO", "hello")]), "r1")
    assert state.runs_selected == "r1"
    assert any("hello" in c for c in _cells(state.runs_logs_rows))


def test_runs_page_builds() -> None:
    from taipy.gui import Markdown  # pyright: ignore[reportMissingTypeStubs]

    assert isinstance(runs.page, Markdown)


# --- one pattern on every page (telemetry spec C9.7, O9, O11) ---------------------------------------------------------


def _section(title: str) -> Section:
    [found] = [part for part in iter_elements(runs.CONFIG.body) if isinstance(part, Section) and part.subtitle == title]
    return found


def test_a_run_has_the_one_form_of_a_time_and_of_a_duration() -> None:
    """Spec O9. The page had "2026-10-28 04:00" for this run (the hour of the zone of the lake session, with no zone
    named) and "9m 36s"."""
    eastern = datetime(2026, 10, 28, 4, 0, tzinfo=timezone(timedelta(hours=-5)))  # 09:00 UTC

    class _Hist(_Runs):
        def history(self, limit: int = 500) -> list[RunSummary]:
            return [RunSummary("r1", "schedule", "ok", eastern, eastern + timedelta(seconds=576), RunCounts(), 0)]

    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=_Hist([]))))
    assert state.runs_rows["Started"] == ["2026-10-28 09:00 UTC"]
    assert state.runs_rows["Duration"] == ["9.6 min"]
    assert state.runs_run_lov == [("r1", "2026-10-28 09:00 UTC · ok")]  # the label of the Run selector
    assert state.runs_detail_header.splitlines()[0] == "Started 2026-10-28 09:00 UTC."


def test_each_title_of_the_run_detail_is_a_section_title() -> None:
    """Spec C9.7: the page wrote "## Run detail", "### Steps" and "### Layer dependencies" as Markdown inside its
    text values. Each is the title of a `Section` of the template now, and no text of the page holds a heading."""
    detail = _section("Run detail")
    assert detail in runs.CONFIG.body
    inner = [(part.subtitle, part.render_var) for part in detail.items if isinstance(part, Section)]
    assert inner == [("Steps", "runs_has_detail"), ("Layer dependencies", "runs_has_detail")]  # hidden with no run
    assert [getattr(item, "var", "") for item in detail.items][:1] == ["runs_detail_header"]
    steps = _section("Steps")
    assert [type(item).__name__ for item in steps.items] == ["Prose", "Table"]
    assert [item.markdown for item in steps.items if isinstance(item, Prose)] == [STEPS_NOTE]
    deps = _section("Layer dependencies")
    assert [getattr(item, "var", "") for item in deps.items] == ["runs_detail_summary", "", "runs_detail_note"]
    # the label of the dbt table is the title of a nested section (the owner's 1:B; reviewer A, CALT-AM1-IMPL-A-C1)
    dbt = _section(DBT_MODELS_TITLE)
    assert dbt in deps.items and [getattr(item, "var", "") for item in dbt.items] == ["runs_detail_dbt"]
    state = _state()
    runs.refresh(state, _services([]))
    for name in ("runs_progress", "runs_detail_header", "runs_detail_summary", "runs_detail_note"):
        assert "#" not in getattr(state, name), name


def test_the_logs_section_holds_its_filters_and_the_log_table() -> None:
    """The Logs section held the two filters, and the log table stood under its frame, outside it (seen in the
    screenshots of telemetry plan Task 37). A section holds what it is about, as Steps and Layer dependencies do: the
    filters and the lines that they filter."""
    logs = _section("Logs")
    assert [getattr(item, "var", "") for item in logs.items] == ["runs_log_level", "runs_log_text", "runs_logs_rows"]
    table = logs.items[-1]
    assert isinstance(table, Table) and table.render_var == "runs_has_detail"  # no table on a lake with no run
    assert table not in runs.CONFIG.body


def test_the_runs_tables_mark_their_state_column() -> None:
    """Spec C9.7: the Status column of the run history and the State column of the step table get the marks of a
    state, as the tables of the Workflows page."""
    tables = {part.var: part for part in iter_elements(runs.CONFIG.body) if isinstance(part, Table)}
    assert tables["runs_rows"].cell_kinds == (("Status", "state"),)
    assert tables["runs_detail_steps"].cell_kinds == (("State", "state"),)
    assert "State" in STEP_HEADERS
    assert tables["runs_detail_dbt"].cell_kinds == () and tables["runs_logs_rows"].cell_kinds == ()


def test_the_spend_line_is_a_plain_paragraph() -> None:
    """The spend line was a paragraph in bold: a label made with emphasis (spec C9.6; section 20.4, item 7)."""
    state = _state()
    runs.refresh(state, _services([]))
    assert state.runs_detail_header == "Started 2026-10-28 09:00 UTC.\n\nSpend: not available for this run"

    class _Priced(_Runs):
        def task_rows(self, run_id: str) -> list[Any]:
            return [run_row()]

    runs.refresh(state, cast("Any", SimpleNamespace(runs=_Priced([]))))
    assert state.runs_detail_header == (
        "Started 2026-10-28 09:00 UTC.\n\nSpend: est. 0.0200 USD at 2026-10-26 rates (process time)"
    )
    assert state.runs_detail_steps["Duration"] == ["12.5 s"]


def test_text_from_the_lake_shows_as_it_is_written() -> None:
    """Spec O11: a text of the page is Markdown, and these texts come from the run object of the lake."""

    class _Marked(_Runs):
        def task_rows(self, run_id: str) -> list[Any]:
            return [run_row(cost_usd=None, cost_error="no rate for *cpu_x*")]

        def dependency(self, run_id: str) -> DependencyView:
            return DependencyView(
                run_edges=[("bronze", "silver_*x*")], dbt_edges=[], note="built with _dbt_ 1.2 <beta>"
            )

    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=_Marked([]))))
    assert state.runs_detail_header.splitlines()[-1] == "Spend: not available — no rate for \\*cpu\\_x\\*"
    assert "Run layers: bronze → silver\\_\\*x\\*" in state.runs_detail_summary.splitlines()
    assert state.runs_detail_note == "> built with \\_dbt\\_ 1.2 \\<beta\\>"


def test_the_progress_line_shows_a_step_name_as_it_is_written() -> None:
    class _Flight(_Runs):
        def history(self, limit: int = 500) -> list[RunSummary]:
            return [RunSummary("r2", "button", "running", _NOW, None, RunCounts(), 0)]

        def progress(self, run_id: str) -> Any:
            return SimpleNamespace(module_id="idsse_public", step="parse *all*", done=1, total=None)

    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=_Flight([]))))
    assert state.runs_progress == "**In flight:** idsse\\_public — parse \\*all\\* (1 of ?)\n"


# --- the Reason cell of a run whose reason comes from `ops_errors` (local-install spec §6.4, O20) --------------------

#: The form of the error row of the nightly of 2026-12-22 as the run stored it: the match key, the bronze path,
#: DuckDB's text. The match key and the file name are not the real ones.
_MATCH_KEY = "1111111111111111111"
_BRONZE_PATH = (
    "/Volumes/Development/lakehouse/lake/data/main/gradientsports_matches/"
    "ducklake-00000000-0000-7000-8000-000000000001.parquet"
)
_STORED_REASON = (
    f"compute_failed: line_breaking: match_key={_MATCH_KEY} failed: IOException: IO Error: Cannot open file "
    f'"{_BRONZE_PATH}": Interrupted system call'
)


def _reason_cell(run: RunSummary) -> str:
    class _One(_Runs):
        def history(self, limit: int = 500) -> list[RunSummary]:
            return [run]

    state = _state()
    runs.refresh(state, _services_of(_One([])))
    [cell] = state.runs_rows["Reason"]
    return cell


def _services_of(service: _Runs) -> Any:
    return SimpleNamespace(runs=service)


def _failed(reason: str | None, kind: str | None, errors: int) -> RunSummary:
    return RunSummary("r1", "schedule", "failed", _NOW, _NOW, RunCounts(), errors, reason, reason_kind=kind)


@pytest.mark.parametrize(
    ("run", "secrets"),
    [
        (
            _failed(_STORED_REASON, "compute_failed", 1),
            (_MATCH_KEY, _BRONZE_PATH, "ducklake", "Interrupted", "IOException"),
        ),
        (
            _failed("unmapped_field: J03WPY: the field Possession/Team is not mapped", "unmapped_field", 1),
            ("J03WPY", "Possession"),
        ),
        (
            _failed("HfHubHTTPError: 401 for the private match 3895302", "HfHubHTTPError", 1),
            ("3895302", "401", "HfHub"),
        ),
    ],
    ids=["the_real_text_of_2026_12_22", "a_native_id", "an_unknown_kind"],
)
def test_the_reason_cell_shows_the_kind_in_words_and_no_text_of_the_error(
    run: RunSummary, secrets: tuple[str, ...]
) -> None:
    """The text of an error row can hold a match key, a native id, a file path (a bronze file name starts with the
    match key) or a value of a private match. The page is open to every signed-in user; `doctor` and `status` run on
    the machine that holds the lake."""
    assert run.reason is not None and all(secret in run.reason for secret in secrets)  # the service gives the text
    cell = _reason_cell(run)
    assert not [secret for secret in secrets if secret in cell]
    assert run.reason_kind is not None
    assert cell.startswith(runs.KIND_WORDS.get(run.reason_kind, "an error"))
    assert "lakehouse doctor" in cell  # where the operator finds the full text


def test_the_reason_cell_counts_the_other_errors() -> None:
    assert "2 other errors" in _reason_cell(_failed(_STORED_REASON, "compute_failed", 3))
    assert "1 other error" in _reason_cell(_failed(_STORED_REASON, "compute_failed", 2))
    assert "other error" not in _reason_cell(_failed(_STORED_REASON, "compute_failed", 1))


def test_an_unknown_kind_shows_as_an_error() -> None:
    assert "KeyError" not in runs.KIND_WORDS
    assert _reason_cell(_failed("KeyError: 'J03WPY'", "KeyError", 1)).startswith("an error")


def test_a_reason_of_the_history_row_or_of_a_failure_record_shows_as_today() -> None:
    """These reasons do not come from `ops_errors`: `terminated`, a skip, or the masked message of the exception that
    ended a run before its history row (spec §6.2)."""
    for reason in ("terminated", "ConfigError: this lake is encrypted: set LAKEHOUSE_ENCRYPTION_KEY to open it"):
        assert _reason_cell(_failed(reason, None, 1)) == reason
    assert _reason_cell(_failed(None, None, 0)) == ""


def _error_kinds_of_the_source() -> set[str]:
    """Every error kind that the source writes as a constant with severity `error`: the `kind` of a call that has
    `severity="error"`, also through a local name, and the first argument of a `problem(...)` call."""
    kinds: set[str] = set()
    for path in sorted((Path(__file__).resolve().parents[2] / "src" / "lakehouse").rglob("*.py")):
        for function in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            assigned: dict[str, list[str]] = {}
            for node in ast.walk(function):
                if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                    texts = [c.value for c in ast.walk(node.value) if isinstance(c, ast.Constant)]
                    assigned.setdefault(node.targets[0].id, []).extend(t for t in texts if isinstance(t, str))
            for node in ast.walk(function):
                if not isinstance(node, ast.Call):
                    continue
                keywords = {keyword.arg: keyword.value for keyword in node.keywords if keyword.arg}
                severity, kind = keywords.get("severity"), keywords.get("kind")
                if isinstance(severity, ast.Constant) and severity.value == "error":
                    if isinstance(kind, ast.Constant) and isinstance(kind.value, str):
                        kinds.add(kind.value)
                    elif isinstance(kind, ast.Name):
                        kinds.update(assigned.get(kind.id, []))
                elif isinstance(node.func, ast.Attribute) and node.func.attr == "problem" and node.args:
                    first = node.args[0]
                    if isinstance(first, ast.Constant) and isinstance(first.value, str):
                        kinds.add(first.value)
    return kinds


def test_the_words_cover_every_error_kind_that_the_source_writes() -> None:
    """A new kind of error needs its words: without them the page says "an error" for it."""
    found = _error_kinds_of_the_source()
    assert {"compute_failed", "dbt_failed", "unmapped_field", "maintenance_guard"} <= found  # the reader finds them
    assert found == set(runs.KIND_WORDS)
    assert all(words and words[0].islower() and not words.endswith(".") for words in runs.KIND_WORDS.values())


def test_runs_page_gives_the_job_spend() -> None:
    """T40: the detail of a run reads the job spend of that run, and its spend line names it."""

    class _Priced(_Runs):
        def task_rows(self, run_id: str) -> list[Any]:
            return [run_row()]

    service = _Priced([], jobs=JobSpend(usd=0.11, final=True, jobs=2))
    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=service)))
    assert service.spend_asked == ["r1"]
    line = "Spend: est. 0.0200 USD at 2026-10-26 rates (process time) + 0.1100 USD of jobs"
    assert state.runs_detail_header == f"Started 2026-10-28 09:00 UTC.\n\n{line}"


def test_page_on_a_lake_of_the_release_before(kit: LakeKit) -> None:
    """Plan decision 30: on a lake that the release before wrote, the detail of a run gives the spend line of
    before, with the real run service."""
    publish_release_before(kit)
    service = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    state = _state()
    runs.refresh(state, cast("Any", SimpleNamespace(runs=service)))
    assert (
        state.runs_detail_header
        == "Started 2026-11-25 03:00 UTC.\n\nSpend: est. 0.0200 USD at 2026-10-26 rates (process time)"
    )
