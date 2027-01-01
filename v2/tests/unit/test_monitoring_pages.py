"""The monitoring page and the Runs run-detail log view (spec §6.3, §7.2-§7.4, §9; plan Task 9; audit F6): the
spend/dependency view is anon-safe (no match identity), the operator-only pages refuse an anon caller, and the
run-detail logs are authenticated-only and show the most recent N newest-first."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

from lakekit import LakeKit
from pagekit import SpendReads, fake_services, run_row
from workflowkit import publish_release_before

from lakehouse.observability import DependencyView, JobSpend, LogRecord, TaskRow
from lakehouse.runs.run import RunCounts
from lakehouse.services.runs import LocalRunTrigger, RunService, RunSummary
from lakehouse.ui.pages import monitoring
from lakehouse.ui.pages._monitoring_data import DBT_MODELS_TITLE, STEPS_NOTE
from lakehouse.ui.shell import anon_viewable, render_for
from lakehouse.ui.template import Prose, Section, Table

_NOW = datetime(2026, 10, 28, 9, 0, tzinfo=UTC)


class _FakeRuns(SpendReads):
    def __init__(
        self,
        history: list[RunSummary],
        *,
        rows: list[TaskRow] | None = None,
        dep: DependencyView | None = None,
        logs: list[LogRecord] | None = None,
        jobs: JobSpend | None = None,
    ) -> None:
        super().__init__(jobs)
        self._history = history
        self._rows = rows or []
        self._dep = dep or DependencyView(run_edges=[], dbt_edges=[], note=None)
        self._logs = logs or []
        self.limit_seen: int | None = None

    def history(self, limit: int = 500) -> list[RunSummary]:
        return self._history[:limit]

    def unfolded_failures(self) -> int:
        return 0

    def task_rows(self, run_id: str) -> list[TaskRow]:
        return self._rows

    def dependency(self, run_id: str) -> DependencyView:
        return self._dep

    def logs(
        self, run_id: str, *, limit: int = 200, level: str | None = None, text: str | None = None
    ) -> list[LogRecord]:
        self.limit_seen = limit
        return self._logs[:limit]


def _history() -> list[RunSummary]:
    return [RunSummary("r1", "schedule", "ok", _NOW, _NOW, RunCounts(), 0)]


def test_monitoring_public_no_match_identity() -> None:
    rows = [
        run_row(),  # the run-level row carries the spend
        run_row(  # a private-match step: a layer/duration/state, but no match name or id
            task="lakehouse.run.write",
            parent_task="lakehouse.run",
            layer="bronze",
            row_count=1000,
            visibility="private",
            execution_context=None,
            flavour=None,
            cost_usd=None,
        ),
    ]
    dep = DependencyView(
        run_edges=[("bronze", "resolution"), ("resolution", "dbt")], dbt_edges=[("stg_x", "dim_y")], note=None
    )
    services = fake_services(runs=_FakeRuns(_history(), rows=rows, dep=dep))

    public = render_for("monitoring", services, "public")
    operator = render_for("monitoring", services, "operator")
    assert public == operator  # anon-safe: no gating, the same content for both
    assert "Spend: est. 0.0200 USD at 2026-10-26 rates (process time)" in public  # the dated spend estimate
    assert "Latest run started 2026-10-28 09:00 UTC." in public  # the one form of a time (spec O9)
    assert "12.5 s" in public and "12.500s" not in public  # the one form of a duration
    assert "Steps" in public and "Layer dependencies" in public  # the titles of the two sections
    assert "**Spend" not in public  # the spend line is a plain paragraph, not a label in bold
    assert "lakehouse.run.write" in public and "bronze" in public  # steps shown
    assert "stg_x" in public and "dim_y" in public  # the silver→gold dependency
    assert "match" not in public.lower()  # no match name or id reaches the view (§6.4)


def test_operator_only_pages() -> None:
    services = fake_services()
    for route in ("runs", "review", "settings"):
        assert "sign in" in render_for(route, services, "public").lower()  # OBS-B31: operator-only


def test_run_detail_logs_authenticated_top_n() -> None:
    """The run-detail log view (folded from the Logs page into the Runs drill-down, audit F6): operator-only, the most
    recent N newest-first for the selected run."""
    assert anon_viewable("runs") is False  # Runs reads match-scoped detail: authenticated-only (§9)
    records = [
        LogRecord(
            ts=f"2026-10-28T09:00:0{i}",
            level="ERROR" if i == 0 else "INFO",
            logger="lakehouse.run",
            msg=f"line {i}",
            trace_id=None,
            span_id=None,
            visibility="public",
            extra={},
        )
        for i in range(3)
    ]  # newest first, as read_logs returns
    fake = _FakeRuns(_history(), logs=records)
    services = fake_services(runs=fake)

    assert "sign in" in render_for("runs", services, "public").lower()  # anon refused

    operator = render_for("runs", services, "operator")
    assert "line 0" in operator and "line 2" in operator
    assert operator.index("line 0") < operator.index("line 2")  # newest first
    assert fake.limit_seen == 200  # the most recent N (default 200)


def test_each_title_of_the_monitoring_page_is_a_section_title() -> None:
    """Spec C9.7: the page wrote "## Steps" and "## Layer dependencies" as Markdown inside its text values. Each is
    the title of a `Section` now. With no run, the two sections are hidden."""
    sections = [part for part in monitoring.CONFIG.body if isinstance(part, Section)]
    assert [(part.subtitle, part.render_var) for part in sections] == [
        ("Steps", "monitoring_has_run"),
        ("Layer dependencies", "monitoring_has_run"),
    ]
    steps, deps = sections
    assert [type(item).__name__ for item in steps.items] == ["Prose", "Table"]
    assert [item.markdown for item in steps.items if isinstance(item, Prose)] == [STEPS_NOTE]
    assert [getattr(item, "var", "") for item in deps.items] == ["monitoring_deps", "", "monitoring_note"]
    # the label of the dbt table is the title of a nested section (the owner's 1:B; reviewer A, CALT-AM1-IMPL-A-C1)
    [dbt] = [item for item in deps.items if isinstance(item, Section)]
    assert dbt.subtitle == DBT_MODELS_TITLE and [getattr(item, "var", "") for item in dbt.items] == [
        "monitoring_dbt_rows"
    ]
    # the State column of the step table has the marks of a state, as on the Runs and the Workflows page
    [table] = [item for item in steps.items if isinstance(item, Table)]
    assert (table.var, table.cell_kinds) == ("monitoring_steps_rows", (("State", "state"),))


def test_the_monitoring_texts_are_plain_and_show_lake_text_as_it_is_written() -> None:
    """The spend line was a paragraph in bold (spec section 20.4, item 7). A cost error, a layer name and a note come
    from the run object of the lake: the page shows each as it is written (spec O11)."""
    from types import SimpleNamespace

    rows = [run_row(cost_usd=None, cost_error="no rate for *cpu_x*")]
    dep = DependencyView(run_edges=[("bronze", "silver_*x*")], dbt_edges=[], note="built with _dbt_ 1.2 <beta>")
    state = SimpleNamespace()
    monitoring.refresh(state, cast("Any", SimpleNamespace(runs=_FakeRuns(_history(), rows=rows, dep=dep))))
    assert state.monitoring_top == (
        "Latest run started 2026-10-28 09:00 UTC.\n\nSpend: not available — no rate for \\*cpu\\_x\\*"
    )
    assert "Run layers: bronze → silver\\_\\*x\\*" in state.monitoring_deps.splitlines()
    assert state.monitoring_note == "> built with \\_dbt\\_ 1.2 \\<beta\\>"
    for name in ("monitoring_top", "monitoring_deps", "monitoring_note"):
        assert "#" not in getattr(state, name), name


def test_monitoring_page_gives_the_job_spend() -> None:
    """T40: the Monitoring page reads the job spend of the run that it shows, and its spend line names it. The line
    is the same for an anonymous reader, and it holds no word that the public view refuses."""
    fake = _FakeRuns(_history(), rows=[run_row()], jobs=JobSpend(usd=0.11, final=False, jobs=3))
    state = SimpleNamespace()
    monitoring.refresh(state, cast("Any", SimpleNamespace(runs=fake)))
    assert fake.spend_asked == ["r1"]
    line = "Spend: est. 0.0200 USD at 2026-10-26 rates (process time) + at most 0.1100 USD of jobs"
    assert state.monitoring_top == f"Latest run started 2026-10-28 09:00 UTC.\n\n{line}"
    public = render_for("monitoring", fake_services(runs=fake), "public")
    assert line in public and "match" not in public.lower()


def test_page_on_a_lake_of_the_release_before(kit: LakeKit) -> None:
    """Plan decision 30: on a lake that the release before wrote, the lake has no table of the delegation. The
    Monitoring page gives the spend line of before, with the real run service."""
    publish_release_before(kit)
    runs = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    state = SimpleNamespace()
    monitoring.refresh(state, cast("Any", SimpleNamespace(runs=runs)))
    assert (
        state.monitoring_top
        == "Latest run started 2026-11-25 03:00 UTC.\n\nSpend: est. 0.0200 USD at 2026-10-26 rates (process time)"
    )
