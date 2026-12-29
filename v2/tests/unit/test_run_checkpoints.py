"""The run engine publishes through the checkpoint policy (T3 spec D1, D2, D4 at the run end, D8, D9; plan round 3
Task 5). A recording subclass of the real policy records which site asked for which publish."""

from __future__ import annotations

import inspect
import logging
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

import pytest
from driverkit import run_group as _run_group
from lakekit import Clock, FlakyStore, LakeKit
from runkit import NOW, FakeAdapter, FakeParser, ListingAdapter, ListingParser, active, entry, save_settings
from workflowkit import LOCAL_RESOURCE

from lakehouse import telemetry
from lakehouse.card_rows import CardRowBuffer
from lakehouse.catalog.publish import listed_sequences
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import CheckpointConfig
from lakehouse.observability import InMemorySink, ObservabilityWriter, collect_logs, telemetry_write_failures
from lakehouse.runs import checkpoint as checkpoint_module
from lakehouse.runs import run as run_module
from lakehouse.runs._common import RUN_LOGGER_NAME
from lakehouse.runs.checkpoint import CheckpointPolicy, PublishRecord
from lakehouse.runs.dbt import DbtNodeResult, DbtResult
from lakehouse.runs.history import read_table
from lakehouse.runs.run import RunResult, reparse_matches, run_ingestion
from lakehouse.storage.lease import write_skip_record
from lakehouse.telemetry import install_providers
from lakehouse.telemetry_export import LakeSpanExporter


class Recording(CheckpointPolicy):
    calls: ClassVar[list[tuple[str, str]]] = []
    instances: ClassVar[list[Recording]] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        Recording.instances.append(self)

    def maybe(self, reason: str) -> PublishRecord | None:
        Recording.calls.append(("maybe", reason))
        return super().maybe(reason)

    def now(self, reason: str) -> PublishRecord:
        Recording.calls.append(("now", reason))
        return super().now(reason)

    def run_end(self) -> PublishRecord:
        Recording.calls.append(("run_end", "run_end"))
        return super().run_end()


@pytest.fixture(autouse=True)
def recording(monkeypatch: pytest.MonkeyPatch) -> Iterator[type[Recording]]:
    Recording.calls = []
    Recording.instances = []
    monkeypatch.setattr(run_module, "CheckpointPolicy", Recording)
    yield Recording
    # Each policy holds the working catalog of its run, and that catalog holds a DuckDB connection. So the lists
    # must not keep the policies of the last test to the end of the session (ADR-022, the live-connection gate).
    Recording.calls = []
    Recording.instances = []


def _adapter(
    *natives: str, module: str = "idsse_public", provider: str = "idsse", channel: str = "public"
) -> FakeAdapter:
    files = {(n, "events"): f"{n}-a\n{n}-b".encode() for n in natives}
    return FakeAdapter(module, provider, channel, [entry(module, n) for n in natives], files)  # type: ignore[arg-type]


def _run(kit: LakeKit, *adapters: FakeAdapter, now: Any = None, **kwargs: Any) -> RunResult:
    kwargs.setdefault("dbt", None)
    return run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={a.module_id: a for a in adapters},  # type: ignore[misc]
        parsers={a.provider: FakeParser(a.provider) for a in adapters},  # type: ignore[misc]
        now=now if now is not None else (lambda: NOW),
        work_dir=kit.base / "work",
        **kwargs,
    )


def _publishes() -> list[PublishRecord]:
    return [record for policy in Recording.instances for record in policy.published]


def test_match_write_calls_maybe(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    _run(kit, _adapter("J03WPY", "J03WMX"))
    assert Recording.calls.count(("maybe", "match")) == 2


def test_record_not_kept_calls_maybe(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("statsbomb_public"), active("statsbomb_pining")])
    public = _adapter("3788741", module="statsbomb_public", provider="statsbomb", channel="public")
    pining = _adapter("3788741", module="statsbomb_pining", provider="statsbomb", channel="pining")
    _run(kit, public, pining)
    assert ("maybe", "not_kept") in Recording.calls  # one channel's copy of the match is not the kept one


def test_listing_calls_maybe(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    adapter = ListingAdapter(
        "idsse_public", "idsse", "public", [], {}, listings={"players": b'[{"id": "1"}, {"id": "2"}]'}
    )
    run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={adapter.module_id: adapter},  # type: ignore[dict-item]
        parsers={adapter.provider: ListingParser(adapter.provider)},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    assert ("maybe", "listing") in Recording.calls


def test_move_native_calls_now(kit: LakeKit) -> None:
    env = {"LAKEHOUSE_ENCRYPTION_KEY": "a" * 64}
    save_settings(kit.storage, [active("statsbomb_pining")])
    pining = _adapter("3788741", module="statsbomb_pining", provider="statsbomb", channel="pining")
    _run(kit, pining, env=env)
    pining.entries = [entry("statsbomb_pining", "3788741", visibility="private")]
    Recording.calls = []
    _run(kit, pining, env=env)
    assert ("now", "move") in Recording.calls


def test_fold_skips_calls_now(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    write_skip_record(kit.storage, run_id="run-skipped", reason="skipped: run in progress", blocking_run_id=None)
    _run(kit, _adapter("J03WPY"))
    assert Recording.calls[0] == ("now", "fold_skips")


def test_run_end_is_guarded_and_publishes_pending(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1000))
    guards: list[str] = []
    real_guard = checkpoint_module.assert_bronze_integrity

    def guard(cat: WorkingCatalog) -> None:
        guards.append("guard")
        real_guard(cat)

    monkeypatch.setattr(checkpoint_module, "assert_bronze_integrity", guard)
    _run(kit, _adapter("J03WPY", "J03WMX", "J03WN1"))
    assert [(r.kind, r.reason) for r in _publishes()] == [("run_end", "run_end")]
    assert guards == ["guard"]
    with CatalogReader(kit.storage).session() as conn:
        assert len(read_table(conn, "ops_matches")) == 3


def test_stopped_run_end_is_guarded(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1000))
    guards: list[str] = []

    def guard(cat: WorkingCatalog) -> None:
        guards.append("guard")

    monkeypatch.setattr(checkpoint_module, "assert_bronze_integrity", guard)
    adapter = _adapter("J03WPY", "J03WMX", "J03WN1")
    result = _run(kit, adapter, stop=lambda: len(adapter.fetched) >= 2)
    assert result.status == "failed"
    assert [(r.kind, r.reason) for r in _publishes()] == [("run_end", "run_end")]
    assert guards == ["guard"]
    with CatalogReader(kit.storage).session() as conn:
        assert len(read_table(conn, "ops_matches")) == 2  # the stopped run's pending matches ride the run end


def test_finish_sweeps_before_and_prunes_after_the_run_end_commit(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    order: list[str] = []
    real_cleanup = run_module.run_cleanup
    real_plan = checkpoint_module.plan_version_pruning
    real_commit = WorkingCatalog.commit

    def cleanup(*args: Any, **kwargs: Any) -> Any:
        order.append("cleanup")
        return real_cleanup(*args, **kwargs)

    def plan(*args: Any, **kwargs: Any) -> list[int]:
        order.append("prune")
        return real_plan(*args, **kwargs)

    def commit(self: WorkingCatalog, kind: Any) -> Any:
        order.append(f"commit:{kind}")
        return real_commit(self, kind)

    monkeypatch.setattr(run_module, "run_cleanup", cleanup)
    monkeypatch.setattr(checkpoint_module, "plan_version_pruning", plan)
    monkeypatch.setattr(WorkingCatalog, "commit", commit)
    _run(kit, _adapter("J03WPY"))
    assert order[-3:] == ["cleanup", "commit:run_end", "prune"]


def _crashed_then_run(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """A crashed predecessor left in-run versions 1 and 2 (30 minutes ago); this run publishes 3 and 4 (M = 1, G =
    1 minute) and its run end 5 two minutes later. Returns the versions left after the run."""
    base = datetime.now(UTC).replace(microsecond=0)
    clock = Clock(base - timedelta(minutes=30))
    kit.clock.now = clock.now
    crashed = kit.catalog("run-crashed")
    kit.add_match(crashed, 500, visibility="public", frames=1, offset=0)
    crashed.commit("in_run")
    kit.add_match(crashed, 501, visibility="public", frames=1, offset=0)
    crashed.commit("in_run")
    crashed.close()
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1, grace_minutes=1))
    clock.now = base
    real_cleanup = run_module.run_cleanup

    def later_cleanup(*args: Any, **kwargs: Any) -> Any:
        clock.now = base + timedelta(minutes=2)  # the run end comes two minutes after the last match publish
        return real_cleanup(*args, **{**kwargs, "now": clock.now})

    monkeypatch.setattr(run_module, "run_cleanup", later_cleanup)
    _run(kit, _adapter("J03WPY", "J03WMX"), now=clock)
    return listed_sequences(kit.storage)


def test_run_end_prunes_own_and_crashed_versions(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    left = _crashed_then_run(kit, monkeypatch)
    for gone in (1, 2, 3):  # the crashed run's two in-run versions, and this run's first, all past the grace
        assert gone not in left


def test_run_end_keeps_versions_inside_grace(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    left = _crashed_then_run(kit, monkeypatch)
    assert left == [4, 5]  # 4's successor (the run end) was published just now: inside the grace


class _Collect(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def test_run_end_log_carries_publish_totals(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1))
    handler = _Collect()
    logger = logging.getLogger(RUN_LOGGER_NAME)
    logger.addHandler(handler)
    try:
        _run(kit, _adapter("J03WPY", "J03WMX"))
    finally:
        logger.removeHandler(handler)
    [record] = [r for r in handler.records if r.getMessage() == "catalog totals"]
    fields = record.__dict__
    assert fields["publishes"] == 3  # two matches (M = 1) and the run end
    for name in ("bytes_published", "max_retained", "guard_ms", "compaction_ms"):
        assert isinstance(fields[name], int), name


def test_reader_sees_matches_per_publish(kit: LakeKit) -> None:
    """Decision 2 / 15: a reader sees a match's write only after the publish that carries it."""
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=2))
    adapter = _adapter("J03WPY", "J03WMX", "J03WN1")
    seen: dict[int, int] = {}

    def visible() -> int:
        try:
            with CatalogReader(kit.storage).session() as conn:
                return len(read_table(conn, "ops_matches"))
        except FileNotFoundError:
            return 0  # nothing published yet

    def on_fetch() -> None:
        seen[len(adapter.fetched)] = visible()

    adapter.on_fetch = on_fetch
    _run(kit, adapter)
    assert (seen[2], seen[3]) == (0, 2)  # after match 1: unpublished; after match 2: one publish carries both


def test_reparse_all_publishes_per_checkpoint(kit: LakeKit) -> None:
    natives = [f"J0{i:04d}" for i in range(10)]
    save_settings(kit.storage, [active("idsse_public")], raw_archive=True, checkpoint=CheckpointConfig(matches=1000))
    _run(kit, _adapter(*natives))
    save_settings(kit.storage, [active("idsse_public")], raw_archive=True, checkpoint=CheckpointConfig(matches=4))
    Recording.instances = []
    result = reparse_matches(
        storage=kit.storage,
        parsers={"idsse": FakeParser("idsse", version="2")},
        target="all",
        now=lambda: NOW,
        work_dir=kit.base / "work-reparse",
        dbt=None,
    )
    assert result.status == "ok"
    kinds = [r.kind for r in _publishes()]
    assert kinds == ["in_run", "in_run", "run_end"]  # 10 re-parsed units with M = 4: after units 4 and 8


# --- the compute checkpoint comes after the visit span (telemetry spec B7; telemetry plan Task 14) -------------------


def test_the_checkpoint_is_asked_after_the_visit_span_once_for_each_written_member() -> None:
    # A checkpoint can publish, and a publish stores the telemetry rows of the finished spans. So the visit span
    # of a match ends before the run asks for the checkpoint of its writes: a published match has its telemetry.
    order: list[str] = []
    _run_group(
        matches=[11],
        results={"a": "written", "b": "written"},
        on_written=lambda: order.append("checkpoint"),
        on_span_end=order.append,
    )
    assert order == ["lakehouse.compute.match", "checkpoint", "checkpoint", "lakehouse.compute.step"]


def test_a_visit_with_no_write_asks_for_no_checkpoint() -> None:
    order: list[str] = []
    _run_group(
        matches=[11],
        results={"a": "done", "b": "empty"},
        on_written=lambda: order.append("checkpoint"),
        on_span_end=order.append,
    )
    assert order == ["lakehouse.compute.match", "lakehouse.compute.step"]


# --- the run stores the card rows before each publish and after its last build (telemetry spec B7) -----------------


#: The resource of a run on a local machine: a run row needs the platform and the processor of its run.
class _TellingBuffer(CardRowBuffer):
    """A card row buffer that says each drain to `order`."""

    def __init__(self, order: list[str]) -> None:
        super().__init__(rate_usd_per_hour=None, rate_table_date="2026-10-26")
        self._order = order
        self.stored: list[int] = []

    def drain(self, conn: Any, *, run_id: str) -> int:
        self._order.append("drain")
        rows = super().drain(conn, run_id=run_id)
        self.stored.append(rows)
        return rows


def _telling_guard(monkeypatch: pytest.MonkeyPatch, order: list[str]) -> None:
    real = checkpoint_module.assert_bronze_integrity

    def guard(cat: Any) -> None:
        order.append("guard")  # the guard is the first act of a publish, after its flushes
        real(cat)

    monkeypatch.setattr(checkpoint_module, "assert_bronze_integrity", guard)


def _card_tables(cat: Any) -> set[str]:
    rows = cat.conn.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND table_name LIKE 'ops_card_%'"
    ).fetchall()
    return {str(row[0]) for row in rows}


def test_every_publish_of_a_run_stores_the_card_rows_first(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    order: list[str] = []
    _telling_guard(monkeypatch, order)
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1))
    result = _run(kit, _adapter("J1", "J2"), card_rows=_TellingBuffer(order))
    assert result.status == "ok", result.errors
    assert order.count("guard") >= 3  # a publish for each match write, and the run end
    assert all(order[at - 1] == "drain" for at, name in enumerate(order) if name == "guard")


def test_the_run_stores_the_card_rows_after_its_last_build_and_before_the_maintenance(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Plan decision 14: the maintenance then merges the files of the card tables with the others, and the limit
    # check of the run end reads rows that are stored.
    order: list[str] = []
    real = run_module.maintain_tables

    def maintain(cat: Any, **kwargs: Any) -> Any:
        order.append("maintenance")
        return real(cat, **kwargs)

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        order.append("dbt")
        return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    monkeypatch.setattr(run_module, "maintain_tables", maintain)
    save_settings(kit.storage, [active("idsse_public")])
    result = _run(kit, _adapter("J1"), dbt=dbt, card_rows=_TellingBuffer(order))
    assert result.status == "ok", result.errors
    last_build = len(order) - 1 - order[::-1].index("dbt")
    assert order[last_build + 1 : last_build + 3] == ["drain", "maintenance"]


def test_a_run_with_no_card_buffer_still_makes_the_card_tables_before_its_first_build(kit: LakeKit) -> None:
    # The views over the card tables must find them in every build (spec B7), also in a run that stores no card row.
    seen: list[set[str]] = []

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        seen.append(_card_tables(cat))
        return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    save_settings(kit.storage, [active("idsse_public")])
    result = _run(kit, _adapter("J1"), dbt=dbt)
    assert result.status == "ok", result.errors
    assert seen[0] == {"ops_card_matches", "ops_card_counts", "ops_card_runs"}


def test_the_run_records_the_models_of_a_build_inside_its_dbt_span(kit: LakeKit) -> None:
    start = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        node = DbtNodeResult(
            "model.lakehouse.fct_actions", "success", None, started_at=start, completed_at=start + timedelta(seconds=2)
        )
        return DbtResult(success=True, results=[node], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    save_settings(kit.storage, [active("idsse_public")])
    providers = install_providers("memory")
    try:
        result = _run(kit, _adapter("J1"), dbt=dbt)
        assert providers.span_exporter is not None
        spans = providers.span_exporter.get_finished_spans()
    finally:
        install_providers("off")
    assert result.status == "ok", result.errors
    builds = {s.context.span_id for s in spans if s.name == "lakehouse.run.dbt" and s.context is not None}
    models = [s for s in spans if s.name == "lakehouse.dbt.model"]
    assert len(models) == len(builds) == 1  # a run with no compute makes one build
    assert all(s.parent is not None and s.parent.span_id in builds for s in models)
    assert dict(models[0].attributes or {})["lakehouse.card"] == "fct_actions"


def test_the_run_end_publish_stores_no_further_card_row(kit: LakeKit) -> None:
    # The drain after the last build takes every card row of the run, so the maintenance sees the files of this run
    # and the run-end publish adds no card file after it (plan decision 14).
    start = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        node = DbtNodeResult(
            "model.lakehouse.fct_actions", "success", None, started_at=start, completed_at=start + timedelta(seconds=2)
        )
        return DbtResult(success=True, results=[node], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    save_settings(kit.storage, [active("idsse_public")])
    buffer = _TellingBuffer([])
    providers = install_providers(
        "export", exporter=LakeSpanExporter(InMemorySink(), cards=buffer), resource=LOCAL_RESOURCE
    )
    try:
        result = _run(kit, _adapter("J1"), dbt=dbt, card_rows=buffer)
    finally:
        install_providers("off")
    assert providers is not None and result.status == "ok", result.errors
    assert buffer.stored[-2:] == [1, 0]  # the model row of the build at the drain of `finish`; none at the run end
    with CatalogReader(kit.storage).session() as conn:
        stored = conn.execute("SELECT card, unit, state, duration_ms FROM lake.main.ops_card_runs").fetchall()
    assert stored == [("fct_actions", "dbt_model", "ok", 2000)]


# --- the log hold before a publish, and the failure rule of a run's telemetry (telemetry spec B8, B9) ----------------


class _TellingHolder:
    """A fake holder of the run's log lines: it says each call to `order`."""

    def __init__(self, order: list[str]) -> None:
        self._order = order

    def hold(self) -> None:
        self._order.append("hold")

    def end_hold(self) -> None:
        self._order.append("end_hold")

    def tick(self) -> None:
        self._order.append("tick")

    def write_held(self) -> None:
        self._order.append("write_held")


def test_every_publish_of_a_run_writes_the_held_log_lines_and_then_stores_the_card_rows(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    # So each visit that a published version shows has its lines in the log object, and its card rows in the lake.
    order: list[str] = []
    _telling_guard(monkeypatch, order)
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1))
    telemetry.set_log_holder(_TellingHolder(order))
    try:
        result = _run(kit, _adapter("J1", "J2"), card_rows=_TellingBuffer(order))
    finally:
        telemetry.set_log_holder(None)
    assert result.status == "ok", result.errors
    guards = [at for at, name in enumerate(order) if name == "guard"]
    assert len(guards) >= 3  # a publish for each match write, and the run end
    assert all(order[at - 2 : at] == ["write_held", "drain"] for at in guards)


class _FailingBuffer(_TellingBuffer):
    """A card row buffer whose every drain fails."""

    def drain(self, conn: Any, *, run_id: str) -> int:
        self._order.append("drain")
        raise RuntimeError("no such table")


def _no_report(record: logging.LogRecord) -> None:
    """In place of `handleError`: a failed write must not print its traceback in the test output."""


def _telemetry_lines(handler: _Collect) -> list[logging.LogRecord]:
    return [record for record in handler.records if record.getMessage() == "telemetry failed"]


def test_a_failing_drain_records_telemetry_failed_and_the_run_ends_ok(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1))
    handler, logger, order = _Collect(), logging.getLogger(RUN_LOGGER_NAME), list[str]()
    logger.addHandler(handler)
    try:
        result = _run(kit, _adapter("J1", "J2"), card_rows=_FailingBuffer(order))
    finally:
        logger.removeHandler(handler)
    assert result.status == "ok"  # telemetry never fails a run
    assert (result.counts.added, result.errors) == (2, [])  # and its results are not withheld
    drains = len(order)
    assert drains >= 4  # before the publish of each match, after the last build, before the run-end publish
    cause = "the card rows of the run were not stored: RuntimeError: no such table"
    assert kit.recorded("telemetry_failed") == [("warning", cause)] * drains  # each failed drain is told, never silent
    lines = _telemetry_lines(handler)
    assert [(line.levelname, line.__dict__["object"]) for line in lines] == [("WARNING", "card rows")] * drains


def test_a_card_span_that_gave_no_row_is_one_warning_at_the_next_drain(kit: LakeKit) -> None:
    # Review finding CALT-IMPL-A-C1. A card span that the buffer cannot turn into rows must not be silent (spec B9):
    # its card would have match rows and no run row, and the page would read that as an interrupted run. The
    # buffer keeps the refusal, and the run records it at its next drain, once.
    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1))
    spans, _lines = _run_group(matches=[11], results={"a": "written"})  # these spans have no resource
    buffer = _TellingBuffer([])
    for span in spans:
        if span.name == "lakehouse.compute.step":
            buffer.add_span(span)  # refused: a run row needs the platform of the run
    assert buffer.pending() == 0
    result = _run(kit, _adapter("J1", "J2"), card_rows=buffer)
    assert result.status == "ok"  # telemetry never fails a run
    (told,) = kit.recorded(
        "telemetry_failed"
    )  # one warning, at the first drain; a later drain has nothing more to tell
    assert told[0] == "warning"
    assert told[1].startswith("a card span of the run gave no card row: lakehouse.compute.step: ValueError: ")
    assert "'lakehouse.platform'" in told[1]


def test_a_write_failure_is_recorded_by_the_runs_thread_once(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    # The write of the log object fails on a second thread (the lease heartbeat's warning line is written from its
    # own thread). That thread writes nothing to the catalog. The run's thread records the warning at its next drain,
    # and one only, however long the failure lasts.
    store = FlakyStore(kit.storage)
    collector: Any = collect_logs(store, "run-flaky")
    collector.handleError = _no_report
    writer = ObservabilityWriter(store, "run-flaky")
    logger = logging.getLogger(RUN_LOGGER_NAME)
    catalog_threads: list[int] = []
    real = run_module.write_errors

    def write_errors(conn: Any, run_id: str, errors: Any) -> None:
        catalog_threads.append(threading.get_ident())
        real(conn, run_id, errors)

    monkeypatch.setattr(run_module, "write_errors", write_errors)
    failed_on: list[int] = []

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        def line() -> None:
            store.failing = True  # from here on the bucket does not answer
            failed_on.append(threading.get_ident())
            logger.warning("lease heartbeat failed")

        other = threading.Thread(target=line)
        other.start()
        other.join()
        return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    save_settings(kit.storage, [active("idsse_public")], checkpoint=CheckpointConfig(matches=1))
    handler = _Collect()
    logger.addHandler(collector)
    logger.addHandler(handler)
    try:
        result = _run(kit, _adapter("J1"), dbt=dbt, write_failures=lambda: telemetry_write_failures(collector, writer))
    finally:
        logger.removeHandler(collector)
        logger.removeHandler(handler)
    assert result.status == "ok", result.errors
    cause = "the log object of the run was not written: OSError: the bucket did not answer"
    assert kit.recorded("telemetry_failed") == [("warning", cause)]  # the drain after the build; none at the run end
    assert [line.__dict__["object"] for line in _telemetry_lines(handler)] == ["log"]
    assert failed_on and failed_on[0] != threading.get_ident()
    assert set(catalog_threads) == {threading.get_ident()}  # the run's thread made every catalog write


def test_a_write_failure_that_the_next_write_heals_is_not_recorded(kit: LakeKit) -> None:
    # Every write holds the whole object, so a write that fails loses nothing when the next one goes through.
    store = FlakyStore(kit.storage)
    collector: Any = collect_logs(store, "run-heals")
    collector.handleError = _no_report
    writer = ObservabilityWriter(store, "run-heals")
    logger = logging.getLogger(RUN_LOGGER_NAME)

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        store.failing = True
        logger.info("a line that the bucket refuses")
        store.failing = False
        logger.info("a line that the bucket takes")
        return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    save_settings(kit.storage, [active("idsse_public")])
    logger.addHandler(collector)
    try:
        result = _run(kit, _adapter("J1"), dbt=dbt, write_failures=lambda: telemetry_write_failures(collector, writer))
    finally:
        logger.removeHandler(collector)
    assert result.status == "ok", result.errors
    assert kit.recorded("telemetry_failed") == []


# --- what a run and a re-parse share is one function (telemetry spec O13) ---------------------------------------------


def test_both_entry_points_wire_the_card_rows_and_the_budget_through_one_function(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run and a re-parse do the same things around their own work: the key check, the lease, the run span, the
    config, the working catalog, the run object with its card rows and its compute budget, the skip records, the
    moves, the finish and the release. Each entry point had its own copy of those lines, so a change of one (the card
    rows, the fit of the budget) had to be made two times. They are one function now, and an entry point gives its
    own work and nothing else."""
    asked: list[dict[str, Any]] = []
    real = run_module._one_run  # pyright: ignore[reportPrivateUsage]

    def recording(**given: Any) -> RunResult:
        asked.append(given)
        return real(**given)

    monkeypatch.setattr(run_module, "_one_run", recording)
    save_settings(kit.storage, [active("idsse_public")], raw_archive=True)
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")

    def failures() -> dict[str, str]:
        return {}

    env = {"HF_JOB_TIMEOUT": "10000"}  # a limit that the default budget does not fit: each run records one warning
    first = run_ingestion(
        storage=kit.storage,
        trigger="button",
        adapters={"idsse_public": _adapter("J03WPY")},  # type: ignore[dict-item]
        parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
        env=env,
        card_rows=buffer,
        write_failures=failures,
    )
    second = reparse_matches(
        storage=kit.storage,
        parsers={"idsse": FakeParser("idsse", version="2")},  # type: ignore[dict-item]
        target="all",
        now=lambda: NOW,
        work_dir=kit.base / "work-reparse",
        dbt=None,
        env=env,
        card_rows=buffer,
        write_failures=failures,
    )
    assert (first.status, second.status) == ("ok", "ok")
    assert [given["trigger"] for given in asked] == ["button", "cli"]  # a re-parse is a run of the command line
    for given in asked:
        assert given["card_rows"] is buffer and given["write_failures"] is failures and given["env"] is env
    # each of the two runs fitted its compute budget to the limit of its job
    with CatalogReader(kit.storage).session() as conn:
        fitted = conn.execute("SELECT run_id FROM lake.main.ops_errors WHERE kind = 'compute_budget'").fetchall()
    assert sorted(fitted) == sorted([(first.run_id,), (second.run_id,)])
    # neither entry point takes the lease, opens the catalog or makes the run object itself
    for entry_point in (run_ingestion, reparse_matches):
        source = inspect.getsource(entry_point)
        for shared in ("Lease.acquire(", "WorkingCatalog.open(", "_Run(", "fit_compute_budget(", "lease.release()"):
            assert shared not in source, (entry_point.__name__, shared)
        assert "_one_run(" in source, entry_point.__name__
