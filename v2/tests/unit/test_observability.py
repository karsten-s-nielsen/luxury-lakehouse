"""The run-written observability object: row schema, visibility rule, writer/reader, and the OTel exporter seam
(spec §7.2; plan Task 2)."""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import threading
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from driverkit import run_group
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings

from lakehouse import observability
from lakehouse.card_rows import CARD_SPAN_NAMES, CardRowBuffer
from lakehouse.catalog.reader import CatalogReader
from lakehouse.cli import observe_run
from lakehouse.compute.base import ComputeOutcome
from lakehouse.logging import install_secret_masking, remove_secret_masking
from lakehouse.observability import (
    LOG_FLUSH_INTERVAL_SECONDS,
    InMemorySink,
    ObservabilityWriter,
    TaskRow,
    collect_logs,
    platform_rate,
    read_logs,
    read_task_rows,
    retry_failed_writes,
    row_visibility,
    run_cost,
    telemetry_write_failures,
    write_task_rows,
)
from lakehouse.runs.dbt import DbtNodeResult, DbtResult
from lakehouse.runs.run import new_run_id, run_ingestion
from lakehouse.telemetry import install_providers, step_span
from lakehouse.telemetry_export import LakeSpanExporter

_LOG = logging.getLogger("lakehouse.test")


class _FakeStorage:
    """A dict-backed Storage good enough for `write_task_rows`/`read_task_rows` (put/read/exists)."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put(self, root: str, key: str, data: bytes | Path) -> None:
        self.objects[(root, key)] = data if isinstance(data, bytes) else Path(data).read_bytes()

    def get(self, root: str, key: str) -> bytes:
        return self.objects[(root, key)]

    def exists(self, root: str, key: str) -> bool:
        return (root, key) in self.objects


def test_row_visibility() -> None:
    assert row_visibility("idsse_pining", None) == "private"  # pining module-level is always private (§7.2, OBS-B22)
    assert row_visibility("skillcorner_pining", False) == "private"
    assert row_visibility("statsbomb_public", None) == "public"
    assert row_visibility("statsbomb_public", True) == "private"  # any private match in the step
    assert row_visibility(None, None) is None  # run-level step, never anon-visible per §6.4


def test_task_rows_attributes() -> None:
    sink = InMemorySink()
    install_providers("export", exporter=LakeSpanExporter(sink))
    try:
        with step_span(
            "lakehouse.run.write",
            {"lakehouse.module_id": "statsbomb_public", "lakehouse.layer": "bronze"},
            log=_LOG,
        ) as step:
            step.set("lakehouse.rows", 42)
        write = next(r for r in sink.rows if r.task == "lakehouse.run.write")
        assert (write.layer, write.state, write.row_count, write.visibility) == ("bronze", "ok", 42, "public")
    finally:
        install_providers("off")


def test_pining_module_step_is_private() -> None:
    sink = InMemorySink()
    install_providers("export", exporter=LakeSpanExporter(sink))
    try:
        with step_span(
            "lakehouse.run.list", {"lakehouse.module_id": "idsse_pining", "lakehouse.layer": "bronze"}, log=_LOG
        ):
            pass
        row = next(r for r in sink.rows if r.task == "lakehouse.run.list")
        assert row.visibility == "private"
    finally:
        install_providers("off")


def test_no_sdk_writes_no_rows() -> None:
    sink = InMemorySink()
    install_providers("off")
    with step_span("lakehouse.run.write", {"lakehouse.layer": "bronze"}, log=_LOG):
        pass
    assert sink.rows == []


def test_write_read_round_trip() -> None:
    storage = _FakeStorage()
    rows = [
        TaskRow(
            run_id="r1",
            task="lakehouse.run.write",
            parent_task="lakehouse.run",
            layer="bronze",
            started_at="2026-10-28T00:00:00+00:00",
            duration_seconds=1.5,
            row_count=10,
            state="ok",
            visibility="public",
            execution_context="local",
            flavour=None,
            cost_usd=0.0,
            cost_error=None,
        )
    ]
    write_task_rows(storage, "r1", rows)
    assert read_task_rows(storage, "r1") == rows


def test_observability_writer_run_only() -> None:
    """The web app has no import path to the observability WRITE/export path (OBS-B32): `telemetry_export` (the
    `LakeSpanExporter`) and `cli.observe_run` (the writer wiring) never reach it. The public page legitimately READS
    `lakehouse.observability` (spend/dependency), so that read module is allowed; only the export path is forbidden.
    Run in a fresh interpreter so an earlier test's import does not pollute sys.modules."""
    code = (
        "import lakehouse.web.main, sys; "
        "bad = sorted(m for m in sys.modules if m in {'lakehouse.telemetry_export'}); "
        "assert not bad, bad"
    )
    result = subprocess.run(  # noqa: S603 - trusted: our own constant code string and sys.executable
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


def test_in_memory_and_writer_are_sinks() -> None:
    assert isinstance(InMemorySink(), object)
    assert hasattr(ObservabilityWriter, "export")


# --- one rate table for the run's spend and the card cost (telemetry spec B12) ---------------------------------------

#: What `run_cost` gave before this cycle, for each kind of input that it accepts. The table moved; the results did not.
RUN_COST_TODAY = [
    (("local", None, 2.0), (0.0, None)),
    (("local", "cpu-basic", 2.0), (0.0, None)),
    (("hf_job", "cpu-basic", 2.0), (0.02, None)),
    (("hf_job", "cpu-upgrade", 0.5), (0.015, None)),
    (("hf_job", None, 1.0), (None, "missing flavour for an hf_job run")),
    (("hf_job", "gpu-x", 1.0), (None, "unknown flavour 'gpu-x' (not in the rate table dated 2026-10-26)")),
    ((None, None, 1.0), (None, "missing or unknown execution_context None")),
    (("mainframe", None, 1.0), (None, "missing or unknown execution_context 'mainframe'")),
]


@pytest.mark.parametrize(("args", "expected"), RUN_COST_TODAY)
def test_run_cost_gives_the_results_of_before_this_cycle(args: tuple[Any, ...], expected: tuple[Any, ...]) -> None:
    assert run_cost(*args) == expected


def test_run_cost_reads_the_rate_through_platform_rate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec O6: the rate of a platform and an instance type has one home, `platform_rate`. `run_cost` read the rate
    table itself, with its own copy of the lookup (review finding SKTI-R-B08). It asks `platform_rate` now, with the
    name of the platform (`hf_jobs`), not with the value of the run span (`hf_job`)."""
    from lakehouse import observability

    asked: list[tuple[str, str | None]] = []

    def rate(platform: str, instance_type: str | None) -> tuple[float | None, str | None]:
        asked.append((platform, instance_type))
        return (7.0, None)

    monkeypatch.setattr(observability, "platform_rate", rate)
    assert run_cost("hf_job", "cpu-basic", 2.0) == (14.0, None)
    assert run_cost("local", None, 2.0) == (14.0, None)  # also the free platform asks: one home has no second rule
    assert asked == [("hf_jobs", "cpu-basic"), ("local", None)]
    # a context or a flavour that `run_cost` refuses is refused before the rate is asked for
    assert run_cost(None, None, 1.0)[0] is None and run_cost("hf_job", None, 1.0)[0] is None
    assert len(asked) == 2


def test_a_changed_row_of_the_rate_table_changes_the_rate_and_the_run_cost(monkeypatch: pytest.MonkeyPatch) -> None:
    from lakehouse.observability import RATES_USD_PER_HOUR

    monkeypatch.setitem(RATES_USD_PER_HOUR, ("hf_jobs", "cpu-basic"), 0.5)
    assert platform_rate("hf_jobs", "cpu-basic") == (0.5, None)
    assert run_cost("hf_job", "cpu-basic", 2.0) == (1.0, None)


def test_the_platform_names_have_one_definition() -> None:
    """Spec O7: the names `local` and `hf_jobs`, and the value `hf_job` of the run span, are defined in
    `platform_info.py`. `observability.py` held a second copy of each, and of the pair `hf_jobs` and `hf_job` (review
    finding SKTI-R-B08). It reads them from there now, and it holds none of the three as a text of its own."""
    import ast
    import inspect

    from lakehouse import observability, platform_info

    assert (platform_info.LOCAL, platform_info.HF_JOBS, platform_info.HF_JOB_CONTEXT) == ("local", "hf_jobs", "hf_job")
    assert platform_info.platform_of_context("hf_job") == "hf_jobs"
    assert platform_info.platform_of_context("local") == "local"
    assert platform_info.execution_context_of(platform_info.HF_JOBS) == platform_info.HF_JOB_CONTEXT
    names = {platform_info.LOCAL, platform_info.HF_JOBS, platform_info.HF_JOB_CONTEXT}
    tree = ast.parse(inspect.getsource(observability))
    copies = [
        (node.lineno, node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in names
    ]
    assert copies == [], f"observability.py holds a platform name as a text of its own: {copies}"
    # the rate table is keyed by the one name of the platform
    assert all(platform == platform_info.HF_JOBS for platform, _instance in observability.RATES_USD_PER_HOUR)


def test_the_run_and_the_card_read_one_rate_row() -> None:
    rate, error = platform_rate("hf_jobs", "cpu-basic")
    assert (rate, error) == (0.01, None)
    assert run_cost("hf_job", "cpu-basic", 1.0) == (rate, None)
    assert platform_rate("local", None) == (0.0, None)
    assert platform_rate("hf_jobs", "gpu-x")[0] is None


@pytest.mark.parametrize(
    ("platform", "instance_type", "problem"),
    [
        ("hf_jobs", "gpu-x", "unknown instance type 'gpu-x' on hf_jobs (not in the rate table dated 2026-10-26)"),
        ("hf_jobs", None, "missing instance type for an hf_jobs run"),
        ("mainframe", None, "unknown platform 'mainframe' (not in the rate table dated 2026-10-26)"),
    ],
)
def test_a_rate_that_is_not_known_is_an_error_and_never_zero(
    platform: str, instance_type: str | None, problem: str
) -> None:
    assert platform_rate(platform, instance_type) == (None, problem)


def test_a_local_run_is_free_on_every_machine() -> None:
    assert platform_rate("local", "anything") == (0.0, None)


# --- the card spans go to the card rows, and never to the steps object (telemetry spec B7, B8) ----------------------


class _RecordingSink:
    """A `SpanSink` that counts its exports: each one is a write of the run's steps object."""

    def __init__(self) -> None:
        self.exports = 0
        self.rows: list[TaskRow] = []

    def export(self, rows: list[TaskRow]) -> None:
        self.exports += 1
        self.rows.extend(rows)


def _driver_spans() -> tuple[Any, ...]:
    spans, _lines = run_group(matches=[11], results={"a": "written"})
    return spans


def _plain_span(name: str) -> Any:
    providers = install_providers("memory")
    try:
        with step_span(name, log=_LOG):  # type: ignore[arg-type] - a registered name from the caller
            pass
        assert providers.span_exporter is not None
        (span,) = providers.span_exporter.get_finished_spans()
    finally:
        install_providers("off")
    return span


def test_a_card_span_goes_to_the_card_sink_only() -> None:
    sink, cards = _RecordingSink(), CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    exporter = LakeSpanExporter(sink, cards=cards)
    visits = [span for span in _driver_spans() if span.name == "lakehouse.compute.match"]
    exporter.export(visits)
    assert sink.exports == 0 and cards.pending() == 1  # no write of the steps object; the one result row is held
    exporter.export([_plain_span("lakehouse.run.dbt")])
    assert sink.exports == 1 and cards.pending() == 1
    assert [row.task for row in sink.rows] == ["lakehouse.run.dbt"]


def test_an_exporter_with_no_card_sink_drops_a_card_span() -> None:
    # The steps object never holds a card span (spec B8), also where no run stores card rows (a test, a library call).
    sink = _RecordingSink()
    LakeSpanExporter(sink).export(_driver_spans())
    assert sink.exports == 0


class _CalcStep:
    """A compute step of layer 1 that visits no match: the driver still opens its step span and tells its summary."""

    name, output_table, input_select, layer = "pitch_control", "pitch_control_values", "+fct_tracking_frames", 1

    @property
    def code_modules(self) -> dict[str, tuple[str, ...]]:
        return {self.name: ("lakehouse.compute.control",)}

    def __call__(self, cat: Any, **_: Any) -> ComputeOutcome:
        return ComputeOutcome(step=self.name, matches=0, rows=0, empty_matches=0, failed_matches=0)


def _timed_build(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
    start = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
    node = DbtNodeResult(
        "model.lakehouse.fct_actions", "success", None, started_at=start, completed_at=start + timedelta(seconds=2)
    )
    return DbtResult(success=True, results=[node], run_results_key=f"runs/dbt/{run_id}/run_results.json")


def test_the_steps_object_of_a_calc_run_is_as_before(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    # Telemetry spec B8: the three card span kinds never reach `runs/observability/{run_id}.json`. So the object
    # keeps its row keys, its one priced row and its write pattern (one write for each span that is not a card
    # span), and an older Space can read an object that this cycle's run wrote.
    writes: list[int] = []
    real = observability.write_task_rows

    def counting(storage: Any, run_id: str, rows: Any) -> None:
        writes.append(len(rows))
        real(storage, run_id, rows)

    monkeypatch.setattr(observability, "write_task_rows", counting)
    listed = entry("idsse_public", "J1")
    adapter = FakeAdapter("idsse_public", "idsse", "public", [listed], {("J1", "events"): b"J1-a\nJ1-b"})
    save_settings(kit.storage, [active("idsse_public")])
    env = {"LAKEHOUSE_EXECUTION_CONTEXT": "local"}
    run_id = new_run_id(NOW)
    with observe_run(kit.storage, run_id, env) as observed:
        result = run_ingestion(
            storage=kit.storage,
            trigger="cli",
            adapters={"idsse_public": adapter},  # type: ignore[dict-item]
            parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
            now=lambda: NOW,
            run_id=run_id,
            work_dir=kit.base / "work",
            env=env,
            dbt=_timed_build,
            compute=[_CalcStep()],  # type: ignore[list-item]
            card_rows=observed.card_rows,
            write_failures=observed.write_failures,
        )
    assert result.status == "ok", result.errors
    rows = read_task_rows(kit.storage, run_id)
    assert rows and not {row.task for row in rows} & CARD_SPAN_NAMES
    assert len([row for row in rows if row.cost_usd is not None]) == 1  # the run span, and no other row
    assert writes == list(range(1, len(rows) + 1))  # one write of the object for each of its rows, as before
    stored = json.loads(kit.storage.get("lake", observability.observability_key(run_id)))
    assert {key for row in stored for key in row} == {field.name for field in fields(TaskRow)}
    # the card spans did happen: their rows are in the lake, and not in the object
    with CatalogReader(kit.storage).session() as conn:
        units = conn.execute("SELECT card, unit FROM lake.main.ops_card_runs ORDER BY card, started_at").fetchall()
    assert ("pitch_control", "step") in units and ("fct_actions", "dbt_model") in units


# --- the log object: lines are held inside the compute match loop only (telemetry spec B8) ---------------------------


class _CountingStore:
    """A dict-backed store that counts its puts and can fail the next one."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.puts = 0
        self.fail_next = False
        self.fail_text = "the bucket did not answer"

    def put(self, root: str, key: str, data: bytes | Path) -> None:
        if self.fail_next:
            self.fail_next = False
            raise OSError(self.fail_text)
        self.puts += 1
        self.objects[(root, key)] = data if isinstance(data, bytes) else Path(data).read_bytes()

    def get(self, root: str, key: str) -> bytes:
        return self.objects[(root, key)]

    def exists(self, root: str, key: str) -> bool:
        return (root, key) in self.objects


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def store() -> _CountingStore:
    return _CountingStore()


def _no_report(record: logging.LogRecord) -> None:
    """In place of `handleError`: a failed write must not print its traceback in the test output."""


def _collector(store: _CountingStore, *, clock: Any = None) -> Any:
    handler: Any = collect_logs(store, "run-log") if clock is None else collect_logs(store, "run-log", clock=clock)
    handler.handleError = _no_report
    return handler


def _emit(collector: Any, message: str) -> None:
    collector.handle(logging.LogRecord("lakehouse.test", logging.INFO, __file__, 1, message, None, None))


def _lines(store: _CountingStore) -> list[str]:
    return [record.msg for record in reversed(read_logs(store, "run-log", limit=10_000))]


def _row(task: str) -> TaskRow:
    return TaskRow(
        run_id="run-log",
        task=task,
        parent_task="lakehouse.run",
        layer="bronze",
        started_at="2026-11-25T03:00:00+00:00",
        duration_seconds=1.5,
        row_count=10,
        state="ok",
        visibility="public",
        execution_context=None,
        flavour=None,
        cost_usd=None,
        cost_error=None,
    )


def test_a_line_outside_the_loop_is_written_at_once(store: _CountingStore) -> None:
    collector = _collector(store)
    _emit(collector, "lakehouse.run.dbt")
    assert store.puts == 1 and _lines(store) == ["lakehouse.run.dbt"]  # no tick, and a long step may follow


def test_inside_the_loop_a_line_waits_for_a_tick_after_the_interval(store: _CountingStore) -> None:
    clock = _Clock()
    collector = _collector(store, clock=clock)
    collector.hold()
    _emit(collector, "compute match")
    collector.tick()
    assert store.puts == 0  # younger than the interval
    clock.now += LOG_FLUSH_INTERVAL_SECONDS + 1
    collector.tick()
    assert store.puts == 1 and _lines(store) == ["compute match"]
    collector.tick()
    assert store.puts == 1  # nothing held: a tick writes nothing


def test_the_interval_counts_from_the_oldest_held_line(store: _CountingStore) -> None:
    clock = _Clock()
    collector = _collector(store, clock=clock)
    collector.hold()
    _emit(collector, "first")
    clock.now += LOG_FLUSH_INTERVAL_SECONDS - 1
    _emit(collector, "second")  # a newer line does not move the time of the oldest one
    clock.now += 2
    collector.tick()
    assert store.puts == 1 and _lines(store) == ["first", "second"]


def test_a_publish_and_the_loop_end_write_the_held_lines(store: _CountingStore) -> None:
    collector = _collector(store)
    collector.hold()
    _emit(collector, "compute match")
    collector.write_held()
    assert store.puts == 1
    _emit(collector, "compute match")
    collector.end_hold()
    assert store.puts == 2 and len(_lines(store)) == 2
    _emit(collector, "lakehouse.run.dbt")  # the loop is over: a line is written at once again
    assert store.puts == 3


def test_the_loop_end_and_a_publish_write_nothing_when_no_line_is_held(store: _CountingStore) -> None:
    collector = _collector(store)
    collector.hold()
    collector.write_held()
    collector.end_hold()
    assert store.puts == 0


def test_the_put_count_of_a_loop_does_not_grow_with_the_matches(store: _CountingStore) -> None:
    def puts(matches: int) -> int:
        store.puts = 0
        clock = _Clock()
        collector = _collector(store, clock=clock)
        collector.hold()
        for _ in range(matches):  # the whole loop takes 100 s of the fake clock
            _emit(collector, "compute match")
            clock.now += 100.0 / matches
            collector.tick()
        collector.end_hold()
        return store.puts

    assert puts(1000) == puts(100) <= 100.0 // LOG_FLUSH_INTERVAL_SECONDS + 1


def test_a_failed_write_is_retried_by_the_next_write_and_reported_once(store: _CountingStore) -> None:
    collector = _collector(store)
    store.fail_next = True
    _emit(collector, "first")
    assert collector.write_failed is True
    _emit(collector, "second")
    assert collector.write_failed is False and _lines(store) == ["first", "second"]


def test_a_failed_write_of_held_lines_keeps_them_for_the_next_write(store: _CountingStore) -> None:
    collector = _collector(store)
    collector.hold()
    _emit(collector, "first")
    store.fail_next = True
    collector.write_held()  # the publish goes on: a failed log write never stops a run
    assert collector.write_failed is True and store.puts == 0
    collector.end_hold()
    assert collector.write_failed is False and _lines(store) == ["first"]


def test_a_tick_tries_a_failed_write_again_one_interval_later(store: _CountingStore) -> None:
    # While the bucket does not answer, the loop's ticks must not ask it at every stop check of a scorer.
    clock = _Clock()
    collector = _collector(store, clock=clock)
    collector.hold()
    _emit(collector, "first")
    clock.now += LOG_FLUSH_INTERVAL_SECONDS + 1
    store.fail_next = True
    collector.tick()
    assert collector.write_failed is True and store.puts == 0
    store.fail_next = True
    collector.tick()
    assert store.fail_next is True  # the store was not asked: the interval starts again at a failed write
    store.fail_next = False
    clock.now += LOG_FLUSH_INTERVAL_SECONDS + 1
    collector.tick()
    assert collector.write_failed is False and _lines(store) == ["first"]


def test_a_failed_write_of_held_lines_is_reported_as_a_log_handler_reports_its_errors(store: _CountingStore) -> None:
    collector = _collector(store)
    reported: list[logging.LogRecord] = []
    collector.handleError = reported.append  # the standard library prints the traceback to stderr here
    collector.hold()
    _emit(collector, "first")
    store.fail_next = True
    collector.write_held()
    assert len(reported) == 1  # as for a line that `emit` could not write: the cause is not lost


class _LockProbeStore(_CountingStore):
    """A store that asks at each put whether another thread could take the lock of `handler` at that moment."""

    def __init__(self) -> None:
        super().__init__()
        self.handler: Any = None
        self.locked: list[bool] = []

    def put(self, root: str, key: str, data: bytes | Path) -> None:
        free: list[bool] = []

        def probe() -> None:
            got = self.handler.lock.acquire(blocking=False)
            free.append(got)
            if got:
                self.handler.lock.release()

        other = threading.Thread(target=probe)
        other.start()
        other.join()
        self.locked.append(not free[0])
        super().put(root, key, data)


def test_every_write_of_the_log_object_runs_under_the_handlers_lock() -> None:
    # Two writes cannot overlap and a later write never loses a line: each one holds the lock that `handle` holds
    # around `emit`, whoever asks for it (a line, a tick, a publish, the loop's end).
    store, clock = _LockProbeStore(), _Clock()
    collector = _collector(store, clock=clock)
    store.handler = collector
    _emit(collector, "outside the loop")
    collector.hold()
    _emit(collector, "held 1")
    clock.now += LOG_FLUSH_INTERVAL_SECONDS + 1
    collector.tick()
    _emit(collector, "held 2")
    collector.write_held()
    _emit(collector, "held 3")
    collector.end_hold()
    assert store.locked == [True, True, True, True]


# --- the failure rule: a failed write marks its writer, and never fails the run (telemetry spec B9) ------------------


def test_a_failed_write_of_the_steps_object_keeps_its_rows_for_the_next_export(store: _CountingStore) -> None:
    writer = ObservabilityWriter(store, "run-log")
    store.fail_next = True
    writer.export([_row("lakehouse.run.list")])  # it does not raise: telemetry never fails a run
    assert writer.write_failed is True and read_task_rows(store, "run-log") == []
    writer.export([_row("lakehouse.run.fetch")])
    assert writer.write_failed is False
    assert [row.task for row in read_task_rows(store, "run-log")] == ["lakehouse.run.list", "lakehouse.run.fetch"]


def test_the_failed_objects_are_named_with_their_cause_for_the_runs_warning(store: _CountingStore) -> None:
    collector, writer = _collector(store), ObservabilityWriter(store, "run-log")
    assert telemetry_write_failures(collector, writer) == {}
    store.fail_next = True
    _emit(collector, "first")
    assert telemetry_write_failures(collector, writer) == {"log": "OSError: the bucket did not answer"}
    store.fail_next = True
    writer.export([_row("lakehouse.run.list")])
    assert telemetry_write_failures(collector, writer) == {
        "log": "OSError: the bucket did not answer",
        "steps": "OSError: the bucket did not answer",
    }
    _emit(collector, "second")  # a good write clears the mark and its cause
    assert telemetry_write_failures(collector, writer) == {"steps": "OSError: the bucket did not answer"}


def test_the_cause_of_a_failed_write_is_masked(store: _CountingStore) -> None:
    secret = "s3cr3t-value-123"  # noqa: S105 - a test fixture value, not a real credential
    store.fail_text = f"403 for https://bucket.example/object?token={secret}"
    install_secret_masking({"HF_TOKEN": secret})
    try:
        collector, writer = _collector(store), ObservabilityWriter(store, "run-log")
        store.fail_next = True
        _emit(collector, "first")
        store.fail_next = True
        writer.export([_row("lakehouse.run.list")])
        causes = telemetry_write_failures(collector, writer)
    finally:
        remove_secret_masking()
    assert set(causes) == {"log", "steps"}  # the cause goes to `ops_errors` and to a log line
    assert all(cause.startswith("OSError: 403 for https://bucket.example/") for cause in causes.values())
    assert secret not in "".join(causes.values())


def test_the_run_end_tries_a_failed_write_once_more(store: _CountingStore) -> None:
    collector, writer = _collector(store), ObservabilityWriter(store, "run-log")
    store.fail_next = True
    _emit(collector, "lease released")
    store.fail_next = True
    writer.export([_row("lakehouse.run")])
    assert set(telemetry_write_failures(collector, writer)) == {"log", "steps"}
    assert retry_failed_writes(collector, writer) == {}  # the bucket answers again: both objects are whole
    assert _lines(store) == ["lease released"]
    assert [row.task for row in read_task_rows(store, "run-log")] == ["lakehouse.run"]


def test_the_run_end_retry_names_what_still_fails_and_writes_nothing_else(store: _CountingStore) -> None:
    collector, writer = _collector(store), ObservabilityWriter(store, "run-log")
    _emit(collector, "first")
    writer.export([_row("lakehouse.run.list")])
    puts = store.puts
    assert retry_failed_writes(collector, writer) == {} and store.puts == puts  # nothing failed: no write
    store.fail_next = True
    _emit(collector, "lease released")
    store.fail_next = True  # the one retry fails too
    assert retry_failed_writes(collector, writer) == {"log": "OSError: the bucket did not answer"}
    assert store.puts == puts
