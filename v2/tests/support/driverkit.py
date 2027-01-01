"""A fake step group for tests of the compute driver (`lakehouse.compute.base`, telemetry spec B2 to B4).

`run_group` runs `run_compute` on one fake group whose members give a chosen result for every match, with a fake
catalog and a fake bronze writer. It returns the spans that the run finished and the log lines of the run's logger.
The spans go to an exporter that this module holds, so a test can also see the order in which they end.

`collected_spans` and `collected_lines` give the same two records to a test that drives the loop itself, and
`tracking_lake` is the in-memory lake of the real tracking step drivers, with `tracking_frame` as the built frame of
its match.
"""

from __future__ import annotations

import logging
import warnings
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import duckdb
import pyarrow as pa
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

from lakehouse.compute.base import (
    ComputeOutcome,
    GroupMember,
    GroupResult,
    MatchBronze,
    SkipReason,
    run_compute,
    run_per_match_group,
)
from lakehouse.compute.control import UNBOUNDED, ComputeControl
from lakehouse.compute.recorder import ItemKind, Visit
from lakehouse.telemetry import current_trace_ids, install_providers

__all__ = [
    "CLOCK",
    "EINTR_TEXT",
    "KEY_SCHEMA",
    "RUN_LOGGER",
    "Conn",
    "CountingCall",
    "Produce",
    "Recorded",
    "Row",
    "StoringWriter",
    "Writer",
    "answering_control",
    "bronze",
    "collected_lines",
    "collected_spans",
    "eintr",
    "fake_catalog",
    "points",
    "run_group",
    "run_group_with_reader",
    "tally",
    "tracking_frame",
    "tracking_lake",
]

CLOCK = datetime(2026, 11, 25, tzinfo=UTC)
RUN_LOGGER = "lakehouse.runs.run"
#: The schema of the rows that `bronze` gives.
KEY_SCHEMA = pa.schema([pa.field("canonical_match_key", pa.int64())])
#: DuckDB's text of 2026-12-22 in its real form: the lake's folder, a DuckLake data file, the cause last. The file
#: name is not a real one.
EINTR_TEXT = (
    'IO Error: Cannot open file "/Volumes/Development/lakehouse/lake/data/main/gradientsports_matches/'
    'ducklake-00000000-0000-7000-8000-000000000001.parquet": Interrupted system call'
)
#: A digested module that every test can name: its digest is what a summary event must hold.
DEFAULT_CODE_MODULES = ("lakehouse.compute.control",)
#: What a member gives for a match: `written` (two rows), `done`, `empty`, or the exception that its scorer raised.
MemberResult = str | Exception
#: The function that gives the result of each member for one match.
Produce = Callable[[Any, int, Visit], Mapping[str, GroupResult]]


class Row:
    """The one row that a query of the fake connection gives."""

    def __init__(self, row: list[Any]) -> None:
        self._row = row

    def fetchone(self) -> list[Any]:
        return self._row


class Conn:
    """A connection for the write loop. The only query of the loop is the visibility lookup of `ops_matches`;
    `private` says what it finds."""

    def __init__(self, *, private: bool = False) -> None:
        self._private = private

    def execute(self, sql: str, params: Any = None) -> Row:
        return Row([self._private])


def fake_catalog(*, private: bool = False) -> Any:
    """A catalog for the write loop: its connection answers the visibility lookup, and it has no storage."""
    return type("_Cat", (), {"conn": Conn(private=private), "storage": None})()


class Writer:
    """A bronze writer that stores nothing. It holds the contract of the real writer for the rows of a match
    (`writer._check_rows`: the data carries a `match_key` column, all equal to the argument), and it keeps each match
    that was swapped in."""

    def __init__(self) -> None:
        self.swaps: list[int] = []

    def write_table(self, put: Any, *, match_key: int, **_: Any) -> tuple[str, int]:
        assert "match_key" in put.data.column_names
        assert set(put.data.column("match_key").to_pylist()) == {match_key}
        return ("written", match_key)

    def swap(self, match_key: int, parts: Any, tables: Any, *, also: Any) -> None:
        also()
        self.swaps.append(match_key)


class StoringWriter:
    """Stores what a real swap would leave behind: the match's rows' canonical key + `_source_hash`."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn
        self.writes: list[tuple[str, int]] = []
        self._pending: dict[int, tuple[str, str]] = {}

    def write_table(self, put: Any, *, match_key: int, **_: Any) -> tuple[str, int]:
        self._pending[match_key] = (str(put.table), put.source_hash)
        return ("written", match_key)

    def swap(self, match_key: int, parts: Any, tables: Any, *, also: Any) -> None:
        table, source_hash = self._pending.pop(match_key)
        self.conn.execute(
            f"CREATE TABLE IF NOT EXISTS lake.main.{table} (canonical_match_key BIGINT, _source_hash VARCHAR)"
        )
        self.conn.execute(f"DELETE FROM lake.main.{table} WHERE canonical_match_key = ?", [match_key])  # noqa: S608 - test constants, no outside input
        self.conn.execute(f"INSERT INTO lake.main.{table} VALUES (?, ?)", [match_key, source_hash])  # noqa: S608 - test constants, no outside input
        self.writes.append((table, match_key))
        also()


class _Spans(SpanExporter):
    """Keeps every finished span, in the order in which the spans end, and tells `on_end` each name."""

    def __init__(self, on_end: Callable[[str], None] | None) -> None:
        self.finished: list[ReadableSpan] = []
        self._on_end = on_end

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        for span in spans:
            self.finished.append(span)
            if self._on_end is not None:
                self._on_end(span.name)
        return SpanExportResult.SUCCESS


class _Lines(logging.Handler):
    """Keeps every record. As the run's JSON handler does, it reads the current span when the line is written
    (`lakehouse.logging`), and keeps the id on the record as `span_id`."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        record.span_id = current_trace_ids()[1]
        self.records.append(record)


@contextmanager
def collected_spans() -> Generator[list[ReadableSpan], None, None]:
    """The spans that finish inside the block, in the order in which they end. The block has the telemetry providers
    of a run; they are off again after it."""
    exporter = _Spans(None)
    install_providers("export", exporter=exporter)
    try:
        yield exporter.finished
    finally:
        install_providers("off")


class Recorded:
    """The reads of what a scripted compute recorded, for a class that keeps its spans and its errors."""

    spans: list[Any]
    errors: list[dict[str, Any]]

    def of(self, kind: str) -> list[dict[str, Any]]:
        """Each recorded error of the kind `kind`, in order."""
        return [error for error in self.errors if error["kind"] == kind]

    def visits(self) -> list[Any]:
        return [span for span in self.spans if span.name == "lakehouse.compute.match"]

    def _events(self, name: str) -> list[dict[str, Any]]:
        return [dict(event.attributes or {}) for span in self.visits() for event in span.events if event.name == name]

    def results(self) -> dict[str, list[dict[str, Any]]]:
        """Each card's result events, in order. One result event gives one row of `ops_card_matches`."""
        found: dict[str, list[dict[str, Any]]] = {}
        for event in self._events("lakehouse.compute.result"):
            found.setdefault(str(event["lakehouse.card"]), []).append(event)
        return found

    def counts(self) -> list[tuple[str, str, str, int]]:
        """Each count event as (card, kind, reason, items), sorted."""
        return sorted(
            (
                str(event["lakehouse.card"]),
                str(event["lakehouse.kind"]),
                str(event["lakehouse.reason"]),
                int(event["lakehouse.items"]),
            )
            for event in self._events("lakehouse.compute.count")
        )


@contextmanager
def collected_lines(logger_name: str = RUN_LOGGER) -> Generator[list[logging.LogRecord], None, None]:
    """The records that the logger `logger_name` gets inside the block, from the level INFO."""
    lines = _Lines()
    logger = logging.getLogger(logger_name)
    level = logger.level
    logger.addHandler(lines)
    logger.setLevel(logging.INFO)
    try:
        yield lines.records
    finally:
        logger.removeHandler(lines)
        logger.setLevel(level)


def tracking_lake() -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with `lake` attached, for the real tracking step drivers: plain tables stand in for the
    gold views, with one public IDSSE match (key 7, home team 100). The caller closes it."""
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS lake")
    c.execute(
        "CREATE TABLE lake.main.fct_tracking_frames "
        "(canonical_match_key BIGINT, match_key BIGINT, provider VARCHAR, x DOUBLE)"
    )
    c.execute("INSERT INTO lake.main.fct_tracking_frames VALUES (7, 7, 'idsse', 1.0), (7, 7, 'idsse', 2.0)")
    c.execute(
        "CREATE TABLE lake.main.fct_tracking_ball (canonical_match_key BIGINT, match_key BIGINT, time_seconds DOUBLE)"
    )
    c.execute("INSERT INTO lake.main.fct_tracking_ball VALUES (7, 7, 0.0), (7, 7, 0.04)")
    c.execute(
        "CREATE TABLE lake.main.fct_match_params (canonical_match_key BIGINT, provider VARCHAR, home_team_key BIGINT)"
    )
    c.execute("INSERT INTO lake.main.fct_match_params VALUES (7, 'idsse', 100)")
    c.execute(
        "CREATE TABLE lake.main.fct_roster_gk "
        "(canonical_match_key BIGINT, canonical_team_key BIGINT, canonical_player_key BIGINT)"
    )
    c.execute("INSERT INTO lake.main.fct_roster_gk VALUES (7, 100, 1), (7, 200, 11)")
    c.execute("CREATE TABLE lake.main.fct_actions (canonical_match_key BIGINT, action_id INTEGER, time_seconds DOUBLE)")
    c.execute("INSERT INTO lake.main.fct_actions VALUES (7, 1, 0.5)")
    c.execute("CREATE TABLE lake.main.ops_matches (match_key BIGINT, visibility VARCHAR)")
    c.execute("INSERT INTO lake.main.ops_matches VALUES (7, 'public')")
    c.execute("CREATE TABLE lake.main.ops_canonical_pointers (entity VARCHAR, record_key BIGINT, canonical_key BIGINT)")
    return c


class CountingCall:
    """A frame builder or a scorer of a tracking step: it gives `result` or raises `exc`, and it keeps its calls."""

    def __init__(self, result: Any = None, exc: BaseException | None = None) -> None:
        self.calls = 0
        self.kwargs: list[dict[str, Any]] = []
        self.result = result
        self.exc = exc

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        self.kwargs.append(kwargs)
        if self.exc is not None:
            raise self.exc
        return self.result


def tracking_frame() -> Any:
    """One built frame of the match of `tracking_lake`: a player of each team (home 100, away 200) and the ball."""
    import pandas as pd  # pyright: ignore[reportMissingTypeStubs]

    return pd.DataFrame(
        {"game_id": [7, 7, 7], "team_id": [100, 200, None], "is_ball": [False, False, True], "frame_id": [0, 0, 0]}
    )


def bronze(rows: int, source_hash: str = "h" * 16) -> MatchBronze:
    """The rows of one card for one match."""
    return MatchBronze(
        data=pa.table({"canonical_match_key": pa.array([0] * rows, pa.int64())}), source_hash=source_hash
    )


def eintr() -> duckdb.IOException:
    """A file open that the operating system interrupted."""
    return duckdb.IOException(EINTR_TEXT)


def tally(outcome: ComputeOutcome) -> tuple[int, int, int, int, int]:
    """(matches, rows, empty, failed, deferred) of one outcome."""
    return (outcome.matches, outcome.rows, outcome.empty_matches, outcome.failed_matches, outcome.deferred_matches)


class _Group:
    """A step group whose members give one chosen result for every match (a `ComputeStepGroup`)."""

    layer = 1
    input_select = "+fct_tracking_frames"

    def __init__(
        self,
        names: Sequence[str],
        matches: Sequence[int],
        results: Mapping[str, MemberResult] | BaseException,
        code_modules: Mapping[str, tuple[str, ...]],
        counts: Sequence[tuple[str, ItemKind, str, int]],
        warns: Sequence[type[Warning]],
    ) -> None:
        self.names = tuple(names)
        self.output_tables = tuple(f"{name}_values" for name in names)
        self.code_modules = dict(code_modules)
        self._matches = list(matches)
        self._results = results
        self._counts = list(counts)
        self._warns = list(warns)

    def _produce(self, row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        with visit.phase("build", *self.names):
            for kind in self._warns:
                warnings.warn("a library warning", kind, stacklevel=1)
        for card, kind, reason, items in self._counts:
            visit.count(card, kind, reason, items)
        if isinstance(self._results, BaseException):
            raise self._results
        given: dict[str, GroupResult] = {}
        for name in self.names:
            result = self._results[name]
            if isinstance(result, Exception):
                given[name] = result
            else:
                given[name] = {"written": bronze(2), "done": SkipReason.DONE, "empty": SkipReason.EMPTY}[result]
        return given

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: ComputeControl = UNBOUNDED
    ) -> tuple[ComputeOutcome, ...]:
        return run_per_match_group(
            cat,
            step="+".join(self.names),
            members=tuple(GroupMember(name, f"{name}_values", KEY_SCHEMA) for name in self.names),
            matches=self._matches,
            match_key_of=int,
            produce=self._produce,
            run_id=run_id,
            now=now,
            error=error,
            writer=cast("Any", Writer()),
            control=control,
        )


def answering_control(
    *,
    may_start: Sequence[bool] = (True,),
    stop: Sequence[bool] = (False,),
    on_written: Callable[[], None] = lambda: None,
) -> ComputeControl:
    """A control with no deadline. `may_start` and `stop` give the answers of `may_start_match` and `should_stop` in
    order; the last answer of each stands for every later call. It is a `ComputeControl`, so the driver can make its
    own copy of it (`dataclasses.replace`), and the copy gives the same answers."""
    starts, stops = list(may_start), list(stop)

    def answer(answers: list[bool]) -> bool:
        return answers.pop(0) if len(answers) > 1 else answers[0]

    class _Answering(ComputeControl):
        def may_start_match(self) -> bool:
            return answer(starts)

        def should_stop(self) -> bool:
            return answer(stops)

    return _Answering(
        soft_deadline=None, hard_deadline=None, now=lambda: CLOCK, stop=lambda: False, on_written=on_written
    )


def run_group(
    *,
    matches: Sequence[int],
    results: Mapping[str, MemberResult] | BaseException,
    members: Sequence[str] | None = None,
    may_start: Sequence[bool] = (True,),
    code_modules: Mapping[str, tuple[str, ...]] | None = None,
    counts: Sequence[tuple[str, ItemKind, str, int]] = (),
    warns: Sequence[type[Warning]] = (),
    on_written: Callable[[], None] = lambda: None,
    on_span_end: Callable[[str], None] | None = None,
    install: bool = True,
    private: bool = False,
    metric_reader: InMemoryMetricReader | None = None,
    errors: list[dict[str, Any]] | None = None,
    resource: Mapping[str, Any] | None = None,
) -> tuple[tuple[ReadableSpan, ...], list[logging.LogRecord]]:
    """Run one layer of `run_compute` on a fake group and return (the finished spans, the run's log lines).

    `results` gives each member's result for every match, or one exception that the group's `produce` raises.
    `install=False` leaves the telemetry providers as the caller set them (no span is collected). `resource` is
    the resource of the run's tracer provider (the platform and the processor of the run).
    """
    names = tuple(members) if members is not None else tuple(cast("Mapping[str, Any]", results))
    modules = dict(code_modules) if code_modules is not None else dict.fromkeys(names, DEFAULT_CODE_MODULES)
    group = _Group(names, matches, results, modules, counts, warns)
    exporter = _Spans(on_span_end)
    if install:
        install_providers("export", exporter=exporter, metric_reader=metric_reader, resource=cast("Any", resource))
    lines = _Lines()
    logger = logging.getLogger(RUN_LOGGER)
    level = logger.level
    logger.addHandler(lines)
    logger.setLevel(logging.INFO)
    recorded = errors if errors is not None else []

    def error(**kw: Any) -> None:
        recorded.append(kw)

    control = answering_control(may_start=may_start, on_written=on_written)
    cat = fake_catalog(private=private)
    try:
        run_compute(
            cat,
            run_id="run-driver",
            caps=cast("Any", None),
            now=lambda: CLOCK,
            steps=[cast("Any", group)],
            layer=1,
            error=cast("Any", error),
            control_for=lambda _layer: control,
        )
    finally:
        logger.removeHandler(lines)
        logger.setLevel(level)
        if install:
            install_providers("off")
    return tuple(exporter.finished), lines.records


def run_group_with_reader(
    *, matches: Sequence[int], counts: Sequence[tuple[str, ItemKind, str, int]]
) -> tuple[tuple[ReadableSpan, ...], InMemoryMetricReader]:
    """Run a group of the cards that `counts` names, each `written` for every match, with an in-memory metric
    reader. It returns (the finished spans, the reader)."""
    reader = InMemoryMetricReader()
    cards = tuple(dict.fromkeys(card for card, _kind, _reason, _items in counts))
    spans, _lines = run_group(
        matches=matches, results=dict.fromkeys(cards, "written"), counts=counts, metric_reader=reader
    )
    return spans, reader


def points(reader: InMemoryMetricReader, name: str) -> list[Any]:
    """The data points of the metric `name` that the reader holds."""
    data: Any = reader.get_metrics_data()
    resources: list[Any] = [] if data is None else list(data.resource_metrics)
    found: list[Any] = []
    for resource_metrics in resources:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name == name:
                    found.extend(metric.data.data_points)
    return found
