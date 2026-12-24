"""A fake step group for tests of the compute driver (`lakehouse.compute.base`, telemetry spec B2 to B4).

`run_group` runs `run_compute` on one fake group whose members give a chosen result for every match, with a fake
catalog and a fake bronze writer. It returns the spans that the run finished and the log lines of the run's logger.
The spans go to an exporter that this module holds, so a test can also see the order in which they end.

`collected_spans` and `collected_lines` give the same two records to a test that drives the loop itself, and
`tracking_lake` is the in-memory lake of the real tracking step drivers.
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
    "RUN_LOGGER",
    "Conn",
    "Row",
    "StoringWriter",
    "Writer",
    "collected_lines",
    "collected_spans",
    "fake_catalog",
    "points",
    "run_group",
    "run_group_with_reader",
    "tracking_lake",
]

CLOCK = datetime(2026, 11, 25, tzinfo=UTC)
RUN_LOGGER = "lakehouse.runs.run"
_SCHEMA = pa.schema([pa.field("canonical_match_key", pa.int64())])
#: A digested module that every test can name: its digest is what a summary event must hold.
DEFAULT_CODE_MODULES = ("lakehouse.compute.control",)
#: What a member gives for a match: `written` (two rows), `done`, `empty`, or the exception that its scorer raised.
MemberResult = str | Exception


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


def _bronze(rows: int) -> MatchBronze:
    return MatchBronze(data=pa.table({"canonical_match_key": pa.array([0] * rows, pa.int64())}), source_hash="h" * 16)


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
                given[name] = {"written": _bronze(2), "done": SkipReason.DONE, "empty": SkipReason.EMPTY}[result]
        return given

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: ComputeControl = UNBOUNDED
    ) -> tuple[ComputeOutcome, ...]:
        return run_per_match_group(
            cat,
            step="+".join(self.names),
            members=tuple(GroupMember(name, f"{name}_values", _SCHEMA) for name in self.names),
            matches=self._matches,
            match_key_of=int,
            produce=self._produce,
            run_id=run_id,
            now=now,
            error=error,
            writer=cast("Any", Writer()),
            control=control,
        )


def _control(may_start: Sequence[bool] | None, on_written: Callable[[], None] | None) -> ComputeControl:
    """A control with no deadline. `may_start` gives the answers of `may_start_match` in order; its last answer
    stands for every later call. It is a `ComputeControl`, so the driver can make its own copy of it
    (`dataclasses.replace`), and the copy gives the same answers."""
    answers = list(may_start) if may_start is not None else [True]

    class _Answering(ComputeControl):
        def may_start_match(self) -> bool:
            return answers.pop(0) if len(answers) > 1 else answers[0]

    return _Answering(
        soft_deadline=None,
        hard_deadline=None,
        now=lambda: CLOCK,
        stop=lambda: False,
        on_written=on_written if on_written is not None else (lambda: None),
    )


def run_group(
    *,
    matches: Sequence[int],
    results: Mapping[str, MemberResult] | BaseException,
    members: Sequence[str] | None = None,
    may_start: Sequence[bool] | None = None,
    code_modules: Mapping[str, tuple[str, ...]] | None = None,
    counts: Sequence[tuple[str, ItemKind, str, int]] = (),
    warns: Sequence[type[Warning]] = (),
    on_written: Callable[[], None] | None = None,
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

    control = _control(may_start, on_written)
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
