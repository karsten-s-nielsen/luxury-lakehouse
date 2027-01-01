"""The records of a fan-out: its three kinds of span and the rows that the card buffer makes of them (delegation spec
D17; plan decision 5, Task 10).

Each test names the break it catches: a row of a delegate table that is lost because its span held more events than
the SDK keeps, a value that the reader takes from another place than the writer gave it, and a fan-out row that
names another end state than the first that applies.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest
from namekit import unregistered_names
from opentelemetry.sdk.trace import ReadableSpan

from lakehouse.card_rows import CARD_SPAN_NAMES, CardRowBuffer
from lakehouse.delegate import records
from lakehouse.delegate.records import (
    END_STATES,
    MAX_EVENTS,
    Difference,
    FanoutRow,
    FanoutSpan,
    JobRow,
    SourceRow,
    UnitRow,
    end_state,
    record_jobs,
    record_match,
)
from lakehouse.observability import RATE_TABLE_DATE
from lakehouse.runs import history
from lakehouse.telemetry import hex_ids, install_providers

STEP = "pitch_control+shape_graphs"
RESOURCE: dict[str, Any] = {
    "service.name": "lakehouse",
    "service.version": "0.5.0",
    "lakehouse.platform": "local",
    "lakehouse.platform_source": "default",
    "lakehouse.cpu_count": 12,
    "host.arch": "arm64",
    "os.type": "darwin",
}
T0 = datetime(2026, 12, 30, 8, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 30, 8, 1, 30, 250000, tzinfo=UTC)
T2 = datetime(2026, 12, 30, 8, 16, 30, tzinfo=UTC)


@pytest.fixture
def conn(tmp_path: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    con = duckdb.connect()
    con.execute(f"ATTACH '{(tmp_path / 'lake.duckdb').as_posix()}' AS lake")
    try:
        yield con
    finally:
        con.close()


@pytest.fixture
def spans() -> Iterator[Any]:
    """The finished spans of the test, by a function that reads them."""
    providers = install_providers("memory", resource=cast("Any", RESOURCE))
    try:
        exporter = providers.span_exporter
        assert exporter is not None
        yield exporter.get_finished_spans
    finally:
        install_providers("off")


def _unit(card: str = "pitch_control", period: int | None = 1, **changes: Any) -> UnitRow:
    fields: dict[str, Any] = {
        "card": card,
        "period": period,
        "attempt": 1,
        "job_id": "job-1",
        "outcome": "rows",
        "rows": 1100,
        "check_seconds": 0.25,
        "build_seconds": 13.5,
        "score_seconds": 366.125,
        "peak_bytes": 6_408 * 2**20,
        "cpu_model": "AMD EPYC 7R13",
        "error_type": None,
    }
    return UnitRow(**{**fields, **changes})


def _launched(job_id: str = "job-1") -> JobRow:
    return JobRow("launched", job_id, "run-1", STEP, "cpu-upgrade", 7200)


def _ended(job_id: str = "job-1", **changes: Any) -> JobRow:
    fields: dict[str, Any] = {
        "row_kind": "ended",
        "job_id": job_id,
        "launched_run_id": "run-1",
        "step": STEP,
        "flavor": "cpu-upgrade",
        "timeout_seconds": 7200,
        "created_at": T0,
        "started_at": T1,
        "ended_at": T2,
        "end_class": "completed",
    }
    return JobRow(**{**fields, **changes})


def _stored(conn: duckdb.DuckDBPyConnection, found: Sequence[ReadableSpan], run_id: str = "run-2") -> int:
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date=RATE_TABLE_DATE)
    for span in found:
        buffer.add_span(span)
    assert buffer.take_refusals() == []
    return buffer.drain(conn, run_id=run_id)


def _ids(span: ReadableSpan) -> dict[str, str]:
    context = span.get_span_context()
    assert context is not None
    trace_id, span_id = hex_ids(context)
    return {"trace_id": trace_id, "span_id": span_id}


def _named(found: Sequence[ReadableSpan], name: str) -> list[ReadableSpan]:
    return [span for span in found if span.name == name]


# --- the three kinds of span ----------------------------------------------------------------------------------------


def test_the_three_span_names_are_card_spans() -> None:
    """The exporter of a run gives a card span to the card buffer and makes no row of the steps object of it."""
    assert {"lakehouse.delegate.fanout", "lakehouse.delegate.match", "lakehouse.delegate.jobs"} <= CARD_SPAN_NAMES


def test_drain_writes_the_four_tables(conn: duckdb.DuckDBPyConnection, spans: Any) -> None:
    """A match span with one source event and two unit events, a jobs span with two job events and a fan-out span
    give the rows of the four tables, with the values of the events and the ids of their spans."""
    fanout = FanoutSpan(STEP)
    units = [_unit(period=1), _unit(period=2, outcome="empty", rows=0, peak_bytes=None)]
    record_match(STEP, 7, [SourceRow.served("pitch_control", units)], units)
    record_jobs(STEP, [_launched(), _ended()])
    fanout.end(
        FanoutRow(
            code_id="c" * 64,
            budget_seconds=5525.0,
            stale_matches=5,
            job_matches=4,
            units=8,
            jobs=2,
            served_matches=3,
            compared_matches=1,
            local_matches=1,
            no_plan_matches=0,
            plan_seconds=1.5,
            stage_seconds=20.25,
            wait_seconds=600.0,
            uploaded_bytes=74_400_000,
            differences=(Difference(7, "pitch_control", 2.6e-7), Difference(7, "shape_graphs", 0.0)),
            end_state="complete",
        )
    )
    found = spans()
    (match_span,) = _named(found, "lakehouse.delegate.match")
    (jobs_span,) = _named(found, "lakehouse.delegate.jobs")
    (fanout_span,) = _named(found, "lakehouse.delegate.fanout")
    assert _stored(conn, found) == 1 + 2 + 2 + 1

    assert history.read_table(conn, "ops_delegate_matches") == [
        {
            "run_id": "run-2",
            "step": STEP,
            "card": "pitch_control",
            "match_key": 7,
            "source": "served",
            "reason": None,
            "unit_seconds": 2 * (0.25 + 13.5 + 366.125),
            "cpu_model": "AMD EPYC 7R13",
            **_ids(match_span),
        }
    ]
    stored = conn.execute(
        "SELECT * EXCLUDE (trace_id, span_id) FROM lake.main.ops_delegate_units ORDER BY period"
    ).fetchall()
    of_unit = ("run-2", STEP, "pitch_control", 7)
    times = (0.25, 13.5, 366.125)
    assert stored == [
        (*of_unit, 1, 1, "job-1", "rows", 1100, *times, 6_408 * 2**20, "AMD EPYC 7R13", None),
        (*of_unit, 2, 1, "job-1", "empty", 0, *times, None, "AMD EPYC 7R13", None),
    ]
    assert conn.execute("SELECT DISTINCT trace_id, span_id FROM lake.main.ops_delegate_units").fetchall() == [
        tuple(_ids(match_span).values())
    ]
    jobs = conn.execute("SELECT * FROM lake.main.ops_delegate_jobs ORDER BY row_kind DESC").fetchall()
    of_job = ("job-1", "run-1", STEP, "cpu-upgrade", 7200)
    rate = (0.03, RATE_TABLE_DATE, *_ids(jobs_span).values())
    assert jobs == [
        ("run-2", "launched", *of_job, None, None, None, None, *rate),
        ("run-2", "ended", *of_job, T0, T1, T2, "completed", *rate),
    ]
    (row,) = history.read_table(conn, "ops_delegate_fanouts")
    assert json.loads(row.pop("differences")) == [
        {"match_key": 7, "card": "pitch_control", "largest_difference": 2.6e-7},
        {"match_key": 7, "card": "shape_graphs", "largest_difference": 0.0},
    ]
    opened_at = row.pop("opened_at")
    assert opened_at.tzinfo is not None and abs((datetime.now(UTC) - opened_at).total_seconds()) < 600
    assert row == {
        "run_id": "run-2",
        "step": STEP,
        "code_id": "c" * 64,
        "budget_seconds": 5525.0,
        "stale_matches": 5,
        "job_matches": 4,
        "units": 8,
        "jobs": 2,
        "served_matches": 3,
        "compared_matches": 1,
        "local_matches": 1,
        "no_plan_matches": 0,
        "plan_seconds": 1.5,
        "stage_seconds": 20.25,
        "wait_seconds": 600.0,
        "uploaded_bytes": 74_400_000,
        "comparisons": 2,
        "largest_difference": 2.6e-7,
        "end_state": "complete",
        **_ids(fanout_span),
    }


def test_the_row_of_a_served_card_sums_its_own_units() -> None:
    """The seconds of a served card are the check, build and score seconds of its own units, and its CPU model names
    each model once, in the order of the names. The breaks: a card with the seconds of the other card of its step, and
    a visit that names one of two processors."""
    units = [
        _unit(period=1, check_seconds=1.0, build_seconds=10.0, score_seconds=100.0),
        _unit(period=2, check_seconds=2.0, build_seconds=20.0, score_seconds=200.0, cpu_model="AMD EPYC 7B13"),
        _unit(period=3, check_seconds=0.5, build_seconds=0.0, score_seconds=0.0),
        _unit("shape_graphs", 1, check_seconds=0.0, build_seconds=0.0, score_seconds=7.0, cpu_model="Intel Xeon 8375C"),
    ]
    assert SourceRow.served("pitch_control", units) == SourceRow(
        "pitch_control", "served", unit_seconds=333.5, cpu_model="AMD EPYC 7B13, AMD EPYC 7R13"
    )
    assert SourceRow.served("shape_graphs", units) == SourceRow(
        "shape_graphs", "served", unit_seconds=7.0, cpu_model="Intel Xeon 8375C"
    )


def test_rows_with_the_values_that_a_record_can_lack(conn: duckdb.DuckDBPyConnection, spans: Any) -> None:
    """A whole-match unit has no period; a raised unit has the class name of its exception; a `local` source has its
    reason; a job that HF no longer knows has no time, no flavour and no rate; a fan-out that ended before its plan
    has no code id, no budget and no largest difference."""
    fanout = FanoutSpan("line_breaking")
    record_match(
        "line_breaking",
        -9,
        [SourceRow("line_breaking", "local", "unit_raised")],
        [_unit("line_breaking", None, outcome="raised", rows=0, error_type="ValueError")],
    )
    record_jobs(
        "line_breaking",
        [
            _ended(
                created_at=None,
                started_at=None,
                ended_at=None,
                end_class="unknown",
                flavor=None,
                timeout_seconds=None,
                launched_run_id=None,
                step=None,
            ),
            _ended("job-2", flavor="a-flavour-with-no-rate"),
        ],
    )
    fanout.end(FanoutRow(code_id=None, budget_seconds=None, end_state="not_private"), error_type="NotPrivate")
    found = spans()
    assert _stored(conn, found) == 1 + 1 + 2 + 1
    assert conn.execute(
        "SELECT match_key, source, reason, unit_seconds, cpu_model FROM lake.main.ops_delegate_matches"
    ).fetchall() == [(-9, "local", "unit_raised", None, None)]
    assert conn.execute("SELECT period, outcome, error_type FROM lake.main.ops_delegate_units").fetchall() == [
        (None, "raised", "ValueError")
    ]
    jobs = conn.execute(
        "SELECT job_id, launched_run_id, step, flavor, timeout_seconds, created_at, started_at, ended_at, end_class, "
        "rate_usd_per_hour, rate_table_date FROM lake.main.ops_delegate_jobs ORDER BY job_id"
    ).fetchall()
    assert jobs == [
        ("job-1", None, None, None, None, None, None, None, "unknown", None, RATE_TABLE_DATE),
        ("job-2", "run-1", STEP, "a-flavour-with-no-rate", 7200, T0, T1, T2, "completed", None, RATE_TABLE_DATE),
    ]
    assert conn.execute(
        "SELECT step, code_id, budget_seconds, comparisons, largest_difference, differences, end_state "
        "FROM lake.main.ops_delegate_fanouts"
    ).fetchall() == [("line_breaking", None, None, 0, None, "[]", "not_private")]
    (fanout_span,) = _named(found, "lakehouse.delegate.fanout")
    assert fanout_span.status.is_ok is False
    assert dict(fanout_span.attributes or {})["lakehouse.error_type"] == "NotPrivate"


def test_drain_with_no_delegate_row_makes_the_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Review focus 2: a drain with no row of a delegate table leaves the four tables, empty. So a run with no dbt
    step, which makes no table before its drain, has them."""
    assert _stored(conn, []) == 0
    for table in (*history.CARD_TABLES, *history.DELEGATE_TABLES):
        assert conn.execute(f"SELECT count(*) FROM lake.main.{table}").fetchone() == (0,)  # noqa: S608 - constants


def test_the_rows_of_two_drains_stay_apart(conn: duckdb.DuckDBPyConnection, spans: Any) -> None:
    record_jobs(STEP, [_launched()])
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date=RATE_TABLE_DATE)
    for span in spans():
        buffer.add_span(span)
    assert buffer.pending() == 1
    assert buffer.drain(conn, run_id="run-1") == 1
    assert buffer.pending() == 0
    assert buffer.drain(conn, run_id="run-2") == 0
    assert conn.execute("SELECT run_id, row_kind FROM lake.main.ops_delegate_jobs").fetchall() == [
        ("run-1", "launched")
    ]


def test_many_events(conn: duckdb.DuckDBPyConnection, spans: Any) -> None:
    """Review focus 5: the SDK keeps 128 events of a span, and drops the others with no error. 130 job rows and 130
    unit rows of one match are all stored, and no span of the two kinds holds more than 100 events."""
    assert MAX_EVENTS == 100
    record_jobs(STEP, [_ended(f"job-{number}") for number in range(130)])
    sources = [SourceRow("pitch_control", "compared"), SourceRow("shape_graphs", "compared")]
    record_match(STEP, 7, sources, [_unit(period=number) for number in range(130)])
    found = spans()
    assert sorted(len(span.events) for span in _named(found, "lakehouse.delegate.jobs")) == [30, 100]
    assert sorted(len(span.events) for span in _named(found, "lakehouse.delegate.match")) == [32, 100]
    for span in _named(found, "lakehouse.delegate.match"):
        assert dict(span.attributes or {})["lakehouse.match_key"] == 7  # each further span names the match
    assert all(span.dropped_events == 0 for span in found)
    assert _stored(conn, found) == 130 + 2 + 130
    assert conn.execute("SELECT count(DISTINCT job_id) FROM lake.main.ops_delegate_jobs").fetchone() == (130,)
    assert conn.execute("SELECT count(DISTINCT period) FROM lake.main.ops_delegate_units").fetchone() == (130,)
    assert conn.execute("SELECT card, source FROM lake.main.ops_delegate_matches ORDER BY card").fetchall() == [
        ("pitch_control", "compared"),
        ("shape_graphs", "compared"),
    ]


def test_a_record_with_no_row_makes_no_span(spans: Any) -> None:
    record_jobs(STEP, [])
    record_match(STEP, 7, [], [])
    assert spans() == ()


def test_a_fanout_span_ends_once(spans: Any) -> None:
    """A close after a clean-up of the opening, or a second close, adds no second fan-out row."""
    fanout = FanoutSpan(STEP)
    assert fanout.ended is False
    fanout.end(FanoutRow(code_id=None, budget_seconds=None, end_state="failed"), error_type="OSError")
    assert fanout.ended is True
    fanout.end(FanoutRow(code_id=None, budget_seconds=None, end_state="complete"))
    (span,) = spans()
    assert dict(span.attributes or {})["lakehouse.delegate.end_state"] == "failed"


# --- the end state --------------------------------------------------------------------------------------------------


def test_end_state_is_the_first_that_applies() -> None:
    """Plan decision 23: the order of the list in "Interfaces"."""
    assert END_STATES == (
        "not_private",
        "wrong_lake",
        "blocked",
        "mismatch",
        "refused",
        "failed",
        "unavailable",
        "stopped",
        "below_min",
        "no_time",
        "wait_limit",
        "complete",
    )
    assert end_state([]) == "complete"
    assert end_state(["wait_limit", "below_min"]) == "below_min"
    assert end_state(["stopped", "unavailable", "mismatch"]) == "mismatch"
    for index, state in enumerate(END_STATES):
        assert end_state(END_STATES[index:]) == state
    with pytest.raises(ValueError, match="ended"):
        end_state(["ended"])


# --- the names ------------------------------------------------------------------------------------------------------


def test_each_name_of_the_records_is_in_the_register() -> None:
    """The writer holds each span, event and attribute name as a literal of the register (ADR-009)."""
    assert unregistered_names(records) == []
