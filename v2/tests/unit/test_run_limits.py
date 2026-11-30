"""The limit check at the run end (telemetry spec B13): the rejected share by reason, and the two timing measures
against a baseline of comparable earlier runs. The check reads the three card tables with SQL.

The catalog of these tests is a plain in-memory DuckDB with the three tables: the check needs no DuckLake feature.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import duckdb
import pyarrow as pa
import pytest
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings
from workflowkit import HF, LOCAL_RESOURCE, create_views, seed, unit, visit

from lakehouse.card_rows import CardRowBuffer
from lakehouse.cards.model import CardLimits
from lakehouse.compute.base import ComputeOutcome, SkipReason, run_per_match_bronze
from lakehouse.compute.recorder import Visit
from lakehouse.observability import InMemorySink
from lakehouse.runs import limits as limits_module
from lakehouse.runs import run as run_module
from lakehouse.runs.dbt import DbtResult
from lakehouse.runs.history import create_card_tables, write_card_rows
from lakehouse.runs.limits import (
    BASELINE_MIN_MATCHES,
    BASELINE_MIN_RUNS,
    BASELINE_RUNS,
    LimitBreach,
    breach_message,
    check_limits,
)
from lakehouse.runs.run import RunResult, run_ingestion
from lakehouse.telemetry import install_providers
from lakehouse.telemetry_export import LakeSpanExporter

_T0 = datetime(2026, 11, 1, 3, 0, 0, tzinfo=UTC)
#: The run context of the kit, with what a compute step adds to it.
_HF: dict[str, Any] = HF | {
    "backend": "numba",
    "library_versions": "silly-kicks=4.145.0",
    "code_digest": "digest-1",
}
_LOCAL: dict[str, Any] = _HF | {
    "platform": "local",
    "platform_source": "default",
    "instance_type": None,
    "cpu_model": "Apple M2",
    "cpu_arch": "arm64",
    "os_type": "darwin",
    "cpu_count": 8,
    "rate_usd_per_hour": None,
}


class _Lake:
    """The three card tables, and a counter that gives each seeded run a later start than the run before it. With
    no connection it makes its own catalog in memory; a run's own connection seeds the catalog of that run."""

    def __init__(self, conn: duckdb.DuckDBPyConnection | None = None) -> None:
        if conn is None:
            conn = duckdb.connect()
            conn.execute("ATTACH ':memory:' AS lake")
        self.conn = conn
        create_card_tables(self.conn)
        self._runs = 0

    def run(
        self,
        run_id: str,
        *,
        card: str,
        items: Mapping[Any, int] | None = None,
        written_seconds: Sequence[float] = (),
        done_seconds: Sequence[float] = (),
        failed_matches: int = 0,
        state: str = "ok",
        finished: bool = True,
        context: Mapping[str, Any] = _HF,
        changed: Mapping[str, Any] | None = None,
    ) -> None:
        """One run of one card: its match rows, its item counts, and (when `finished`) its run row. `items` maps a
        kind, or a (kind, reason) pair, to a count. `changed` replaces values of the run context `context`."""
        started = _T0 + timedelta(days=self._runs)
        self._runs += 1
        visits: list[dict[str, Any]] = []

        def visit(outcome: str, check_ms: int, score_ms: int) -> None:
            visits.append(
                {
                    "run_id": run_id,
                    "card": card,
                    "step": card,
                    "match_key": len(visits) + 1,
                    "visibility": "public",
                    "outcome": outcome,
                    "rows": 10 if outcome == "written" else 0,
                    "check_ms": check_ms,
                    "build_ms": 0,
                    "score_ms": score_ms,
                    "write_ms": 0,
                    "error_type": "ValueError" if outcome == "failed" else None,
                    "started_at": started + timedelta(seconds=len(visits)),
                    "trace_id": "0" * 32,
                    "span_id": f"{len(visits):016x}",
                }
            )

        for seconds in written_seconds:
            visit("written", 0, round(seconds * 1000))
        for seconds in done_seconds:
            visit("done", round(seconds * 1000), 0)
        for _ in range(failed_matches):
            visit("failed", 0, 5)
        write_card_rows(self.conn, "ops_card_matches", visits)
        counts = [
            {
                "run_id": run_id,
                "card": card,
                "match_key": 1,
                "kind": key if isinstance(key, str) else key[0],
                "reason": "" if isinstance(key, str) else key[1],
                "items": count,
            }
            for key, count in (items or {}).items()
        ]
        write_card_rows(self.conn, "ops_card_counts", counts)
        if finished:
            told = dict(context) | dict(changed or {})
            unit = {
                "run_id": run_id,
                "card": card,
                "unit": "step",
                "name": card,
                "layer": 1,
                "state": state,
                "matches": len(visits),
                "rows": 0,
                "empty_matches": 0,
                "failed_matches": failed_matches,
                "deferred_matches": 0,
                "started_at": started,
                "duration_ms": 1000,
                "trace_id": "0" * 32,
                "span_id": "0" * 16,
                **told,
            }
            write_card_rows(self.conn, "ops_card_runs", [unit])


@pytest.fixture
def lake() -> Iterator[_Lake]:
    seeded = _Lake()
    try:
        yield seeded
    finally:
        seeded.conn.close()


_SLOW = CardLimits(written_process_factor=1.5)
_MEASURE = ("line_breaking", "written_process_seconds")


def _check(lake: _Lake, run_id: str, limits: CardLimits, card: str = "line_breaking") -> Any:
    return check_limits(lake.conn, run_id=run_id, limits={card: limits})


def test_the_baseline_rule_has_its_three_numbers() -> None:
    assert (BASELINE_RUNS, BASELINE_MIN_RUNS, BASELINE_MIN_MATCHES) == (7, 3, 5)


# --- the rejected share needs no baseline ----------------------------------------------------------------------------


def test_a_rejected_share_over_its_limit_is_one_breach(lake: _Lake) -> None:
    card = "spadl_actions:idsse"
    lake.run("r1", card=card, items={"input": 1000, ("rejected", "unrecognized_event"): 30})
    limits = CardLimits(rejected_share={"unrecognized_event": 0.01})
    assert _check(lake, "r1", limits, card).breaches == (
        LimitBreach("spadl_actions:idsse", "rejected_share:unrecognized_event", 0.03, 0.01),
    )


def test_a_run_inside_its_limits_has_no_breach(lake: _Lake) -> None:
    card = "spadl_actions:idsse"
    for run_id in ("r1", "r2", "r3", "r4"):
        lake.run(
            run_id,
            card=card,
            items={"input": 1000, ("rejected", "unrecognized_event"): 10, ("rejected", "no_team"): 500},
            written_seconds=[10.0] * 5,
            done_seconds=[0.2] * 5,
        )
    limits = CardLimits(
        rejected_share={"unrecognized_event": 0.01},  # a share AT its limit is inside it; `no_team` has no limit
        done_check_factor=1.5,
        written_process_factor=1.5,
    )
    report = _check(lake, "r4", limits, card)
    assert (report.breaches, dict(report.notes)) == ((), {})


def test_the_rejected_share_is_of_the_runs_own_input_and_by_reason(lake: _Lake) -> None:
    card = "pitch_control"
    lake.run("r1", card=card, items={"input": 100, ("rejected", "a"): 90})  # an earlier run does not count
    lake.run("r2", card=card, items={"input": 200, ("rejected", "a"): 2, ("rejected", "b"): 8, ("excluded", "a"): 99})
    report = _check(lake, "r2", CardLimits(rejected_share={"a": 0.02, "b": 0.02}), card)
    assert report.breaches == (LimitBreach("pitch_control", "rejected_share:b", 0.04, 0.02),)


def test_a_run_that_read_no_input_has_no_rejected_share(lake: _Lake) -> None:
    lake.run("r1", card="pitch_control")  # the step visited no match
    report = _check(lake, "r1", CardLimits(rejected_share={"a": 0.0}), "pitch_control")
    assert report.breaches == ()
    assert report.notes[("pitch_control", "rejected_share:a")] == "no value this run (the card read no input item)"


def test_a_zero_limit_is_a_limit(lake: _Lake) -> None:
    lake.run("r1", card="pitch_control", items={"input": 100, ("rejected", "a"): 1})
    report = _check(lake, "r1", CardLimits(rejected_share={"a": 0.0}), "pitch_control")
    assert report.breaches == (LimitBreach("pitch_control", "rejected_share:a", 0.01, 0.0),)


# --- a timing limit is a factor over a baseline of comparable earlier runs -------------------------------------------


def test_a_timing_check_needs_three_comparable_runs(lake: _Lake) -> None:
    for run_id in ("r1", "r2"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r3", card="line_breaking", written_seconds=[100.0] * 5)
    report = _check(lake, "r3", _SLOW)
    assert report.breaches == ()
    assert report.notes[_MEASURE] == "no baseline yet (2 of 3 runs)"


def test_a_slow_run_against_three_comparable_runs_is_a_breach(lake: _Lake) -> None:
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r4", card="line_breaking", written_seconds=[100.0] * 5)
    report = _check(lake, "r4", _SLOW)
    assert report.breaches == (LimitBreach("line_breaking", "written_process_seconds", 100.0, 15.0),)
    assert dict(report.notes) == {}


def test_the_value_of_a_run_is_the_median_over_its_matches(lake: _Lake) -> None:
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", written_seconds=[8.0, 9.0, 10.0, 11.0, 500.0])  # one slow match
    lake.run("r4", card="line_breaking", written_seconds=[14.0, 15.0, 16.0, 17.0, 900.0])
    report = _check(lake, "r4", _SLOW)
    assert report.breaches == (LimitBreach("line_breaking", "written_process_seconds", 16.0, 15.0),)


def test_the_skip_check_limit_reads_the_check_time_of_the_done_matches(lake: _Lake) -> None:
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", done_seconds=[0.2] * 5, written_seconds=[10.0] * 5)
    lake.run("r4", card="line_breaking", done_seconds=[0.5] * 5, written_seconds=[10.0] * 5)
    report = _check(lake, "r4", CardLimits(done_check_factor=2.0, written_process_factor=2.0))
    assert report.breaches == (LimitBreach("line_breaking", "done_check_seconds", 0.5, 0.4),)


@pytest.mark.parametrize("change", ["instance_type", "library_versions", "code_digest", "backend", "platform"])
def test_a_run_after_a_change_has_no_baseline(lake: _Lake, change: str) -> None:
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r4", card="line_breaking", written_seconds=[100.0] * 5, changed={change: "another"})
    report = _check(lake, "r4", _SLOW)
    assert report.breaches == ()  # the first run after a change raises no false breach
    assert report.notes[_MEASURE] == "no baseline yet (0 of 3 runs)"


def test_on_hf_a_new_processor_model_keeps_the_baseline_and_on_local_it_does_not(lake: _Lake) -> None:
    # An instance type is the machine class: the host's processor model can change between nights with no change
    # of ours. On `local` there is no instance type, and the processor is the only sign of the machine.
    for run_id in ("h1", "h2", "h3"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    another_host = {"cpu_model": "Intel Xeon 8375C", "cpu_count": 4}
    lake.run("h4", card="line_breaking", written_seconds=[100.0] * 5, changed=another_host)
    assert _check(lake, "h4", _SLOW).breaches == (LimitBreach("line_breaking", "written_process_seconds", 100.0, 15.0),)
    for run_id in ("l1", "l2", "l3"):
        lake.run(run_id, card="shape_graphs", written_seconds=[10.0] * 5, context=_LOCAL)
    for run_id, processor in (
        ("l4", {"cpu_model": "Apple M4"}),
        ("l5", {"cpu_arch": "amd64"}),
        ("l6", {"os_type": "linux"}),
        ("l7", {"cpu_count": 4}),
    ):
        lake.run(run_id, card="shape_graphs", written_seconds=[100.0] * 5, context=_LOCAL, changed=processor)
        report = _check(lake, run_id, _SLOW, "shape_graphs")
        assert report.breaches == (), run_id
        assert report.notes[("shape_graphs", "written_process_seconds")] == "no baseline yet (0 of 3 runs)", run_id
    lake.run("l8", card="shape_graphs", written_seconds=[100.0] * 5, context=_LOCAL)  # the first machine again
    assert _check(lake, "l8", _SLOW, "shape_graphs").breaches == (
        LimitBreach("shape_graphs", "written_process_seconds", 100.0, 15.0),
    )


def test_an_open_or_failed_earlier_run_is_not_a_baseline(lake: _Lake) -> None:
    lake.run("r1", card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r2", card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r3-open", card="line_breaking", written_seconds=[10.0] * 5, finished=False)  # a killed job
    lake.run("r4-step", card="line_breaking", written_seconds=[10.0] * 5, state="failed")  # the step failed
    lake.run("r5-match", card="line_breaking", written_seconds=[10.0] * 5, failed_matches=1)
    lake.run("r6", card="line_breaking", written_seconds=[100.0] * 5)
    report = _check(lake, "r6", _SLOW)
    assert report.breaches == ()
    assert report.notes[_MEASURE] == "no baseline yet (2 of 3 runs)"


@pytest.mark.parametrize(
    ("third", "fourth", "checked"),
    [
        pytest.param([100.0] * 5, [10.0] * 5, "r3", id="a_later_run_is_not_a_baseline"),
        pytest.param(
            [10.0] * 4,
            [100.0] * 5,
            "r4",
            id="an_earlier_run_with_fewer_than_five_matches_of_the_kind_is_not_in_the_baseline",
        ),
    ],
)
def test_a_run_that_does_not_count_leaves_two_of_three_for_the_baseline(
    lake: _Lake, third: list[float], fourth: list[float], checked: str
) -> None:
    """Two runs count. A third does not: it is later than the checked run, or it has fewer than five matches of the
    kind. So the check has two of the three runs that a baseline needs."""
    for run_id in ("r1", "r2"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r3", card="line_breaking", written_seconds=third)
    lake.run("r4", card="line_breaking", written_seconds=fourth)
    assert _check(lake, checked, _SLOW).notes[_MEASURE] == "no baseline yet (2 of 3 runs)"


def test_a_run_with_fewer_than_five_done_matches_makes_no_skip_check_comparison(lake: _Lake) -> None:
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", done_seconds=[0.2] * 5)
    lake.run("r4", card="line_breaking", done_seconds=[9.0] * 4)  # a night that computes nearly every match again
    report = _check(lake, "r4", CardLimits(done_check_factor=1.5))
    assert report.breaches == ()
    # the note gives the reason: the page shows the median of the 4 matches, and the check has no value
    assert report.notes[("line_breaking", "done_check_seconds")] == (
        "no value this run (fewer than 5 matches of the kind)"
    )


class _CountingConnection:
    """A connection that counts the queries that are asked of it."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self.queries = 0

    def execute(self, *args: Any, **kwargs: Any) -> Any:
        self.queries += 1
        return self._conn.execute(*args, **kwargs)


def test_the_check_of_many_cards_asks_as_many_queries_as_the_check_of_one(lake: _Lake) -> None:
    # Review finding CALT-IMPL-A-01. A query is not free: each one opens the data files of a card table again
    # (measured on Windows: 1.1 s for the checks of eight cards, 40 queries). So the check reads each card table a
    # fixed number of times, whatever the number of cards, and its result for a card is the result of that card alone.
    cards = ("line_breaking", "pitch_control", "shape_graphs", "spadl_actions:idsse")
    limits = CardLimits(rejected_share={"a": 0.02}, done_check_factor=1.5, written_process_factor=1.5)
    for run_id in ("r1", "r2", "r3"):
        for card in cards:
            lake.run(run_id, card=card, done_seconds=[0.2] * 5, written_seconds=[1.0] * 5, items={"input": 100})
    slow = {"line_breaking": 9.0, "pitch_control": 1.0, "shape_graphs": 1.0, "spadl_actions:idsse": 1.0}
    rejected = {"line_breaking": 0, "pitch_control": 4, "shape_graphs": 0, "spadl_actions:idsse": 0}
    for card in cards:
        items = {"input": 100, ("rejected", "a"): rejected[card]}
        lake.run("r4", card=card, done_seconds=[0.2] * 5, written_seconds=[slow[card]] * 5, items=items)
    apart = [check_limits(lake.conn, run_id="r4", limits={card: limits}) for card in cards]
    one = _CountingConnection(lake.conn)
    check_limits(cast("Any", one), run_id="r4", limits={"pitch_control": limits})
    many = _CountingConnection(lake.conn)
    together = check_limits(cast("Any", many), run_id="r4", limits=dict.fromkeys(cards, limits))
    assert many.queries == one.queries and one.queries <= 4
    assert together.breaches == tuple(breach for report in apart for breach in report.breaches)
    assert together.breaches == (
        LimitBreach("line_breaking", "written_process_seconds", 9.0, 1.5),
        LimitBreach("pitch_control", "rejected_share:a", 0.04, 0.02),
    )
    assert dict(together.notes) == {key: note for report in apart for key, note in report.notes.items()} == {}


def test_the_baseline_is_the_median_of_the_last_seven_comparable_runs(lake: _Lake) -> None:
    lake.run("old-1", card="line_breaking", written_seconds=[1.0] * 5)  # the eighth and ninth newest: not read
    lake.run("old-2", card="line_breaking", written_seconds=[1.0] * 5)
    for number, seconds in enumerate((10.0, 10.0, 10.0, 20.0, 90.0, 90.0, 90.0)):  # median 20, mean about 46
        lake.run(f"r{number}", card="line_breaking", written_seconds=[seconds] * 5)
    lake.run("now", card="line_breaking", written_seconds=[31.0] * 5)
    report = _check(lake, "now", _SLOW)
    assert report.breaches == (LimitBreach("line_breaking", "written_process_seconds", 31.0, 30.0),)  # 1.5 * 20


def test_a_card_that_the_run_did_not_finish_is_not_checked(lake: _Lake) -> None:
    lake.run("r1", card="line_breaking", written_seconds=[10.0] * 5, items={"input": 10, ("rejected", "a"): 10})
    limits = CardLimits(rejected_share={"a": 0.0}, written_process_factor=1.5, done_check_factor=1.5)
    assert check_limits(lake.conn, run_id="r1", limits={"pitch_control": limits}).breaches == ()  # another card
    lake.run("r2", card="line_breaking", items={"input": 10, ("rejected", "a"): 10}, finished=False)
    report = _check(lake, "r2", limits)  # its step did not end: the run has no row for the card
    assert (report.breaches, dict(report.notes)) == ((), {})


def test_a_card_with_no_limit_set_is_not_checked(lake: _Lake) -> None:
    lake.run("r1", card="line_breaking", written_seconds=[10.0] * 5, items={"input": 10, ("rejected", "a"): 10})
    report = _check(lake, "r1", CardLimits())
    assert (report.breaches, dict(report.notes)) == ((), {})


def test_the_breaches_come_in_the_order_of_the_cards_and_the_measures(lake: _Lake) -> None:
    for card in ("b_card", "a_card"):
        lake.run(f"{card}-1", card=card, items={"input": 100, ("rejected", "z"): 50, ("rejected", "y"): 50})
    limits = CardLimits(rejected_share={"z": 0.1, "y": 0.1})
    lake.run("both", card="a_card", items={"input": 100, ("rejected", "z"): 50, ("rejected", "y"): 50})
    lake.run("both", card="b_card", items={"input": 100, ("rejected", "z"): 50, ("rejected", "y"): 50})
    report = check_limits(lake.conn, run_id="both", limits={"b_card": limits, "a_card": limits})
    assert [(breach.card, breach.measure) for breach in report.breaches] == [
        ("a_card", "rejected_share:y"),
        ("a_card", "rejected_share:z"),
        ("b_card", "rejected_share:y"),
        ("b_card", "rejected_share:z"),
    ]


def test_a_lake_with_no_card_table_gives_an_empty_report() -> None:
    conn = duckdb.connect()
    try:
        conn.execute("ATTACH ':memory:' AS lake")
        report = check_limits(conn, run_id="r1", limits={"line_breaking": _SLOW})
    finally:
        conn.close()
    assert (report.breaches, dict(report.notes)) == ((), {})


# --- one number for the check and for the page; two rules on purpose (telemetry spec O4, O5) --------------------------


def test_the_medians_of_the_limit_check_equal_those_of_the_view() -> None:
    """Spec O4: the median process time of a written match and the median check time of a current match each have
    two readers. The limit check runs at the run end, before dbt builds the views, so it has its own SQL over the
    card tables. The page reads the runs view. The two must give one number (review finding SKTI-R-B06: the sum of
    the four times was written in four places). The visits of this lake have four times that all differ, and the
    lake has a failed and an empty visit, so a median over another sum or over another outcome shows here."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS lake")
    try:
        create_views(conn)
        written = [
            visit("r1", "pitch_control", key, at=key, times=(3 * key, 100 + 7 * key, 800 + 11 * key, 40 + key))
            for key in range(1, 8)
        ]  # the process time of visit `key` is 940 + 22 * key milliseconds
        done = [
            visit("r1", "pitch_control", 100 + key, "done", at=100 + key, times=(5 + 2 * key, 1, 2, 3))
            for key in range(1, 7)
        ]  # the check time of a current match: 7, 9, 11, 13, 15 and 17 milliseconds
        others = [
            visit("r1", "pitch_control", 200, "failed", at=200, times=(9000, 9000, 9000, 9000)),
            visit("r1", "pitch_control", 201, "empty", at=201, times=(7000, 0, 0, 0)),
        ]
        seed(conn, visits=[*written, *done, *others], units=[unit("r1", "pitch_control")])
        timings = limits_module._timings(conn, "r1", ["pitch_control"])  # pyright: ignore[reportPrivateUsage]
        measured = timings["pitch_control"]
        [(view_written, view_done)] = conn.execute(
            "SELECT median_written_seconds, median_done_check_seconds FROM lake.main.fct_workflow_runs "
            "WHERE run_id = 'r1' AND card = 'pitch_control'"
        ).fetchall()
    finally:
        conn.close()
    assert measured["written_process_seconds"][0] == view_written
    assert measured["done_check_seconds"][0] == view_done
    assert view_written == pytest.approx(1.028)  # the fourth of the seven written visits: 940 + 22 * 4
    assert view_done == pytest.approx(0.012)  # between the third and the fourth of the six current matches


def _flags(lake: _Lake, run_id: str) -> dict[str, Any]:
    """What the runs view says that changed in a run of the card `line_breaking`."""
    create_views(lake.conn)
    cursor = lake.conn.execute(
        "SELECT changed_service_version, changed_code_digest, changed_library_versions "
        "FROM lake.main.fct_workflow_runs WHERE run_id = ? AND card = 'line_breaking'",
        [run_id],
    )
    names = [column[0] for column in cursor.description]
    [row] = cursor.fetchall()
    return dict(zip(names, row, strict=True))


def test_a_change_of_the_service_version_is_a_change_and_the_run_is_still_comparable(lake: _Lake) -> None:
    """Spec O5, the first difference of the two rules. "What changed" (the view) tells a new lakehouse version: a
    reader of a slower run wants to know it. "Comparable" (the limit check) does not ask for the same version: a
    release that changes no digested module changes no timing, so the runs before it stay the baseline."""
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r4", card="line_breaking", written_seconds=[100.0] * 5, changed={"service_version": "0.3.0"})
    report = _check(lake, "r4", _SLOW)
    assert report.breaches == (LimitBreach("line_breaking", "written_process_seconds", 100.0, 15.0),)
    assert dict(report.notes) == {}  # it has its baseline of three runs
    flags = _flags(lake, "r4")
    assert flags == {"changed_service_version": True, "changed_code_digest": False, "changed_library_versions": False}


def test_a_run_with_no_code_digest_is_comparable_only_with_runs_with_no_digest(lake: _Lake) -> None:
    """Spec O5, the second difference. A step that failed before its digest was made has no code digest. "What
    changed" does not call that a change of the code: a flag needs proof of a change. "Comparable" does not take a
    run with a digest as its baseline: a baseline needs code that is known to be equal."""
    for run_id in ("r1", "r2", "r3"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5)
    lake.run("r4", card="line_breaking", written_seconds=[100.0] * 5, changed={"code_digest": None})
    report = _check(lake, "r4", _SLOW)
    assert report.breaches == ()
    assert report.notes[_MEASURE] == "no baseline yet (0 of 3 runs)"  # the three runs with a digest do not count
    assert _flags(lake, "r4")["changed_code_digest"] is False  # and the view tells no change of the code
    # runs with no digest are comparable with each other: `r4`, `r5` and `r6` are the baseline of `r7`
    for run_id in ("r5", "r6"):
        lake.run(run_id, card="line_breaking", written_seconds=[10.0] * 5, changed={"code_digest": None})
    lake.run("r7", card="line_breaking", written_seconds=[100.0] * 5, changed={"code_digest": None})
    slow = _check(lake, "r7", _SLOW)
    assert slow.breaches == (LimitBreach("line_breaking", "written_process_seconds", 100.0, 15.0),)
    # a run with a digest after them does not take them either
    lake.run("r8", card="line_breaking", written_seconds=[100.0] * 5)
    assert _check(lake, "r8", _SLOW).breaches == (
        LimitBreach("line_breaking", "written_process_seconds", 100.0, 15.0),
    )  # its baseline is `r1`, `r2` and `r3`, the runs with its own digest


# --- the text of a breach ---------------------------------------------------------------------------------------------


def test_the_message_of_a_breach_names_the_card_the_measure_the_value_and_the_limit() -> None:
    share = LimitBreach("spadl_actions:idsse", "rejected_share:unrecognized_event", 0.03, 0.01)
    assert breach_message(share) == (
        "spadl_actions:idsse: the rejected share for 'unrecognized_event' is 3.00 % of the input items; "
        "the limit is 1.00 %"
    )
    slow = LimitBreach("line_breaking", "written_process_seconds", 100.0, 15.0)
    assert breach_message(slow) == (
        "line_breaking: the median process time of a written match is 100.000 s; the limit is 15.000 s"
    )
    check = LimitBreach("line_breaking", "done_check_seconds", 0.5, 0.4)
    assert breach_message(check) == (
        "line_breaking: the median check time of a match that was current is 0.500 s; the limit is 0.400 s"
    )


# --- the run makes the check after its last drain, and a breach never fails it ---------------------------------------

_CARD = "pitch_control"


#: The resource of a run on a local machine: a run row needs the platform and the processor of its run.
def _dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
    return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")


def _run(kit: LakeKit, step: Any, **kwargs: Any) -> RunResult:
    save_settings(kit.storage, [active("idsse_public")])
    natives = ("J1", "J2")
    files = {(native, "events"): f"{native}-a".encode() for native in natives}
    adapter = FakeAdapter("idsse_public", "idsse", "public", [entry("idsse_public", n) for n in natives], files)
    return run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={"idsse_public": adapter},  # type: ignore[dict-item]
        parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=_dbt,
        compute=[step],
        **kwargs,
    )


class _Step:
    name, output_table, input_select, layer = _CARD, "pitch_control_values", "+fct_tracking_frames", 1

    @property
    def code_modules(self) -> dict[str, tuple[str, ...]]:
        return {self.name: ("lakehouse.compute.control",)}


class _SeedingStep(_Step):
    """A step that writes the card rows of its own run, as a drain would."""

    def __call__(self, cat: Any, *, run_id: str, **_: Any) -> ComputeOutcome:
        _Lake(cat.conn).run(run_id, card=_CARD, items={"input": 1000, ("rejected", "no_ball"): 30})
        return ComputeOutcome(step=self.name, matches=0, rows=0, empty_matches=0, failed_matches=0)


def test_a_seeded_breach_records_quality_limit_and_the_run_ends_ok(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_module, "card_limits", lambda: {_CARD: CardLimits(rejected_share={"no_ball": 0.01})})
    result = _run(kit, _SeedingStep())
    assert (result.status, result.errors) == ("ok", [])  # a breach is a warning: it never fails the run
    assert kit.recorded("quality_limit") == [
        ("warning", "pitch_control: the rejected share for 'no_ball' is 3.00 % of the input items; the limit is 1.00 %")
    ]


def test_a_run_inside_its_limits_records_no_quality_limit(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run_module, "card_limits", lambda: {_CARD: CardLimits(rejected_share={"no_ball": 0.05})})
    assert _run(kit, _SeedingStep()).status == "ok"
    assert kit.recorded("quality_limit") == []


def test_a_limit_check_that_fails_records_telemetry_failed_and_the_run_ends_ok(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(conn: Any, *, run_id: str, limits: Any) -> Any:
        raise RuntimeError("no such column")

    monkeypatch.setattr(run_module, "card_limits", lambda: {_CARD: CardLimits(rejected_share={"no_ball": 0.01})})
    monkeypatch.setattr(run_module, "check_limits", broken)
    result = _run(kit, _SeedingStep())
    assert (result.status, result.errors) == ("ok", [])  # the check is telemetry: it never fails the run (spec B9)
    assert kit.recorded("telemetry_failed") == [
        ("warning", "the limit check of the run did not finish: RuntimeError: no such column")
    ]


class _VisitingStep(_Step):
    """A step that visits each match and writes nothing: it counts its items, and no checkpoint fires in it."""

    def __call__(self, cat: Any, *, run_id: str, now: Any, error: Any, control: Any, **_: Any) -> ComputeOutcome:
        keys = [int(row[0]) for row in cat.conn.execute("SELECT match_key FROM lake.main.ops_matches").fetchall()]
        assert len(keys) == 2

        def produce(row: int, match_key: int, visit: Visit) -> SkipReason:
            visit.count(self.name, "input", "", 100)
            visit.count(self.name, "rejected", "no_ball", 1)
            return SkipReason.EMPTY

        return run_per_match_bronze(
            cat,
            step=self.name,
            output_table=self.output_table,
            schema=pa.schema([("canonical_match_key", pa.int64())]),
            matches=keys,
            match_key_of=int,
            produce=produce,
            run_id=run_id,
            now=now,
            error=error,
            control=control,
        )


class _CountingBuffer(CardRowBuffer):
    def __init__(self) -> None:
        super().__init__(rate_usd_per_hour=None, rate_table_date="2026-10-26")
        self.stored: list[int] = []

    def drain(self, conn: Any, *, run_id: str) -> int:
        rows = super().drain(conn, run_id=run_id)
        self.stored.append(rows)
        return rows


def test_the_limit_check_reads_a_step_that_no_checkpoint_drained(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    # The step writes no match, so no checkpoint fires inside the compute: its rows reach the tables only through
    # the drain of `finish`. The check comes after that drain, so it reads them.
    monkeypatch.setattr(run_module, "card_limits", lambda: {_CARD: CardLimits(rejected_share={"no_ball": 0.0})})
    buffer = _CountingBuffer()
    install_providers("export", exporter=LakeSpanExporter(InMemorySink(), cards=buffer), resource=LOCAL_RESOURCE)
    try:
        result = _run(kit, _VisitingStep(), card_rows=buffer)
    finally:
        install_providers("off")
    assert (result.status, result.errors) == ("ok", [])
    assert [rows for rows in buffer.stored if rows] == [7]  # one drain: 2 results, 4 counts and the step's run row
    assert kit.recorded("quality_limit") == [
        ("warning", "pitch_control: the rejected share for 'no_ball' is 1.00 % of the input items; the limit is 0.00 %")
    ]


def test_a_stopped_run_makes_no_limit_check(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    checked: list[str] = []

    def recording(conn: Any, *, run_id: str, limits: Any) -> Any:
        checked.append(run_id)
        raise AssertionError("a stopped run must not check its limits")

    monkeypatch.setattr(run_module, "card_limits", lambda: {_CARD: CardLimits(rejected_share={"no_ball": 0.0})})
    monkeypatch.setattr(run_module, "check_limits", recording)
    flag = {"stop": False}

    class _Stopping(_SeedingStep):
        def __call__(self, cat: Any, *, run_id: str, **rest: Any) -> ComputeOutcome:
            flag["stop"] = True  # the stop request comes during the compute
            return super().__call__(cat, run_id=run_id, **rest)

    result = _run(kit, _Stopping(), stop=lambda: flag["stop"])
    assert result.status == "failed" and checked == []
