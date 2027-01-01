"""`WorkflowService`: one typed record per workflow card for the AI/ML Workflows page (telemetry spec C1, C2).

Each test publishes a small lake: the three card tables with seeded rows, the two read-model views, and what the test
needs of the run history and the dimensions. The views are made from the SQL of the two dbt models without a dbt
build (`workflowkit.create_views`); the e2e tier builds the same files with dbt.
"""

from __future__ import annotations

import inspect
import json
import logging
from collections.abc import Callable, Iterable
from dataclasses import fields, is_dataclass, replace
from datetime import datetime, timedelta
from typing import Any, cast

import duckdb
import pytest
from lakekit import LakeKit
from namekit import unregistered_names, untyped_names
from runkit import active, save_settings
from workflowkit import (
    HF,
    LOCAL,
    T0,
    as_release_before,
    count,
    create_views,
    delegated,
    job,
    result,
    seed,
    seed_delegation,
    seed_many,
    unit,
    view_sql,
    visit,
)

from lakehouse.cards import SLICE_CARDS, CardLimits, WorkflowCard
from lakehouse.observability import (
    InMemorySink,
    JobSpend,
    JobSpendUnknownError,
    TaskRow,
    log_object_key,
    write_task_rows,
)
from lakehouse.runs.history import (
    CARD_TABLES,
    MatchRow,
    ModuleRun,
    RunRow,
    read_table,
    replace_match,
    write_module_run,
    write_run,
)
from lakehouse.runs.limits import LimitBreach, LimitReport, check_limits
from lakehouse.services import workflows as service_module
from lakehouse.services.runs import LocalRunTrigger, RunService
from lakehouse.services.workflows import (
    MATCH_LIST_CAP,
    RUN_LIST_CAP,
    WINDOW_DAYS,
    CardRecord,
    StepCompleteness,
    WorkflowService,
)
from lakehouse.storage.lease import Lease
from lakehouse.telemetry import install_providers, step_span
from lakehouse.telemetry_export import LakeSpanExporter

_LOG = logging.getLogger("lakehouse.test")
_COMPUTE = [card.id for card in SLICE_CARDS if card.type == "compute"]
_HALF_HOUR = (0, 0, 1_800_000, 0)  # the four times of a visit: 0.005 USD at 0.01 USD an hour


def _publish(kit: LakeKit, fill: Callable[[duckdb.DuckDBPyConnection], None]) -> None:
    """One published version: the card tables, the two views, and what `fill` writes."""
    cat = kit.catalog(run_id=f"seed-{len(kit.runs)}")
    try:
        create_views(cat.conn)
        fill(cat.conn)
        kit.commit(cat)
    finally:
        cat.close()


#: The cards of the slice with no limit. A test sets the limits that it needs (`_limited`), so that no test of the
#: service depends on the measured values of `cards/slice.py`.
_UNLIMITED = tuple(card.model_copy(update={"monitoring": CardLimits()}) for card in SLICE_CARDS)


def _service(kit: LakeKit, *, days: float = 1.0, cards: Any = _UNLIMITED) -> WorkflowService:
    """The service with its clock at `days` after T0."""
    return WorkflowService(kit.storage, cards=cards, clock=lambda: T0 + timedelta(days=days), catalog=kit.reads)


def _record(service: WorkflowService, card_id: str) -> CardRecord:
    [record] = [record for record in service.records() if record.card.id == card_id]
    return record


def _history(conn: duckdb.DuckDBPyConnection, run_id: str, *, trigger: str = "schedule", at: float = 0.0) -> None:
    started = T0 + timedelta(seconds=at)
    write_run(conn, RunRow(run_id, trigger, "ok", None, started, started + timedelta(minutes=5), 1, 0, 0, 0, 0, 0))


def _strings(value: Any) -> list[str]:
    """Every string in a service output, through its dataclasses, mappings and sequences."""
    if isinstance(value, str):
        return [value]
    if is_dataclass(value) and not isinstance(value, type):
        return [text for field in fields(value) for text in _strings(getattr(value, field.name))]
    if isinstance(value, dict):
        pairs = cast("dict[Any, Any]", value).items()
        return [text for pair in pairs for text in _strings(pair)]
    if isinstance(value, (list, tuple, set, frozenset)):
        return [text for item in cast("Iterable[Any]", value) for text in _strings(item)]
    return []


# --- one record for each card -----------------------------------------------------------------------------------------


def test_there_is_one_record_for_each_card(kit: LakeKit) -> None:
    records = _service(kit).records()  # a lake with no published version
    assert [record.card.id for record in records] == [card.id for card in SLICE_CARDS]
    assert len(records) == 18
    missing = {record.card.id: record.missing for record in records}
    assert missing.pop("publish") == "planned"  # the sink is planned: the page says so, never an empty value
    assert set(missing.values()) == {"not run"}
    assert all(record.last_run is None for record in records)


def test_a_lake_of_an_earlier_release_has_records_and_no_error(kit: LakeKit) -> None:
    # The Space can be deployed before the first run of this release: the published version has no card table and
    # no view yet.
    cat = kit.catalog(run_id="old-release")
    try:
        _history(cat.conn, "r-old")
        kit.commit(cat)
    finally:
        cat.close()
    service = _service(kit)
    assert {record.missing for record in service.records()} == {"not run", "planned"}
    assert service.detail("pitch_control").runs == ()
    assert service.timeline() == ()


def test_a_card_with_no_run_says_not_run_never_run_and_not_priced(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, visits=[visit("r1", "pitch_control", 1)], units=[unit("r1", "pitch_control")])

    _publish(kit, fill)
    record = _record(_service(kit), "shape_graphs")  # another card of the same lake ran; this one did not
    assert (record.last_run, record.missing) == (None, "not run")
    assert (record.freshness, record.freshness_hours) == ("never run", None)
    assert (record.cost_30d_usd, record.mean_cost_usd, record.cost_note) == (None, None, "not priced")
    assert (record.breaches, dict(record.limit_notes)) == ((), {})
    # no figure is a zero: a card that did not run has no number at all
    assert 0 not in [getattr(record, field.name) for field in fields(record)]


def test_the_last_run_of_a_compute_card_has_its_figures(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _history(conn, "r1", trigger="button")
        seed(
            conn,
            visits=[
                visit("r1", "pitch_control", 1, at=10, rows=40, times=(100, 600, 2_000, 300)),
                visit("r1", "pitch_control", 2, at=20, rows=60, times=(100, 200, 600, 100)),
                visit("r1", "pitch_control", 3, "done", at=30, times=(50, 0, 0, 0)),
                visit("r1", "pitch_control", 4, "failed", at=40, times=(10, 20, 30, 0)),
            ],
            units=[unit("r1", "pitch_control", at=5, duration_ms=60_000, deferred=2)],
        )

    _publish(kit, fill)
    run = _record(_service(kit), "pitch_control").last_run
    assert run is not None
    assert (run.run_id, run.started_at, run.state, run.trigger) == ("r1", T0 + timedelta(seconds=5), "failed", "button")
    assert (run.platform, run.platform_is_default, run.instance_type, run.processor) == (
        "hf_jobs",
        False,
        "cpu-basic",
        "AMD EPYC 7R13",
    )
    assert dict(run.matches) == {"written": 2, "done": 1, "empty": 0, "failed": 1, "deferred": 2}
    assert (run.rows, run.check_seconds, run.work_seconds) == (100, 0.26, 3.85)  # checks; build, score and write
    assert (run.first_written_seconds, run.median_written_seconds) == (3.0, 2.0)
    assert (run.duration_seconds, run.builds, run.layer, run.backend) == (60.0, 1, 1, "numba")
    assert run.median_done_check_seconds == 0.05  # the one match that was current: a check of 50 ms
    assert run.changed == ()  # the first finished run of the card: nothing to compare with


def test_a_default_platform_is_marked_and_a_missing_model_name_gives_the_architecture(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, units=[unit("r1", "pitch_control", context=LOCAL | {"cpu_model": None})])

    _publish(kit, fill)
    run = _record(_service(kit), "pitch_control").last_run
    assert run is not None
    assert (run.platform, run.platform_is_default, run.instance_type, run.processor) == ("local", True, None, "arm64")


def test_a_run_names_what_changed_since_the_cards_previous_run(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        other = HF | {"instance_type": "cpu-upgrade", "cpu_count": 8}
        seed(
            conn,
            units=[
                unit("r1", "pitch_control", at=0),
                unit("r2", "pitch_control", at=86_400, context=other, code_digest="digest-2"),
            ],
        )

    _publish(kit, fill)
    run = _record(_service(kit, days=2), "pitch_control").last_run
    assert run is not None and run.run_id == "r2"
    assert run.changed == ("instance type", "processor", "code")  # in the order of the view's flags, as words


def test_a_run_with_no_code_digest_is_not_a_change_of_the_code(kit: LakeKit) -> None:
    # Review finding SKTI-B-05. A step that failed before its code digest was made has a run row with no digest.
    # That is not a change of the code: not in its own run, and not in the next run, which compares with the last
    # run that has a digest.
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            units=[
                unit("r1", "pitch_control", at=0),
                unit("r2", "pitch_control", at=86_400, state="failed", code_digest=None),
                unit("r3", "pitch_control", at=2 * 86_400),
                unit("r4", "pitch_control", at=3 * 86_400, code_digest="digest-2"),
            ],
        )

    _publish(kit, fill)
    runs = {run.run_id: run for run in _service(kit, days=4).detail("pitch_control").runs}
    assert (runs["r2"].state, runs["r2"].changed) == ("failed", ())  # no digest: no change of the code is told
    assert runs["r3"].changed == ()  # the digest of `r1` again: nothing changed
    assert runs["r4"].changed == ("code",)  # a change between two digests is told as before


def test_a_change_of_the_code_across_a_run_with_no_digest_is_told(kit: LakeKit) -> None:
    # Review findings CALT-IMPL-A-03 and SKTI-B-06. The run after a run with no digest compares with the last run
    # that HAS one. So a new digest on the night after a failed step is told: that night computes every match again,
    # and the flag exists to explain it. With a plain `lag` the run would compare with no digest and tell nothing.
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            units=[
                unit("r1", "pitch_control", at=0),
                unit("r2", "pitch_control", at=86_400, state="failed", code_digest=None),
                unit("r3", "pitch_control", at=2 * 86_400, code_digest="digest-2"),
            ],
        )

    _publish(kit, fill)
    runs = {run.run_id: run for run in _service(kit, days=3).detail("pitch_control").runs}
    assert (runs["r2"].state, runs["r2"].changed) == ("failed", ())
    assert runs["r3"].changed == ("code",)  # against the digest of `r1`, the last run that has one


# --- cost: sums in SQL over the whole window --------------------------------------------------------------------------


def test_a_30_day_sum_is_exact_over_more_runs_than_the_list_cap(kit: LakeKit) -> None:
    runs = 40
    assert runs > RUN_LIST_CAP

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit(f"r{n:02d}", "pitch_control", 1, at=n * 43_200, times=_HALF_HOUR) for n in range(runs)],
            units=[unit(f"r{n:02d}", "pitch_control", at=n * 43_200) for n in range(runs)],
        )

    _publish(kit, fill)
    service = _service(kit, days=20)  # the 40 runs are 12 hours apart: all inside the window
    record = _record(service, "pitch_control")
    assert record.cost_30d_usd == pytest.approx(runs * 0.005)
    assert record.mean_cost_usd == pytest.approx(0.005)
    assert record.cost_note is None
    detail = service.detail("pitch_control")
    assert (len(detail.runs), detail.runs_cut) == (RUN_LIST_CAP, True)
    assert [run.run_id for run in detail.runs[:2]] == ["r39", "r38"]  # the newest first
    assert detail.record.cost_30d_usd == pytest.approx(runs * 0.005)  # the sum is over the 40, not over the list


def test_the_window_is_on_the_start_time_and_inclusive_at_30_days(kit: LakeKit) -> None:
    assert WINDOW_DAYS == 30
    edge = -1.0  # the clock of the service is 30 days after T0 less one second: the edge is one second before T0

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[
                visit("at-the-edge", "pitch_control", 1, at=edge, times=_HALF_HOUR),
                # it starts one second before the edge and its work ends inside the window: the start decides
                visit("before-the-edge", "pitch_control", 1, at=edge - 1, times=(0, 0, 7_200_000, 0)),
                visit("inside", "pitch_control", 1, at=86_400, times=_HALF_HOUR),
            ],
            units=[
                unit("at-the-edge", "pitch_control", at=edge),
                unit("before-the-edge", "pitch_control", at=edge - 1, duration_ms=7_200_000),
                unit("inside", "pitch_control", at=86_400),
            ],
        )

    _publish(kit, fill)
    service = WorkflowService(kit.storage, clock=lambda: T0 + timedelta(days=30, seconds=edge), catalog=kit.reads)
    record = _record(service, "pitch_control")
    assert record.cost_30d_usd == pytest.approx(0.01)  # two runs of 0.005 USD; the third is whole outside
    assert record.mean_cost_usd == pytest.approx(0.005)


def test_a_card_that_is_not_a_compute_card_is_not_priced(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, units=[unit("r1", "fct_actions", unit="dbt_model", duration_ms=2_000)])

    _publish(kit, fill)
    record = _record(_service(kit), "fct_actions")
    assert (record.cost_30d_usd, record.mean_cost_usd, record.cost_note) == (None, None, "not priced")


def test_a_cost_that_is_not_known_has_the_note_of_the_view_and_is_never_a_zero(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        unknown = HF | {"instance_type": "t4-small", "rate_usd_per_hour": None}
        seed(
            conn,
            visits=[visit("r1", "pitch_control", 1, times=_HALF_HOUR)],
            units=[unit("r1", "pitch_control", context=unknown), unit("r1", "shape_graphs", context=unknown)],
        )

    _publish(kit, fill)
    service = _service(kit)
    unknown_rate = _record(service, "pitch_control")
    assert (unknown_rate.cost_30d_usd, unknown_rate.cost_note) == (None, "unknown instance type")
    unvisited = _record(service, "shape_graphs")
    assert (unvisited.cost_30d_usd, unvisited.cost_note) == (0.0, "no match visited")  # a zero with its reason


def test_a_read_of_the_service_leaves_no_table_in_the_kept_instance(kit: LakeKit) -> None:
    """Rule 4 of spec O15, on the SQL that the service runs (reviewer A, CALT-AM1-IMPL-A-02): the snapshot of the runs
    view is a TEMP table of the session. Without TEMP, `CREATE OR REPLACE TABLE` on a cursor makes a table of the kept
    instance: it outlives the session, holds a copy of the view in memory, and every later session finds it."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, visits=[visit("r1", "pitch_control", 1, times=_HALF_HOUR)], units=[unit("r1", "pitch_control")])

    _publish(kit, fill)
    assert _record(_service(kit), "pitch_control").last_run is not None  # the read ran the snapshot of the view

    def left_behind(conn: duckdb.DuckDBPyConnection) -> int:
        row = conn.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'workflow_runs'").fetchone()
        assert row is not None
        return int(row[0])

    assert kit.reads.read(left_behind, empty=-1) == 0  # a later session of the same kept instance finds no table
    assert kit.reads.attach_count == 1


def test_a_free_local_run_has_a_zero_cost_with_its_reason(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r1", "pitch_control", 1, times=_HALF_HOUR)],
            units=[unit("r1", "pitch_control", context=LOCAL)],
        )

    _publish(kit, fill)
    record = _record(_service(kit), "pitch_control")
    assert (record.cost_30d_usd, record.cost_note) == (0.0, "no charge for a local run")


# --- freshness and limits ---------------------------------------------------------------------------------------------


def _limited(card_id: str, limits: CardLimits) -> tuple[WorkflowCard, ...]:
    return tuple(card.model_copy(update={"monitoring": limits}) if card.id == card_id else card for card in _UNLIMITED)


def test_freshness_is_the_age_of_the_last_run_with_no_failure_against_the_cards_limit(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r2", "pitch_control", 1, "failed", at=86_400)],
            units=[unit("r1", "pitch_control", at=0), unit("r2", "pitch_control", at=86_400)],
        )

    _publish(kit, fill)
    cards = _limited("pitch_control", CardLimits(freshness_hours=36.0))
    fresh = _record(_service(kit, days=1.5, cards=cards), "pitch_control")
    assert (fresh.freshness, fresh.freshness_hours) == ("fresh", 36.0)  # the age of `r1`: `r2` has a failed match
    stale = _record(
        _service(kit, days=1.5, cards=_limited("pitch_control", CardLimits(freshness_hours=35.0))), "pitch_control"
    )
    assert (stale.freshness, stale.freshness_hours) == ("stale", 36.0)
    no_limit = _record(_service(kit, days=1.5), "pitch_control")
    assert (no_limit.freshness, no_limit.freshness_hours) == ("no limit", 36.0)  # an age, and nothing to hold it to


def test_a_card_without_a_baseline_says_so_with_the_count(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seconds = (10.0, 10.0, 100.0)
        for number, value in enumerate(seconds):
            run = f"r{number}"
            seed(
                conn,
                visits=[
                    visit(run, "line_breaking", key, at=number * 86_400 + key, times=(0, 0, round(value * 1000), 0))
                    for key in range(1, 6)
                ],
                units=[unit(run, "line_breaking", at=number * 86_400)],
            )

    _publish(kit, fill)
    cards = _limited("line_breaking", CardLimits(written_process_factor=1.5))
    record = _record(_service(kit, days=3, cards=cards), "line_breaking")
    assert record.breaches == ()
    assert dict(record.limit_notes) == {"written_process_seconds": "no baseline yet (2 of 3 runs)"}


def test_a_breach_of_the_last_run_is_on_the_record(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            units=[unit("r1", "pitch_control")],
            counts=[
                count("r1", "pitch_control", 1, "input", "", 1000),
                count("r1", "pitch_control", 1, "rejected", "x", 30),
            ],
        )

    _publish(kit, fill)
    cards = _limited("pitch_control", CardLimits(rejected_share={"x": 0.01}))
    record = _record(_service(kit, cards=cards), "pitch_control")
    assert record.breaches == (LimitBreach("pitch_control", "rejected_share:x", 0.03, 0.01),)


# --- running or interrupted -------------------------------------------------------------------------------------------


def test_an_open_card_run_is_running_under_a_live_lease_and_interrupted_after_it(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, visits=[visit("r-open", "pitch_control", 1)])  # match rows and no finished step

    _publish(kit, fill)
    service = _service(kit)  # its clock is one day after T0, and the lease is taken at that moment
    lease = Lease.acquire(kit.storage, holder_id="host", run_id="r-open", clock=lambda: T0 + timedelta(days=1))
    assert lease is not None
    running = _record(service, "pitch_control").last_run
    assert running is not None and running.state == "running"
    assert (running.platform, running.processor, running.cost_usd, running.cost_note) == (
        None,
        None,
        None,
        "run not finished",
    )
    lease.release()  # the job was killed, and its lease has ended
    interrupted = _record(service, "pitch_control").last_run
    assert interrupted is not None and interrupted.state == "interrupted"


# --- the cards that are not compute cards -----------------------------------------------------------------------------


def test_the_event_source_cards_read_the_run_history(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _history(conn, "r1", trigger="schedule")
        started = T0 + timedelta(seconds=30)
        ended = started + timedelta(seconds=90)
        write_module_run(conn, ModuleRun("r1.m1", "r1", "statsbomb_public", "ok", started, ended, 3, 1, 5, 0, 2))
        write_module_run(
            conn, ModuleRun("r1.m2", "r1", "gradientsports_pining", "failed", started, ended, 0, 0, 0, 2, 0)
        )

    _publish(kit, fill)
    service = _service(kit)
    statsbomb = _record(service, "statsbomb_events").last_run
    assert statsbomb is not None
    assert (statsbomb.run_id, statsbomb.state, statsbomb.trigger, statsbomb.started_at) == (
        "r1",
        "ok",
        "schedule",
        T0 + timedelta(seconds=30),
    )
    assert dict(statsbomb.matches) == {"written": 4, "done": 5, "failed": 0}  # added and changed; unchanged; failed
    assert (statsbomb.duration_seconds, statsbomb.rows, statsbomb.cost_usd) == (90.0, None, None)
    gradient = _record(service, "gradientsports_events").last_run
    assert gradient is not None and (gradient.state, dict(gradient.matches)) == (
        "failed",
        {"written": 0, "done": 0, "failed": 2},
    )
    assert _record(service, "wyscout_events").missing == "not run"  # no module of the provider ran
    assert _record(service, "statsbomb_events").cost_note == "not priced"


def test_the_freshness_of_an_event_source_is_the_age_of_its_last_run_with_no_failure(kit: LakeKit) -> None:
    def module_run(run_id: str, module_id: str, status: str, at: datetime, failed: int) -> ModuleRun:
        return ModuleRun(
            f"{run_id}.{module_id}", run_id, module_id, status, at, at + timedelta(minutes=1), 3, 1, 5, failed, 2
        )

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _history(conn, "r1")
        _history(conn, "r2", at=86_400)
        later = T0 + timedelta(days=1)
        write_module_run(conn, module_run("r1", "statsbomb_public", "ok", T0, 0))
        write_module_run(conn, module_run("r2", "statsbomb_public", "failed", later, 1))
        write_module_run(conn, module_run("r2", "gradientsports_pining", "failed", later, 2))

    _publish(kit, fill)
    service = _service(kit, days=1.5)
    statsbomb = _record(service, "statsbomb_events")
    assert statsbomb.last_run is not None and (statsbomb.last_run.run_id, statsbomb.last_run.state) == ("r2", "failed")
    # the age of `r1`: the newest run `r2` has a failed match. The card ran, so it is not "never run"
    assert (statsbomb.freshness, statsbomb.freshness_hours) == ("no limit", 36.0)
    held = _limited("statsbomb_events", CardLimits(freshness_hours=35.0))
    limited = _record(_service(kit, days=1.5, cards=held), "statsbomb_events")
    assert (limited.freshness, limited.freshness_hours) == ("stale", 36.0)
    gradient = _record(service, "gradientsports_events")  # no run of the provider ended with no failure
    assert gradient.last_run is not None and gradient.last_run.state == "failed"
    assert (gradient.freshness, gradient.freshness_hours) == ("never run", None)


def test_a_dbt_card_reads_its_model_builds(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            units=[
                unit("r1", "fct_actions", unit="dbt_model", at=0, duration_ms=2_000),
                unit("r1", "fct_actions", unit="dbt_model", at=60, duration_ms=3_000),
                unit("r1", "fct_tracking_frames", unit="dbt_model", at=5, duration_ms=500, state="failed"),
                unit("r1", "pitch_control", at=10),
                unit("r0", "fct_tracking_ball", unit="dbt_model", at=-86_400, duration_ms=700),  # the run before
            ],
        )

    _publish(kit, fill)
    service = _service(kit)
    actions = _record(service, "fct_actions").last_run
    assert actions is not None
    assert (actions.builds, actions.duration_seconds, actions.state) == (2, 5.0, "ok")
    assert (dict(actions.matches), actions.rows, actions.check_seconds, actions.work_seconds) == ({}, None, None, 5.0)
    frames = _record(service, "fct_tracking_frames").last_run
    assert frames is not None and frames.state == "failed"
    # the mart was built by the same run, and its build left no timing: the page says so, and shows no older run
    mart = _record(service, "fct_tracking_metrics")
    assert (mart.last_run, mart.missing) == (None, "no telemetry for this run")
    ball = _record(service, "fct_tracking_ball")  # timed in the run before, and not in the newest run
    assert (ball.last_run, ball.missing) == (None, "no telemetry for this run")
    assert ball.freshness == "no limit" and ball.freshness_hours == pytest.approx(48.0)  # its age is still known


# --- the detail of a card ---------------------------------------------------------------------------------------------


def _dimensions(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(
        "CREATE TABLE lake.main.dim_matches (match_key BIGINT, provider VARCHAR, native_match_id VARCHAR, "
        "canonical_match_key BIGINT, match_date DATE, home_team_key BIGINT, away_team_key BIGINT)"
    )
    conn.execute(
        "CREATE TABLE lake.main.dim_teams (team_key BIGINT, provider VARCHAR, native_team_id VARCHAR, "
        "canonical_team_key BIGINT, team_name VARCHAR, area_name VARCHAR)"
    )
    conn.execute(
        "INSERT INTO lake.main.dim_matches VALUES (900001, 'idsse', 'J03WPY', 900001, DATE '2024-06-14', 71, 72)"
    )
    conn.execute(
        "INSERT INTO lake.main.dim_teams VALUES (71, 'idsse', 'DFL-CLU-1', 71, 'Germany', 'Germany'), "
        "(72, 'idsse', 'DFL-CLU-2', 72, 'Scotland', 'Scotland')"
    )


def test_a_visit_shows_the_match_label_and_never_the_key(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _dimensions(conn)
        seed(
            conn,
            visits=[
                visit("r1", "pitch_control", 900001, at=10, rows=7, times=(1, 2, 3, 4)),
                visit("r1", "pitch_control", 900002, "failed", at=20, error_type="KeyError"),  # no dimension row
            ],
            units=[unit("r1", "pitch_control"), unit("r0", "pitch_control", at=-86_400)],
            counts=[
                count("r1", "pitch_control", 900001, "rejected", "x", 4),
                count("r1", "pitch_control", 900001, "rejected", "y", 3),
                count("r1", "pitch_control", 900001, "excluded", "z", 50),  # left out by design: not rejected
                count("r0", "pitch_control", 900002, "rejected", "x", 9),  # another run
                count("r1", "shape_graphs", 900001, "rejected", "x", 20),  # another card, the same run and match
            ],
        )

    _publish(kit, fill)
    detail = _service(kit).detail("pitch_control")
    assert (len(detail.visits), detail.visits_cut) == (2, False)
    named, unnamed = detail.visits
    assert (named.rejected_items, unnamed.rejected_items) == (7, 0)
    assert named.match == "Germany v Scotland, 2024-06-14"
    assert (named.outcome, named.rows, named.check_ms, named.build_ms, named.score_ms, named.write_ms) == (
        "written",
        7,
        1,
        2,
        3,
        4,
    )
    assert unnamed.match == "a match with no name in the lake"
    assert (unnamed.outcome, unnamed.error_type) == ("failed", "KeyError")
    assert named.span_id != unnamed.span_id and len(named.span_id) == 16  # the handle of the visit's log lines
    shown = " ".join(_strings(detail))
    assert "900001" not in shown and "900002" not in shown and "J03WPY" not in shown and "DFL-CLU" not in shown


def test_the_visits_of_a_run_are_capped_and_the_cut_is_told(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r1", "pitch_control", key, at=key) for key in range(1, MATCH_LIST_CAP + 3)],
            units=[unit("r1", "pitch_control")],
        )

    _publish(kit, fill)
    service = _service(kit)
    detail = service.detail("pitch_control")
    assert (len(detail.visits), detail.visits_cut) == (MATCH_LIST_CAP, True)
    last_run = detail.record.last_run
    assert last_run is not None and last_run.matches["written"] == MATCH_LIST_CAP + 2  # the count is of the whole run


def test_the_item_sums_of_the_last_run_are_by_kind_and_reason_with_their_share(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            units=[unit("r0", "line_breaking", at=0), unit("r1", "line_breaking", at=86_400)],
            counts=[
                count("r0", "line_breaking", 1, "input", "", 999),  # an earlier run: not in the sums
                count("r1", "line_breaking", 1, "input", "", 600),
                count("r1", "line_breaking", 2, "input", "", 400),
                count("r1", "line_breaking", 1, "excluded", "outside_frame_coverage", 100),
                count("r1", "line_breaking", 1, "rejected", "unlinked_action", 20),
                count("r1", "line_breaking", 2, "rejected", "unlinked_action", 30),
                count("r1", "line_breaking", 2, "warning", "RuntimeWarning", 4),
            ],
        )

    _publish(kit, fill)
    sums = _service(kit, days=2).detail("line_breaking").item_sums
    assert [(item.kind, item.reason, item.items, item.share) for item in sums] == [
        ("input", "", 1000, None),
        ("excluded", "outside_frame_coverage", 100, 0.1),
        ("rejected", "unlinked_action", 50, 0.05),
        ("warning", "RuntimeWarning", 4, None),  # a count of warnings, not a part of the input
    ]


def test_the_detail_names_the_cards_that_a_card_reads_and_that_read_it(kit: LakeKit) -> None:
    detail = _service(kit).detail("fct_actions")
    assert detail.reads == (
        "SPADL actions — StatsBomb",
        "SPADL actions — Wyscout",
        "SPADL actions — IDSSE (DFL)",
        "SPADL actions — SkillCorner",
        "SPADL actions — Gradient Sports",
    )
    assert detail.read_by == ("Line breaking",)
    assert (detail.runs, detail.visits, detail.item_sums) == ((), (), ())


def test_a_card_id_that_is_not_a_card_is_refused(kit: LakeKit) -> None:
    with pytest.raises(KeyError, match="no workflow card"):
        _service(kit).detail("not_a_card")


def test_the_visit_log_lines_are_those_of_the_span(kit: LakeKit) -> None:
    def line(msg: str, span_id: str | None) -> dict[str, Any]:
        return {
            "ts": "2026-11-25T03:00:00+00:00",
            "level": "INFO",
            "logger": "lakehouse.compute.base",
            "msg": msg,
            "trace_id": "0" * 32,
            "span_id": span_id,
            "visibility": None,
        }

    lines = [
        line("compute match", "aaaaaaaaaaaaaaaa"),
        line("another visit", "bbbbbbbbbbbbbbbb"),
        line("warning in the visit", "aaaaaaaaaaaaaaaa"),
        line("no span", None),
    ]
    kit.storage.put("lake", log_object_key("r1"), json.dumps(lines).encode("utf-8"))
    service = _service(kit)
    found = service.visit_log_lines("r1", "aaaaaaaaaaaaaaaa")
    assert [record.msg for record in found] == ["compute match", "warning in the visit"]  # in the order of the run
    assert service.visit_log_lines("r1", "cccccccccccccccc") == []
    assert service.visit_log_lines("r-without-a-log-object", "aaaaaaaaaaaaaaaa") == []


# --- the stats bar and the timeline -----------------------------------------------------------------------------------


def _full_run(run: str, at: float, **changed: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """A run in which each of the eight compute cards wrote one match; `changed` maps a card id to (outcome,
    deferred, finished)."""
    visits: list[dict[str, Any]] = []
    units: list[dict[str, Any]] = []
    for number, card in enumerate(_COMPUTE):
        outcome, deferred, finished = changed.get(card.replace(":", "__"), ("written", 0, True))
        visits.append(visit(run, card, 1, outcome, at=at + number, times=(0, 0, 1_000 * (number + 1), 0)))
        if finished:
            units.append(unit(run, card, at=at, deferred=deferred))
    return visits, units


def test_the_last_full_run_needs_every_active_compute_card_with_no_failed_and_no_deferred_match(kit: LakeKit) -> None:
    day = 86_400.0

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        for run, at, changed in (
            ("r1-full", 0.0, {}),
            ("r2-failed", day, {"pitch_control": ("failed", 0, True)}),
            ("r3-deferred", 2 * day, {"line_breaking": ("written", 3, True)}),
            ("r4-open", 3 * day, {"spadl_actions__idsse": ("written", 0, False)}),
        ):
            visits, units = _full_run(run, at, **changed)
            seed(conn, visits=visits, units=units)

    _publish(kit, fill)
    assert _service(kit, days=4).stats().last_full_run_at == T0  # the newest run that is full is the first one

    def one_more(conn: duckdb.DuckDBPyConnection) -> None:
        visits, units = _full_run("r5-full", 4 * day)
        seed(conn, visits=visits, units=units)

    _publish(kit, one_more)
    assert _service(kit, days=5).stats().last_full_run_at == T0 + timedelta(days=4)


def test_the_stats_bar_has_its_six_figures(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        visits, units = _full_run("r1", 0.0)
        seed(
            conn,
            visits=visits,
            units=units,
            counts=[
                count("r1", "pitch_control", 1, "input", "", 100),
                count("r1", "pitch_control", 1, "rejected", "x", 9),
            ],
        )

    _publish(kit, fill)
    cards = _limited("pitch_control", CardLimits(rejected_share={"x": 0.01}, freshness_hours=12.0))
    stats = _service(kit, days=1, cards=cards).stats()
    assert dict(stats.cards_by_type) == {"source": 7, "compute": 8, "view": 1, "mart": 1, "sink": 1}
    assert dict(stats.freshness) == {"fresh": 0, "stale": 1, "never run": 10, "no limit": 7}
    # eight cards, each one written match of 1 to 8 seconds, at 0.01 USD an hour
    assert stats.cost_30d_usd == pytest.approx(0.01 * 36 / 3600, abs=1e-6)
    assert stats.rate_table_date == "2026-10-26"
    assert stats.last_full_run_at == T0
    assert stats.median_first_match_seconds == 4.5  # the median of 1, 2, ... 8 seconds
    assert stats.breaches_last_run == 1


def test_the_stats_bar_counts_the_breaches_and_the_first_matches_of_the_newest_run_only(kit: LakeKit) -> None:
    # "Limits breached in the last run" and "Median first match" are of the newest run. A card whose last run is an
    # older run (its step had nothing to do in the newest run) is not in them.
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[
                visit("r1", "shape_graphs", 1, at=10, times=(0, 0, 9_000, 0)),
                visit("r2", "pitch_control", 1, at=86_410, times=(0, 0, 2_000, 0)),
            ],
            units=[unit("r1", "shape_graphs", at=0), unit("r2", "pitch_control", at=86_400)],
            counts=[
                count("r1", "shape_graphs", 1, "input", "", 100),
                count("r1", "shape_graphs", 1, "rejected", "x", 50),
                count("r2", "pitch_control", 1, "input", "", 100),
                count("r2", "pitch_control", 1, "rejected", "x", 9),
            ],
        )

    _publish(kit, fill)
    limits = CardLimits(rejected_share={"x": 0.01})
    limited = ("pitch_control", "shape_graphs")
    cards = tuple(card.model_copy(update={"monitoring": limits}) if card.id in limited else card for card in _UNLIMITED)
    service = _service(kit, days=2, cards=cards)
    assert len(_record(service, "shape_graphs").breaches) == 1  # the card has a breach, in its own last run (r1)
    stats = service.stats()
    assert stats.breaches_last_run == 1  # the breach of pitch_control in r2
    assert stats.median_first_match_seconds == 2.0  # the first match of r2 (shape_graphs wrote its match in r1)


def test_the_stats_of_a_lake_with_no_run_have_no_figure(kit: LakeKit) -> None:
    stats = _service(kit).stats()
    assert dict(stats.freshness) == {"fresh": 0, "stale": 0, "never run": 18, "no limit": 0}
    assert (stats.cost_30d_usd, stats.last_full_run_at, stats.median_first_match_seconds, stats.breaches_last_run) == (
        None,
        None,
        None,
        None,
    )


def _step(run: str, task: str, at: float, seconds: float, state: str = "ok") -> TaskRow:
    return TaskRow(
        run_id=run,
        task=task,
        parent_task=None,  # as the exporter of a real run writes it: the parent of a step ends after the step
        layer=None,
        started_at=(T0 + timedelta(seconds=at)).isoformat(),
        duration_seconds=seconds,
        row_count=None,
        state=state,
        visibility=None,
        execution_context="local",
        flavour=None,
        cost_usd=None,
        cost_error=None,
    )


def test_the_timeline_of_the_last_run_has_each_step_and_each_card_on_one_time_axis(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            units=[
                unit("r1", "pitch_control", at=0),  # an earlier run: not on the timeline
                unit("r2", "pitch_control", at=86_400 + 60, duration_ms=30_000),
                unit("r2", "fct_actions", unit="dbt_model", at=86_400 + 20, duration_ms=2_000, state="failed"),
            ],
        )

    _publish(kit, fill)
    write_task_rows(
        kit.storage,
        "r2",
        [
            _step("r2", "lakehouse.run", 86_400, 120.0),  # the run itself is the axis, not a bar on it
            _step("r2", "lakehouse.run.dbt", 86_400 + 10, 15.0),
            _step("r2", "lakehouse.run.dbt", 86_400 + 70, 3.0),  # the step ran a second time: a second item
            _step("r2", "lakehouse.run.merge", 86_400 + 95, 5.0, state="failed"),
        ],
    )
    items = _service(kit, days=2).timeline()
    assert [(item.kind, item.label, item.started_at, item.seconds, item.state) for item in items] == [
        ("step", "lakehouse.run.dbt", T0 + timedelta(seconds=86_410), 15.0, "ok"),
        ("card", "SPADL actions (gold)", T0 + timedelta(seconds=86_420), 2.0, "failed"),
        ("card", "Pitch control", T0 + timedelta(seconds=86_460), 30.0, "ok"),
        ("step", "lakehouse.run.dbt", T0 + timedelta(seconds=86_470), 3.0, "ok"),
        ("step", "lakehouse.run.merge", T0 + timedelta(seconds=86_495), 5.0, "failed"),
    ]


def test_the_steps_that_the_span_exporter_of_a_run_writes_are_on_the_timeline(kit: LakeKit) -> None:
    """Seen on the Mac on 2026-11-26: the timeline of a real run had no step. The service took a step by the name of
    its parent, and the span exporter writes no parent name for a step whose parent ends after it, which is every
    step of a run. The rows of this test come from the exporter itself, so the test and a real run agree."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, units=[unit("r1", "pitch_control", at=0, duration_ms=30_000)])

    _publish(kit, fill)
    sink = InMemorySink()
    install_providers("export", exporter=LakeSpanExporter(sink))
    try:
        with step_span("lakehouse.run", {"lakehouse.run_id": "r1"}, log=_LOG):
            with step_span("lakehouse.run.resolve", {"lakehouse.run_id": "r1"}, log=_LOG):
                pass
            for _ in range(2):
                with step_span("lakehouse.run.dbt", {"lakehouse.run_id": "r1"}, log=_LOG):
                    pass
    finally:
        install_providers("off")
    assert [row.task for row in sink.rows] == [
        "lakehouse.run.resolve",
        "lakehouse.run.dbt",
        "lakehouse.run.dbt",
        "lakehouse.run",
    ]
    write_task_rows(kit.storage, "r1", sink.rows)
    steps = [item.label for item in _service(kit, days=2).timeline() if item.kind == "step"]
    # Each step is there, the run is not. The order is not a part of this test: the three empty steps can start in
    # one tick of the clock (seen on Windows), and items with one start time come in the order of their labels.
    assert sorted(steps) == ["lakehouse.run.dbt", "lakehouse.run.dbt", "lakehouse.run.resolve"]


def test_no_match_key_and_no_native_id_is_in_any_record(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _dimensions(conn)
        seed(conn, visits=[visit("r1", "pitch_control", 900001)], units=[unit("r1", "pitch_control")])

    _publish(kit, fill)
    service = _service(kit)
    shown = " ".join(_strings([service.records(), service.stats(), service.timeline()]))
    assert "900001" not in shown and "J03WPY" not in shown


def test_a_record_holds_datetimes_with_a_time_zone(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, units=[unit("r1", "pitch_control")])

    _publish(kit, fill)
    run = _record(_service(kit), "pitch_control").last_run
    assert run is not None and isinstance(run.started_at, datetime) and run.started_at.utcoffset() is not None


# --- one read of the catalog for a page refresh ----------------------------------------------------------------------


def _one_run(conn: duckdb.DuckDBPyConnection) -> None:
    visits, units = _full_run("r1", 0.0)
    seed(conn, visits=visits, units=units)


def test_the_overview_gives_the_records_and_the_stats_from_one_catalog_session(
    kit: LakeKit, sessions: list[int]
) -> None:
    _publish(kit, _one_run)
    service = _service(kit)
    sessions.clear()
    overview = service.overview()
    assert len(sessions) == 1  # the page asks once for its table and its stats bar
    assert (overview.records, overview.stats) == (service.records(), service.stats())
    assert len(overview.records) == 18 and overview.stats.last_full_run_at == T0


def test_the_detail_of_a_card_is_one_catalog_session(kit: LakeKit, sessions: list[int]) -> None:
    _publish(kit, _one_run)
    service = _service(kit)
    sessions.clear()
    detail = service.detail("pitch_control")
    assert len(sessions) == 1
    assert detail.record == _record(service, "pitch_control") and len(detail.runs) == 1


def test_the_detail_holds_the_compute_budget_of_the_saved_settings(kit: LakeKit) -> None:
    _publish(kit, _one_run)
    assert dict(_service(kit).detail("pitch_control").budget) == {}  # no saved settings: the page says "not readable"
    save_settings(kit.storage, [active("idsse_public")])
    assert dict(_service(kit).detail("pitch_control").budget) == {
        "budget": 21300,
        "startup allowance": 300,
        "finish reserve": 500,
        "layer 2 reserve": 7200,
        "worst match": 1950,
    }


def test_the_page_read_gives_everything_of_a_refresh_from_one_catalog_session(
    kit: LakeKit, sessions: list[int]
) -> None:
    _publish(kit, _one_run)
    service = _service(kit)
    sessions.clear()
    page = service.page("pitch_control")
    assert len(sessions) == 1  # the table, the stats bar, the detail of the card and the timeline
    assert page.overview == service.overview()
    assert page.detail == service.detail("pitch_control")
    assert page.timeline == service.timeline() and len(page.timeline) == 8  # the eight cards of the run
    first = SLICE_CARDS[0].id
    assert service.page(None).detail.record.card.id == first  # no card is named: the first card
    assert service.page("a_card_that_is_gone").detail.record.card.id == first  # a selection that names no card


def test_the_timeline_is_of_the_newest_run_that_finished_a_card(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r2-running", "pitch_control", 1, at=86_400)],  # a step that has not ended: no card bar yet
            units=[unit("r1", "pitch_control", at=0, duration_ms=30_000)],
        )

    _publish(kit, fill)
    items = _service(kit, days=2).timeline()
    assert [(item.kind, item.label, item.started_at, item.seconds) for item in items] == [
        ("card", "Pitch control", T0, 30.0)
    ]


def _card_bar_and_table_state(kit: LakeKit) -> tuple[str, str]:
    """The state of the Pitch control card in the table (and so in the graph), and the state of its timeline bar."""
    service = _service(kit)
    last_run = _record(service, "pitch_control").last_run
    [bar] = [item for item in service.timeline() if item.kind == "card"]
    assert last_run is not None
    return last_run.state, bar.state


def test_a_card_with_a_failed_match_is_failed_in_the_timeline_too(kit: LakeKit) -> None:
    """Spec O1: the state of a card in a run has one home, the runs view. A step that ended `ok` with a failed match
    is `failed` in the view. The timeline made its own state from the unit rows and drew that card as `ok` (review
    finding SKTI-R-B02), so the graph marked a card red that the timeline drew green."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r1", "pitch_control", 1), visit("r1", "pitch_control", 2, "failed", at=5)],
            units=[unit("r1", "pitch_control", duration_ms=30_000)],  # the step itself ended `ok`
        )

    _publish(kit, fill)
    assert _card_bar_and_table_state(kit) == ("failed", "failed")


def test_a_card_with_a_deferred_match_is_partial_in_the_timeline_too(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r1", "pitch_control", 1)],
            units=[unit("r1", "pitch_control", duration_ms=30_000, deferred=3)],  # the step itself ended `ok`
        )

    _publish(kit, fill)
    assert _card_bar_and_table_state(kit) == ("partial", "partial")


def test_a_visit_gives_the_process_time_of_the_view(kit: LakeKit) -> None:
    """Spec O3: the process time of a visit has one home, `process_ms` of `fct_workflow_matches`. The view of this
    lake gives a time that is NOT the sum of the four parts, so a reader that adds the parts itself fails here."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r1", "pitch_control", 1, times=(1, 2, 3, 4))],
            units=[unit("r1", "pitch_control")],
        )
        conn.execute(
            "CREATE OR REPLACE VIEW lake.main.fct_workflow_matches AS "  # noqa: S608 - the text of a model file
            f"SELECT * REPLACE (process_ms + 1000 AS process_ms) FROM ({view_sql('fct_workflow_matches')})"
        )

    _publish(kit, fill)
    [found] = _service(kit).detail("pitch_control").visits
    assert (found.check_ms, found.build_ms, found.score_ms, found.write_ms) == (1, 2, 3, 4)
    assert found.process_ms == 1010  # the time that the view gives


def test_the_bulk_seed_writes_the_rows_that_the_row_seed_writes(kit: LakeKit) -> None:
    # The latency test seeds a large lake with `seed_many`. It must write what `seed` writes, value for value, so a
    # page that is fast on the large lake reads rows of the true shape (a null error type, a null rate, a time zone).
    rows: dict[str, Any] = {
        "visits": [visit("r1", "pitch_control", 1, at=5), visit("r1", "pitch_control", 2, "failed", at=6)],
        "units": [unit("r1", "pitch_control", at=0), unit("r1", "fct_actions", unit="dbt_model", context=LOCAL)],
        "counts": [count("r1", "pitch_control", 1, "rejected", "unlinked_action", 3)],
    }
    read: list[dict[str, list[dict[str, Any]]]] = []
    for number, write in enumerate((seed, seed_many)):
        cat = kit.catalog(run_id=f"seed-{number}")  # each session starts from the published lake: no card table
        try:
            write(cat.conn)  # no rows: the three tables, and no row
            assert [read_table(cat.conn, table) for table in CARD_TABLES] == [[], [], []]
            write(cat.conn, **rows)
            read.append({table: sorted(read_table(cat.conn, table), key=repr) for table in CARD_TABLES})
        finally:
            cat.close()
    assert read[0] == read[1]
    assert [len(read[1][table]) for table in CARD_TABLES] == [2, 1, 2]  # matches, counts, runs


def test_the_limit_check_of_a_finished_card_run_is_made_once(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    # The verdict of a finished card run cannot change (the card tables are append-only, and a baseline is of
    # earlier runs), so the service keeps it for the card and the run, also when the catalog has a new version. A
    # step that has not ended has no verdict yet, so nothing is kept for it: each read checks it again.
    checked: list[tuple[str, tuple[str, ...]]] = []

    def counting(conn: duckdb.DuckDBPyConnection, *, run_id: str, limits: dict[str, CardLimits]) -> LimitReport:
        checked.append((run_id, tuple(limits)))
        return check_limits(conn, run_id=run_id, limits=limits)

    monkeypatch.setattr(service_module, "check_limits", counting)

    def first(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[visit("r-open", "shape_graphs", 1, at=50)],  # the step of this card has not ended
            units=[unit("r1", "pitch_control")],
            counts=[
                count("r1", "pitch_control", 1, "input", "", 1000),
                count("r1", "pitch_control", 1, "rejected", "x", 30),
            ],
        )

    _publish(kit, first)
    limits = CardLimits(rejected_share={"x": 0.01})
    limited = ("pitch_control", "shape_graphs")
    cards = tuple(card.model_copy(update={"monitoring": limits}) if card.id in limited else card for card in _UNLIMITED)
    service = _service(kit, cards=cards)
    breach = LimitBreach("pitch_control", "rejected_share:x", 0.03, 0.01)
    assert _record(service, "pitch_control").breaches == (breach,)
    assert sorted(checked) == [("r-open", ("shape_graphs",)), ("r1", ("pitch_control",))]
    checked.clear()
    assert _record(service, "pitch_control").breaches == (breach,)
    assert service.detail("pitch_control").record.breaches == (breach,)
    assert service.page("pitch_control").detail.record.breaches == (breach,)
    # the same catalog version: the verdict of `r1` is kept; only the step that has not ended is asked, at each read
    assert checked == [("r-open", ("shape_graphs",))] * 3
    checked.clear()

    def other(conn: duckdb.DuckDBPyConnection) -> None:  # a new version that changes neither card
        seed(conn, units=[unit("r1", "line_breaking")])

    _publish(kit, other)
    assert _record(service, "pitch_control").breaches == (breach,)  # the kept verdict of the card's run `r1`
    assert checked == [("r-open", ("shape_graphs",))]  # only the step that has not ended is asked again

    def second(conn: duckdb.DuckDBPyConnection) -> None:  # the open step ends, and pitch_control runs again
        seed(
            conn,
            units=[unit("r-open", "shape_graphs", at=60), unit("r2", "pitch_control", at=86_400)],
            counts=[
                count("r-open", "shape_graphs", 1, "input", "", 100),
                count("r-open", "shape_graphs", 1, "rejected", "x", 50),
                count("r2", "pitch_control", 1, "input", "", 1000),
            ],
        )

    _publish(kit, second)
    checked.clear()
    assert _record(service, "pitch_control").breaches == ()  # a new run of the card: a new verdict
    assert sorted(checked) == [("r-open", ("shape_graphs",)), ("r2", ("pitch_control",))]
    checked.clear()
    assert _record(service, "shape_graphs").breaches == (LimitBreach("shape_graphs", "rejected_share:x", 0.5, 0.01),)
    assert _record(service, "pitch_control").breaches == ()
    assert checked == []  # both verdicts are kept now
    assert _record(_service(kit, cards=cards), "pitch_control").breaches == ()  # another service checks for itself
    assert sorted(checked) == [("r-open", ("shape_graphs",)), ("r2", ("pitch_control",))]


def test_the_cards_of_one_run_are_checked_in_one_call(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    # Review finding CALT-IMPL-A-01: a call of the limit check reads each card table once for all its cards, so the
    # service asks once for the cards of one run, and not once for each card.
    checked: list[tuple[str, tuple[str, ...]]] = []

    def counting(conn: duckdb.DuckDBPyConnection, *, run_id: str, limits: dict[str, CardLimits]) -> LimitReport:
        checked.append((run_id, tuple(sorted(limits))))
        return check_limits(conn, run_id=run_id, limits=limits)

    monkeypatch.setattr(service_module, "check_limits", counting)

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        visits, units = _full_run("r1", 0.0)
        counts = [count("r1", card, 1, "input", "", 1000) for card in _COMPUTE]
        seed(conn, visits=visits, units=units, counts=[*counts, count("r1", "shape_graphs", 1, "rejected", "x", 30)])

    _publish(kit, fill)
    limits = CardLimits(rejected_share={"x": 0.01})
    cards = tuple(
        card.model_copy(update={"monitoring": limits}) if card.type == "compute" else card for card in _UNLIMITED
    )
    records = {record.card.id: record for record in _service(kit, cards=cards).records()}
    assert checked == [("r1", tuple(sorted(_COMPUTE)))]
    assert records["shape_graphs"].breaches == (LimitBreach("shape_graphs", "rejected_share:x", 0.03, 0.01),)
    assert [records[card].breaches for card in _COMPUTE if card != "shape_graphs"] == [()] * 7  # each card its own


def _second_run(conn: duckdb.DuckDBPyConnection) -> None:
    visits, units = _full_run("r2", 86_400.0)
    seed(conn, visits=visits, units=units)


def test_each_page_read_opens_one_session(kit: LakeKit, sessions: list[int]) -> None:
    """Telemetry spec O15: a page read is one catalog session on the attachment of the one kept reader, also when a
    refresh repeats on one version. So the reader attaches that version one time."""
    _publish(kit, _one_run)
    service = _service(kit)
    sessions.clear()
    first = service.page("pitch_control")
    assert service.page("pitch_control") == first
    assert len(sessions) == 2
    assert kit.reads.attach_count == 1


def test_a_new_catalog_version_is_read_at_the_next_call(kit: LakeKit, sessions: list[int]) -> None:
    _publish(kit, _one_run)
    service = _service(kit, days=3)
    assert service.page("pitch_control").detail.runs[0].run_id == "r1"
    _publish(kit, _second_run)
    sessions.clear()
    page = service.page("pitch_control")  # the page reads the new version: it shows the new run
    assert len(sessions) == 1
    last = page.detail.record.last_run
    assert last is not None and last.run_id == "r2"
    assert [run.run_id for run in page.detail.runs] == ["r2", "r1"]


def test_the_steps_of_the_timeline_are_read_at_each_call(kit: LakeKit, sessions: list[int]) -> None:
    # The steps object of a run that is live grows with no new catalog version. The service reads it at each call,
    # next to the one catalog session of the call.
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, units=[unit("r1", "pitch_control", at=0, duration_ms=30_000)])

    _publish(kit, fill)
    service = _service(kit, days=2)
    listed = _step("r1", "lakehouse.run.list", 0, 1.0)
    write_task_rows(kit.storage, "r1", [listed])
    assert [item.label for item in service.timeline() if item.kind == "step"] == ["lakehouse.run.list"]
    write_task_rows(kit.storage, "r1", [listed, _step("r1", "lakehouse.run.dbt", 5, 2.0)])
    sessions.clear()
    steps = [item.label for item in service.timeline() if item.kind == "step"]
    assert steps == ["lakehouse.run.list", "lakehouse.run.dbt"] and len(sessions) == 1


def test_the_detail_of_an_event_source_card_lists_its_runs_from_the_run_history(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        for number in range(RUN_LIST_CAP + 2):  # 32 runs of statsbomb, one a day; two channels in the last run
            run, started = f"r{number:02d}", T0 + timedelta(days=number)
            _history(conn, run, trigger="schedule" if number % 2 else "button", at=number * 86_400)
            state = "failed" if number == 3 else "ok"
            write_module_run(
                conn,
                ModuleRun(
                    f"{run}.m1", run, "statsbomb_public", state, started, started + timedelta(seconds=60), 2, 0, 5, 0, 0
                ),
            )
        last, started = f"r{RUN_LIST_CAP + 1:02d}", T0 + timedelta(days=RUN_LIST_CAP + 1, seconds=30)
        write_module_run(
            conn,
            ModuleRun(
                f"{last}.m2", last, "statsbomb_pining", "ok", started, started + timedelta(seconds=90), 1, 1, 0, 0, 0
            ),
        )
        write_module_run(  # another provider in the same run: not in the list of this card
            conn,
            ModuleRun(
                f"{last}.m3", last, "wyscout_public", "ok", started, started + timedelta(seconds=5), 9, 0, 0, 0, 0
            ),
        )

    _publish(kit, fill)
    service = _service(kit, days=40)
    detail = service.detail("statsbomb_events")
    assert (len(detail.runs), detail.runs_cut) == (RUN_LIST_CAP, True)  # the newest 30 of the 32, and the cut is told
    assert [run.run_id for run in detail.runs[:2]] == ["r31", "r30"]  # the newest first
    newest = detail.runs[0]
    assert newest == detail.record.last_run  # the first of the list is the card's last run
    assert dict(newest.matches) == {"written": 4, "done": 5, "failed": 0}  # the two channels of the provider, summed
    assert (newest.started_at, newest.duration_seconds) == (T0 + timedelta(days=31), 120.0)  # first start to last end
    assert (newest.trigger, detail.runs[1].trigger) == ("schedule", "button")
    assert [run.state for run in detail.runs if run.run_id == "r03"] == ["failed"]
    assert all(run.cost_usd is None and run.cost_note == "not priced" for run in detail.runs)
    assert (detail.visits, detail.item_sums) == ((), ())  # an event source visits no match of the calculation layer
    few = service.detail("wyscout_events")
    assert ([run.run_id for run in few.runs], few.runs_cut) == (["r31"], False)
    assert service.detail("gradientsports_events").runs == ()  # no module of the provider ran
    assert service.page("statsbomb_events").detail == detail  # the page read gives the same list


def test_each_name_that_the_page_service_reads_is_in_the_register() -> None:
    """Spec O8: the service looks for the span of a whole run among the rows of the per-run object. It holds that
    name with the type of the register of span names, as the card rows hold theirs."""
    assert unregistered_names(service_module) == []
    assert untyped_names(service_module) == []
    assert service_module._RUN_SPAN == "lakehouse.run"  # pyright: ignore[reportPrivateUsage]


def test_the_provider_of_a_module_and_of_a_table_come_from_one_function(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spec O14: an event-source card reads the runs of the modules of its provider. The provider of a table and of
    a module is the text before the first underscore of its name. The service had that rule two times: in Python for
    the table of a card, and in SQL for a module (`split_part`). It has one function now, and the SQL takes the
    provider of each module as a parameter."""
    provider_of = service_module._provider_of  # pyright: ignore[reportPrivateUsage]
    assert provider_of("statsbomb_public") == provider_of("statsbomb_pining") == provider_of("statsbomb_events")
    assert provider_of("statsbomb_events") == "statsbomb"
    assert provider_of("skillcorner_dynamic_events") == "skillcorner" and provider_of("idsse") == "idsse"
    source = inspect.getsource(service_module)
    assert "split_part(" not in source  # the SQL holds no copy of the rule
    assert source.count('.split("_", 1)') == 1  # its one home

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _history(conn, "r1")
        started = T0 + timedelta(seconds=30)
        ended = started + timedelta(seconds=90)
        write_module_run(conn, ModuleRun("r1.m1", "r1", "idsse_public", "ok", started, ended, 3, 1, 5, 0, 2))

    _publish(kit, fill)
    as_it_is = _service(kit)
    assert _record(as_it_is, "idsse_events").last_run is not None  # the module is of its own provider
    assert _record(as_it_is, "statsbomb_events").last_run is None

    # The SQL repeats no rule: with another function, the runs of the module are the runs of another provider.
    def another(name: str) -> str:
        return "statsbomb" if name == "idsse_public" else provider_of(name)

    monkeypatch.setattr(service_module, "_provider_of", another)
    moved = _service(kit)
    last_run = _record(moved, "statsbomb_events").last_run
    assert last_run is not None and last_run.run_id == "r1"
    assert _record(moved, "idsse_events").last_run is None
    assert [run.run_id for run in moved.detail("statsbomb_events").runs] == ["r1"]  # and the detail lists them


# --- the completeness of a card: done, outdated, failed, deferred, not computed (local-install spec §11, O20) --------


def _idsse_matches(conn: duckdb.DuckDBPyConnection, count: int) -> None:
    """The matches 1 to `count` of the provider `idsse` in `ops_matches`."""
    for key in range(1, count + 1):
        row = MatchRow(
            key,
            "idsse",
            f"m{key}",
            "public",
            "idsse_public",
            "the only channel",
            None,
            None,
            None,
            None,
            None,
            "seed",
            T0,
        )
        replace_match(conn, row, [], [])


def _pitch_control(kit: LakeKit) -> StepCompleteness:
    [row] = [row for row in _service(kit).completeness() if row.card == "pitch_control"]
    assert row.provider == "idsse"
    # the five counts never overlap: they add up to the provider's matches
    assert row.done + row.outdated + row.failed + row.deferred + row.not_computed == row.total
    return row


@pytest.mark.parametrize(
    ("newer_run", "done", "outdated"),
    [
        ({"code_digest": "digest-2"}, 1, 2),
        ({"library_versions": "silly-kicks=4.146.0"}, 1, 2),
        ({"backend": "numpy"}, 1, 2),
        ({}, 3, 0),  # the same code, libraries and backend: the older results are current
    ],
    ids=["other_code", "other_libraries", "other_backend", "the_same"],
)
def test_a_good_result_from_other_code_than_the_newest_run_is_outdated(
    kit: LakeKit, newer_run: dict[str, Any], done: int, outdated: int
) -> None:
    """Before O20 `status` showed "64 of 64 done" while 45 matches waited for a new result: a match counted by the
    outcome of its newest visit alone. A next run computes a match again when the step's code digest, its library
    versions or its backend differ from those of the match's stored result."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _idsse_matches(conn, 4)
        seed(
            conn,
            visits=[
                visit("r1", "pitch_control", 1, "written"),
                visit("r1", "pitch_control", 2, "written"),
                visit("r1", "pitch_control", 3, "done"),
                visit("r2", "pitch_control", 1, "written", at=1_000.0),  # the newest run visited match 1 only
            ],
            units=[unit("r1", "pitch_control"), unit("r2", "pitch_control", at=900.0, **newer_run)],
        )

    _publish(kit, fill)
    row = _pitch_control(kit)
    assert (row.total, row.done, row.outdated, row.failed, row.deferred, row.not_computed) == (
        4,
        done,
        outdated,
        0,
        0,
        1,
    )


def test_a_step_run_without_a_digest_does_not_make_every_match_outdated(kit: LakeKit) -> None:
    """A step that fails before its digest was made leaves a step row with no digest. The comparison is with the
    step's newest run that has one."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _idsse_matches(conn, 3)
        seed(
            conn,
            visits=[visit("r1", "pitch_control", key, "written") for key in (1, 2, 3)],
            units=[
                unit("r1", "pitch_control"),
                unit("r2", "pitch_control", at=900.0, state="failed", code_digest=None),
            ],
        )

    _publish(kit, fill)
    row = _pitch_control(kit)
    assert (row.done, row.outdated) == (3, 0)


def test_a_visit_of_a_run_with_no_step_row_counts_by_its_time(kit: LakeKit) -> None:
    """A run writes its match rows during the step and its step row at the end, so a visit of a live or killed run has
    no digest. It is `done` when it is newer than the step's newest run with a digest, else `outdated`: a match that
    only a killed run computed is on the safe side."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _idsse_matches(conn, 3)
        seed(
            conn,
            visits=[
                visit("r0", "pitch_control", 1, "written"),  # a killed run, before the newest finished one
                visit("r1", "pitch_control", 2, "written", at=600.0),
                visit("r2", "pitch_control", 3, "written", at=2_000.0),  # a live run, after it
            ],
            units=[unit("r1", "pitch_control", at=500.0)],
        )

    _publish(kit, fill)
    row = _pitch_control(kit)
    assert (row.done, row.outdated, row.not_computed) == (2, 1, 0)


def test_only_a_good_newest_visit_is_done_or_outdated(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _idsse_matches(conn, 8)
        seed(
            conn,
            visits=[
                *(visit("r1", "pitch_control", key, "written") for key in (1, 2, 3, 4, 5)),
                visit("r1", "pitch_control", 7, "failed"),  # an old failure is a failure, not an outdated result
                visit("r2", "pitch_control", 1, "written", at=1_000.0),
                visit("r2", "pitch_control", 2, "failed", at=1_000.0),
                visit("r2", "pitch_control", 3, "abandoned", at=1_000.0),
                visit("r2", "pitch_control", 6, "empty", at=1_000.0),
            ],
            units=[unit("r1", "pitch_control"), unit("r2", "pitch_control", at=900.0, code_digest="digest-2")],
        )

    _publish(kit, fill)
    row = _pitch_control(kit)
    # 1 and 6: done; 4 and 5: outdated; 2 and 7: failed; 3: deferred; 8: not computed
    assert (row.total, row.done, row.outdated, row.failed, row.deferred, row.not_computed) == (8, 2, 2, 2, 1, 1)


# --- the HF Jobs of a run: the served matches and the job spend (delegation spec D17, D23; plan decision 30) ----------

_TWO_HOURS = (0, 0, 7_200_000, 0)  # the four times of a visit: 0.02 USD at 0.01 USD an hour
_FOUR_HOURS = (0, 0, 14_400_000, 0)  # 0.04 USD
_DAY = 86_400.0
_BEFORE_THE_WINDOW = -31 * _DAY  # the clock of the service is one day after T0, and the window is 30 days
_NO_RATE = HF | {"instance_type": "t4-small", "rate_usd_per_hour": None}


def _job_costs(*, second_final: bool, third_run: bool = False) -> Callable[[duckdb.DuckDBPyConnection], None]:
    """A lake where `pitch_control` has two runs in the window, of 0.02 and 0.04 USD of process cost. The job of the
    first cost 0.11 USD. The job of the second costs 0.07 USD: with `second_final` it has its end, else 0.07 USD is
    its whole time limit. A run before the window has a job of 0.5 USD. `shape_graphs` has one run and no job. With
    `third_run`, `pitch_control` has a third run in the window, with no known process cost and no job."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        old, later = _BEFORE_THE_WINDOW, _DAY / 2
        visits = [
            visit("r0", "pitch_control", 1, at=old, times=_HALF_HOUR),
            visit("r1", "pitch_control", 1, times=_TWO_HOURS),
            visit("r2", "pitch_control", 1, at=later, times=_FOUR_HOURS),
            visit("r1", "shape_graphs", 1, times=_HALF_HOUR),
        ]
        units = [
            unit("r0", "pitch_control", at=old),
            unit("r1", "pitch_control"),
            unit("r2", "pitch_control", at=later),
            unit("r1", "shape_graphs"),
        ]
        if third_run:
            visits.append(visit("r3", "pitch_control", 1, at=later + 3600, times=_HALF_HOUR))
            units.append(unit("r3", "pitch_control", at=later + 3600, context=_NO_RATE))
        seed(conn, visits=visits, units=units)
        step = "pitch_control"
        jobs = [
            job("r0", "j0", step=step, rate=0.5),
            job("r0", "j0", "ended", step=step, rate=0.5, started=old, ended=old + 3600, created=old),
            job("r1", "j1", step=step, rate=0.11),
            job("r1", "j1", "ended", step=step, rate=0.11, started=0, ended=3600, end_class="completed"),
            job("r2", "j2", step=step, rate=0.035, timeout=7200),
        ]
        if second_final:
            run_time: dict[str, Any] = {"started": later, "ended": later + 7200, "created": later}
            jobs.append(job("r2", "j2", "ended", step=step, rate=0.035, end_class="timeout", **run_time))
        seed_delegation(conn, jobs=jobs)

    return fill


def _job_figures(record: CardRecord) -> tuple[Any, Any, Any]:
    return record.job_spend_30d_usd, record.mean_job_spend_usd, record.job_spend_final


def test_card_costs_with_jobs(kit: LakeKit) -> None:
    """The job spend of a card is a sum and a mean of its own, over every run of the window, beside the two figures
    of the process cost. One spend that is not final makes the sum an upper limit. A run before the window counts in
    neither. The break: a job spend inside `cost_30d_usd`, or a sum that is final while a job has no end."""
    _publish(kit, _job_costs(second_final=False))
    service = _service(kit)
    record = _record(service, "pitch_control")
    assert (record.cost_30d_usd, record.mean_cost_usd) == (pytest.approx(0.06), pytest.approx(0.03))
    assert _job_figures(record) == (pytest.approx(0.18), pytest.approx(0.09), False)
    assert _job_figures(_record(service, "shape_graphs")) == (0.0, 0.0, True)  # a card with runs and no job
    stats = service.stats()
    assert stats.cost_30d_usd == pytest.approx(0.065)  # the process cost of the two cards, with no job spend in it
    assert (stats.job_spend_30d_usd, stats.job_spend_final) == (pytest.approx(0.18), False)


def test_a_job_spend_is_final_when_each_job_of_the_window_has_its_end(kit: LakeKit) -> None:
    _publish(kit, _job_costs(second_final=True))
    service = _service(kit)
    assert _job_figures(_record(service, "pitch_control")) == (pytest.approx(0.18), pytest.approx(0.09), True)
    stats = service.stats()
    assert (stats.job_spend_30d_usd, stats.job_spend_final) == (pytest.approx(0.18), True)


def test_the_two_means_of_a_card_have_their_own_runs(kit: LakeKit) -> None:
    """The mean of the process cost leaves out a run with no known cost, as before. The mean of the job spend is
    over every run of the window: a run with no job has a spend of 0, which is known."""
    _publish(kit, _job_costs(second_final=False, third_run=True))
    record = _record(_service(kit), "pitch_control")
    assert (record.cost_30d_usd, record.mean_cost_usd) == (pytest.approx(0.06), pytest.approx(0.03))
    assert _job_figures(record) == (pytest.approx(0.18), pytest.approx(0.06), False)


def test_a_card_with_no_run_and_a_card_that_is_not_a_compute_card_have_no_job_figure(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(conn, units=[unit("r1", "fct_actions", unit="dbt_model", duration_ms=2_000)])

    _publish(kit, fill)
    service = _service(kit)
    assert _job_figures(_record(service, "fct_actions")) == (None, None, None)  # a dbt model has no job
    assert _job_figures(_record(service, "pitch_control")) == (None, None, None)  # no run: nothing to sum
    stats = service.stats()
    assert (stats.job_spend_30d_usd, stats.job_spend_final) == (None, None)


def _served_run(conn: duckdb.DuckDBPyConnection) -> None:
    """One run of `pitch_control`: a job of 0.03 USD computed the first match, and the run computed two more."""
    seed(
        conn,
        visits=[
            visit("r1", "pitch_control", 1, at=1, times=(5, 0, 0, 95)),
            visit("r1", "pitch_control", 2, at=2, times=(5, 100, 800, 95)),
            visit("r1", "pitch_control", 3, at=3, times=(5, 100, 400, 95)),
        ],
        units=[unit("r1", "pitch_control")],
    )
    seed_delegation(
        conn,
        jobs=[
            job("r1", "j1", step="pitch_control"),
            job("r1", "j1", "ended", step="pitch_control", started=0, ended=3600, end_class="completed"),
        ],
        sources=[delegated("r1", "pitch_control", 1, unit_seconds=812.0)],
        results=[
            result("r1", "pitch_control", 1, "j1", period=1, seconds=(1.0, 10.0, 100.0)),
            result("r1", "pitch_control", 1, "j1", period=2, seconds=(1.0, 100.0, 600.0)),
        ],
    )


def test_a_card_run_and_its_visits_say_what_came_from_jobs(kit: LakeKit) -> None:
    """The run row of a card has its served matches and its job spend, and a visit says where its rows were computed,
    with the unit seconds and the CPU model of a served visit. The times of a written match are those of the two
    visits that the run computed."""
    _publish(kit, _served_run)
    detail = _service(kit).detail("pitch_control")
    [run] = detail.runs
    assert (run.served_matches, run.job_spend_usd, run.job_spend_final) == (1, pytest.approx(0.03), True)
    assert (run.first_written_seconds, run.median_written_seconds) == (pytest.approx(1.0), pytest.approx(0.8))
    assert [(found.computed_in, found.unit_seconds, found.cpu_model) for found in detail.visits] == [
        ("job", pytest.approx(812.0), "AMD EPYC 7R13"),
        ("run", None, None),
        ("run", None, None),
    ]
    assert detail.record.last_run == run
    assert _service(kit).stats().served_matches_last_run == 1  # over the compute cards of the last run


def test_a_job_spend_that_is_not_known_is_none_and_not_final(kit: LakeKit) -> None:
    """A job row with no rate has no spend. The sums of the card and of the stats bar are then not known: None and
    not final. A sum of the other jobs would read as the whole spend, and a zero would read as no job."""

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        _job_costs(second_final=True)(conn)
        seed_delegation(
            conn,
            jobs=[
                job("r2", "j9", step="pitch_control", rate=None),
                job("r2", "j9", "ended", step="pitch_control", rate=None, started=0, ended=60, end_class="completed"),
            ],
        )

    _publish(kit, fill)
    service = _service(kit)
    assert _job_figures(_record(service, "pitch_control")) == (None, None, False)
    assert _job_figures(_record(service, "shape_graphs")) == (0.0, 0.0, True)
    stats = service.stats()
    assert (stats.job_spend_30d_usd, stats.job_spend_final) == (None, False)
    newest = service.detail("pitch_control").runs[0]
    assert (newest.run_id, newest.job_spend_usd, newest.job_spend_final) == ("r2", None, False)


def _run_service(kit: LakeKit) -> RunService:
    return RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)


def test_the_run_service_gives_the_job_spend_of_a_run(kit: LakeKit) -> None:
    """`RunService.job_spend` is the spend of the jobs that a run launched, from the one SQL text of the spend
    (`delegate/report.py`). A run with no job has None, and so has a lake with no published version."""
    runs = _run_service(kit)
    assert runs.job_spend("r1") is None  # no published version
    _publish(kit, _job_costs(second_final=False))
    assert runs.job_spend("r1") == JobSpend(usd=0.11, final=True, jobs=1)
    assert runs.job_spend("r2") == JobSpend(usd=0.07, final=False, jobs=1)
    assert runs.job_spend("r9") is None


def test_the_run_service_does_not_give_a_job_spend_that_is_not_known(kit: LakeKit) -> None:
    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed_delegation(
            conn, jobs=[job("r1", "j9", rate=None), job("r1", "j9", "ended", rate=None, started=0, ended=60)]
        )

    _publish(kit, fill)
    with pytest.raises(JobSpendUnknownError, match="j9"):
        _run_service(kit).job_spend("r1")


def _snapshot(kit: LakeKit) -> list[tuple[Any, ...]] | None:
    """The three new columns of the snapshot of the runs view, as one session of the service has them; None when
    the session has no snapshot table."""

    def read(conn: duckdb.DuckDBPyConnection) -> list[tuple[Any, ...]] | None:
        service_module._snapshot_runs(conn)  # pyright: ignore[reportPrivateUsage]
        try:
            return conn.execute(
                "SELECT run_id, card, served_matches, job_spend_usd, job_spend_final FROM workflow_runs ORDER BY ALL"
            ).fetchall()
        except duckdb.CatalogException:
            return None

    return kit.reads.read(read, empty=None)


def test_snapshot_adds_the_run_columns(kit: LakeKit) -> None:
    """Plan decision 30: a lake that the release before wrote has a runs view without the three new columns. The
    snapshot then gets each of them with null values, so no query of the service names a column that is not there.
    On a lake of this release the snapshot has the values of the view. A lake with no runs view has no snapshot, as
    before."""
    _publish(kit, _served_run)
    assert _snapshot(kit) == [("r1", "pitch_control", 1, pytest.approx(0.03), True)]
    _publish(kit, as_release_before)
    assert _snapshot(kit) == [("r1", "pitch_control", None, None, None)]

    def no_view(conn: duckdb.DuckDBPyConnection) -> None:
        conn.execute("DROP VIEW lake.main.fct_workflow_runs")

    _publish(kit, no_view)
    assert _snapshot(kit) is None
    service = _service(kit)
    assert {record.missing for record in service.records()} == {"not run", "planned"}
    assert service.detail("pitch_control").runs == ()


def test_services_on_a_lake_of_the_release_before(kit: LakeKit) -> None:
    """Plan decision 30: between the deploy of this release and its first run, the lake has the two views of the
    release before and no table of the delegation. Each read of the services gives what it gave before this release:
    the same runs, visits, costs and breaches. Each of the six new fields is None ("not recorded"), and so is each
    job figure. The break: a page of the operator that fails on a column that the view does not have."""
    cards = _limited("pitch_control", CardLimits(rejected_share={"x": 0.01}))

    def fill(conn: duckdb.DuckDBPyConnection) -> None:
        seed(
            conn,
            visits=[
                visit("r1", "pitch_control", 1, at=1, times=_HALF_HOUR),
                visit("r1", "pitch_control", 2, "done", at=2, times=(7, 0, 0, 0)),
                visit("r0", "pitch_control", 1, at=-_DAY, times=_HALF_HOUR),
            ],
            units=[unit("r1", "pitch_control"), unit("r0", "pitch_control", at=-_DAY)],
            counts=[
                count("r1", "pitch_control", 1, "input", "", 1000),
                count("r1", "pitch_control", 1, "rejected", "x", 30),
            ],
        )

    _publish(kit, fill)
    this = _service(kit, cards=cards).page("pitch_control")
    # the six fields have values on a lake of this release, so a None below is of the lake of the release before
    assert {(run.served_matches, run.job_spend_usd, run.job_spend_final) for run in this.detail.runs} == {
        (0, 0.0, True)
    }
    assert {(found.computed_in, found.unit_seconds, found.cpu_model) for found in this.detail.visits} == {
        ("run", None, None)
    }
    assert _job_figures(this.detail.record) == (0.0, 0.0, True)
    assert this.overview.stats.served_matches_last_run == 0

    _publish(kit, as_release_before)
    before = _service(kit, cards=cards).page("pitch_control")
    assert len(before.detail.runs) == 2 and len(before.detail.visits) == 2
    assert before.detail.runs == tuple(
        replace(run, served_matches=None, job_spend_usd=None, job_spend_final=None) for run in this.detail.runs
    )
    assert before.detail.visits == tuple(
        replace(found, computed_in=None, unit_seconds=None, cpu_model=None) for found in this.detail.visits
    )
    old, new = before.detail.record, this.detail.record
    assert (old.cost_30d_usd, old.mean_cost_usd, old.cost_note) == (new.cost_30d_usd, new.mean_cost_usd, new.cost_note)
    assert old.cost_30d_usd == pytest.approx(0.01)
    assert _job_figures(old) == (None, None, None)
    assert old.breaches == new.breaches == (LimitBreach("pitch_control", "rejected_share:x", 0.03, 0.01),)
    assert (before.overview.stats.job_spend_30d_usd, before.overview.stats.job_spend_final) == (None, None)
    assert before.overview.stats == replace(
        this.overview.stats, job_spend_30d_usd=None, job_spend_final=None, served_matches_last_run=None
    )
    assert before.timeline == this.timeline
    assert _run_service(kit).job_spend("r1") is None
