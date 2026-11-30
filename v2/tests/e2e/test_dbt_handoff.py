"""The dbt hand-off inside a run (spec §10.3, §17.2, §23.6 "dbt hand-off"; plan Task 23): dbt builds while the run
holds the lease, after resolution; the run then cleans up, writes its history and makes its run-end commit, and the
published version holds the dbt models."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from lakekit import LakeKit, lake_roots
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings
from workflowkit import HF, LOCAL, T0, WORKFLOW_VIEWS, count, seed, unit, visit

from lakehouse.catalog.manifest import read_manifest
from lakehouse.catalog.publish import read_current
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import ResourceCaps
from lakehouse.runs.dbt import run_dbt, run_results_key
from lakehouse.runs.history import create_card_tables, read_table
from lakehouse.runs.run import run_ingestion
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake


def test_dbt_builds_during_the_run_and_the_run_commits(kit: LakeKit, capsys: pytest.CaptureFixture[str]) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public",
        "idsse",
        "public",
        [entry("idsse_public", "J03WPY"), entry("idsse_public", "J03WMX")],
        {("J03WPY", "events"): b"a\nb", ("J03WMX", "events"): b"c"},
    )
    result = run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={"idsse_public": adapter},
        parsers={"idsse": FakeParser("idsse")},
        now=lambda: NOW,
        work_dir=kit.base / "work",
    )
    assert result.status == "ok", result.errors
    steps = [json.loads(line)["msg"] for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    run_steps = [s for s in steps if s in ("lakehouse.run.resolve", "lakehouse.run.dbt", "lakehouse.run.cleanup")]
    assert run_steps == ["lakehouse.run.resolve", "lakehouse.run.dbt", "lakehouse.run.cleanup"]
    assert read_manifest(kit.storage, read_current(kit.storage).seq).kind == "run_end"
    with CatalogReader(kit.storage).session() as conn:
        kinds = dict(
            conn.execute(
                "SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog = 'lake'"
            ).fetchall()
        )
        [run] = [r for r in read_table(conn, "ops_runs") if r["run_id"] == result.run_id]
    assert {kinds[f"dim_{d}"] for d in ("players", "teams", "competitions", "seasons", "matches")} == {"BASE TABLE"}
    assert kinds["tracking_cross_provider"] == "VIEW"
    assert run["status"] == "ok"  # the history row written after dbt is in the run-end commit
    assert kit.storage.exists("lake", run_results_key(result.run_id))


# --- the read model of the calc-layer telemetry: two views over the card tables (telemetry spec B10) -----------------

_CAPS = ResourceCaps(threads=1, memory_limit="1GB", arrow_cpus=1)
_FLAGS = (
    "changed_library_versions",
    "changed_backend",
    "changed_platform",
    "changed_instance_type",
    "changed_processor",
    "changed_service_version",
    "changed_code_digest",
)


@pytest.fixture(scope="module")
def views(tmp_path_factory: pytest.TempPathFactory) -> Iterator[WorkingCatalog]:
    """A working copy with the three card tables and the two views over them. It is never published. The views
    store no data, so a test adds its rows after the build; each test uses its own run ids and card names."""
    root: Path = tmp_path_factory.mktemp("workflow-views")
    roots = lake_roots(root)
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=root / "boot.json")
    kit = LakeKit(base=root, roots=roots, storage=LocalStorage(roots))
    cat = kit.catalog(run_id="run-views")
    try:
        create_card_tables(cat.conn)
        built = run_dbt(cat, run_id="run-views", caps=_CAPS, select=" ".join(WORKFLOW_VIEWS))
        failed = [f"{r.unique_id}: {r.message}" for r in built.results if r.status not in ("success", "pass")]
        assert built.success, failed
        assert {r.unique_id for r in built.results} >= {f"model.lakehouse.{name}" for name in WORKFLOW_VIEWS}
        yield cat
    finally:
        cat.close()


def _runs(cat: WorkingCatalog, columns: str, where: str) -> list[tuple[Any, ...]]:
    sql = f"SELECT {columns} FROM lake.main.fct_workflow_runs WHERE {where} ORDER BY run_id, card"  # noqa: S608
    return cat.conn.execute(sql).fetchall()


def test_the_view_sums_equal_the_source_tables(views: WorkingCatalog) -> None:
    run = "sums-1"
    seed(
        views.conn,
        visits=[
            # four written matches; the first one is not the fastest, the slowest or the median
            visit(run, "sums_a", 1, at=0, rows=10, times=(100, 600, 2000, 300)),  # 3.0 s
            visit(run, "sums_a", 2, at=1, rows=20, times=(100, 200, 600, 100)),  # 1.0 s
            visit(run, "sums_a", 3, at=2, rows=30, times=(100, 400, 1300, 200)),  # 2.0 s
            visit(run, "sums_a", 8, at=2.5, rows=40, times=(100, 1000, 3500, 400)),  # 5.0 s
            visit(run, "sums_a", 4, "done", at=3, times=(40, 0, 0, 0)),
            visit(run, "sums_a", 5, "done", at=4, times=(60, 0, 0, 0)),
            visit(run, "sums_a", 6, "empty", at=5, times=(10, 50, 0, 0)),
            visit(run, "sums_a", 7, "failed", at=6, times=(10, 50, 70, 0)),
            visit(run, "sums_b", 1, at=7, rows=7, times=(1, 2, 3, 4)),
        ],
        units=[unit(run, "sums_a", at=0, duration_ms=9_000), unit(run, "sums_b", at=7, duration_ms=100)],
        counts=[
            count(run, "sums_a", 1, "input", "", 1500),
            count(run, "sums_a", 2, "input", "", 1700),
            count(run, "sums_a", 1, "excluded", "no_frame", 12),
            count(run, "sums_a", 2, "rejected", "unlinked", 3),
            count(run, "sums_a", 2, "rejected", "degenerate", 4),
            count(run, "sums_a", 2, "warning", "RuntimeWarning", 2),
        ],
    )
    sums = "matches_written, matches_done, matches_empty, matches_failed, rows, check_ms, build_ms, score_ms, write_ms"
    direct = views.conn.execute(
        "SELECT run_id, card, count(*) FILTER (WHERE outcome = 'written'), count(*) FILTER (WHERE outcome = 'done'), "
        "count(*) FILTER (WHERE outcome = 'empty'), count(*) FILTER (WHERE outcome = 'failed'), "
        "sum(rows), sum(check_ms), sum(build_ms), sum(score_ms), sum(write_ms) "
        "FROM lake.main.ops_card_matches WHERE run_id = 'sums-1' GROUP BY run_id, card ORDER BY run_id, card"
    ).fetchall()
    assert _runs(views, f"run_id, card, {sums}", "run_id = 'sums-1'") == direct
    assert direct == [
        ("sums-1", "sums_a", 4, 2, 1, 1, 100, 520, 2300, 7470, 1000),
        ("sums-1", "sums_b", 1, 0, 0, 0, 7, 1, 2, 3, 4),
    ]
    [(process_ms, first, median, p90, done_check)] = _runs(
        views,
        "process_ms, first_written_seconds, median_written_seconds, p90_written_seconds, median_done_check_seconds",
        "run_id = 'sums-1' AND card = 'sums_a'",
    )
    assert process_ms == 520 + 2300 + 7470 + 1000  # the process time is the sum of the four times
    assert (first, median, done_check) == (3.0, 2.5, 0.05)  # the first written match; the medians
    assert p90 == pytest.approx(4.4)  # between 3.0 s and 5.0 s
    assert _runs(views, "items_input, items_excluded, items_rejected, items_warning", "card = 'sums_a'") == [
        (3200, 12, 7, 2)
    ]
    by_match = views.conn.execute(
        "SELECT match_key, process_ms FROM lake.main.fct_workflow_matches WHERE run_id = 'sums-1' AND card = 'sums_a' "
        "ORDER BY match_key"
    ).fetchall()
    assert by_match == [(1, 3000), (2, 1000), (3, 2000), (4, 40), (5, 60), (6, 60), (7, 130), (8, 5000)]


def test_a_dbt_card_with_two_builds_gets_one_row_with_the_sum(views: WorkingCatalog) -> None:
    seed(
        views.conn,
        units=[
            unit("dbt-1", "dbt_card", unit="dbt_model", at=60, duration_ms=3_000, state="failed"),
            unit("dbt-1", "dbt_card", unit="dbt_model", at=0, duration_ms=2_000),
            unit("dbt-2", "dbt_card", unit="dbt_model", at=86_400, duration_ms=1_000),
            unit("dbt-2", "dbt_card", unit="dbt_model", at=86_460, duration_ms=1_500),
            unit("dbt-3", "dbt_card", unit="dbt_model", at=172_800, duration_ms=10, state="skipped"),
        ],
    )
    rows = _runs(views, "run_id, state, builds, duration_ms, started_at, matches_written, rows", "card = 'dbt_card'")
    assert rows == [
        ("dbt-1", "failed", 2, 5_000, T0, None, None),  # one failed build: the card's run failed
        ("dbt-2", "ok", 2, 2_500, T0 + timedelta(days=1), None, None),
        ("dbt-3", "failed", 1, 10, T0 + timedelta(days=2), None, None),  # a skipped build did not build the model
    ]
    assert _runs(views, "cost_usd, cost_note", "card = 'dbt_card'") == [(None, "not priced")] * 3


def test_match_rows_without_a_run_row_are_open(views: WorkingCatalog) -> None:
    seed(views.conn, visits=[visit("open-1", "open_card", 1, at=30), visit("open-1", "open_card", 2, "failed", at=20)])
    columns = "state, builds, duration_ms, started_at, matches_written, matches_failed, matches_deferred, platform"
    assert _runs(views, columns, "card = 'open_card'") == [
        ("open", 0, None, T0 + timedelta(seconds=20), 1, 1, None, None)  # it starts at its first visit
    ]
    assert _runs(views, "cost_usd, cost_note", "card = 'open_card'") == [(None, "run not finished")]
    assert _runs(views, ", ".join(_FLAGS), "card = 'open_card'") == [(None,) * 7]


def test_the_state_rule(views: WorkingCatalog) -> None:
    card = "state_card"
    seed(
        views.conn,
        visits=[
            visit("state-1-ok", card, 1, at=0),
            visit("state-2-partial", card, 1, at=100),
            visit("state-3-failed", card, 1, "failed", at=200),
            visit("state-4-step", card, 1, at=300),
            visit("state-5-both", card, 1, "failed", at=400),
        ],
        units=[
            unit("state-1-ok", card, at=0),
            unit("state-2-partial", card, at=100, deferred=2),
            unit("state-3-failed", card, at=200),
            unit("state-4-step", card, at=300, state="failed"),  # the step raised as a whole
            unit("state-5-both", card, at=400, deferred=2),  # a failure and deferred matches: failed
        ],
    )
    assert _runs(views, "run_id, state, matches_deferred", f"card = '{card}'") == [
        ("state-1-ok", "ok", 0),
        ("state-2-partial", "partial", 2),
        ("state-3-failed", "failed", 0),
        ("state-4-step", "failed", 0),
        ("state-5-both", "failed", 2),
    ]


def test_the_cost_is_rate_times_process_time_and_never_a_silent_zero(views: WorkingCatalog) -> None:
    card = "cost_card"
    half_hour = (0, 0, 1_800_000, 0)
    unknown = HF | {"instance_type": "t4-small", "rate_usd_per_hour": None}
    seed(
        views.conn,
        visits=[
            visit("cost-1-hf", card, 1, at=0, times=half_hour),
            visit("cost-2-local", card, 1, at=100, times=half_hour),
            visit("cost-3-unknown", card, 1, at=200, times=half_hour),
            visit("cost-4-open", card, 1, at=300, times=half_hour),
            visit("cost-6-rounded", card, 1, at=500, times=(0, 0, 1_234, 0)),
        ],
        units=[
            unit("cost-1-hf", card, at=0),
            unit("cost-2-local", card, at=100, context=LOCAL),
            unit("cost-3-unknown", card, at=200, context=unknown),
            unit("cost-5-unvisited", card, at=400, context=unknown),  # a step that visited no match
            unit("cost-6-rounded", card, at=500, context=HF | {"rate_usd_per_hour": 0.03}),
        ],
    )
    assert _runs(views, "run_id, cost_usd, cost_note", f"card = '{card}'") == [
        ("cost-1-hf", 0.005, None),  # 0.01 USD an hour for half an hour
        ("cost-2-local", 0.0, None),  # the platform `local` is free
        ("cost-3-unknown", None, "unknown instance type"),  # no rate: not a zero
        ("cost-4-open", None, "run not finished"),
        ("cost-5-unvisited", 0.0, "no match visited"),  # no process time: zero at any rate
        ("cost-6-rounded", 0.00001, None),  # 0.03 * 1234 / 3600000 = 0.0000102..., to 6 places
    ]


def test_the_sum_of_the_card_costs_is_at_most_the_run_spend(views: WorkingCatalog) -> None:
    # A group visit: the two cards share one step span and one frame build, and the build time is split between
    # them. The card cost is on the process time, so the costs add up to at most the price of the step's wall time.
    # A cost on the step duration would count that time once for each card.
    run, step, span = "spend-1", "spend_pitch+spend_shape", "00000000000000aa"
    seed(
        views.conn,
        visits=[
            visit(run, "spend_pitch", 1, at=1, times=(10, 1_000, 2_900, 90), step=step),
            visit(run, "spend_shape", 1, at=1, times=(10, 1_000, 3_900, 90), step=step),
        ],
        units=[
            unit(run, "spend_pitch", at=0, duration_ms=10_000, span_id=span),
            unit(run, "spend_shape", at=0, duration_ms=10_000, span_id=span),
        ],
    )
    [(process_ms, cost)] = views.conn.execute(
        "SELECT sum(process_ms), sum(cost_usd) FROM lake.main.fct_workflow_runs WHERE run_id = 'spend-1'"
    ).fetchall()
    [(wall_ms,)] = views.conn.execute(
        "SELECT sum(duration_ms) FROM (SELECT DISTINCT span_id, duration_ms FROM lake.main.ops_card_runs "
        "WHERE run_id = 'spend-1')"
    ).fetchall()
    assert (process_ms, wall_ms) == (9_000, 10_000)
    assert cost == pytest.approx(0.01 * 9_000 / 3_600_000)
    assert cost <= 0.01 * wall_ms / 3_600_000


def test_the_flags_compare_with_the_previous_finished_run(views: WorkingCatalog) -> None:
    # Run 2 is `open` (a killed job): it has no run context, so it is never a baseline. Run 3 compares with run 1.
    card = "flags_card"
    other = HF | {"instance_type": "cpu-upgrade", "cpu_count": 8, "rate_usd_per_hour": 0.03}
    seed(
        views.conn,
        visits=[visit("flags-1", card, 1, at=0), visit("flags-2", card, 1, at=86_400)],
        units=[
            unit("flags-1", card, at=0),
            unit("flags-3", card, at=172_800, context=other, code_digest="digest-2"),
            unit("flags-4", card, at=259_200, context=other, code_digest="digest-2"),
        ],
    )
    assert _runs(views, "run_id, state, " + ", ".join(_FLAGS), f"card = '{card}'") == [
        ("flags-1", "ok", None, None, None, None, None, None, None),  # the first finished run: nothing to compare
        ("flags-2", "open", None, None, None, None, None, None, None),
        # library versions, backend, platform, instance type, processor, service version, code digest
        ("flags-3", "ok", False, False, False, True, True, False, True),
        ("flags-4", "ok", False, False, False, False, False, False, False),  # the same as run 3
    ]


def test_a_card_with_no_match_visits_has_a_row_with_zero_matches(views: WorkingCatalog) -> None:
    # A provider that was never ingested: its step ends with no visit, and the card still has its row for the run.
    seed(views.conn, units=[unit("empty-1", "empty_card", at=0, duration_ms=12)])
    columns = (
        "state, builds, duration_ms, matches_written, matches_done, matches_empty, matches_failed, matches_deferred, "
        "rows, process_ms, items_input, first_written_seconds, median_written_seconds, cost_usd, cost_note"
    )
    assert _runs(views, columns, "card = 'empty_card'") == [
        ("ok", 1, 12, 0, 0, 0, 0, 0, 0, 0, 0, None, None, 0.0, "no match visited")
    ]
