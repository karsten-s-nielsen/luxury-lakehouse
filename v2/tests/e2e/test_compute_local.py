"""The calc layer end to end on a seeded local lake (spec D2/D3/D9; plan Task 11).

A gradientsports-only ingestion run carries `compute=REGISTERED_COMPUTE_STEPS`, so `finish` runs the full layered seam
(full dbt build -> layer-1 compute: spadl_actions + pitch_control + shape_graphs -> `+fct_actions` build -> layer-2
compute: line_breaking -> `+fct_tracking_metrics` build). The gradientsports fixture is the one provider with BOTH
flattened events and tracking frames, so a single-provider run exercises every compute and the mart.

This is the regression net for the catalog-glue ComputeStep bodies (the pure scorer cores are unit-tested per
`tests/unit/test_*_compute.py`; the match-iterating steps + the layered-seam wiring are only exercised here).
"""

from __future__ import annotations

import bz2
from collections.abc import Mapping
from pathlib import Path
from typing import Any, ClassVar, cast

import duckdb
import pytest
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, ListingAdapter, active, entry, save_settings

import lakehouse.runs.run as run_module
from lakehouse.cards import SLICE_CARDS
from lakehouse.catalog.reader import CatalogReader
from lakehouse.cli import observe_run
from lakehouse.compute import base as compute_base
from lakehouse.compute.recorder import Visit
from lakehouse.compute.registry import REGISTERED_COMPUTE_STEPS
from lakehouse.config.model import CheckpointConfig, ModuleId
from lakehouse.ids.native import Provider
from lakehouse.parsers.gradientsports import GradientSportsParser
from lakehouse.parsers.idsse import IdsseParser
from lakehouse.parsers.skillcorner import SkillCornerParser
from lakehouse.runs.checkpoint import CheckpointPolicy, PublishRecord
from lakehouse.runs.run import RunResult, new_run_id, run_ingestion
from lakehouse.services.workflows import WorkflowService

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
PARSERS: dict[Provider, Any] = {
    "gradientsports": GradientSportsParser(),
    "idsse": IdsseParser(),
    "skillcorner": SkillCornerParser(),
}


def _read(folder: str, name: str) -> bytes:
    return (FIXTURES / folder / name).read_bytes()


def _adapter(
    module: ModuleId,
    provider: Provider,
    native: str,
    files: Mapping[str, bytes],
    *,
    competition: tuple[str, str],
    listings: Mapping[str, bytes],
) -> FakeAdapter:
    listed = entry(module, native, signals=dict.fromkeys(files, "s1"), competition=competition, has_360=None)  # type: ignore[arg-type]
    raw = {(native, artifact): data for artifact, data in files.items()}
    return ListingAdapter(module, provider, "public", [listed], raw, listings=listings)


def _gradientsports_adapter() -> FakeAdapter:
    files = {
        "metadata": _read("gradientsports", "metadata_9001.json"),
        "roster": _read("gradientsports", "roster_9001.json"),
        "events": _read("gradientsports", "events_9001.json"),
        "tracking": bz2.compress(_read("gradientsports", "tracking_9001.jsonl")),  # as the Drive folder delivers it
    }
    listings = {
        "competitions": _read("gradientsports", "competitions.csv"),
        "players": _read("gradientsports", "players.csv"),
    }
    return _adapter(
        "gradientsports_public", "gradientsports", "9001", files, competition=("77", "2030"), listings=listings
    )


def _idsse_adapter() -> FakeAdapter:
    files = {
        "metadata": _read("idsse", "matchinformation_J03WPY.xml"),
        "events": _read("idsse", "events_J03WPY_slice.xml"),
        "positions": _read("idsse", "positions_J03WPY_slice.xml"),
    }
    return _adapter(
        "idsse_public", "idsse", "J03WPY", files, competition=("DFL-COM-000002", "DFL-SEA-0001K6"), listings={}
    )


def _skillcorner_adapter() -> FakeAdapter:
    files = {
        "match": _read("skillcorner", "match_1899585.json"),
        "tracking": _read("skillcorner", "tracking_1899585_slice.jsonl"),
        "dynamic_events": _read("skillcorner", "dynamic_events_1899585_slice.csv"),
        "phases_of_play": _read("skillcorner", "phases_of_play_1899585_slice.csv"),
    }
    listings = {"matches": _read("skillcorner", "matches.json")}
    return _adapter("skillcorner_public", "skillcorner", "1899585", files, competition=("61", "95"), listings=listings)


def _run(kit: LakeKit, adapters: Mapping[ModuleId, FakeAdapter]) -> RunResult:
    return run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters=adapters,  # type: ignore[arg-type]
        parsers=PARSERS,
        now=lambda: NOW,
        work_dir=kit.base / "work",
        compute=REGISTERED_COMPUTE_STEPS,  # every step v2 builds; the default run holds them all (telemetry spec A8)
    )


def _count(conn: duckdb.DuckDBPyConnection, table: str) -> int:
    # A compute that writes no rows never creates its bronze table (the staging view's `lake_table_present` guard then
    # returns empty-but-typed), so a count on an absent table is 0, not an error. (The gold `fct_*` are VIEWS, which
    # duckdb_tables() does not list, so catch the catalog error rather than pre-checking a table list.)
    try:
        found = conn.execute(f"SELECT count(*) FROM lake.main.{table}").fetchone()  # noqa: S608 - constant table names
    except duckdb.CatalogException:
        return 0
    assert found is not None
    return int(found[0])


def test_compute_populates_the_tracking_metrics_mart(kit: LakeKit) -> None:
    gs = _gradientsports_adapter()
    save_settings(kit.storage, [active("gradientsports_public")])
    result = _run(kit, {gs.module_id: gs})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    tables = (
        "gradientsports_events",
        "fct_tracking_frames",
        "spadl_actions",
        "fct_actions",
        "pitch_control_values",
        "shape_graph_labels",
        "line_breaking_results",
        "fct_tracking_metrics",
    )
    with CatalogReader(kit.storage).session() as conn:
        counts = {t: _count(conn, t) for t in tables}
        controlled = conn.execute(
            "SELECT count(*) FROM lake.main.fct_tracking_metrics WHERE mean_controlled_fraction IS NOT NULL"
        ).fetchone()
    # The GS fixture exercises the whole forward DAG: events -> SPADL actions -> fct_actions, and tracking frames ->
    # pitch_control -> the mart. (shape_graph_labels and line_breaking_results may be 0: the fixture's tracking slice is
    # sparse/collinear, so the Delaunay shape graph and a located line-break need not occur; their scorer cores + the
    # mart aggregations are unit-tested in tests/unit.)
    for core in ("spadl_actions", "fct_actions", "pitch_control_values", "fct_tracking_metrics"):
        assert counts[core] > 0, counts
    assert controlled is not None and controlled[0] > 0, counts  # pitch_control reached the mart for some player


def test_idsse_compute_converts_dfl_events_to_spadl(kit: LakeKit) -> None:
    # idsse (DFL) is the plan's higher-risk adapter: this exercises the DFL event contract of silly-kicks (the period,
    # the time, the actor and the team come from `complete_dfl_event_bronze`) and the sportec converter on a real DFL
    # fixture (telemetry spec A4). A clean run (status ok) with spadl_actions + fct_actions rows proves the idsse
    # events converted, validated and canonicalized end to end (spec D9 / Task 4b). The GS SPADL step is a no-op here
    # (no gradientsports_events), proving the per-provider presence guard.
    idsse = _idsse_adapter()
    save_settings(kit.storage, [active("idsse_public")])
    result = _run(kit, {idsse.module_id: idsse})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    with CatalogReader(kit.storage).session() as conn:
        actions = _count(conn, "spadl_actions")
        fct_actions = _count(conn, "fct_actions")
    assert actions > 0, "idsse produced no SPADL actions"
    assert fct_actions > 0


def test_skillcorner_compute_converts_dynamic_events_to_spadl(kit: LakeKit) -> None:
    # skillcorner is the inference-based adapter: this exercises spadl.skillcorner over the real dynamic_events fixture
    # (coords mm->m reshaping + the match-metadata dict + skillcorner-native canonicalization). A clean run with
    # spadl_actions + fct_actions rows proves the conversion end to end (spec D9 / Task 4b).
    sc = _skillcorner_adapter()
    save_settings(kit.storage, [active("skillcorner_public")])
    result = _run(kit, {sc.module_id: sc})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    with CatalogReader(kit.storage).session() as conn:
        actions = _count(conn, "spadl_actions")
        fct_actions = _count(conn, "fct_actions")
    assert actions > 0, "skillcorner produced no SPADL actions"
    assert fct_actions > 0


# --- perf plan Task 5: the one-build driver's oracle and its declared-read guard (perf spec §4, §7.3, §7.4) ---------

_AUDIT = {"_ingested_at", "_run_id", "_source_hash", "match_key"}


class _RecordingConn:
    """Delegates to a DuckDB connection and records every SQL text it executes."""

    def __init__(self, inner: duckdb.DuckDBPyConnection) -> None:
        self.inner = inner
        self.executed: list[str] = []

    def execute(self, sql: str, params: Any = None) -> Any:
        self.executed.append(sql)
        return self.inner.execute(sql, params) if params is not None else self.inner.execute(sql)


class _NoWriter:
    def write_table(self, put: Any, *, match_key: int, **_: Any) -> tuple[str, int]:
        return ("written", match_key)

    def swap(self, match_key: int, parts: Any, tables: Any, *, also: Any) -> None:
        also()


def _comparable(table: Any, keys: list[str]) -> Any:
    frame: Any = table.to_pandas() if hasattr(table, "to_pandas") else table
    frame = frame[[c for c in frame.columns if c not in _AUDIT]]
    return frame.sort_values(keys).reset_index(drop=True)


def test_group_output_equals_the_pure_scorers(kit: LakeKit) -> None:
    """The S oracle (perf spec §7.3) on the seeded lake: the one-build driver's bronze rows equal the pure scorers
    called directly on `build_match_frame` for every seeded match (§4 comparator). Task 9 runs it on real matches."""
    from lakehouse.compute import tuning
    from lakehouse.compute.frames import build_match_frame
    from lakehouse.compute.input_key import HOME_TEAM_READ, match_record_keys
    from lakehouse.compute.pitch_control import home_and_away, pitch_control_values
    from lakehouse.compute.shape_graphs import shape_graph_values

    gs = _gradientsports_adapter()
    save_settings(kit.storage, [active("gradientsports_public")])
    assert _run(kit, {gs.module_id: gs}).status == "ok"
    with CatalogReader(kit.storage).session() as conn:
        cat: Any = type("_RO", (), {"conn": conn})()
        matches = conn.execute(
            "SELECT DISTINCT canonical_match_key, provider FROM lake.main.fct_tracking_frames"
        ).fetchall()
        assert matches
        for mk, provider in matches:
            record_keys = match_record_keys(conn, int(mk))
            frame = build_match_frame(cat, int(mk), provider=str(provider), record_keys=record_keys)
            home_row = conn.execute(HOME_TEAM_READ.sql, HOME_TEAM_READ.params(int(mk), str(provider))).fetchone()
            assert home_row is not None
            home, away = home_and_away(frame, int(home_row[0]))
            pc_keys = ["canonical_match_key", "period", "frame", "canonical_team_key"]
            scored = pitch_control_values(
                frame,
                home_team_id=home,
                away_team_id=away,
                wave_frames=tuning.WAVE_FRAMES,
                max_frames_per_chunk=tuning.MAX_FRAMES_PER_CHUNK,
            )
            expected_pc = _comparable(scored, pc_keys)
            actual_pc = _comparable(
                conn.execute("SELECT * FROM lake.main.pitch_control_values WHERE canonical_match_key = ?", [mk]).df(),
                pc_keys,
            )
            assert expected_pc.astype(str).equals(actual_pc[expected_pc.columns].astype(str))
            sg_keys = ["canonical_match_key", "period", "frame", "canonical_player_key"]
            expected_sg = _comparable(shape_graph_values(frame, chunk_frames=tuning.SHAPE_CHUNK_FRAMES), sg_keys)
            if _count(conn, "shape_graph_labels") or len(expected_sg):
                actual_sg = _comparable(
                    conn.execute("SELECT * FROM lake.main.shape_graph_labels WHERE canonical_match_key = ?", [mk]).df(),
                    sg_keys,
                )
                assert expected_sg.astype(str).equals(actual_sg[expected_sg.columns].astype(str))


def test_steps_issue_only_declared_reads(kit: LakeKit) -> None:
    """B HFTC-PLAN-03: run BOTH real tracking steps (made stale, so they build frames) through a recording connection;
    every SQL text is exactly one declared input read (or its in-DuckDB hash form) or one declared control read."""
    import dataclasses

    from lakehouse.compute import input_key as ik
    from lakehouse.compute import tracking_steps as ts
    from lakehouse.compute.frames import FRAME_INPUT_READS

    gs = _gradientsports_adapter()
    save_settings(kit.storage, [active("gradientsports_public")])
    assert _run(kit, {gs.module_id: gs}).status == "ok"
    cat = kit.catalog(run_id="run-reads")
    try:
        for table in ("pitch_control_values", "shape_graph_labels", "line_breaking_results"):
            if _count(cat.conn, table):
                cat.conn.execute(f"UPDATE lake.main.{table} SET _source_hash = 'stale'")  # noqa: S608 - constant names
        recording = _RecordingConn(cat.conn)
        fake: Any = type("_Cat", (), {"conn": recording, "storage": cat.storage})()
        writer: Any = _NoWriter()
        errors: list[dict[str, Any]] = []

        def record(**kw: Any) -> None:
            errors.append(kw)

        for step in (
            dataclasses.replace(ts.TRACKING_FRAME_METRICS, writer=writer),
            dataclasses.replace(ts.LINE_BREAKING, writer=writer),
        ):
            step(fake, run_id="run-reads", caps=cast(Any, None), now=lambda: NOW, error=record)
        reads = (*FRAME_INPUT_READS, ik.HOME_TEAM_READ, ik.ACTIONS_INPUT_READ)
        declared = {r.sql for r in reads} | {ik.sums_sql(r) for r in reads} | set(ik.CONTROL_READS)
        undeclared = set(recording.executed) - declared
        assert recording.executed and not undeclared, f"undeclared reads: {undeclared}"
        assert any(sql == FRAME_INPUT_READS[0].sql for sql in recording.executed), "no frame was built"
        assert errors == []
    finally:
        cat.close()


# --- the card rows of a calc run and the drain rule (telemetry spec B7, §8 items 13 and 14) -------------------------

_TRACKING_GROUP = {"pitch_control", "shape_graphs"}


def _stored(conn: duckdb.DuckDBPyConnection, sql: str) -> list[tuple[Any, ...]]:
    """The rows of a query on a published version; `[]` while the version has no such table yet."""
    try:
        return conn.execute(sql).fetchall()
    except duckdb.CatalogException:
        return []


def _match_keys(conn: duckdb.DuckDBPyConnection, table: str) -> set[int]:
    """The matches that hold rows in a compute bronze table of a published version."""
    return {int(row[0]) for row in _stored(conn, f"SELECT DISTINCT match_key FROM lake.main.{table}")}  # noqa: S608


class _Snapshots(CheckpointPolicy):
    """Reads the published catalog right after each publish of the run. A snapshot is what a kill at that moment
    leaves in the lake: the version that every reader sees, with the bronze and the card rows that it holds."""

    taken: ClassVar[list[dict[str, Any]]] = []
    storage_of: ClassVar[Any] = None

    def _snapshot(self, record: PublishRecord, site: str) -> None:
        with CatalogReader(_Snapshots.storage_of).session() as conn:
            _Snapshots.taken.append(
                {
                    "seq": record.seq,
                    "kind": record.kind,
                    "site": site,
                    "spadl": _match_keys(conn, "spadl_actions"),
                    "pitch": _match_keys(conn, "pitch_control_values"),
                    "matches": _stored(conn, "SELECT card, match_key, outcome FROM lake.main.ops_card_matches"),
                    "runs": _stored(conn, "SELECT card, unit FROM lake.main.ops_card_runs"),
                }
            )

    def maybe(self, reason: str) -> PublishRecord | None:
        record = super().maybe(reason)
        if record is not None:
            self._snapshot(record, reason)
        return record

    def now(self, reason: str) -> PublishRecord:
        record = super().now(reason)
        self._snapshot(record, reason)
        return record

    def run_end(self) -> PublishRecord:
        record = super().run_end()
        self._snapshot(record, "run_end")
        return record


class _KeptVisit(Visit):
    """A visit recorder that the test keeps, so it can add up what the steps counted, apart from the store."""

    kept: ClassVar[list[Visit]] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        _KeptVisit.kept.append(self)


@pytest.fixture
def snapshots(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> type[_Snapshots]:
    _Snapshots.taken, _Snapshots.storage_of = [], kit.storage
    _KeptVisit.kept = []
    monkeypatch.setattr(run_module, "CheckpointPolicy", _Snapshots)
    monkeypatch.setattr(compute_base, "Visit", _KeptVisit)
    return _Snapshots


def _observed_run(kit: LakeKit, adapters: Mapping[ModuleId, FakeAdapter]) -> RunResult:
    """A calc run with the run's telemetry on, as the CLI runs it: the exporter fills the card row buffer and the run
    drains it. Each written match is a publish (`checkpoint.matches = 1`), so the run has in-run publishes inside its
    compute steps."""
    save_settings(kit.storage, [active(module) for module in adapters], checkpoint=CheckpointConfig(matches=1))
    run_id = new_run_id(NOW)
    env = {"LAKEHOUSE_EXECUTION_CONTEXT": "local"}
    with observe_run(kit.storage, run_id, env) as observed:
        return run_ingestion(
            storage=kit.storage,
            trigger="cli",
            adapters=adapters,  # type: ignore[arg-type]
            parsers=PARSERS,
            now=lambda: NOW,
            run_id=run_id,
            work_dir=kit.base / "work",
            env=env,
            compute=REGISTERED_COMPUTE_STEPS,
            card_rows=observed.card_rows,
            write_failures=observed.write_failures,
        )


def test_a_published_version_holds_each_finished_visit_with_its_rows(kit: LakeKit, snapshots: type[_Snapshots]) -> None:
    gs = _gradientsports_adapter()
    result = _observed_run(kit, {gs.module_id: gs})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    assert any(shot["spadl"] for shot in snapshots.taken), "no snapshot holds a SPADL match: the test proves nothing"
    assert any(shot["pitch"] for shot in snapshots.taken), "no snapshot holds pitch control rows"
    for shot in snapshots.taken:
        written = {(card, key) for card, key, outcome in shot["matches"] if outcome == "written"}
        for match_key in shot["spadl"]:  # a version that holds a match's actions holds the row of that visit
            assert ("spadl_actions:gradientsports", match_key) in written, shot
        for match_key in shot["pitch"]:
            assert ("pitch_control", match_key) in written, shot
        # a publish never splits a visit: the two members of the tracking group are in a version together
        group: dict[int, set[str]] = {}
        for card, match_key, _outcome in shot["matches"]:
            if card in _TRACKING_GROUP:
                group.setdefault(match_key, set()).add(card)
        assert all(cards == _TRACKING_GROUP for cards in group.values()), shot


def test_the_version_of_an_in_run_publish_holds_match_rows_and_no_run_row(
    kit: LakeKit, snapshots: type[_Snapshots]
) -> None:
    # The version of a publish inside a step is what a kill right after that publish leaves: the rows of the
    # finished visits, and no `ops_card_runs` row for the step that was running. A clean stop is not a kill: it
    # still ends the step, and the step writes its run row.
    gs = _gradientsports_adapter()
    result = _observed_run(kit, {gs.module_id: gs})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    card = "spadl_actions:gradientsports"
    inside = [
        shot for shot in snapshots.taken if shot["site"] == "compute" and any(row[0] == card for row in shot["matches"])
    ]
    assert inside, [(shot["seq"], shot["site"]) for shot in snapshots.taken]
    first = inside[0]
    assert (card, "step") not in first["runs"]  # the step was still running at that publish
    last = snapshots.taken[-1]
    assert last["kind"] == "run_end" and (card, "step") in last["runs"]  # a finished run has the run row


def test_card_counts_equal_the_reports_over_two_publishes(kit: LakeKit, snapshots: type[_Snapshots]) -> None:
    # The item counts go from the steps to the lake through events, the exporter, the buffer and several drains.
    # The sums in `ops_card_counts` must be the sums that the steps counted on their visit recorders.
    gs, idsse, sc = _gradientsports_adapter(), _idsse_adapter(), _skillcorner_adapter()
    result = _observed_run(kit, {a.module_id: a for a in (gs, idsse, sc)})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    assert len([shot for shot in snapshots.taken if shot["kind"] == "in_run"]) >= 2
    counted: dict[tuple[str, str, str], int] = {}
    for visit in _KeptVisit.kept:
        for count in visit.counts():
            key = (count.card, count.kind, count.reason)
            counted[key] = counted.get(key, 0) + count.items
    with CatalogReader(kit.storage).session() as conn:
        stored = {
            (str(card), str(kind), str(reason)): int(items)
            for card, kind, reason, items in conn.execute(
                "SELECT card, kind, reason, sum(items) FROM lake.main.ops_card_counts GROUP BY ALL"
            ).fetchall()
        }
    assert stored == counted
    cards = {card for card, _kind, _reason in stored}
    assert {"spadl_actions:gradientsports", "spadl_actions:idsse", "spadl_actions:skillcorner"} <= cards
    assert {"pitch_control", "shape_graphs", "line_breaking"} <= cards
    assert stored[("spadl_actions:idsse", "input", "")] > 0  # the events that the idsse step read


def test_the_timeline_of_a_real_run_has_the_steps_of_the_run_and_its_cards(kit: LakeKit) -> None:
    """Seen on the Mac on 2026-11-26: the timeline of the Workflows page showed the cards of a real run and no step.
    The service took a step by the name of its parent, and the span exporter writes no parent name for a step (its
    parent, the run, ends after it). Here the run, its exporter and the service are the real ones."""
    gs = _gradientsports_adapter()
    result = _observed_run(kit, {gs.module_id: gs})
    assert result.status == "ok", "\n".join(f"{e.kind}: {e.message}" for e in result.errors)
    items = WorkflowService(kit.storage, catalog=kit.reads).timeline()
    steps = [item.label for item in items if item.kind == "step"]
    assert {"lakehouse.run.fetch", "lakehouse.run.parse", "lakehouse.run.dbt", "lakehouse.run.compute"} <= set(steps)
    assert "lakehouse.run" not in steps  # the run itself is the axis
    assert steps.count("lakehouse.run.compute") == 2  # a step that ran twice (the two layers) has two bars
    names = {card.id: card.name for card in SLICE_CARDS}
    cards = {item.label for item in items if item.kind == "card"}
    assert {names["pitch_control"], names["shape_graphs"], names["line_breaking"]} <= cards
    assert list(items) == sorted(items, key=lambda item: item.started_at)  # one time axis
