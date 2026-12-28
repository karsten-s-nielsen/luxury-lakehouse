"""The dbt project and the hand-off (spec §9, §10.3, §11.6, §14.3, §23.6; plan Task 23).

The manifest tests parse the project once (`dbt parse`, no connection). The build tests run `run_dbt` on a working
copy, as the run does: detach, dbt attaches, re-attach.
"""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

import duckdb
import pytest
from encryptedkit import DIMENSIONS, EncryptedLake, encrypted_lake, entity_record, seed_entity_records
from lakekit import LakeKit

from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import load_defaults
from lakehouse.ids.keys import match_key, team_key
from lakehouse.ids.native import idsse_native_team_id
from lakehouse.resolve.decisions import DecisionStore, MustLink
from lakehouse.resolve.links import run_resolution
from lakehouse.resolve.model import RecordRef
from lakehouse.resolve.tables import insert
from lakehouse.runs.dbt import (
    DbtResult,
    parse_manifest,
    project_dir,
    render_profile,
    run_dbt,
    run_results_key,
    tables_outside_allowlist,
)
from lakehouse.runs.history import MatchRow, replace_match

CAPS = load_defaults("laptop").caps
DIMS = {
    "dim_players": ("player_key", "native_player_id", "canonical_player_key"),
    "dim_teams": ("team_key", "native_team_id", "canonical_team_key"),
    "dim_competitions": ("competition_key", "native_competition_id", "canonical_competition_key"),
    "dim_seasons": ("season_key", "native_season_id", "canonical_season_key"),
    "dim_matches": ("match_key", "native_match_id", "canonical_match_key"),
}
# One planted fault for a view and one for a table: the old and the new text of each model. A staging model has no
# contract, so the bind error of the view comes when dbt creates it. The contract check of `dim_teams` runs no row,
# so it passes, and the conversion error comes when dbt creates the table. The old text of the view starts at
# `select`, because `canonical_match_key,` alone is in the file two times.
_BROKEN: Final = {
    "staging/compute/stg__spadl_actions.sql": (
        "select\n    canonical_match_key,",
        "select\n    no_such_column as canonical_match_key,",
    ),
    "gold/dim_teams.sql": ("r.name as team_name,", "cast(cast(r.name as bigint) as varchar) as team_name,"),
}


@pytest.fixture(scope="module")
def manifest(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    return parse_manifest(tmp_path_factory.mktemp("dbt-parse"), caps=CAPS)


def _models(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {node["name"]: node for node in manifest["nodes"].values() if node["resource_type"] == "model"}


def test_row_level_models_are_views(manifest: dict[str, Any], tmp_path: Path) -> None:
    """§23.6: only dimension, link, lineage and ops models are tables; a row-level table model makes it fail."""
    assert tables_outside_allowlist(manifest) == []
    models = _models(manifest)
    assert models["tracking_cross_provider"]["config"]["materialized"] == "view"
    assert {models[name]["config"]["materialized"] for name in DIMS} == {"table"}
    copy = tmp_path / "project"
    shutil.copytree(project_dir(), copy, ignore=shutil.ignore_patterns("target", "logs"))
    (copy / "models" / "gold" / "events_copy.sql").write_text(
        "{{ config(materialized='table') }}\nselect 1 as frame\n", encoding="utf-8"
    )
    (copy / "models" / "gold" / "frames_delta.sql").write_text(
        "{{ config(materialized='incremental', on_schema_change='fail') }}\nselect 1 as frame\n", encoding="utf-8"
    )
    widened = parse_manifest(tmp_path / "work", caps=CAPS, project=copy)
    assert tables_outside_allowlist(widened) == ["events_copy", "frames_delta"]


def test_gold_contracts_enforced(manifest: dict[str, Any]) -> None:
    gold = {name: node for name, node in _models(manifest).items() if node["fqn"][1] == "gold"}
    assert set(gold) == {
        *DIMS,
        "tracking_cross_provider",
        "fct_tracking_frames",
        "fct_tracking_ball",
        "fct_roster_gk",
        "fct_match_params",
        "fct_actions",
        "fct_tracking_metrics",
        "fct_workflow_matches",
        "fct_workflow_runs",
    }
    for name, node in gold.items():
        assert node["config"]["contract"]["enforced"] is True, name
        assert all(column.get("data_type") for column in node["columns"].values()), name


def test_dims_keep_natural_keys(manifest: dict[str, Any]) -> None:
    models = _models(manifest)
    for name, (key, native, canonical) in DIMS.items():
        assert {key, "provider", native, canonical} <= set(models[name]["columns"]), name


def test_v1_dim_parity_shape(manifest: dict[str, Any]) -> None:
    columns = set(_models(manifest)["dim_players"]["columns"])
    assert {"player_key", "provider", "native_player_id", "canonical_player_key"} <= columns
    assert "canonical_player_id" not in columns  # the legacy v1 string is dropped (spec §14.3, guess 50)


def test_project_ships_in_the_wheel() -> None:
    """HF images install the wheel: the dbt project must travel inside it (`lakehouse/_dbt`)."""
    pyproject = (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text(encoding="utf-8")
    assert '[tool.hatch.build.targets.wheel.force-include]\n"dbt" = "lakehouse/_dbt"' in pyproject
    assert (project_dir() / "dbt_project.yml").is_file()


def test_the_dbt_project_declares_no_version_of_its_own() -> None:
    """One source for the version of a release: `version` in `pyproject.toml` (`v2/AGENTS.md`). dbt 1.5 and later make
    the `version` key of `dbt_project.yml` optional, and no code reads it, so the project holds no copy that can go
    stale (it said 0.1.0 when the package went to 0.2.0)."""
    text = (project_dir() / "dbt_project.yml").read_text(encoding="utf-8")
    assert not re.search(r"(?m)^version\s*:", text), "dbt_project.yml declares a version of its own"


def test_profile_holds_the_attach_and_caps(kit: LakeKit) -> None:
    text = render_profile(catalog_path=Path("C:/work/lake.ducklake"), caps=CAPS, storage=kit.storage, env={})
    assert 'path: "ducklake:C:/work/lake.ducklake"' in text
    assert f"threads: {CAPS.threads}" in text and f'memory_limit: "{CAPS.memory_limit}"' in text
    assert "secrets:" not in text  # a local lake needs none


@pytest.fixture
def working(kit: LakeKit) -> Iterator[WorkingCatalog]:
    with kit.working("run-dbt") as cat:
        yield cat


def _statsbomb_lake(cat: WorkingCatalog) -> tuple[int, int]:
    """Two StatsBomb matches in the match listing, 360 rows for the first only, and one IDSSE match."""
    conn = cat.conn
    conn.execute(
        "CREATE TABLE lake.main.statsbomb_matches (match_id BIGINT, match_date DATE, home_team_id BIGINT, "
        "home_team_name VARCHAR, home_team_country_name VARCHAR, away_team_id BIGINT, away_team_name VARCHAR, "
        "away_team_country_name VARCHAR, competition_id BIGINT, competition_name VARCHAR, "
        "competition_country_name VARCHAR, season_id BIGINT, season_name VARCHAR)"
    )
    conn.execute(
        "INSERT INTO lake.main.statsbomb_matches VALUES "
        "(3788741, DATE '2021-06-11', 909, 'Turkey', 'Turkey', 914, 'Italy', 'Italy', 55, 'UEFA Euro', 'Europe', 43, "
        "'2020'), (3788742, DATE '2021-06-12', 773, 'Wales', 'Wales', 1110, 'Switzerland', 'Switzerland', 55, "
        "'UEFA Euro', 'Europe', 43, '2020')"
    )
    # the real bronze carries the surrogate keys the parser adds (match_key, home/guest_team_key); fct_match_params
    # (R9) reads match_key + home_team_key, so the stub must model them, not just the general_* fields the dims use.
    idsse_mk = match_key("idsse", "J03WMX")
    home_tk = team_key("idsse", idsse_native_team_id("DFL-CLU-00000G"))
    guest_tk = team_key("idsse", idsse_native_team_id("DFL-CLU-000017"))
    conn.execute(
        "CREATE TABLE lake.main.idsse_match_information "
        "(match_key BIGINT, home_team_key BIGINT, guest_team_key BIGINT, "
        "native_match_id VARCHAR, general_kickoff_time TIMESTAMPTZ, "
        "general_home_team_id VARCHAR, general_home_team_name VARCHAR, general_guest_team_id VARCHAR, "
        "general_guest_team_name VARCHAR, general_competition_id VARCHAR, general_competition_name VARCHAR, "
        "general_season_id VARCHAR, "
        "general_season VARCHAR, environment_country VARCHAR)"
    )
    conn.execute(
        # test fixture; the interpolated values are integer surrogate keys, not user input
        f"INSERT INTO lake.main.idsse_match_information VALUES ({idsse_mk}, {home_tk}, {guest_tk}, 'J03WMX', "  # noqa: S608 - test constants, no outside input
        "TIMESTAMPTZ '2022-08-05 18:30:00+00', "
        "'DFL-CLU-00000G', 'FC Bayern', 'DFL-CLU-000017', 'Frankfurt', 'DFL-COM-000001', 'Bundesliga', "
        "'DFL-SEA-0001K6', "
        "'2022/2023', 'Germany')"
    )
    with_360, without = match_key("statsbomb", "3788741"), match_key("statsbomb", "3788742")
    now = datetime(2026, 10, 27, tzinfo=UTC)
    for key, native, frames in ((with_360, "3788741", True), (without, "3788742", False)):
        row = MatchRow(
            match_key=key,
            provider="statsbomb",
            native_match_id=native,
            visibility="public",
            kept_channel="public",
            kept_reason="only copy",
            competition_id="55",
            competition_name=None,
            season_id="43",
            season_name=None,
            has_360_frames=frames,
            run_id=cat.run_id,
            updated_at=now,
        )
        replace_match(conn, row, [], [])
    return with_360, without


def test_dim_matches_has_360_frames(kit: LakeKit, working: WorkingCatalog) -> None:
    """§11.3, §29.13: true exactly for StatsBomb matches with 360 bronze rows, false for the others, null for other
    providers — the flag of ops_matches, the same source."""
    with_360, without = _statsbomb_lake(working)
    run_resolution(working.conn, storage=kit.storage, settings=load_defaults("laptop"), run_id="run-dbt")
    result = run_dbt(working, run_id="run-dbt", caps=CAPS)
    assert result.success, [r for r in result.results if r.status not in ("success", "pass")]
    found = dict(
        working.conn.execute(
            "SELECT provider || ':' || native_match_id, has_360_frames FROM lake.main.dim_matches"
        ).fetchall()
    )
    assert found == {"statsbomb:3788741": True, "statsbomb:3788742": False, "idsse:J03WMX": None}
    assert {with_360, without} <= {
        k for (k,) in working.conn.execute("SELECT match_key FROM lake.main.dim_matches").fetchall()
    }


def test_dims_carry_the_canonical_pointer(kit: LakeKit, working: WorkingCatalog) -> None:
    """§14.3: a dimension row carries its cluster's canonical key — here an owner's must-link joins an IDSSE team to
    a StatsBomb team, and both rows point to the StatsBomb record (the higher rank)."""
    _statsbomb_lake(working)
    turkey, bayern = RecordRef("statsbomb", "909"), RecordRef("idsse", "DFL-CLU-00000G")
    DecisionStore(kit.storage).add(
        MustLink(entity="team", a=turkey, b=bayern, decided_by="karsten", decided_at=datetime.now(UTC), reason="test")
    )
    run_resolution(working.conn, storage=kit.storage, settings=load_defaults("laptop"), run_id="run-dbt")
    assert run_dbt(working, run_id="run-dbt", caps=CAPS).success
    found = dict(
        working.conn.execute(
            "SELECT provider || ':' || native_team_id, canonical_team_key FROM lake.main.dim_teams"
        ).fetchall()
    )
    assert found["statsbomb:909"] == found["idsse:DFL-CLU-00000G"] == team_key("statsbomb", "909")
    assert found["statsbomb:914"] == team_key("statsbomb", "914")  # an unlinked team points to itself


def test_run_dbt_hands_off_and_keeps_run_results(kit: LakeKit, working: WorkingCatalog) -> None:
    """§10.3: the working copy is detached for dbt and attached again after; the run's dbt results are kept."""
    _statsbomb_lake(working)
    run_resolution(working.conn, storage=kit.storage, settings=load_defaults("laptop"), run_id="run-dbt")
    result = run_dbt(working, run_id="run-dbt", caps=CAPS)
    assert isinstance(result, DbtResult) and result.success
    key = run_results_key("run-dbt")
    assert result.run_results_key == key == "runs/dbt/run-dbt/run_results.json"
    stored = json.loads(kit.storage.get("lake", key))
    assert {r["unique_id"] for r in stored["results"]} == {r.unique_id for r in result.results}
    assert any(r.unique_id == "model.lakehouse.dim_players" and r.status == "success" for r in result.results)
    # attached again: the run goes on with the same connection
    kinds = dict(
        working.conn.execute(
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog = 'lake'"
        ).fetchall()
    )
    assert kinds["dim_matches"] == "BASE TABLE" and kinds["tracking_cross_provider"] == "VIEW"
    assert kinds["stg_idsse__tracking_players"] == "VIEW"
    assert working.conn.execute("SELECT count(*) FROM lake.main.tracking_cross_provider").fetchone() == (0,)
    working.commit("run_end")  # the commit after dbt publishes the dbt models too


def test_run_dbt_reports_a_failed_model(kit: LakeKit, working: WorkingCatalog, tmp_path: Path) -> None:
    copy = tmp_path / "project"
    shutil.copytree(project_dir(), copy, ignore=shutil.ignore_patterns("target", "logs"))
    (copy / "models" / "gold" / "dim_players.sql").write_text(
        "{{ config(materialized='table') }}\nselect no_such_column from lake.main.ops_entity_records\n",
        encoding="utf-8",
    )
    run_resolution(working.conn, storage=kit.storage, settings=load_defaults("laptop"), run_id="run-dbt")
    result = run_dbt(working, run_id="run-dbt", caps=CAPS, project=copy)
    assert not result.success
    [failed] = [r for r in result.results if r.unique_id == "model.lakehouse.dim_players"]
    assert failed.status == "error" and failed.message
    assert working.conn.execute("SELECT 1").fetchone() == (1,)  # attached again after a failure too
    assert result.run_results_key is not None and kit.storage.exists("lake", result.run_results_key)


def test_fct_tracking_ball_reads_timestamp_us_as_seconds(kit: LakeKit, working: WorkingCatalog) -> None:
    """idsse/gradientsports bronze stores `timestamp_us` as int64 microseconds on every write path (ADR-018), so
    fct_tracking_ball derives `time_seconds = timestamp_us / 1e6`. This materialises the view over a real BIGINT column
    and READS it back (the old duration column surfaced as INTERVAL on encrypted lakes and BIGINT on register lakes,
    and each of `cast(... as bigint)` and `epoch()` failed one of them — the both-write-paths guard is
    tests/e2e/test_time_both_write_paths.py)."""
    _statsbomb_lake(working)  # seeds idsse_match_information (match J03WMX) + the registry so run_dbt/resolution work
    conn = working.conn
    mk = match_key("idsse", "J03WMX")
    conn.execute(
        "CREATE TABLE lake.main.idsse_tracking_frames (match_key BIGINT, period BIGINT, frame BIGINT, "
        "ball_x_mm BIGINT, ball_y_mm BIGINT, ball_detected BOOLEAN, ball_possession BIGINT, timestamp_us BIGINT)"
    )
    conn.execute(
        # test fixture; mk is an integer surrogate key, not user input
        f"INSERT INTO lake.main.idsse_tracking_frames VALUES ({mk}, 1, 100, 500, -300, true, 1, 2730500000)"  # noqa: S608 - test constants, no outside input
    )
    run_resolution(conn, storage=kit.storage, settings=load_defaults("laptop"), run_id="run-dbt")
    assert run_dbt(working, run_id="run-dbt", caps=CAPS).success
    rows = conn.execute("SELECT period, frame, time_seconds FROM lake.main.fct_tracking_ball").fetchall()
    assert rows == [(1, 100, 2730.5)]  # 2_730_500_000 us == 2730.5 s


def _broken_project(folder: Path) -> Path:
    """A copy of the dbt project in `folder`, with each fault of `_BROKEN` planted."""
    copy = folder / "project"
    shutil.copytree(project_dir(), copy, ignore=shutil.ignore_patterns("target", "logs"))
    for model, (old, new) in _BROKEN.items():
        path = copy / "models" / model
        text = path.read_text(encoding="utf-8")
        assert text.count(old) == 1, f"{model} holds the text to replace {text.count(old)} times"
        path.write_text(text.replace(old, new), encoding="utf-8")
    return copy


def _seed_spadl_actions(conn: duckdb.DuckDBPyConnection) -> None:
    """Three synthetic actions, with the 15 columns that `stg__spadl_actions` reads."""
    conn.execute(
        "CREATE TABLE lake.main.spadl_actions (canonical_match_key BIGINT, period_id BIGINT, action_id BIGINT, "
        "original_event_id VARCHAR, canonical_player_key BIGINT, canonical_team_key BIGINT, time_seconds DOUBLE, "
        "start_x DOUBLE, start_y DOUBLE, end_x DOUBLE, end_y DOUBLE, type_id BIGINT, result_id BIGINT, "
        "bodypart_id BIGINT, cross_native BOOLEAN)"
    )
    conn.execute(
        "INSERT INTO lake.main.spadl_actions VALUES "
        "(4001, 1, 0, 'e-0', 3001, 2001, 1.5, 10.0, 20.0, 30.0, 40.0, 0, 1, 0, false), "
        "(4001, 1, 1, 'e-1', 3002, 2001, 4.0, 30.0, 40.0, 52.5, 34.0, 1, 1, 0, true), "
        "(4001, 2, 2, 'e-2', 3003, 2002, 2700.5, 52.5, 34.0, 100.0, 30.0, 11, 0, 1, false)"
    )


def test_a_failed_rebuild_keeps_the_old_view_and_the_old_table(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A model that fails when dbt creates its relation leaves the relation of the build before it: dbt-duckdb
    replaces a view and a table at the end of a create that succeeded, and never before it."""
    broken = {"stg__spadl_actions": ("staging/compute", "Binder Error"), "dim_teams": ("gold", "Conversion Error")}
    with encrypted_lake(tmp_path, monkeypatch) as lake:
        seed_entity_records(lake)
        _seed_spadl_actions(lake.cat.conn)
        first = lake.build()
        assert first.success, first.failed()
        old_rows = {model: lake.rows(model) for model in broken}
        insert(lake.cat.conn, "ops_entity_records", [entity_record("team", 13)])
        shutil.rmtree(lake.run_sql)  # the SQL files of the first build must not stand for those of the second
        second = lake.build(project=_broken_project(tmp_path))
        nodes = {node.unique_id: node for node in second.results}
        for model, (folder, error) in broken.items():
            node = nodes[f"model.lakehouse.{model}"]
            assert node.status == "error" and error in (node.message or ""), (model, node.status, node.message)
            sent = lake.run_sql / "lakehouse" / "models" / folder / f"{model}.sql"
            assert sent.is_file() and "create " in sent.read_text(encoding="utf-8"), (
                f"{model} failed at its contract check, not when dbt created the relation"
            )
        assert not second.success
        assert {node.unique_id for node in second.failed()} == {f"model.lakehouse.{model}" for model in broken}
        dim_teams_tests = [uid for uid in nodes if uid[:5] == "test." and "_dim_teams_" in uid]
        assert len(dim_teams_tests) == 5, dim_teams_tests
        for uid in ("model.lakehouse.fct_actions", *dim_teams_tests):
            assert nodes[uid].status == "skipped", (uid, nodes[uid].status)
        assert {model: lake.rows(model) for model in broken} == old_rows
        assert {model: len(rows) for model, rows in old_rows.items()} == {"stg__spadl_actions": 3, "dim_teams": 12}


def _old_pattern(lake: EncryptedLake) -> None:
    """Each dimension table as dbt-duckdb 1.11.1 left it: created under a temporary name, then renamed. DuckLake keeps
    the folder of the first name, so the data files of such a table are in `<table>__dbt_tmp/`."""
    for table, entity in DIMENSIONS.items():
        lake.cat.conn.execute(
            f"CREATE TABLE lake.main.{table}__dbt_tmp AS "  # noqa: S608 - constant names of the test
            f"SELECT * FROM lake.main.ops_entity_records WHERE entity = '{entity}'"
        )
        lake.cat.conn.execute(f"ALTER TABLE lake.main.{table}__dbt_tmp RENAME TO {table}")


def test_a_build_and_a_cleanup_over_tables_of_the_old_pattern(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The live lake holds dimension tables that dbt-duckdb 1.11.1 made. A build of today replaces them, and the
    cleanup after it removes only the replaced files."""
    with encrypted_lake(tmp_path, monkeypatch) as lake:
        seed_entity_records(lake)
        _old_pattern(lake)
        old_files = {table: lake.files(table) for table in DIMENSIONS}
        for table in DIMENSIONS:
            assert len(lake.rows(table)) == 12, table
            assert old_files[table], f"{table} has no data file"
            assert all(f"/{table}__dbt_tmp/" in key.path for key in old_files[table]), (table, old_files[table])
        lake.cat.commit("run_end")

        result = lake.build()
        assert result.success, result.failed()
        lake.cat.commit("run_end")
        built_files = {table: lake.files(table) for table in DIMENSIONS}
        for table in DIMENSIONS:
            assert built_files[table], f"{table} has inline rows and no data file"
            assert not built_files[table] & old_files[table], f"{table} still reads a file of the old table"
        built_rows = {table: lake.rows(table) for table in DIMENSIONS}

        report = lake.cleanup(now=datetime.now(UTC) + timedelta(days=10))  # past snapshot_days (8)
        lake.cat.commit("run_end")
        assert report.expired_snapshots > 0
        assert report.pruned_versions != []
        scheduled = lake.scheduled()
        for table in DIMENSIONS:
            for key in old_files[table]:
                assert not lake.storage.exists(key.root, key.path) or key in scheduled, f"{key} was kept"

        for table in DIMENSIONS:
            assert lake.files(table) == built_files[table], table
            assert all(lake.storage.exists(key.root, key.path) for key in built_files[table]), table
            assert lake.rows(table) == built_rows[table], table
