"""The bundle of a match (delegation spec D7; tests T9, T14, T19, T33; plan Task 6).

Each test names the break it catches: a table of the lake that the bundle leaves out or guesses, a stored part that
two steps of one run would upload two times, a part of another address that a job reads, a file with other bytes
than its manifest says, a period unit that gets the rows of another period, and a lake of a job that hashes its
input to another value than the lake of the coordinator.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, cast

import duckdb
import pyarrow as pa
import pytest
from delegatekit import SMALL_LAKE_TABLES, SMALL_LAKE_VIEWS, FolderStore, entry_of

from lakehouse.bronze.arrow import read_parquet_bytes
from lakehouse.compute import input_key as ik
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.compute.reads import InputRead
from lakehouse.delegate import bundle
from lakehouse.delegate.bundle import (
    LAYOUT_NUMBER,
    MANIFEST_NAME,
    STORED_READS,
    VIEWS_NAME,
    Closure,
    FileEntry,
    load_lake,
    manifest_bytes,
    match_files,
    period_tables,
    read_manifest,
    read_part,
    read_views,
    run_part,
    staged,
    stored_address,
    stored_columns,
    stored_hashes,
    stored_part,
    table_bytes,
    unit_files,
    view_closure,
)
from lakehouse.delegate.layout import bundle_prefix
from lakehouse.delegate.plan import MatchPlan

#: A canonical match with two provider records, and another match of the same provider.
MATCH, RECORD, SECOND_RECORD, OTHER = 7, 70, 71, 8
PROVIDER = "idsse"
#: Every read of the two step entries.
SIX_READS = (*STORED_READS, ik.ACTIONS_INPUT_READ)

_TABLES = SMALL_LAKE_TABLES
_VIEWS = SMALL_LAKE_VIEWS
STORED_VIEWS = [
    "stg_idsse__tracking_players",
    "stg_skillcorner__tracking_players",
    "tracking_cross_provider",
    "fct_tracking_frames",
    "fct_tracking_ball",
    "fct_match_params",
    "fct_roster_gk",
]
STORED_TABLES = [
    "idsse_match_information",
    "idsse_persons",
    "idsse_tracking_frames",
    "idsse_tracking_players",
    "idsse_tracking_roster",
    "skillcorner_tracking_frames",
    "skillcorner_tracking_players",
]


def _lake() -> duckdb.DuckDBPyConnection:
    """An in-memory lake with the form of the real one: bronze tables with a `match_key`, the pointer table, and
    views over them. `MATCH` has the records 70 (periods 1 and 2, and one ball row with no period) and 71 (one
    player row of period 3). `OTHER` is a match of its own. The caller closes the connection."""
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS lake")
    c.execute("USE lake")
    for statement in (*_TABLES, *_VIEWS):
        c.execute(statement)
    for record, canonical in ((RECORD, MATCH), (SECOND_RECORD, MATCH), (80, 9)):
        c.execute("INSERT INTO ops_canonical_pointers VALUES ('match', ?, ?)", [record, canonical])
    c.execute("INSERT INTO ops_canonical_pointers VALUES ('team', ?, ?)", [RECORD, 1])
    for key, visibility in ((RECORD, "private"), (SECOND_RECORD, "private"), (OTHER, "public")):
        c.execute("INSERT INTO ops_matches VALUES (?, ?, ?)", [key, PROVIDER, visibility])
    for key in (RECORD, OTHER):
        c.execute("INSERT INTO idsse_match_information VALUES (?, 100, '2026-08-01 18:30:00+00')", [key])
        for player, team, keeper in ((1, 100, True), (2, 100, False), (11, 200, True), (12, 200, False)):
            c.execute("INSERT INTO idsse_persons VALUES (?, ?, ?, ?)", [key, player, team, keeper])
        for period in (1, 2):
            for player, team in ((1, 100), (11, 200)):
                c.execute("INSERT INTO idsse_tracking_roster VALUES (?, ?, ?, ?)", [key, period, player, team])
            for frame in (0, 1):
                c.execute("INSERT INTO idsse_tracking_frames VALUES (?, ?, ?, ?)", [key, period, frame, frame])
                for player in (1, 11):
                    c.execute(
                        "INSERT INTO idsse_tracking_players VALUES (?, ?, ?, ?, NULL, ?)",
                        [key, period, frame, player, key + 10 * period + frame],
                    )
    c.execute("INSERT INTO idsse_tracking_frames VALUES (?, NULL, 9, 9)", [RECORD])
    c.execute("INSERT INTO idsse_tracking_players VALUES (?, 3, 0, 1, NULL, 5)", [SECOND_RECORD])
    for canonical, record, periods in ((MATCH, RECORD, (1, 1, 2, None)), (OTHER, OTHER, (1,))):
        for action, period in enumerate(periods):
            c.execute("INSERT INTO spadl_actions VALUES (?, ?, ?, ?)", [canonical, record, period, action])
    return c


def _plan(conn: duckdb.DuckDBPyConnection, reads: Sequence[InputRead] = SIX_READS, match_key: int = MATCH) -> MatchPlan:
    record_keys = ik.match_record_keys(conn, match_key)
    hashes = {
        read.name: ik.read_content_hash(conn, read, match_key, PROVIDER, record_keys=record_keys) for read in reads
    }
    return MatchPlan(
        row=(match_key, PROVIDER),
        match_key=match_key,
        provider=PROVIDER,
        record_keys=record_keys,
        hashes=hashes,
        keys={},
        stale=(),
        check_seconds=0.0,
    )


def _table(data: bytes) -> pa.Table:
    return read_parquet_bytes(data)


def _column(table: pa.Table, name: str) -> list[Any]:
    return cast("list[Any]", table[name].to_pylist())


def _both_parts(step: Any) -> tuple[MatchPlan, list[tuple[FileEntry, bytes]]]:
    """The plan of the match of the small lake, with the files of its stored part and of the run part of `step`."""
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
        plan = _plan(conn)
        return plan, [*stored_part(conn, plan, closure), *run_part(conn, entry_of(step), [plan], closure)]
    finally:
        conn.close()


def _by_path(files: Iterable[tuple[FileEntry, bytes]]) -> dict[str, tuple[FileEntry, bytes]]:
    found = {entry.path: (entry, data) for entry, data in files}
    return found


def _stage(store: FolderStore, prefix: str, files: Iterable[tuple[FileEntry, bytes]]) -> list[FileEntry]:
    """Put each file of a part, and its manifest last, as the fan-out does."""
    entries: list[FileEntry] = []
    for entry, data in files:
        store.put(prefix + entry.path, data)
        entries.append(entry)
    store.put(prefix + MANIFEST_NAME, manifest_bytes(entries))
    return entries


# --- the closure ---------------------------------------------------------------------------------------------------


def test_closure_of_the_stored_reads() -> None:
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
    finally:
        conn.close()
    assert [name for name, _ in closure.views] == STORED_VIEWS
    assert all(text.startswith(f"CREATE VIEW {name} AS ") for name, text in closure.views)
    # sorted; with the pointer table, and with no output table and no table of the actions
    assert list(closure.tables) == sorted([*STORED_TABLES, "ops_canonical_pointers"])
    assert set(closure.columns) == set(closure.tables)
    assert closure.columns["idsse_tracking_frames"] == (
        ("match_key", "BIGINT"),
        ("period", "TINYINT"),
        ("frame", "INTEGER"),
        ("ball_x_mm", "INTEGER"),
    )


def test_closure_of_the_actions_read() -> None:
    conn = _lake()
    try:
        closure = view_closure(conn, (ik.ACTIONS_INPUT_READ,))
    finally:
        conn.close()
    assert [name for name, _ in closure.views] == ["stg__spadl_actions", "fct_actions"]
    assert closure.tables == ("spadl_actions",)


def test_stored_reads_are_the_frame_reads_and_the_home_team_read() -> None:
    assert STORED_READS == (*FRAME_INPUT_READS, ik.HOME_TEAM_READ)


def test_views_are_in_creation_order() -> None:
    conn = _lake()
    try:
        closure = view_closure(conn, SIX_READS)
    finally:
        conn.close()
    names = [name for name, _ in closure.views]
    assert sorted(names) == sorted([*STORED_VIEWS, "stg__spadl_actions", "fct_actions"])
    for position, (name, text) in enumerate(closure.views):
        earlier = set(names[:position])
        named = {other for other in names if other != name and re.search(rf"\bmain\.{other}\b", text)}
        assert named <= earlier, (name, named - earlier)
    # the proof by use: a lake with empty tables takes the definitions in this order
    copy = duckdb.connect()
    try:
        copy.execute("ATTACH ':memory:' AS lake")
        copy.execute("USE lake")
        for statement in _TABLES:
            copy.execute(statement)
        for _name, text in closure.views:
            copy.execute(text)
    finally:
        copy.close()


def test_closure_stops_at_an_unknown_name() -> None:
    conn = _lake()
    try:
        conn.execute("DROP TABLE idsse_persons")  # a view of the lake now names a relation that is not there
        with pytest.raises(ValueError, match=r"fct_roster_gk.*idsse_persons") as raised:
            view_closure(conn, STORED_READS)
        assert "no table and no view" in str(raised.value)
        # a read of a relation that the lake does not have: the error names the read and the relation
        gone = InputRead("gone_read", "SELECT * FROM lake.main.gone WHERE canonical_match_key = ?", with_provider=False)
        with pytest.raises(ValueError, match=r"gone_read.*gone"):
            view_closure(conn, (gone,))
        # a read with no relation of the lake in its text
        bare = InputRead("bare_read", "SELECT 1", with_provider=False)
        with pytest.raises(ValueError, match="bare_read"):
            view_closure(conn, (bare,))
    finally:
        conn.close()


def test_closure_refuses_a_name_that_is_not_plain() -> None:
    conn = _lake()
    try:
        conn.execute('CREATE TABLE "Odd Name" (match_key BIGINT)')
        conn.execute('CREATE OR REPLACE VIEW fct_roster_gk AS SELECT * FROM main."Odd Name"')
        with pytest.raises(ValueError, match=r"fct_roster_gk.*Odd Name"):
            view_closure(conn, STORED_READS)
    finally:
        conn.close()


def test_closure_refuses_a_view_definition_of_another_form() -> None:
    """The lake of a job runs a view text only when it is `CREATE VIEW <name> AS ...` (`load_lake`). A view of the
    lake with another form must stop the coordinator, before a job starts."""
    conn = _lake()
    try:
        conn.execute(
            "CREATE OR REPLACE VIEW fct_actions (canonical_match_key, period_id, action_id) AS "
            "SELECT canonical_match_key, period_id, action_id FROM main.stg__spadl_actions"
        )
        assert view_closure(conn, STORED_READS).views  # the stored reads do not use that view
        with pytest.raises(ValueError, match=r"view 'fct_actions'"):
            view_closure(conn, (ik.ACTIONS_INPUT_READ,))
        with pytest.raises(ValueError, match=r"view 'fct_actions'"):
            list(run_part(conn, entry_of(ts.LINE_BREAKING), [], view_closure(conn, STORED_READS)))
    finally:
        conn.close()


# --- the address ---------------------------------------------------------------------------------------------------

HASHES = {read.name: f"{number:x}" * 64 for number, read in enumerate(STORED_READS, start=1)}
COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "a_table": (("match_key", "BIGINT"), ("x_mm", "INTEGER")),
    "b_table": (("match_key", "BIGINT"),),
}


def test_address_is_a_sha256_of_the_input() -> None:
    address = stored_address(HASHES, COLUMNS)
    assert re.fullmatch(r"[0-9a-f]{64}", address)
    assert stored_address(dict(HASHES), dict(COLUMNS)) == address
    # the order of the tables in the mapping decides nothing
    assert stored_address(HASHES, {"b_table": COLUMNS["b_table"], "a_table": COLUMNS["a_table"]}) == address


def test_address_changes_with_the_input(monkeypatch: pytest.MonkeyPatch) -> None:
    """T33: the address follows the input of the calculation and the tables and columns of the release."""
    address = stored_address(HASHES, COLUMNS)
    others = [stored_address({**HASHES, read.name: "f" * 64}, COLUMNS) for read in STORED_READS]
    others.append(stored_address(HASHES, {"c_table": COLUMNS["a_table"], "b_table": COLUMNS["b_table"]}))
    # another name of a table at the same place of the order
    others.append(stored_address(HASHES, {"a_other": COLUMNS["a_table"], "b_table": COLUMNS["b_table"]}))
    others.append(stored_address(HASHES, {**COLUMNS, "b_table": (("record_key", "BIGINT"),)}))
    others.append(stored_address(HASHES, {**COLUMNS, "b_table": (("match_key", "INTEGER"),)}))
    others.append(stored_address(HASHES, {**COLUMNS, "c_table": (("match_key", "BIGINT"),)}))
    others.append(stored_address(HASHES, {**COLUMNS, "a_table": (("x_mm", "INTEGER"), ("match_key", "BIGINT"))}))
    # two reads that change their hashes with each other
    first, second = STORED_READS[0].name, STORED_READS[1].name
    others.append(stored_address({**HASHES, first: HASHES[second], second: HASHES[first]}, COLUMNS))
    monkeypatch.setattr(bundle, "LAYOUT_NUMBER", LAYOUT_NUMBER + 1)
    others.append(stored_address(HASHES, COLUMNS))
    assert address not in others
    assert len(set(others)) == len(others)


def test_address_is_the_same_in_another_process() -> None:
    """T33: no part of the address comes from the process (a hash seed, an object id, the order of a set)."""
    code = (
        "import json, sys\n"
        "from lakehouse.delegate.bundle import stored_address\n"
        "hashes, columns = json.loads(sys.argv[1])\n"
        "print(stored_address(hashes, {t: [tuple(c) for c in cols] for t, cols in columns.items()}))\n"
    )
    found: list[str] = []
    for seed in ("1", "2"):
        done = subprocess.run(  # noqa: S603 - the interpreter of this test run, a fixed program text
            [sys.executable, "-B", "-c", code, json.dumps([HASHES, COLUMNS])],
            capture_output=True,
            text=True,
            check=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
        )
        found.append(done.stdout.strip())
    assert found == [stored_address(HASHES, COLUMNS)] * 2


def test_address_uses_the_five_stored_reads_only() -> None:
    """The two steps of a run give one address for one match. `line_breaking` hashes the actions, and they change
    between two runs: an address with that hash would upload the stored part again in each run."""
    address = stored_address(HASHES, COLUMNS)
    assert stored_address({**HASHES, ik.ACTIONS_INPUT_READ.name: "a" * 64}, COLUMNS) == address
    without = {name: value for name, value in HASHES.items() if name != ik.HOME_TEAM_READ.name}
    with pytest.raises(ValueError, match=ik.HOME_TEAM_READ.name):
        stored_address(without, COLUMNS)


def test_stored_hashes_adds_the_read_that_a_plan_does_not_hold() -> None:
    conn = _lake()
    try:
        of_frames = _plan(conn, entry_of(ts.TRACKING_FRAME_METRICS).reads)
        of_lines = _plan(conn, entry_of(ts.LINE_BREAKING).reads)
        assert ik.HOME_TEAM_READ.name not in of_lines.hashes  # the plan of `line_breaking` has no home team hash
        frames, lines = stored_hashes(conn, of_frames), stored_hashes(conn, of_lines)
        columns = stored_columns(view_closure(conn, STORED_READS))
    finally:
        conn.close()
    assert set(frames) == {read.name for read in STORED_READS}
    assert frames == lines == {name: of_frames.hashes[name] for name in frames}
    assert stored_address(frames, columns) == stored_address(lines, columns)


def test_stored_columns_are_the_tables_with_a_match_column() -> None:
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
    finally:
        conn.close()
    columns = stored_columns(closure)
    assert sorted(columns) == STORED_TABLES  # not `ops_canonical_pointers`: it has no match column (the run part)
    assert columns["idsse_persons"] == closure.columns["idsse_persons"]


# --- the files of the two parts ------------------------------------------------------------------------------------


def test_table_bytes() -> None:
    conn = _lake()
    try:
        # A read with `fetchone` leaves an unfinished result on the connection, as the reads of the planner do. The
        # Arrow read of DuckDB refuses such a connection: `table_bytes` must end that result first.
        assert conn.execute("SELECT match_key FROM lake.main.idsse_persons ORDER BY 1").fetchone() == (OTHER,)
        data, rows = table_bytes(
            conn,
            "SELECT * FROM lake.main.idsse_tracking_players WHERE list_contains(?::BIGINT[], match_key) AND period = ?",
            [[RECORD, SECOND_RECORD], 1],
        )
        none, no_rows = table_bytes(conn, "SELECT * FROM lake.main.idsse_persons WHERE match_key = ?", [404])
    finally:
        conn.close()
    table = _table(data)
    assert rows == table.num_rows == 4
    assert set(_column(table, "match_key")) == {RECORD} and set(_column(table, "period")) == {1}
    assert table.schema.field("period").type == pa.int8()
    # a read with no row gives a file with the columns and no row
    assert no_rows == 0 and _table(none).num_rows == 0
    assert _table(none).schema.names == ["match_key", "player_key", "team_key", "is_keeper"]


def test_bytes_are_made_in_memory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T19: the rows of a private match never become a plain file of the coordinator."""
    watched, work = tmp_path / "temp", tmp_path / "work"
    watched.mkdir()
    work.mkdir()
    for name in ("TMP", "TEMP", "TMPDIR"):
        monkeypatch.setenv(name, str(watched))
    monkeypatch.setattr(tempfile, "tempdir", None)  # the module reads the environment again
    monkeypatch.chdir(work)

    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the bundle code asked for a temp file")

    for name in ("mkstemp", "mkdtemp", "NamedTemporaryFile", "TemporaryFile", "TemporaryDirectory"):
        monkeypatch.setattr(tempfile, name, refuse)
    _, files = _both_parts(ts.LINE_BREAKING)
    assert len(files) > 10 and all(data for _entry_, data in files)
    assert list(watched.iterdir()) == [] and list(work.iterdir()) == []


def test_stored_part_files() -> None:
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
        files = _by_path(stored_part(conn, _plan(conn), closure))
    finally:
        conn.close()
    # the two tracking tables of the provider: one file for the rows with no period and one for each period;
    # every other table with a match column: one file. No pointer table, no actions, no output table.
    assert sorted(files) == [
        "tables/idsse_match_information.parquet",
        "tables/idsse_persons.parquet",
        "tables/idsse_tracking_frames/null.parquet",
        "tables/idsse_tracking_frames/p1.parquet",
        "tables/idsse_tracking_frames/p2.parquet",
        "tables/idsse_tracking_players/null.parquet",
        "tables/idsse_tracking_players/p1.parquet",
        "tables/idsse_tracking_players/p2.parquet",
        "tables/idsse_tracking_players/p3.parquet",
        "tables/idsse_tracking_roster.parquet",
        "tables/skillcorner_tracking_frames.parquet",
        "tables/skillcorner_tracking_players.parquet",
    ]
    shape = {path: (e.table, e.period, e.by_period, e.rows) for path, (e, _data) in files.items()}
    assert shape == {
        "tables/idsse_match_information.parquet": ("idsse_match_information", None, False, 1),
        "tables/idsse_persons.parquet": ("idsse_persons", None, False, 4),
        "tables/idsse_tracking_frames/null.parquet": ("idsse_tracking_frames", None, True, 1),
        "tables/idsse_tracking_frames/p1.parquet": ("idsse_tracking_frames", 1, True, 2),
        "tables/idsse_tracking_frames/p2.parquet": ("idsse_tracking_frames", 2, True, 2),
        "tables/idsse_tracking_players/null.parquet": ("idsse_tracking_players", None, True, 0),
        "tables/idsse_tracking_players/p1.parquet": ("idsse_tracking_players", 1, True, 4),
        "tables/idsse_tracking_players/p2.parquet": ("idsse_tracking_players", 2, True, 4),
        "tables/idsse_tracking_players/p3.parquet": ("idsse_tracking_players", 3, True, 1),
        # a table with a `period` column that is not a tracking table stays whole, as in the proven cut (R14)
        "tables/idsse_tracking_roster.parquet": ("idsse_tracking_roster", None, False, 4),
        # a table with no row of the match: a file with the columns and no row
        "tables/skillcorner_tracking_frames.parquet": ("skillcorner_tracking_frames", None, False, 0),
        "tables/skillcorner_tracking_players.parquet": ("skillcorner_tracking_players", None, False, 0),
    }
    for path, (entry, data) in files.items():
        table = _table(data)
        assert table.num_rows == entry.rows, path
        assert set(_column(table, "match_key")) <= {RECORD, SECOND_RECORD}, path  # no row of another match
        if entry.by_period:
            assert set(_column(table, "period")) <= {entry.period}, path
    # the rows of the second record of the match are there, and the period file holds the rows of its period
    assert _column(_table(files["tables/idsse_tracking_players/p3.parquet"][1]), "match_key") == [SECOND_RECORD]
    assert sorted(_column(_table(files["tables/idsse_tracking_players/p2.parquet"][1]), "x_mm")) == [90, 90, 91, 91]
    assert _table(files["tables/skillcorner_tracking_players.parquet"][1]).schema.names == [
        "match_key",
        "period",
        "frame",
        "player_key",
        "team_key",
        "x_mm",
    ]


def test_period_tables_of_a_provider() -> None:
    assert period_tables("idsse") == ("idsse_tracking_players", "idsse_tracking_frames")
    assert period_tables("skillcorner") == ("skillcorner_tracking_players", "skillcorner_tracking_frames")


def test_stored_part_refuses_a_tracking_table_without_a_period() -> None:
    conn = _lake()
    try:
        conn.execute("ALTER TABLE idsse_tracking_frames RENAME COLUMN period TO half")
        conn.execute(
            "CREATE OR REPLACE VIEW fct_tracking_ball AS SELECT match_key AS canonical_match_key, match_key, "
            "half AS period, frame, ball_x_mm FROM main.idsse_tracking_frames"
        )
        closure = view_closure(conn, STORED_READS)
        plan = _plan(conn, (FRAME_INPUT_READS[0],))
        with pytest.raises(ValueError, match=r"idsse_tracking_frames.*period"):
            list(stored_part(conn, plan, closure))
    finally:
        conn.close()


def test_stored_part_of_a_table_with_the_canonical_key() -> None:
    """The proven cut (R14): by `canonical_match_key` when the table has that column, else by `match_key`."""
    conn = _lake()
    try:
        conn.execute("CREATE TABLE lineups (canonical_match_key BIGINT, match_key BIGINT, player_key BIGINT)")
        conn.execute(
            "INSERT INTO lineups VALUES (?, 999, 1), (?, ?, 2), (?, ?, 3)", [MATCH, OTHER, RECORD, OTHER, OTHER]
        )
        conn.execute(
            "CREATE OR REPLACE VIEW fct_roster_gk AS SELECT canonical_match_key, player_key AS canonical_team_key, "
            "player_key AS canonical_player_key FROM main.lineups"
        )
        closure = view_closure(conn, STORED_READS)
        files = _by_path(stored_part(conn, _plan(conn, (FRAME_INPUT_READS[0],)), closure))
    finally:
        conn.close()
    # the row whose canonical key is the match, not the row whose record key is one of the match
    assert _column(_table(files["tables/lineups.parquet"][1]), "player_key") == [1]


def test_run_part_files() -> None:
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
        plans = [_plan(conn), _plan(conn, match_key=OTHER)]
        of_frames = _by_path(run_part(conn, entry_of(ts.TRACKING_FRAME_METRICS), plans, closure))
        of_lines = _by_path(run_part(conn, entry_of(ts.LINE_BREAKING), plans, closure))
        one = _by_path(run_part(conn, entry_of(ts.LINE_BREAKING), plans[:1], closure))
    finally:
        conn.close()
    assert sorted(of_frames) == ["tables/ops_canonical_pointers.parquet", "tables/ops_matches.parquet", VIEWS_NAME]
    assert sorted(of_lines) == [
        "matches/7/spadl_actions/null.parquet",
        "matches/7/spadl_actions/p1.parquet",
        "matches/7/spadl_actions/p2.parquet",
        "matches/8/spadl_actions/null.parquet",
        "matches/8/spadl_actions/p1.parquet",
        "tables/ops_canonical_pointers.parquet",
        "tables/ops_matches.parquet",
        VIEWS_NAME,
    ]
    # the view definitions of the entry, in creation order
    assert [name for name, _ in read_views(of_frames[VIEWS_NAME][1])] == STORED_VIEWS
    assert [name for name, _ in read_views(of_lines[VIEWS_NAME][1])] == [
        *STORED_VIEWS,
        "stg__spadl_actions",
        "fct_actions",
    ]
    views_entry = of_lines[VIEWS_NAME][0]
    assert (views_entry.table, views_entry.period, views_entry.by_period, views_entry.rows) == ("", None, False, 9)
    # the pointer table whole: also the pointers of a match that is not in the fan-out, and those of other entities
    pointers = _table(of_frames["tables/ops_canonical_pointers.parquet"][1])
    assert pointers.num_rows == 4 and sorted(_column(pointers, "entity")) == ["match", "match", "match", "team"]
    # the `ops_matches` rows of the matches of the fan-out, by their record keys
    assert sorted(_column(_table(of_lines["tables/ops_matches.parquet"][1]), "match_key")) == [8, 70, 71]
    assert sorted(_column(_table(one["tables/ops_matches.parquet"][1]), "match_key")) == [70, 71]
    assert not [path for path in one if path.startswith("matches/8/")]
    # the actions of each match, one file for each period and one for the actions with no period
    shape = {path: (e.table, e.period, e.by_period, e.rows) for path, (e, _d) in of_lines.items() if e.by_period}
    assert shape == {
        "matches/7/spadl_actions/null.parquet": ("spadl_actions", None, True, 1),
        "matches/7/spadl_actions/p1.parquet": ("spadl_actions", 1, True, 2),
        "matches/7/spadl_actions/p2.parquet": ("spadl_actions", 2, True, 1),
        "matches/8/spadl_actions/null.parquet": ("spadl_actions", None, True, 0),
        "matches/8/spadl_actions/p1.parquet": ("spadl_actions", 1, True, 1),
    }
    first = _table(of_lines["matches/7/spadl_actions/p1.parquet"][1])
    assert _column(first, "canonical_match_key") == [MATCH, MATCH] and _column(first, "period_id") == [1, 1]


def test_ops_matches_is_in_one_part_only() -> None:
    """When a view under the stored reads names `ops_matches`, the stored part holds the rows of the match, and the
    run part does not hold the table again: two files of one table would give the lake of a job each row twice."""
    conn = _lake()
    try:
        conn.execute(
            "CREATE OR REPLACE VIEW fct_match_params AS "
            "SELECT coalesce(k.canonical_key, m.match_key) AS canonical_match_key, o.provider, m.home_team_key, "
            "m.kickoff FROM main.idsse_match_information AS m "
            "JOIN main.ops_matches AS o ON o.match_key = m.match_key "
            "LEFT JOIN main.ops_canonical_pointers AS k ON k.entity = 'match' AND k.record_key = m.match_key"
        )
        closure = view_closure(conn, STORED_READS)
        plan = _plan(conn)
        of_match = _by_path(stored_part(conn, plan, closure))
        of_run = _by_path(run_part(conn, entry_of(ts.LINE_BREAKING), [plan], closure))
    finally:
        conn.close()
    assert sorted(_column(_table(of_match["tables/ops_matches.parquet"][1]), "match_key")) == [RECORD, SECOND_RECORD]
    assert "tables/ops_matches.parquet" not in of_run
    assert "tables/ops_canonical_pointers.parquet" in of_run


# --- the manifest and the reader -----------------------------------------------------------------------------------


def test_manifest_names_each_file() -> None:
    _, files = _both_parts(ts.LINE_BREAKING)
    for entry, data in files:
        assert entry.size == len(data) > 0, entry.path
        assert entry.sha256 == hashlib.sha256(data).hexdigest(), entry.path
    entries = [entry for entry, _data in files]
    document = json.loads(manifest_bytes(entries))
    assert document["layout"] == LAYOUT_NUMBER
    assert [item["path"] for item in document["files"]] == [entry.path for entry in entries]
    assert set(document["files"][0]) == {"path", "table", "period", "by_period", "rows", "size", "sha256"}
    assert read_manifest(manifest_bytes(entries)) == tuple(entries)
    assert manifest_bytes(entries) == manifest_bytes(list(entries))  # the same entries give the same bytes


def test_manifest_reader_refuses() -> None:
    entry = FileEntry(path="tables/a.parquet", table="a", period=None, by_period=False, rows=1, size=2, sha256="0" * 64)
    good = json.loads(manifest_bytes([entry]))
    cases: dict[str, Any] = {
        "another layout": {**good, "layout": LAYOUT_NUMBER + 1},
        "no file list": {"layout": LAYOUT_NUMBER},
        "a file with a missing field": {**good, "files": [{"path": "tables/a.parquet"}]},
        "a file with one more field": {**good, "files": [{**good["files"][0], "more": 1}]},
        "a path that leaves the part": {**good, "files": [{**good["files"][0], "path": "../a.parquet"}]},
        "a path from the root": {**good, "files": [{**good["files"][0], "path": "/tables/a.parquet"}]},
        "a path with another ending": {**good, "files": [{**good["files"][0], "path": "tables/a.exe"}]},
        "a size that is no number": {**good, "files": [{**good["files"][0], "size": "2"}]},
        "a size below zero": {**good, "files": [{**good["files"][0], "size": -1}]},
        "a row count that is a truth value": {**good, "files": [{**good["files"][0], "rows": True}]},
        "a row count that is no number": {**good, "files": [{**good["files"][0], "rows": None}]},
        "a period that is a text": {**good, "files": [{**good["files"][0], "period": "1"}]},
        "a period that is a truth value": {**good, "files": [{**good["files"][0], "period": True}]},
        "a period mark that is a number": {**good, "files": [{**good["files"][0], "by_period": 1}]},
        "a table that is no text": {**good, "files": [{**good["files"][0], "table": None}]},
        "a SHA-256 that is no text": {**good, "files": [{**good["files"][0], "sha256": 5}]},
        "a file that is no object": {**good, "files": ["tables/a.parquet"]},
        "a list": [good],
    }
    for name, document in cases.items():
        with pytest.raises(ValueError, match="manifest"):
            read_manifest(json.dumps(document).encode())
        assert name
    with pytest.raises(ValueError, match="manifest"):
        read_manifest(b"not json")


def test_view_file_reader_refuses() -> None:
    good = {"layout": LAYOUT_NUMBER, "views": [{"name": "v", "sql": "CREATE VIEW v AS SELECT 1"}]}
    assert read_views(json.dumps(good).encode()) == (("v", "CREATE VIEW v AS SELECT 1"),)
    cases: dict[str, Any] = {
        "another layout": {**good, "layout": LAYOUT_NUMBER + 1},
        "no view list": {"layout": LAYOUT_NUMBER},
        "a view with no text": {**good, "views": [{"name": "v"}]},
        "a view with one more field": {**good, "views": [{"name": "v", "sql": "CREATE VIEW v AS SELECT 1", "x": 1}]},
        "a name that is no text": {**good, "views": [{"name": 1, "sql": "CREATE VIEW v AS SELECT 1"}]},
        "a definition that is no text": {**good, "views": [{"name": "v", "sql": None}]},
        "a view that is no object": {**good, "views": ["CREATE VIEW v AS SELECT 1"]},
        "a list": [good],
    }
    for name, document in cases.items():
        with pytest.raises(ValueError, match="view file"):
            read_views(json.dumps(document).encode())
        assert name
    with pytest.raises(ValueError, match="view file"):
        read_views(b"not json")


def test_read_part_checks_each_file(tmp_path: Path) -> None:
    store = FolderStore(tmp_path)
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
        prefix = bundle_prefix(MATCH, "a" * 64)
        entries = _stage(store, prefix, stored_part(conn, _plan(conn), closure))
    finally:
        conn.close()
    assert staged(store.list(prefix), prefix)
    found = list(read_part(store.read, prefix, MATCH, None))
    assert [entry for entry, _data in found] == entries
    assert all(hashlib.sha256(data).hexdigest() == entry.sha256 for entry, data in found)
    # one changed byte in one file: the reader raises at that file
    victim = entries[3]
    changed = bytearray(store.read(prefix + victim.path))
    changed[len(changed) // 2] ^= 0x01
    store.put(prefix + victim.path, bytes(changed))
    with pytest.raises(ValueError, match=re.escape(victim.path)):
        list(read_part(store.read, prefix, MATCH, None))
    # a part with no manifest is not a part
    store.delete([prefix + MANIFEST_NAME])
    assert not staged(store.list(prefix), prefix)
    with pytest.raises(FileNotFoundError):
        list(read_part(store.read, prefix, MATCH, None))


def test_old_address_is_not_used(tmp_path: Path) -> None:
    """T33: after a change of the input, the part of the new address is staged and read. No file of the part with
    the old address is read, though the store still holds it."""
    store = FolderStore(tmp_path)
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
        columns = stored_columns(closure)
        before = _plan(conn)
        old = stored_address(stored_hashes(conn, before), columns)
        _stage(store, bundle_prefix(MATCH, old), stored_part(conn, before, closure))
        conn.execute(
            "UPDATE idsse_tracking_players SET x_mm = x_mm + 1000 WHERE match_key = ? AND period = 1", [RECORD]
        )
        after = _plan(conn)
        new = stored_address(stored_hashes(conn, after), columns)
        assert new != old
        listing = store.list("in/bundles/")
        assert staged(listing, bundle_prefix(MATCH, old))
        assert not staged(listing, bundle_prefix(MATCH, new))  # so the fan-out stages it
        _stage(store, bundle_prefix(MATCH, new), stored_part(conn, after, closure))
    finally:
        conn.close()
    reads: list[str] = []

    def read(path: str) -> bytes:
        reads.append(path)
        return store.read(path)

    files = _by_path(read_part(read, bundle_prefix(MATCH, new), MATCH, None))
    assert len(reads) == len(files) + 1
    assert all(path.startswith(bundle_prefix(MATCH, new)) for path in reads)
    assert sorted(_column(_table(files["tables/idsse_tracking_players/p1.parquet"][1]), "x_mm")) == [
        1080,
        1080,
        1081,
        1081,
    ]
    assert staged(store.list("in/bundles/"), bundle_prefix(MATCH, old))  # the old part is still there, not read


# --- the files of a unit and the lake of a job ---------------------------------------------------------------------


def test_match_files() -> None:
    """A run part holds the files of each match of its fan-out. A unit loads the files of its own match, and each
    file that is of no match."""

    def named(path: str) -> FileEntry:
        return FileEntry(path=path, table="t", period=None, by_period=False, rows=0, size=0, sha256="0" * 64)

    shared = [named(VIEWS_NAME), named("tables/ops_matches.parquet"), named("tables/matches.parquet")]
    seven = [named("matches/7/spadl_actions/p1.parquet"), named("matches/7/spadl_actions/none.parquet")]
    others = [named("matches/70/spadl_actions/p1.parquet"), named("matches/8/spadl_actions/p1.parquet")]
    part = [shared[0], others[0], seven[0], shared[1], others[1], seven[1], shared[2]]
    # the order of the manifest is kept; `matches/70/` is not a folder of the match 7
    assert match_files(part, 7) == (shared[0], seven[0], shared[1], seven[1], shared[2])
    assert match_files(part, 70) == (shared[0], others[0], shared[1], shared[2])
    assert match_files(part, 9) == tuple(shared)
    # a stored part has no file of another match
    assert match_files(shared, 7) == tuple(shared)
    assert match_files([], 7) == ()


def test_unit_files() -> None:
    _, files = _both_parts(ts.LINE_BREAKING)
    entries = [entry for entry, _data in files]
    assert unit_files(entries, None) == tuple(entries)  # a whole-match unit takes each file
    first = [entry.path for entry in unit_files(entries, 1)]
    # a period unit: of a table that is cut by period only the file of its period, and each other file
    assert sorted(first) == [
        "matches/7/spadl_actions/p1.parquet",
        "tables/idsse_match_information.parquet",
        "tables/idsse_persons.parquet",
        "tables/idsse_tracking_frames/p1.parquet",
        "tables/idsse_tracking_players/p1.parquet",
        "tables/idsse_tracking_roster.parquet",
        "tables/ops_canonical_pointers.parquet",
        "tables/ops_matches.parquet",
        "tables/skillcorner_tracking_frames.parquet",
        "tables/skillcorner_tracking_players.parquet",
        VIEWS_NAME,
    ]
    # period 3 has player rows, no ball row and no action. A table with no file of the period gets its null file:
    # the loader takes the columns of that file and none of its rows.
    third = [entry.path for entry in unit_files(entries, 3) if entry.by_period]
    assert sorted(third) == [
        "matches/7/spadl_actions/null.parquet",
        "tables/idsse_tracking_frames/null.parquet",
        "tables/idsse_tracking_players/p3.parquet",
    ]


def _loaded(files: Sequence[tuple[FileEntry, bytes]], period: int | None) -> duckdb.DuckDBPyConnection:
    """The lake of a unit: the files that `unit_files` gives it, loaded. The caller closes the connection."""
    by_entry = dict(files)
    chosen = unit_files(list(by_entry), period)
    views = read_views(next(data for entry, data in files if entry.path == VIEWS_NAME))
    copy = duckdb.connect()
    try:
        load_lake(copy, [(entry, by_entry[entry]) for entry in chosen if entry.table], views, period=period)
    except BaseException:
        copy.close()
        raise
    return copy


def test_a_lake_from_the_bundle_gives_the_hashes_of_the_source() -> None:
    """T9 on plain tables: the lake that a job makes from the files hashes each read as the source lake does."""
    plan, files = _both_parts(ts.LINE_BREAKING)
    copy = _loaded(files, None)
    try:
        assert ik.match_record_keys(copy, MATCH) == plan.record_keys == (MATCH, RECORD, SECOND_RECORD)
        found = {
            read.name: ik.read_content_hash(copy, read, MATCH, PROVIDER, record_keys=plan.record_keys)
            for read in SIX_READS
        }
        described = copy.execute("DESCRIBE SELECT * FROM lake.main.idsse_match_information").fetchall()
        relations = copy.execute(
            "SELECT count(*) FROM duckdb_views() WHERE database_name = 'lake' AND NOT internal"
        ).fetchone()
        rows = copy.execute("SELECT count(*) FROM lake.main.fct_tracking_frames").fetchone()
    finally:
        copy.close()
    assert found == dict(plan.hashes)
    assert [(str(row[0]), str(row[1])) for row in described] == [
        ("match_key", "BIGINT"),
        ("home_team_key", "BIGINT"),
        ("kickoff", "TIMESTAMP WITH TIME ZONE"),
    ]
    assert relations == (9,) and rows == (9,)


def test_a_changed_row_gives_another_hash() -> None:
    """The control of the test above: the hashes of the loaded lake follow the bytes of the files."""
    conn = _lake()
    try:
        closure = view_closure(conn, STORED_READS)
        plan = _plan(conn)
        files = [*stored_part(conn, plan, closure), *run_part(conn, entry_of(ts.LINE_BREAKING), [plan], closure)]
        target = "tables/idsse_tracking_players/p2.parquet"
        data, rows = table_bytes(
            conn, "SELECT * FROM lake.main.idsse_tracking_players WHERE match_key = ? AND period = 2 LIMIT 3", [RECORD]
        )
    finally:
        conn.close()
    assert rows == 3
    less = [(entry, data if entry.path == target else kept) for entry, kept in files]
    copy = _loaded(less, None)
    try:
        frames = FRAME_INPUT_READS[0]
        found = ik.read_content_hash(copy, frames, MATCH, PROVIDER, record_keys=plan.record_keys)
    finally:
        copy.close()
    assert found != plan.hashes[frames.name]


def test_the_lake_of_a_period_unit_holds_its_period_only() -> None:
    _, files = _both_parts(ts.LINE_BREAKING)
    copy = _loaded(files, 2)
    try:
        players = copy.execute("SELECT DISTINCT period FROM lake.main.fct_tracking_frames").fetchall()
        ball = copy.execute("SELECT period, count(*) FROM lake.main.fct_tracking_ball GROUP BY period").fetchall()
        actions = copy.execute("SELECT period_id, count(*) FROM lake.main.fct_actions GROUP BY period_id").fetchall()
        roster = copy.execute("SELECT count(*) FROM lake.main.idsse_tracking_roster").fetchone()
    finally:
        copy.close()
    # no row of another period and no row with a null period, as in the proven period cut (spec R40)
    assert players == [(2,)] and ball == [(2, 2)] and actions == [(2, 1)]
    assert roster == (4,)  # a table that is not cut by period is whole


def test_a_period_unit_with_no_file_of_a_table_gets_an_empty_table() -> None:
    """Period 3 has player rows and no ball row: the ball table of that unit has its columns and no row. The ball
    row of the match that has no period is not in it: a period unit holds the rows of its period only."""
    _, files = _both_parts(ts.TRACKING_FRAME_METRICS)
    copy = _loaded(files, 3)
    try:
        ball = copy.execute("SELECT count(*) FROM lake.main.fct_tracking_ball").fetchone()
        players = copy.execute("SELECT period, count(*) FROM lake.main.fct_tracking_frames GROUP BY period").fetchall()
    finally:
        copy.close()
    assert ball == (0,) and players == [(3, 1)]


def test_load_refuses() -> None:
    entry = FileEntry(
        path="tables/x.parquet", table="bad name; DROP", period=None, by_period=False, rows=0, size=1, sha256=""
    )
    copy = duckdb.connect()
    try:
        with pytest.raises(ValueError, match="bad name"):
            load_lake(copy, [(entry, b"")], ())
    finally:
        copy.close()
    # a view text that is no view definition is not executed
    data, _rows = _one_row()
    good = FileEntry(
        path="tables/x.parquet", table="x", period=None, by_period=False, rows=1, size=len(data), sha256=""
    )
    copy = duckdb.connect()
    try:
        with pytest.raises(ValueError, match="view"):
            load_lake(copy, [(good, data)], (("v", "DROP TABLE lake.main.x"),))
        with pytest.raises(ValueError, match="view"):
            load_lake(copy, [(good, data)], (("v", "CREATE VIEW other AS SELECT 1"),))
        # a view definition with a second statement after it
        with pytest.raises(ValueError, match="view"):
            load_lake(copy, [(good, data)], (("v", "CREATE VIEW v AS SELECT 1; DROP TABLE lake.main.x"),))
        # a refused load made nothing: the connection has no lake
        lakes = copy.execute("SELECT count(*) FROM duckdb_databases() WHERE database_name = 'lake'").fetchone()
        assert lakes == (0,)
        load_lake(copy, [(good, data)], (("v", "CREATE VIEW v AS SELECT a FROM main.x;"),))
        assert copy.execute("SELECT a FROM lake.main.v").fetchall() == [(1,)]
    finally:
        copy.close()


def _one_row() -> tuple[bytes, int]:
    conn = duckdb.connect()
    try:
        return table_bytes(conn, "SELECT 1 AS a", [])
    finally:
        conn.close()


def test_a_closure_and_a_file_entry_do_not_change() -> None:
    closure = Closure(views=(("v", "CREATE VIEW v AS SELECT 1"),), tables=("t",), columns={"t": (("a", "BIGINT"),)})
    entry = FileEntry(path="tables/t.parquet", table="t", period=None, by_period=False, rows=0, size=1, sha256="")
    with pytest.raises(dataclasses.FrozenInstanceError):
        closure.tables = ()  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        entry.rows = 1  # type: ignore[misc]
    assert {entry: b""}[dataclasses.replace(entry)] == b""  # an entry is a key of a mapping (`_loaded`, the worker)
