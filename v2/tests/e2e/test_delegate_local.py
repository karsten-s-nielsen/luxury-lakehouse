"""The compute delegation on a real lake (delegation spec D4, D6, D7, D8; tests T6, T8, T9, T14, T32; plan Tasks 5,
6 and 8, decision 31).

One run makes `delegate_lake`: three IDSSE matches (the fixture match and two copies of it), one SkillCorner match and
one Gradient Sports match, with the default compute steps. Each test works on a working copy of that lake, which it
does not publish. So each test starts from the same lake.

The planner must find exactly the cards that the step itself would compute: a card that it calls current is never
sent to a job, and a card that it calls stale costs a job. Test T6 runs the planner and then the registered step on
one working copy, and compares the two.

A fact of this lake: the Gradient Sports fixture match gives no `shape_graphs` row. A card with no row keeps no key
in the lake, so the step computes that card on each run, and the planner calls it stale on each run.

The bundle of a match must give a job the input that the coordinator hashed. Test T9 makes a lake from the bytes of
a bundle and computes the keys of the step on it: they must be the keys of the source lake. Test T14 holds that no
read of a step reaches an output table of a step, so a stored part does not change when a step writes.

A unit of a job must give the rows that the step gives on the lake. Test T8 stages the bundle of one match of each
provider, runs each unit on it, and compares the joined rows of the units with the rows that the run of the lake wrote,
with the tolerance 0.0: the two computations run on one CPU model. The second test T9 holds that the key check of a job
refuses input that is not the input that the coordinator hashed. One test runs the worker with its child processes.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import re
import shutil
import tempfile
import threading
import time
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence, Set
from pathlib import Path
from typing import Any, ClassVar, cast

import duckdb
import pyarrow as pa
import pytest
from computekit import PARSERS, fixture_adapters, lake_with_one_run
from delegatekit import (
    FANOUT_TEST_CONFIG,
    IDSSE_COPIES,
    IDSSE_SOURCE,
    FakeTime,
    FolderExecutor,
    FolderStore,
    ScriptedExecutor,
    change_input_row,
    delegate_lake,
    delegate_rows,
    entry_of,
    idsse_copies,
    match_keys,
    no_sleep,
    remove_output_rows,
    stage_part,
    units_of,
    write_results,
)
from driverkit import collected_spans
from encryptedkit import LAKE_KEY
from lakekit import CountingConnection, LakeKit, lake_roots
from runkit import NOW, active, save_settings

import lakehouse.runs.run as run_module
from lakehouse.bronze.arrow import read_parquet_bytes, write_parquet_bytes
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.cli import observe_run
from lakehouse.compute import input_key as ik
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import (
    ComputeOutcome,
    ComputeStep,
    ComputeStepGroup,
    Delegation,
    GroupMember,
    MatchBronze,
    SkipReason,
    run_compute,
)
from lakehouse.compute.control import UNBOUNDED
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.compute.registry import DEFAULT_COMPUTE_STEPS, STEP_OUTPUTS
from lakehouse.config.model import DelegateConfig, ModuleId
from lakehouse.delegate import kinds, predict, worker
from lakehouse.delegate import prove as prove_module
from lakehouse.delegate.archive import code_archive
from lakehouse.delegate.bundle import (
    LAYOUT_NUMBER,
    STORED_READS,
    VIEWS_NAME,
    load_lake,
    read_views,
    run_part,
    stored_address,
    stored_columns,
    stored_hashes,
    stored_part,
    view_closure,
)
from lakehouse.delegate.bundle import MANIFEST_NAME as PART_MANIFEST
from lakehouse.delegate.bundle import manifest_bytes as part_manifest
from lakehouse.delegate.bundle import read_manifest as read_part_manifest
from lakehouse.delegate.clean import block
from lakehouse.delegate.compare import compare_card, compare_joined
from lakehouse.delegate.fanout import JobDelegation
from lakehouse.delegate.identity import check_owner, read_lake_id
from lakehouse.delegate.jobs import LAKE_LABEL, STEP_LABEL
from lakehouse.delegate.layout import (
    FANOUT_ROOT,
    OWNER_MARK,
    RESULT_ROOT,
    block_path,
    bundle_prefix,
    code_path,
    fanout_prefix,
    proof_prefix,
    result_under,
    step_slug,
)
from lakehouse.delegate.plan import MatchPlan, Unit, period_facts, plan_step, unit_form
from lakehouse.delegate.ports import (
    ACCOUNT_CAP,
    NO_ANSWER,
    RATE_LIMIT,
    STORAGE_LIMIT,
    TOKEN,
    EndClass,
    Executor,
    JobRequest,
    JobState,
    PortUnavailable,
    StagingStore,
)
from lakehouse.delegate.prove import PROOF_LABEL, lake_rows, prove
from lakehouse.delegate.report import run_job_spend
from lakehouse.delegate.results import (
    MANIFEST_NAME,
    REFUSAL_NAME,
    Refusal,
    UnitResult,
    join,
    read_manifest,
    read_refusal,
    read_rows,
    refusal_bytes,
    refusal_path,
)
from lakehouse.delegate.steps import StepEntry, read_hashes
from lakehouse.delegate.unit import (
    JOB_ID_VARIABLE,
    JobFile,
    JobMatch,
    JobUnit,
    MatchRefused,
    key_process,
    open_lake,
    result_paths,
    run_unit,
)
from lakehouse.ids.keys import match_key
from lakehouse.observability import JobSpend
from lakehouse.runs import history
from lakehouse.runs.checkpoint import CheckpointPolicy, PublishRecord
from lakehouse.runs.memory import peak_rss_mb
from lakehouse.runs.run import RunResult, new_run_id, run_ingestion
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake

STEPS: tuple[ComputeStep | ComputeStepGroup, ...] = (ts.TRACKING_FRAME_METRICS, ts.LINE_BREAKING)
CARD_TABLES = {
    "pitch_control": "pitch_control_values",
    "shape_graphs": "shape_graph_labels",
    "line_breaking": "line_breaking_results",
}


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> LakeKit:
    return delegate_lake(tmp_path_factory)


@pytest.fixture
def working(lake: LakeKit) -> Iterator[WorkingCatalog]:
    with lake.opened("run-delegate") as cat:
        yield cat


def _stale(cat: Any, entry: StepEntry) -> set[tuple[str, int]]:
    """Each stale card of each match, by the planner. Every match of the step must have a plan."""
    plan = plan_step(cat, entry, control=UNBOUNDED, sleep=no_sleep)
    assert plan.no_plan == ()
    return {(card, item.match_key) for item in plan.matches for card in item.stale}


PROVIDERS = ["gradientsports", "idsse", "skillcorner"]


def _first_plans(working: WorkingCatalog, entry: StepEntry) -> dict[str, MatchPlan]:
    """The plan of the match with the lowest key of each provider: the same match for each step."""
    plan = plan_step(working, entry, control=UNBOUNDED, sleep=no_sleep)
    assert plan.no_plan == ()
    first: dict[str, MatchPlan] = {}
    for item in sorted(plan.matches, key=lambda found: found.match_key):
        first.setdefault(item.provider, item)
    assert sorted(first) == PROVIDERS
    return first


class _RecordingWriter:
    """Keeps each output table and match that a step writes; writes nothing."""

    def __init__(self) -> None:
        self._pending: dict[int, list[str]] = {}
        self.writes: set[tuple[str, int]] = set()

    def write_table(self, put: Any, *, match_key: int, **_: Any) -> tuple[str, int]:
        self._pending.setdefault(match_key, []).append(str(put.table))
        return ("written", match_key)

    def swap(self, match_key: int, parts: Any, tables: Any, *, also: Any) -> None:
        self.writes.update((table, match_key) for table in self._pending.pop(match_key, []))
        also()


def _computed(cat: WorkingCatalog, entry: StepEntry) -> tuple[set[tuple[str, int]], dict[str, int]]:
    """What the registered step of the entry computes on the working copy: each card and match that it writes, and
    the number of matches of each card whose result is empty. An error of the step fails the test."""
    writer = _RecordingWriter()
    errors: list[dict[str, Any]] = []

    def record(**kw: Any) -> None:
        errors.append(kw)

    step: Any = dataclasses.replace(cast("Any", entry.registered), writer=writer)
    result: Any = step(cat, run_id="run-delegate", caps=cast("Any", None), now=lambda: NOW, error=record)
    assert errors == []
    outcomes = cast("tuple[ComputeOutcome, ...]", result if isinstance(result, tuple) else (result,))
    cards = {card.output_table: card.step for card in entry.cards}
    written = {(cards[table], match_key) for table, match_key in writer.writes}
    return written, {outcome.step: outcome.empty_matches for outcome in outcomes}


def _copy_key(conn: duckdb.DuckDBPyConnection) -> int:
    return match_keys(conn, "idsse")[IDSSE_COPIES[0]]


# --- T6: the planner finds the cards that the step computes ---------------------------------------------------------

AFTER_A_RUN = "after a run"
ROWS_GONE = "the pitch_control rows of one match are gone"
ROW_CHANGED = "one input row of one match changed"


@pytest.mark.parametrize("case", [AFTER_A_RUN, ROWS_GONE, ROW_CHANGED])
def test_planner_finds_the_stale_cards(working: WorkingCatalog, case: str) -> None:
    """T6: in each case the stale cards of the planner are the cards that the registered step computes on the same
    working copy: the cards that it writes, and the one card of this lake whose result is empty."""
    conn = working.conn
    match = _copy_key(conn)
    (gradientsports,) = match_keys(conn, "gradientsports").values()
    empty = {("shape_graphs", gradientsports)}  # no row, so no key in the lake: stale on each run
    changed: set[tuple[str, int]] = set()
    if case == ROWS_GONE:
        remove_output_rows(conn, CARD_TABLES["pitch_control"], match)
        changed = {("pitch_control", match)}
    elif case == ROW_CHANGED:
        change_input_row(conn, match)
        changed = {(card, match) for card in CARD_TABLES}  # the two frame cards, and line_breaking reads the frames
    for step in STEPS:
        entry = entry_of(step)
        cards = {card.step for card in entry.cards}
        expected = {item for item in changed | empty if item[0] in cards}
        stale = _stale(working, entry)
        assert stale == expected
        written, empties = _computed(working, entry)
        assert written == stale - empty
        assert empties == {card: sum(1 for name, _key in stale & empty if name == card) for card in cards}


# --- T32: one bad match ---------------------------------------------------------------------------------------------


def _error_rows(conn: duckdb.DuckDBPyConnection) -> int:
    present = conn.execute(ik.TABLE_PRESENT_SQL, ["ops_errors"]).fetchone()
    if present is None or not present[0]:
        return 0
    found = conn.execute("SELECT count(*) FROM lake.main.ops_errors").fetchone()
    assert found is not None
    return int(found[0])


def test_planner_one_bad_match(working: WorkingCatalog) -> None:
    """T32: a match whose record keys read raises has no plan. Every other match has its plan, and the planner
    records no error: the loop records the failure when it visits the match."""
    conn = working.conn
    bad = _copy_key(conn)
    before = _error_rows(conn)

    def fail(sql: str, params: Any) -> Exception | None:
        return ValueError("a broken pointer") if sql == ik.MATCH_RECORD_KEYS_SQL and params == [bad] else None

    cat: Any = type("_Cat", (), {"conn": CountingConnection(conn, fail), "storage": working.storage})()
    for step in STEPS:
        entry = entry_of(step)
        whole = plan_step(working, entry, control=UNBOUNDED, sleep=no_sleep)
        found = plan_step(cat, entry, control=UNBOUNDED, sleep=no_sleep)
        assert found.no_plan == (bad,)
        assert {item.match_key for item in found.matches} == {item.match_key for item in whole.matches} - {bad}
        assert len(found.matches) == 4
    assert _error_rows(conn) == before


# --- decision 31: the lake can serve a match ----------------------------------------------------------------------


def test_delegate_lake_can_serve_a_match(working: WorkingCatalog) -> None:
    """Decision 31: the lake has three IDSSE matches with equal rows, each with two periods and the unit form
    `period`, and the run wrote rows of the three cards for each of them. With equal player rows the first canary of
    a fan-out is the match with the smallest key (Task 9), and two matches are left to be served."""
    conn = working.conn
    keys = match_keys(conn, "idsse")
    assert sorted(keys) == sorted((IDSSE_SOURCE, *IDSSE_COPIES))
    assert {table for _step, table in STEP_OUTPUTS} >= set(CARD_TABLES.values())
    for table in CARD_TABLES.values():
        rows = dict(
            conn.execute(
                f"SELECT canonical_match_key, count(*) FROM lake.main.{table} GROUP BY 1"  # noqa: S608 - test constants
            ).fetchall()
        )
        counts = {int(rows.get(key, 0)) for key in keys.values()}
        assert len(counts) == 1 and counts != {0}, (table, rows)  # equal copies, and each has rows
    for step in STEPS:
        entry = entry_of(step)
        plans = {item.match_key: item for item in plan_step(working, entry, control=UNBOUNDED, sleep=no_sleep).matches}
        shapes: set[tuple[tuple[str, int], ...]] = set()
        for key in keys.values():
            facts = period_facts(conn, plans[key])
            assert [item.period for item in facts] == [1, 2]
            assert unit_form(entry, "idsse", facts) == "period"
            stale = dataclasses.replace(plans[key], stale=tuple(card.step for card in entry.cards))
            units = units_of(conn, entry, stale)
            # The actions of the fixture are all in period 1, and a period with no action gets no line_breaking unit.
            assert [unit.name for unit in units] == (["p1"] if entry.step == "line_breaking" else ["p1", "p2"])
            shapes.add(tuple((unit.name, unit.player_rows) for unit in units))
        assert len(shapes) == 1  # equal player rows: the tie of the first canary goes to the smallest match key


# --- the bundle (plan Task 6) --------------------------------------------------------------------------------------

#: The views under the stored reads of this lake, in creation order, and the number of their base tables.
STORED_VIEWS = [
    "stg_idsse__tracking_players",
    "stg_skillcorner__tracking_players",
    "stg_gradientsports__tracking_players",
    "tracking_cross_provider",
    "fct_tracking_frames",
    "fct_tracking_ball",
    "fct_match_params",
    "fct_roster_gk",
]
STORED_TABLE_COUNT = 15
_ZONE = re.compile(r"[A-Za-z0-9_/+-]+")


def test_closure_of_the_frame_reads(working: WorkingCatalog) -> None:
    """T14: no read of a step reaches an output table of a step. A stored part with such a table would change when a
    step writes, and the hashes that a fan-out keeps for its layer would be wrong after the first write."""
    conn = working.conn
    outputs = {table for _step, table in STEP_OUTPUTS}
    assert outputs >= {*CARD_TABLES.values(), "spadl_actions"}
    frames = view_closure(conn, FRAME_INPUT_READS)
    assert not outputs & set(frames.tables)
    actions = view_closure(conn, (ik.ACTIONS_INPUT_READ,))
    assert CARD_TABLES["line_breaking"] not in actions.tables
    assert actions.tables == ("spadl_actions",)  # the output of layer 0, which `line_breaking` reads in layer 2
    home = view_closure(conn, (ik.HOME_TEAM_READ,))
    assert not {CARD_TABLES["pitch_control"], CARD_TABLES["shape_graphs"]} & set(home.tables)
    # the stored reads of this lake: the home team read adds no table to the four frame reads
    stored = view_closure(conn, STORED_READS)
    assert stored == frames
    assert [name for name, _text in stored.views] == STORED_VIEWS
    assert len(stored.tables) == STORED_TABLE_COUNT
    assert [table for table in stored.tables if table not in stored_columns(stored)] == ["ops_canonical_pointers"]
    for provider in ("gradientsports", "idsse", "skillcorner"):
        assert {f"{provider}_tracking_players", f"{provider}_tracking_frames"} <= set(stored.tables)
    # The control: when a view under a frame read names an output table, the closure shows that table. The change
    # is in the working copy of this test only.
    conn.execute(
        "CREATE OR REPLACE VIEW lake.main.fct_roster_gk AS SELECT canonical_match_key, "
        "frame AS canonical_team_key, frame AS canonical_player_key FROM lake.main.pitch_control_values"
    )
    assert CARD_TABLES["pitch_control"] in view_closure(conn, FRAME_INPUT_READS).tables


def test_key_from_a_bundle_equals_the_lake_key(working: WorkingCatalog) -> None:
    """T9: for one match of each provider and for each step, a lake that is made from the bytes of the bundle gives
    the record keys, the read hashes and the keys that the source lake gives. The two steps give one stored address
    for a match."""
    conn = working.conn
    stored = view_closure(conn, STORED_READS)
    columns = stored_columns(stored)
    zone = conn.execute("SELECT current_setting('TimeZone')").fetchone()
    assert zone is not None and _ZONE.fullmatch(str(zone[0]))
    addresses: dict[str, set[tuple[int, str]]] = {}
    checked_pairs: set[tuple[str, str]] = set()
    for step in STEPS:
        entry = entry_of(step)
        # the match with the lowest key of each provider: the same match for the two steps
        for provider, item in _first_plans(working, entry).items():
            where = (entry.step, provider)
            files = [*stored_part(conn, item, stored), *run_part(conn, entry, [item], stored)]
            assert sum(found.rows for found, _data in files if found.table.startswith(provider)) > 0, where
            views = read_views(next(data for found, data in files if found.path == VIEWS_NAME))
            copy = duckdb.connect()
            try:
                copy.execute(f"SET TimeZone = '{zone[0]}'")
                load_lake(copy, [(found, data) for found, data in files if found.table], views)
                record_keys = ik.match_record_keys(copy, item.match_key)
                hashes = read_hashes(copy, entry, item.match_key, provider, record_keys)
            finally:
                copy.close()
            assert record_keys == item.record_keys, where
            assert hashes == dict(item.hashes), where
            assert entry.keys(hashes) == dict(item.keys), where
            address = stored_address(stored_hashes(conn, item), columns)
            addresses.setdefault(provider, set()).add((item.match_key, address))
            checked_pairs.add(where)
    assert len(checked_pairs) == 6
    # one match of each provider, and one address for the two steps of that match
    assert {provider: len(found) for provider, found in addresses.items()} == {
        "gradientsports": 1,
        "idsse": 1,
        "skillcorner": 1,
    }
    assert len({address for found in addresses.values() for _match, address in found}) == 3


# --- the unit and the worker (plan Task 8) --------------------------------------------------------------------------

CODE = "code-e2e"
RUN = "run-delegate"
GIB = 2**30
FRAME_STEP = "pitch_control+shape_graphs"
#: The units of the first match of each provider, with every card stale (the facts of `delegate_lake`: the actions of
#: the IDSSE and the SkillCorner match are all in period 1, and the one action of the Gradient Sports match is in
#: period 2; a period with no action gets no `line_breaking` unit).
UNIT_NAMES = {
    (FRAME_STEP, "gradientsports"): ["p1", "p2"],
    (FRAME_STEP, "idsse"): ["p1", "p2"],
    (FRAME_STEP, "skillcorner"): ["p1", "p2"],
    ("line_breaking", "gradientsports"): ["p2"],
    ("line_breaking", "idsse"): ["p1"],
    ("line_breaking", "skillcorner"): ["p1"],
}
#: The rows of each card that the run of the lake wrote for those matches: what the units must give.
STEP_ROWS = {
    ("gradientsports", "pitch_control"): 8,
    ("gradientsports", "shape_graphs"): 0,
    ("gradientsports", "line_breaking"): 1,
    ("idsse", "pitch_control"): 1100,
    ("idsse", "shape_graphs"): 2000,
    ("idsse", "line_breaking"): 49,
    ("skillcorner", "pitch_control"): 234,
    ("skillcorner", "shape_graphs"): 2340,
    ("skillcorner", "line_breaking"): 26,
}


def _zone(conn: duckdb.DuckDBPyConnection) -> str:
    found = conn.execute("SELECT current_setting('TimeZone')").fetchone()
    assert found is not None and _ZONE.fullmatch(str(found[0]))
    return str(found[0])


@dataclasses.dataclass(frozen=True)
class _Staged:
    """The staged input of one step for some matches. Each card of each match is stale, so each match has the units
    of its form. `<root>/in` is the mount of a job, and `<root>/out` is its output folder."""

    store: FolderStore
    entry: StepEntry
    zone: str
    matches: Mapping[int, JobMatch]
    units: Mapping[int, tuple[Unit, ...]]

    @property
    def in_dir(self) -> Path:
        return self.store.root / "in"

    @property
    def out_dir(self) -> Path:
        return self.store.root / "out"

    @property
    def run_part(self) -> str:
        return fanout_prefix(RUN, self.entry.step)

    def job(self, units: Sequence[Unit], **changes: Any) -> JobFile:
        """The job file of some units, with the entry of each of their matches."""
        fields: dict[str, Any] = {
            "code_id": CODE,
            "step": self.entry.step,
            "time_zone": self.zone,
            "run_part": self.run_part,
            "result_root": RESULT_ROOT,
            "matches": tuple(self.matches[key] for key in sorted({unit.match_key for unit in units})),
            "units": tuple(
                JobUnit(
                    match_key=unit.match_key,
                    period=unit.period,
                    cards=unit.cards,
                    player_rows=unit.player_rows,
                    attempt=1,
                )
                for unit in units
            ),
        }
        return JobFile(**{**fields, **changes})

    def copy(self, root: Path) -> _Staged:
        """The same staged input in another folder, which a test can change."""
        shutil.copytree(self.store.root, root)
        return dataclasses.replace(self, store=FolderStore(root))

    def written(self) -> list[str]:
        """The store path of each file of the output folder."""
        root = self.store.root
        return sorted(file.relative_to(root).as_posix() for file in self.out_dir.rglob("*") if file.is_file())


def _staged(root: Path, working: WorkingCatalog, entry: StepEntry, plans: Sequence[MatchPlan]) -> _Staged:
    """Stage the bundle of the matches of `plans` for one fan-out of `entry`, as the coordinator does: the stored
    part of each match under its address, and one run part."""
    conn = working.conn
    stored = view_closure(conn, STORED_READS)
    columns = stored_columns(stored)
    store = FolderStore(root)
    cards = tuple(card.step for card in entry.cards)
    matches: dict[int, JobMatch] = {}
    units: dict[int, tuple[Unit, ...]] = {}
    for plan in plans:
        address = stored_address(stored_hashes(conn, plan), columns)
        stage_part(store, bundle_prefix(plan.match_key, address), list(stored_part(conn, plan, stored)))
        units[plan.match_key] = units_of(conn, entry, dataclasses.replace(plan, stale=cards))
        matches[plan.match_key] = JobMatch(
            match_key=plan.match_key,
            provider=plan.provider,
            address=address,
            player_rows=sum(item.player_rows for item in period_facts(conn, plan)),
            keys=dict(plan.keys),
        )
    stage_part(store, fanout_prefix(RUN, entry.step), list(run_part(conn, entry, plans, stored)))
    return _Staged(store, entry, _zone(conn), matches, units)


def _unit_results(staged: _Staged, jobs: Sequence[JobFile], match_key: int, card: str) -> list[UnitResult]:
    """The result of each unit of a match for one card, as the jobs wrote it, with its rows."""
    found: list[UnitResult] = []
    for job in jobs:
        for job_unit in job.units_of(match_key):
            if card not in job_unit.cards:
                continue
            manifest = read_manifest(
                staged.store, result_paths(job, job_unit, MANIFEST_NAME)[job_unit.cards.index(card)]
            )
            rows = read_rows(staged.store, manifest) if manifest.outcome == "rows" else None
            found.append(UnitResult(unit=job.unit_of(job_unit), card=card, manifest=manifest, rows=rows))
    return found


def _rows_equal_the_step(
    conn: duckdb.DuckDBPyConnection, staged: _Staged, jobs: Sequence[JobFile], plan: MatchPlan, card: GroupMember
) -> int:
    """Hold that the units of a match give, for one card, the rows that the step wrote to the lake: the join of the
    units has the coordinator's key, and the comparison passes with the tolerance 0.0. A card with no row in the lake
    must be empty in each unit. It gives the number of rows in the lake."""
    where = (plan.provider, card.step)
    local = lake_rows(conn, card, plan.match_key)
    units = _unit_results(staged, jobs, plan.match_key, card.step)
    assert [unit.unit.name for unit in units] == [unit.name for unit in staged.units[plan.match_key]], where
    joined = join(units, plan.keys[card.step], card.schema)
    if local.num_rows == 0:
        assert joined is SkipReason.EMPTY, where
        return 0
    assert isinstance(joined, MatchBronze), where
    assert (joined.source_hash, joined.data.num_rows) == (plan.keys[card.step], local.num_rows), where
    found = compare_card(MatchBronze(local, plan.keys[card.step]), units, card.schema)
    assert (found.passed, found.covers, found.largest_difference, found.reason) == (True, True, 0.0, ""), where
    return local.num_rows


def test_period_units_equal_the_local_step(
    working: WorkingCatalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T8: for one match of each provider and for each step, the joined rows of the period units equal the rows that
    the step wrote to the lake, with the tolerance 0.0, for the three cards. The IDSSE and the SkillCorner match have
    a period with no action, which has no `line_breaking` unit. The two units of the IDSSE match run in two jobs."""
    conn = working.conn
    names: dict[tuple[str, str], list[str]] = {}
    rows: dict[tuple[str, str], int] = {}
    for step in STEPS:
        entry = entry_of(step)
        plans = _first_plans(working, entry)
        staged = _staged(tmp_path / step_slug(entry.step), working, entry, list(plans.values()))
        every = [unit for plan in plans.values() for unit in staged.units[plan.match_key]]
        assert all(unit.period is not None for unit in every)  # each match of this lake has the period form
        # the second unit of the IDSSE match is alone in a second job
        alone = list(staged.units[plans["idsse"].match_key][1:])
        parts = [[unit for unit in every if unit not in alone], alone]
        jobs = {f"job-{number}": staged.job(units) for number, units in enumerate(parts, 1) if units}
        for name, job in jobs.items():
            monkeypatch.setenv(JOB_ID_VARIABLE, name)
            for unit in job.units:
                run_unit(job, job.unit_of(unit), in_dir=staged.in_dir, out_dir=staged.out_dir, attempt=unit.attempt)
        for provider, plan in plans.items():
            names[(entry.step, provider)] = [unit.name for unit in staged.units[plan.match_key]]
            for card in entry.cards:
                rows[(provider, card.step)] = _rows_equal_the_step(conn, staged, list(jobs.values()), plan, card)
        if alone:
            first_card = entry.cards[0].step
            results = _unit_results(staged, list(jobs.values()), plans["idsse"].match_key, first_card)
            assert [unit.manifest.job_id for unit in results] == ["job-1", "job-2"]
    assert names == UNIT_NAMES
    assert rows == STEP_ROWS


def _flip(data: bytes) -> bytes:
    """`data` with one changed bit in its middle byte."""
    middle = len(data) // 2
    return data[:middle] + bytes([data[middle] ^ 1]) + data[middle + 1 :]


def _replace(store: FolderStore, prefix: str, path: str, change: Callable[[bytes], bytes]) -> None:
    """Change one file of a staged part, and give the manifest of the part the size and the SHA-256 of the new bytes.
    So the part is whole, and it is not the part that the coordinator hashed."""
    entries = list(read_part_manifest(store.read(prefix + PART_MANIFEST)))
    (index,) = [number for number, found in enumerate(entries) if found.path == path]
    data = change(store.read(prefix + path))
    rows = read_parquet_bytes(data).num_rows if path.endswith(".parquet") else entries[index].rows
    entries[index] = dataclasses.replace(
        entries[index], rows=rows, size=len(data), sha256=hashlib.sha256(data).hexdigest()
    )
    store.put(prefix + path, data)
    store.put(prefix + PART_MANIFEST, part_manifest(entries))


def _drop_a_row(data: bytes) -> bytes:
    table = read_parquet_bytes(data)
    assert table.num_rows > 1
    return write_parquet_bytes(table.slice(1))


def _no_row_view(name: str) -> Callable[[bytes], bytes]:
    """A change of the view file: the view `name` gives no row. Its text keeps the form that the lake of a job runs."""

    def change(data: bytes) -> bytes:
        views = dict(read_views(data))
        head = f"CREATE VIEW {name} AS "
        assert views[name].startswith(head)
        body = views[name][len(head) :].rstrip().removesuffix(";")
        views[name] = f"{head}SELECT * FROM ({body}) AS changed LIMIT 0"  # noqa: S608 - the text of the view
        document = {"layout": LAYOUT_NUMBER, "views": [{"name": found, "sql": text} for found, text in views.items()]}
        return json.dumps(document, separators=(",", ":")).encode()

    return change


def _main(staged: _Staged, job: JobFile) -> int:
    """Run the worker on one job file of the staged input, with its child processes. The limits are options: a test
    host has no cgroup of a job."""
    name = "jobs/1.json"
    staged.store.put(staged.run_part + name, job.model_dump_json().encode())
    return worker.main(
        [
            "--in",
            str(staged.in_dir),
            "--out",
            str(staged.out_dir),
            "--cores",
            "2",
            "--memory-bytes",
            str(16 * GIB),
            "--write-check-wait-seconds",
            "0",
            staged.run_part.removeprefix("in/") + name,
        ]
    )


def test_key_check_refuses(working: WorkingCatalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T9: the key check of a match gives the keys of the plan for the staged input, and a refusal for one changed
    byte in a file, one dropped row, one changed view definition and another version of a library of the key. No
    unit runs for a refused match. The connection of a unit has the `TimeZone` of the job file."""
    job_name = "job-keys"
    monkeypatch.setenv(JOB_ID_VARIABLE, job_name)
    entry = entry_of(ts.TRACKING_FRAME_METRICS)
    plan = _first_plans(working, entry)["idsse"]
    base = _staged(tmp_path / "base", working, entry, [plan])
    match = base.matches[plan.match_key]
    units = base.units[plan.match_key]
    stored = bundle_prefix(plan.match_key, match.address)
    players = "tables/idsse_tracking_players/p1.parquet"
    assert set(plan.keys) == {"pitch_control", "shape_graphs"}

    def check(staged: _Staged) -> Mapping[str, str] | Refusal:
        return key_process(staged.job(units), plan.match_key, in_dir=staged.in_dir)

    def refused(found: object, reason: str) -> Refusal:
        assert isinstance(found, Refusal)
        assert (found.code_id, found.match_key, found.job_id, found.reason) == (CODE, plan.match_key, job_name, reason)
        return found

    def other_keys(found: object) -> None:
        """A refusal for the key, with another key than the expected one for each card."""
        keys = refused(found, "key").keys
        assert set(keys) == set(plan.keys)
        assert all(keys[card] != plan.keys[card] for card in keys)

    # the control: the staged input gives the keys of the plan
    assert check(base) == dict(plan.keys)
    # one changed byte in a file: the read raises, and the match is refused for its input
    changed = base.copy(tmp_path / "byte")
    changed.store.put(stored + players, _flip(changed.store.read(stored + players)))
    assert refused(check(changed), "input").keys == {}
    # one dropped row, in a part that is whole
    dropped = base.copy(tmp_path / "row")
    _replace(dropped.store, stored, players, _drop_a_row)
    other_keys(check(dropped))
    # one changed view definition
    view = base.copy(tmp_path / "view")
    _replace(view.store, base.run_part, VIEWS_NAME, _no_row_view("fct_tracking_frames"))
    other_keys(check(view))
    # another version of a library of the key
    versions = ik.library_versions

    def other_versions(dists: Sequence[str]) -> str:
        return re.sub(r"==[^;]+", "==0.0.0", versions(dists), count=1)

    with monkeypatch.context() as patch:
        patch.setattr(ik, "library_versions", other_versions)
        other_keys(check(base))
    assert check(base) == dict(plan.keys)
    # a unit of the changed input refuses the match, and it writes nothing
    job = changed.job(units)
    with pytest.raises(MatchRefused) as raised:
        run_unit(job, units[0], in_dir=changed.in_dir, out_dir=changed.out_dir, attempt=1)
    refused(raised.value.refusal, "input")
    assert changed.written() == []
    # the worker: the key check refuses, no unit runs, and each unit of the match has the refusal where its result
    # would be
    assert _main(changed, job) == 0
    paths = sorted(path for unit in job.units for path in result_paths(job, unit, REFUSAL_NAME))
    assert changed.written() == paths
    assert len(paths) == 4  # two units with two cards
    for path in paths:
        refused(read_refusal(changed.store, path), "input")
    # the connection of a unit has the time zone of the job file
    for zone in (base.zone, "Pacific/Auckland"):
        conn = open_lake(
            base.job(units, time_zone=zone), match, 1, in_dir=base.in_dir, gate=threading.BoundedSemaphore(1)
        )
        try:
            assert _zone(conn) == zone
        finally:
            conn.close()


def test_worker_computes_a_job_in_child_processes(
    working: WorkingCatalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The worker with its real child processes: the key check of a match, then its two period units, each in a
    process of its own with one thread. The job ends with the exit code 0, it writes the rows and the manifest of each
    card of each unit and no other file, and the joined rows equal the rows of the step with the tolerance 0.0."""
    job_name = "job-processes"
    monkeypatch.setenv(JOB_ID_VARIABLE, job_name)
    entry = entry_of(ts.TRACKING_FRAME_METRICS)
    plan = _first_plans(working, entry)["idsse"]
    staged = _staged(tmp_path / "staged", working, entry, [plan])
    job = staged.job(staged.units[plan.match_key])
    assert [unit.period for unit in job.units] == [1, 2]
    assert _main(staged, job) == 0
    manifests = sorted(path for unit in job.units for path in result_paths(job, unit, MANIFEST_NAME))
    assert staged.written() == sorted(
        [*manifests, *(path.replace(MANIFEST_NAME, "rows.parquet") for path in manifests)]
    )
    for card in entry.cards:
        assert _rows_equal_the_step(working.conn, staged, [job], plan, card) == STEP_ROWS[("idsse", card.step)]
        results = _unit_results(staged, [job], plan.match_key, card.step)
        assert {unit.manifest.job_id for unit in results} == {job_name}


# --- a fan-out with real jobs (plan Task 9 Part C and Task 10; tests T1, T28, T29, T41) -----------------------------
#
# The two ports have their folder forms: the staging store is a folder, and a job is one child process that runs the
# worker of the tree. A fan-out waits 30 s between two polls; a test waits 0.2 s at most. A phase with real jobs takes
# minutes on a test host. So the tests of one scenario share one phase: a fixture of the module scope runs it on its
# own working copy, which it does not publish, and keeps plain data of what the phase left.

LINE_BREAKING = "line_breaking"
LOCAL_RUN = "run-local"
SECOND_RUN = "run-delegate-2"
#: The item kinds that a served visit must have as the local visit of the same match has them (spec D17, test T28).
COMPARED_KINDS = ("input", "excluded", "rejected")


def _short_wait(seconds: float) -> None:
    time.sleep(min(seconds, 0.2))


def _cards() -> dict[str, GroupMember]:
    """Each card of the two steps, by its name."""
    return {card.step: card for step in STEPS for card in entry_of(step).cards}


def _plan_keys(working: WorkingCatalog) -> dict[tuple[str, int], str]:
    """The key of each card of each match, as the coordinator computes it on the working copy."""
    keys: dict[tuple[str, int], str] = {}
    for step in STEPS:
        plan = plan_step(working, entry_of(step), control=UNBOUNDED, sleep=no_sleep)
        assert plan.no_plan == ()
        keys.update({(card, item.match_key): key for item in plan.matches for card, key in item.keys.items()})
    return keys


@dataclasses.dataclass(frozen=True)
class _Phase:
    """What one compute phase left: the recorded errors, the outcome of each card, the rows that a drain makes of its
    spans (the four delegate tables, `ops_card_matches` and `ops_card_counts`), and the launch requests."""

    errors: Sequence[Mapping[str, Any]]
    outcomes: Mapping[str, ComputeOutcome]
    rows: Mapping[str, Sequence[Mapping[str, Any]]]
    requests: Sequence[JobRequest] = ()

    def sources(self) -> dict[tuple[int, str], tuple[str, str | None]]:
        """The source and the reason of each card of each match that has a source row."""
        return {
            (row["match_key"], row["card"]): (row["source"], row["reason"]) for row in self.rows["ops_delegate_matches"]
        }

    def jobs(self) -> list[tuple[str, str | None]]:
        """The kind and the end class of each job row: the rows of one job together, its `launched` row first."""
        rows = sorted(self.rows["ops_delegate_jobs"], key=lambda row: (row["job_id"], row["row_kind"] != "launched"))
        return [(row["row_kind"], row["end_class"]) for row in rows]

    def end_states(self) -> list[str]:
        """The end state of each fan-out, in the order of the openings."""
        return [row["end_state"] for row in sorted(self.rows["ops_delegate_fanouts"], key=lambda row: row["opened_at"])]

    def units(self, match_key: int) -> list[tuple[str, int | None, str, str | None]]:
        """The card, the period, the outcome and the error class of each unit row of a match."""
        found = [
            (row["card"], row["period"], row["outcome"], row["error_type"])
            for row in self.rows["ops_delegate_units"]
            if row["match_key"] == match_key
        ]
        return sorted(found, key=lambda unit: (unit[0], -1 if unit[1] is None else unit[1]))

    def visits(self) -> dict[tuple[str, int], tuple[str, int]]:
        """The outcome and the rows of each card of each match that a visit of the loop settled."""
        return {(row["card"], row["match_key"]): (row["outcome"], row["rows"]) for row in self.rows["ops_card_matches"]}

    def counts(self, of_matches: Collection[int], *kinds: str) -> dict[tuple[str, int, str, str], int]:
        """The items of each count of the visits of the matches, by the card, the match, the kind and the reason.
        With no kind it gives each kind."""
        found: dict[tuple[str, int, str, str], int] = {}
        for row in self.rows["ops_card_counts"]:
            if row["match_key"] in of_matches and (not kinds or row["kind"] in kinds):
                key = (row["card"], row["match_key"], row["kind"], row["reason"])
                found[key] = found.get(key, 0) + int(row["items"])
        return found

    def told(self, kind: str) -> list[str]:
        """The message of each recorded error of one kind."""
        return [str(error["message"]) for error in self.errors if error["kind"] == kind]


def _phase_of(
    cat: WorkingCatalog,
    steps: Sequence[ComputeStep | ComputeStepGroup],
    delegation: Delegation | None,
    run_id: str = RUN,
) -> _Phase:
    """Run the compute layers of `steps` on the working copy, and keep what the phase left."""
    errors: list[dict[str, Any]] = []

    def record(**told: Any) -> None:
        errors.append(told)

    outcomes: dict[str, ComputeOutcome] = {}
    with collected_spans() as spans:
        for layer in sorted({step.layer for step in steps}):
            result = run_compute(
                cat,
                run_id=run_id,
                caps=cast("Any", None),
                now=lambda: NOW,
                steps=steps,
                layer=layer,
                error=cast("Any", record),
                delegation=delegation,
            )
            outcomes.update({outcome.step: outcome for outcome in result.outcomes})
    return _Phase(errors, outcomes, delegate_rows(spans, run_id, visits=True))


def _delegated(
    lake: LakeKit,
    cat: WorkingCatalog,
    store: FolderStore,
    *,
    steps: Sequence[ComputeStep | ComputeStepGroup] = STEPS,
    run_id: str = RUN,
    **executor: Any,
) -> _Phase:
    """Run the compute layers of `steps` on the working copy, with a fan-out of real jobs for each step. `executor`
    has options of the folder executor."""
    with FolderExecutor(store, **executor) as jobs:
        delegation = JobDelegation(FANOUT_TEST_CONFIG, lake.storage, lambda: (jobs, store), sleep=_short_wait)
        phase = _phase_of(cat, steps, delegation, run_id)
        return dataclasses.replace(phase, requests=tuple(jobs.requests))


def _source_hashes(conn: duckdb.DuckDBPyConnection, card: GroupMember, match_key: int) -> list[str]:
    """The distinct `_source_hash` of the rows of one card of one match in the lake."""
    sql = f"SELECT DISTINCT _source_hash FROM lake.main.{card.output_table} WHERE canonical_match_key = ?"  # noqa: S608
    return [str(found) for (found,) in conn.execute(sql, [match_key]).fetchall()]


def _unit_counts(store: FolderStore, of_matches: Collection[int]) -> dict[tuple[str, int, str, str], int]:
    """The sum over the units of each item count of each card of the matches, from the manifests in the store."""
    found: dict[tuple[str, int, str, str], int] = {}
    for item in store.list(RESULT_ROOT):
        if item.path.rsplit("/", 1)[-1] != MANIFEST_NAME:
            continue
        manifest = read_manifest(store, item.path)
        if manifest.match_key in of_matches:
            for count in manifest.counts:
                key = (manifest.card, manifest.match_key, count.kind, count.reason)
                found[key] = found.get(key, 0) + count.items
    return found


@dataclasses.dataclass(frozen=True)
class _Served:
    """What the scenario of test T1 left. `idsse` has the three IDSSE matches, the first canary first. `before`,
    `after` and `hashes` have the rows of each card of each IDSSE match before the removal and after the phase, and
    the `_source_hash` values after the phase. `local` is a local phase of the same matches on a second working copy.
    `unit_counts` has the sums over the units of the two served matches."""

    idsse: Sequence[int]
    gradientsports: int
    keys: Mapping[tuple[str, int], str]
    before: Mapping[tuple[str, int], pa.Table]
    after: Mapping[tuple[str, int], pa.Table]
    hashes: Mapping[tuple[str, int], Sequence[str]]
    phase: _Phase
    local: _Phase
    unit_counts: Mapping[tuple[str, int, str, str], int]


@pytest.fixture(scope="module")
def served(lake: LakeKit, tmp_path_factory: pytest.TempPathFactory) -> _Served:
    """One delegated compute phase on a working copy whose output rows of the three IDSSE matches are gone, and a
    local phase of the same matches on a second working copy."""
    cards = _cards()
    store = FolderStore(tmp_path_factory.mktemp("served") / "bucket")
    cat = lake.catalog(run_id=RUN)
    try:
        conn = cat.conn
        idsse = sorted(match_keys(conn, "idsse").values())
        (gradientsports,) = match_keys(conn, "gradientsports").values()
        places = [(name, key) for name in cards for key in idsse]
        before = {(name, key): lake_rows(conn, cards[name], key) for name, key in places}
        for name, key in places:
            remove_output_rows(conn, cards[name].output_table, key)
        keys = _plan_keys(cat)
        phase = _delegated(lake, cat, store)
        after = {(name, key): lake_rows(conn, cards[name], key) for name, key in places}
        hashes = {(name, key): _source_hashes(conn, cards[name], key) for name, key in places}
    finally:
        cat.close()
    cat = lake.catalog(run_id=LOCAL_RUN)
    try:
        for name, key in places:
            remove_output_rows(cat.conn, cards[name].output_table, key)
        local = _phase_of(cat, STEPS, None, LOCAL_RUN)
    finally:
        cat.close()
    return _Served(idsse, gradientsports, keys, before, after, hashes, phase, local, _unit_counts(store, idsse[1:]))


def test_a_worker_result_is_served_and_stored(served: _Served) -> None:
    """T1: the output rows of the three IDSSE matches are gone. One delegated compute phase gives the three matches
    to jobs. The first canary is computed by the run too and compared. The other two matches are served: the run
    writes the rows of the jobs and computes nothing. The lake then holds the rows of the three cards that it held
    before, by the rule of spec D9 with the tolerance 0.0 (one CPU model), with the coordinator's key as
    `_source_hash`. The break: a served match with other rows than the local step gives, or with a key that makes
    the next run compute it again."""
    cards = _cards()
    canary, *others = served.idsse
    phase = served.phase
    assert phase.errors == []
    sources = phase.sources()
    # A fact of this lake: the Gradient Sports match gives no `shape_graphs` row, so that card is stale on each run.
    # The match is the first canary of its provider, and no other match waits for its units. So the close of the
    # fan-out can come before its results: the match is then local with the reason of an active unit (decision 5).
    assert sources.pop((served.gradientsports, "shape_graphs")) in {("compared", None), ("local", "wait_limit")}
    assert sources == {
        **{(canary, name): ("compared", None) for name in cards},
        **{(key, name): ("served", None) for key in others for name in cards},
    }
    assert phase.end_states() == ["complete", "complete"]
    # One job for each step. A job that still runs at the close of its fan-out has no `ended` row in this phase.
    jobs = phase.jobs()
    assert [kind for kind, _ in jobs].count("launched") == 2 == len(phase.requests)
    assert {end for kind, end in jobs if kind == "ended"} <= {"completed"}
    assert {name: (phase.outcomes[name].rows, phase.outcomes[name].failed_matches) for name in cards} == {
        name: (3 * STEP_ROWS[("idsse", name)], 0) for name in cards
    }
    for (name, key), rows in served.before.items():
        card = cards[name]
        assert rows.num_rows == STEP_ROWS[("idsse", name)]
        found = compare_joined(rows, served.after[(name, key)], card.schema, origin="the first run gave")
        assert (found.covers, found.largest_difference, found.reason) == (True, 0.0, ""), (name, key)
        assert served.hashes[(name, key)] == [served.keys[(name, key)]], (name, key)
    # A served visit computes nothing: the loop has the rows of the jobs.
    visits = phase.visits()
    assert {place: visits[place] for place in visits if place[1] in others} == {
        (name, key): ("written", STEP_ROWS[("idsse", name)]) for name in cards for key in others
    }


def test_counts_of_a_served_match(served: _Served) -> None:
    """T28: the item counts of a served visit are the sums over the units of the match. For each card, the `input`,
    the `excluded` and the `rejected` counts equal those of the local visit of the same match. The `warning` count
    has the sum over the units too: the fan-out makes no difference between the kinds. The break: a served night
    whose share of rejected items is not the share of a local night."""
    others = served.idsse[1:]
    of_served = served.phase.counts(others, *COMPARED_KINDS)
    with_input = {(card, key) for card, key, kind, _reason in of_served if kind == "input"}
    assert with_input == {(card, key) for card in _cards() for key in others}  # each card counts its input
    assert of_served == served.local.counts(others, *COMPARED_KINDS)
    assert served.phase.counts(others) == served.unit_counts


# --- an empty unit and a unit that raises (tests T29, T41) ---------------------------------------------------------

ACTIONS_TABLE = "lake.main.spadl_actions"
#: The seconds that the case of T41 adds to each action of period 1: the first action is then after the floor of the
#: time base, and the guard of `line_breaking` raises `TimeBaseError` for the period.
CLOCK_SHIFT_SECONDS = 10_000


def _changed_actions(cat: WorkingCatalog) -> list[int]:
    """Give a working copy the input of the cases of T29 and T41, and remove the `line_breaking` rows of the three
    IDSSE matches. It gives the three match keys: the first canary, the match with no action that has a time, and the
    match whose actions of period 1 are after the floor of the time base. The actions of an IDSSE match of this lake
    are all in period 1, so each match has one `line_breaking` unit."""
    conn = cat.conn
    idsse = sorted(match_keys(conn, "idsse").values())
    _canary, empty, raising = idsse
    for key in idsse:
        remove_output_rows(conn, _cards()[LINE_BREAKING].output_table, key)
    changes = [
        (f"UPDATE {ACTIONS_TABLE} SET time_seconds = NULL WHERE canonical_match_key = ?", [empty]),  # noqa: S608
        (
            f"UPDATE {ACTIONS_TABLE} SET time_seconds = time_seconds + ? "  # noqa: S608 - a constant table name
            "WHERE canonical_match_key = ? AND period_id = 1",
            [CLOCK_SHIFT_SECONDS, raising],
        ),
    ]
    for sql, params in changes:
        changed = conn.execute(sql, params).fetchone()
        assert changed is not None and int(changed[0]) > 0, f"{sql} reached {changed} rows"
    return idsse


def _line_breaking_rows(conn: duckdb.DuckDBPyConnection, of_matches: Sequence[int]) -> dict[int, int]:
    """The number of `line_breaking` rows of each match in the lake."""
    card = _cards()[LINE_BREAKING]
    return {key: lake_rows(conn, card, key).num_rows for key in of_matches}


@dataclasses.dataclass(frozen=True)
class _Cases:
    """What the two phases of the cases left. `first` is a delegated `line_breaking` phase on the changed input.
    `second` is the same phase on a second working copy with the same input and the same staging folder. `rows` and
    `again` have the number of `line_breaking` rows of each match after the two phases."""

    canary: int
    empty: int
    raising: int
    first: _Phase
    second: _Phase
    rows: Mapping[int, int]
    again: Mapping[int, int]


@pytest.fixture(scope="module")
def cases(lake: LakeKit, tmp_path_factory: pytest.TempPathFactory) -> _Cases:
    store = FolderStore(tmp_path_factory.mktemp("cases") / "bucket")
    phases: list[_Phase] = []
    rows: list[dict[int, int]] = []
    idsse: list[int] = []
    for run_id in (RUN, SECOND_RUN):
        cat = lake.catalog(run_id=run_id)
        try:
            idsse = _changed_actions(cat)
            phases.append(_delegated(lake, cat, store, steps=(ts.LINE_BREAKING,), run_id=run_id))
            rows.append(_line_breaking_rows(cat.conn, idsse))
        finally:
            cat.close()
    canary, empty, raising = idsse
    return _Cases(canary, empty, raising, phases[0], phases[1], rows[0], rows[1])


def test_empty_is_served_and_stored_results_start_no_job(cases: _Cases) -> None:
    """T29: a match whose units are all `empty` is served as `empty`: the run writes no row and computes nothing. In
    a second run with the same input and with no output row, the stored `empty` result and the stored `raised`
    result start no job. The break: a job each night for a match that can give no row."""
    first, second = cases.first, cases.second
    assert first.units(cases.empty) == [(LINE_BREAKING, 1, "empty", None)]
    assert first.sources()[(cases.empty, LINE_BREAKING)] == ("served", None)
    assert first.visits()[(LINE_BREAKING, cases.empty)] == ("empty", 0)
    assert first.outcomes[LINE_BREAKING].empty_matches == 1
    assert cases.rows == {cases.canary: STEP_ROWS[("idsse", LINE_BREAKING)], cases.empty: 0, cases.raising: 0}
    assert len(first.requests) == 1 and [kind for kind, _ in first.jobs()].count("launched") == 1
    # the second run: each of the three matches has a stored result, so no match needs a job
    assert second.requests == ()
    assert second.jobs() == []
    assert second.end_states() == ["below_min"]
    assert second.sources() == {
        # the cover of a class is of one fan-out: the first canary is compared again, with its stored result (D9)
        (cases.canary, LINE_BREAKING): ("compared", None),
        (cases.empty, LINE_BREAKING): ("served", None),
        (cases.raising, LINE_BREAKING): ("local", "unit_raised"),
    }
    assert second.visits()[(LINE_BREAKING, cases.empty)] == ("empty", 0)
    assert cases.again == cases.rows


def test_unit_that_raises(cases: _Cases) -> None:
    """T41: the guard of a period raises in a unit. The unit is `raised` with the class of the exception, the
    fan-out records `delegate_unit_raised` with that class, and the match goes to the local loop, which fails it as
    a local run does. The break: a match that fails in a job and that the run counts as computed."""
    first = cases.first
    assert first.units(cases.raising) == [(LINE_BREAKING, 1, "raised", "TimeBaseError")]
    assert first.sources()[(cases.raising, LINE_BREAKING)] == ("local", "unit_raised")
    [told] = first.told("delegate_unit_raised")
    assert "TimeBaseError" in told and told.startswith(f"{LINE_BREAKING}: ")
    assert first.visits()[(LINE_BREAKING, cases.raising)] == ("failed", 0)
    assert first.outcomes[LINE_BREAKING].failed_matches == 1
    assert sorted(error["kind"] for error in first.errors) == ["compute_failed", "delegate_unit_raised"]


# --- whole runs that delegate (plan Task 10; decision 32, tests T15, T19, T42) --------------------------------------
#
# A run publishes, so a run of these tests has its own lake. The first run of a lake is the delegated run: each match
# is stale, and no other test reads the lake.

RUN_ENV = {"LAKEHOUSE_EXECUTION_CONTEXT": "local"}
JOB_TABLE = "ops_delegate_jobs"
VISIT_TABLE = "ops_card_matches"


def _empty_lake(root: Path) -> LakeKit:
    """A lake with no run, in the folder `root`."""
    root.mkdir(parents=True)
    roots = lake_roots(root)
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=root / "boot.json")
    return LakeKit(base=root, roots=roots, storage=LocalStorage(roots))


def _a_run(
    kit: LakeKit,
    adapters: Mapping[ModuleId, Any],
    *,
    run_id: str,
    delegation: Delegation | None,
    observed: bool,
    env: Mapping[str, str] = RUN_ENV,
) -> RunResult:
    """One run of the adapters with the default compute steps. With `observed` it has the telemetry of a run of the
    CLI: the exporter fills the card row buffer, and the run drains it. Without, the run has no card buffer."""
    save_settings(kit.storage, [active(module) for module in adapters])

    def run(**telemetry: Any) -> RunResult:
        return run_ingestion(
            storage=kit.storage,
            trigger="cli",
            adapters=cast("Any", adapters),
            parsers=PARSERS,
            now=lambda: NOW,
            run_id=run_id,
            work_dir=kit.base / "work",
            env=env,
            compute=DEFAULT_COMPUTE_STEPS,
            delegation=delegation,
            **telemetry,
        )

    if not observed:
        return run()
    with observe_run(kit.storage, run_id, env) as seen:
        return run(card_rows=seen.card_rows, write_failures=seen.write_failures)


def _lake_tables(kit: LakeKit, *tables: str) -> dict[str, list[dict[str, Any]]]:
    """Each row of the tables in the published catalog of the lake."""
    with CatalogReader(kit.storage).session() as conn:
        return {table: history.read_table(conn, table) for table in tables}


def _errors_of(result: RunResult) -> str:
    return "\n".join(f"{error.kind}: {error.message}" for error in result.errors)


class _Shots(CheckpointPolicy):
    """Reads the published catalog right after each publish of the run (the way of `test_compute_local.py`). A shot
    is what a kill at that moment leaves in the lake."""

    taken: ClassVar[list[dict[str, Any]]] = []
    kit: ClassVar[LakeKit | None] = None

    def _shot(self, reason: str) -> None:
        assert _Shots.kit is not None
        tables = _lake_tables(_Shots.kit, *history.DELEGATE_TABLES, VISIT_TABLE)
        _Shots.taken.append({"reason": reason, **tables})

    def maybe(self, reason: str) -> PublishRecord | None:
        record = super().maybe(reason)
        if record is not None:
            self._shot(reason)
        return record

    def now(self, reason: str) -> PublishRecord:
        record = super().now(reason)
        self._shot(reason)
        return record

    def run_end(self) -> PublishRecord:
        record = super().run_end()
        self._shot("run_end")
        return record


MATCH_VIEW = "fct_workflow_matches"
RUN_VIEW = "fct_workflow_runs"


def _view_rows(kit: LakeKit, run_id: str) -> dict[str, list[dict[str, Any]]]:
    """The rows of the run in the two workflow views of the published catalog. The dbt step of the run built them."""
    found: dict[str, list[dict[str, Any]]] = {}
    with CatalogReader(kit.storage).session() as conn:
        for view in (MATCH_VIEW, RUN_VIEW):
            cursor = conn.execute(f"SELECT * FROM lake.main.{view} WHERE run_id = ?", [run_id])  # noqa: S608
            names = [column[0] for column in cursor.description]
            found[view] = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    return found


@dataclasses.dataclass(frozen=True)
class _Recorded:
    """What a delegated run with the telemetry of the CLI left in its lake. The run has the three IDSSE matches: the
    first canary, a match that is served, and a match whose results the staging folder hides. `shots` has the tables
    of the published catalog at each publish, and `tables` has them after the run. `views` has the rows of the run
    in the two workflow views, and `spend` has the job spend of the run as the report of the run computes it."""

    run_id: str
    canary: int
    served: int
    hidden: int
    shots: Sequence[Mapping[str, Any]]
    tables: Mapping[str, Sequence[Mapping[str, Any]]]
    jobs: int
    views: Mapping[str, Sequence[Mapping[str, Any]]]
    spend: JobSpend | None


@pytest.fixture(scope="module")
def recorded(tmp_path_factory: pytest.TempPathFactory) -> _Recorded:
    base = tmp_path_factory.mktemp("recorded")
    kit = _empty_lake(base / "lake")
    canary, served, hidden = sorted(match_key("idsse", native) for native in (IDSSE_SOURCE, *IDSSE_COPIES))
    store = FolderStore(base / "bucket", hide=lambda path: path.startswith(RESULT_ROOT) and f"/{hidden}/" in path)
    run_id = new_run_id(NOW)
    _Shots.taken, _Shots.kit = [], kit
    with pytest.MonkeyPatch.context() as patch, FolderExecutor(store) as jobs:
        patch.setattr(run_module, "CheckpointPolicy", _Shots)
        delegation = JobDelegation(FANOUT_TEST_CONFIG, kit.storage, lambda: (jobs, store), sleep=_short_wait)
        result = _a_run(
            kit, {"idsse_public": idsse_copies(*IDSSE_COPIES)}, run_id=run_id, delegation=delegation, observed=True
        )
        launched = len(jobs.requests)
    shots, _Shots.taken, _Shots.kit = list(_Shots.taken), [], None
    assert result.status == "ok", _errors_of(result)
    tables = _lake_tables(kit, *history.DELEGATE_TABLES, VISIT_TABLE)
    with CatalogReader(kit.storage).session() as conn:
        spend = run_job_spend(conn, run_id)
    return _Recorded(run_id, canary, served, hidden, shots, tables, launched, _view_rows(kit, run_id), spend)


def test_launched_row_is_in_the_lake_at_the_launch(recorded: _Recorded) -> None:
    """Plan decision 32: the fan-out publishes directly after its launches. The published version of that moment
    holds the `launched` row of each job of the run up to then. The step has made no visit and no close then: the
    version has no fan-out row of the step and no visit row of its cards. So a run that is killed in its first wait,
    and that never closes its fan-out, leaves the row. The break: a paid job that no row of the lake knows."""
    at_launch = [shot for shot in recorded.shots if shot["reason"] == "delegate_launch"]
    assert len(at_launch) == recorded.jobs == 2  # one job for each of the two steps
    steps: list[str] = []
    for number, shot in enumerate(at_launch, start=1):
        launched = [row for row in shot[JOB_TABLE] if row["row_kind"] == "launched"]
        assert [(row["run_id"], row["launched_run_id"]) for row in launched] == [(recorded.run_id,) * 2] * number
        (step,) = {row["step"] for row in launched} - set(steps)
        steps.append(step)
        assert [row["step"] for row in shot["ops_delegate_fanouts"]] == steps[:-1]  # the closed fan-outs only
        assert [row for row in shot[VISIT_TABLE] if row["card"] in step.split("+")] == []
    assert steps == [FRAME_STEP, LINE_BREAKING]


def _sources(rows: Sequence[Mapping[str, Any]]) -> dict[tuple[int, str], tuple[str, str | None]]:
    return {(row["match_key"], row["card"]): (row["source"], row["reason"]) for row in rows}


def test_records_of_a_delegated_run(recorded: _Recorded) -> None:
    """T15: a delegated run stores what it did in the four tables. The rows say `compared` for the first canary,
    `served` for the match that the jobs computed, and `local` with `unit_lost` for the match whose results never
    came. The break: a night whose job spend and served matches no page can show."""
    cards = _cards()
    tables = recorded.tables
    assert _sources(tables["ops_delegate_matches"]) == {
        **{(recorded.canary, name): ("compared", None) for name in cards},
        **{(recorded.served, name): ("served", None) for name in cards},
        **{(recorded.hidden, name): ("local", "unit_lost") for name in cards},
    }
    assert {row["run_id"] for table in history.DELEGATE_TABLES for row in tables[table]} == {recorded.run_id}
    fanouts = sorted(tables["ops_delegate_fanouts"], key=lambda row: row["opened_at"])
    assert [(row["step"], row["jobs"], row["end_state"]) for row in fanouts] == [
        (FRAME_STEP, 1, "complete"),
        (LINE_BREAKING, 1, "complete"),
    ]
    assert [(row["stale_matches"], row["job_matches"]) for row in fanouts] == [(3, 3), (3, 3)]
    shares = [(row["served_matches"], row["compared_matches"], row["local_matches"]) for row in fanouts]
    assert shares == [(1, 1, 1)] * 2
    # the units of the hidden match have no row: the run never saw a result of them
    units = {(row["match_key"], row["card"]) for row in tables["ops_delegate_units"]}
    assert units == {(key, name) for key in (recorded.canary, recorded.served) for name in cards}
    jobs = sorted(tables[JOB_TABLE], key=lambda row: (row["job_id"], row["row_kind"] != "launched"))
    assert [(row["row_kind"], row["end_class"]) for row in jobs] == [("launched", None), ("ended", "completed")] * 2
    # each of the three matches has its rows: the loop computed the hidden match itself
    visits = {(row["card"], row["match_key"]): (row["outcome"], row["rows"]) for row in tables[VISIT_TABLE]}
    assert {place: visits[place] for place in visits if place[0] in cards} == {
        (name, key): ("written", STEP_ROWS[("idsse", name)])
        for name in cards
        for key in (recorded.canary, recorded.served, recorded.hidden)
    }


# --- the workflow views of a run (delegation spec D23; plan Task 13, decision 30) ------------------------------------


def test_views_of_a_delegated_run(recorded: _Recorded) -> None:
    """T39: the dbt step of a delegated run builds the two workflow views on the rows that the run stored. A visit of
    the served match reads `job` with the seconds and the CPU model of its units, and with no build time and no
    score time of the run. The first canary and the match that the loop computed read `run`. The run row of each
    card counts the served match, and the job spend of the cards is the job spend of the run. The break: a page
    that shows a match from a job as a fast local compute, or a night whose job spend no view has."""
    cards = _cards()
    visits = {(row["card"], row["match_key"]): row for row in recorded.views[MATCH_VIEW]}
    assert {place for place in visits if place[0] in cards} == {
        (name, key) for name in cards for key in (recorded.canary, recorded.served, recorded.hidden)
    }
    for (name, key), row in visits.items():
        if name in cards and key == recorded.served:
            assert (row["computed_in"], row["build_ms"], row["score_ms"]) == ("job", 0, 0), (name, key)
            units = [
                unit
                for unit in recorded.tables["ops_delegate_units"]
                if (unit["card"], unit["match_key"]) == (name, key)
            ]
            seconds = sum(unit[f"{phase}_seconds"] for unit in units for phase in ("check", "build", "score"))
            assert seconds > 0 and row["unit_seconds"] == pytest.approx(seconds), (name, key)
            assert row["cpu_model"] == ", ".join(sorted({unit["cpu_model"] for unit in units})), (name, key)
        else:  # a compared match, a match of the loop, and each visit of a card that is not a compute card
            assert (row["computed_in"], row["unit_seconds"], row["cpu_model"]) == ("run", None, None), (name, key)
    runs = {row["card"]: row for row in recorded.views[RUN_VIEW]}
    assert set(cards) <= set(runs)
    # a dbt model card visits no match: its count of served matches is null, as its other counts of matches are
    models = {name for name, row in runs.items() if row["matches_written"] is None}
    assert models and not models & set(cards)
    assert {name: row["served_matches"] for name, row in runs.items()} == {
        name: None if name in models else (1 if name in cards else 0) for name in runs
    }
    # a job of a folder executor has its end, so its spend is final
    assert recorded.spend is not None and recorded.spend.jobs == recorded.jobs
    assert recorded.spend.final and recorded.spend.usd > 0
    assert {name: row["job_spend_final"] for name, row in runs.items()} == dict.fromkeys(runs, True)
    assert all(runs[name]["job_spend_usd"] > 0 for name in cards)
    assert {name: row["job_spend_usd"] for name, row in runs.items() if name not in cards} == {
        name: 0 for name in runs if name not in cards
    }
    assert sum(row["job_spend_usd"] for row in runs.values()) == pytest.approx(recorded.spend.usd, abs=1e-6)


def test_lake_that_never_delegated(tmp_path: Path) -> None:
    """Plan decision 30: a lake that never delegated has the four tables of the delegation with no row, and the two
    views build on it. Each visit reads `run`, no run row has a served match (0, and null for a dbt model, which
    visits no match), and the job spend of each run row is 0 and final. The break: an install that leaves the
    delegation off and loses its Workflows page."""
    kit = _empty_lake(tmp_path / "lake")
    run_id = new_run_id(NOW)
    result = _a_run(kit, {"idsse_public": idsse_copies()}, run_id=run_id, delegation=None, observed=True)
    assert result.status == "ok", _errors_of(result)
    assert {table: len(rows) for table, rows in _lake_tables(kit, *history.DELEGATE_TABLES).items()} == dict.fromkeys(
        history.DELEGATE_TABLES, 0
    )
    views = _view_rows(kit, run_id)
    visits, runs = views[MATCH_VIEW], views[RUN_VIEW]
    assert set(_cards()) <= {row["card"] for row in visits} and set(_cards()) <= {row["card"] for row in runs}
    assert {(row["computed_in"], row["unit_seconds"], row["cpu_model"]) for row in visits} == {("run", None, None)}
    assert {row["served_matches"] for row in runs if row["matches_written"] is not None} == {0}
    assert {row["served_matches"] for row in runs if row["matches_written"] is None} == {None}
    assert {(row["job_spend_usd"], row["job_spend_final"]) for row in runs} == {(0, True)}
    with CatalogReader(kit.storage).session() as conn:
        assert run_job_spend(conn, run_id) is None


@dataclasses.dataclass(frozen=True)
class _Unrecorded:
    """What a delegated run with no card buffer left in an encrypted lake with two IDSSE matches: `spans` has the
    rows that a drain makes of the spans of the run, `tables` has the four tables of the published catalog, and
    `rows` has the number of rows of each card of the served match in it. `left` has, for a local and for a
    delegated compute phase on two working copies of that lake, the files that the phase made in the temp folder and
    in its work folder."""

    canary: int
    served: int
    spans: Mapping[str, Sequence[Mapping[str, Any]]]
    tables: Mapping[str, Sequence[Mapping[str, Any]]]
    rows: Mapping[tuple[str, int], int]
    left: Mapping[str, Set[str]]
    staged: int


def _files_of(*folders: Path) -> set[str]:
    """Each file under the folders, by the name of its folder and its path in it."""
    return {
        f"{folder.name}/{path.relative_to(folder).as_posix()}"
        for folder in folders
        for path in folder.rglob("*")
        if path.is_file()
    }


@pytest.fixture(scope="module")
def unrecorded(tmp_path_factory: pytest.TempPathFactory) -> _Unrecorded:
    base = tmp_path_factory.mktemp("unrecorded")
    cards = _cards()
    canary, served = sorted(match_key("idsse", native) for native in (IDSSE_SOURCE, IDSSE_COPIES[0]))
    store = FolderStore(base / "bucket")
    temp = base / "temp"
    temp.mkdir()
    left: dict[str, set[str]] = {}
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(ENCRYPTION_KEY_ENV, LAKE_KEY)  # the lake is encrypted-local, as the lake of an install is
        kit = _empty_lake(base / "lake")
        with FolderExecutor(store) as jobs, collected_spans() as spans:
            delegation = JobDelegation(FANOUT_TEST_CONFIG, kit.storage, lambda: (jobs, store), sleep=_short_wait)
            result = _a_run(
                kit,
                {"idsse_public": idsse_copies(IDSSE_COPIES[0])},
                run_id=new_run_id(NOW),
                delegation=delegation,
                observed=False,
                env={**RUN_ENV, ENCRYPTION_KEY_ENV: LAKE_KEY},  # the run and its dbt step read the same key
            )
        assert result.status == "ok", _errors_of(result)
        tables = _lake_tables(kit, *history.DELEGATE_TABLES)
        with CatalogReader(kit.storage).session() as conn:
            rows = {(name, served): lake_rows(conn, card, served).num_rows for name, card in cards.items()}
        # the files of a local and of a delegated phase (test T19): the temp folder is a folder of the test
        # The delegated phase has a store of its own: the first store holds the results of the run above, and a
        # fan-out that finds each result stages nothing and starts no job.
        patch.setattr(tempfile, "tempdir", str(temp))
        fresh = FolderStore(base / "bucket-2")
        for name in ("local", "delegated"):
            cat = kit.catalog(run_id=name)
            try:
                work = kit.base / "work" / f"{name}-{len(kit.runs)}"
                for card in cards.values():
                    for key in (canary, served):
                        remove_output_rows(cat.conn, card.output_table, key)
                before = _files_of(temp, work)
                if name == "local":
                    phase = _phase_of(cat, STEPS, None, name)
                else:
                    phase = _delegated(kit, cat, fresh, run_id=name)
                    assert len(phase.requests) == len(STEPS)
                assert phase.errors == []
                left[name] = {file.replace(work.name, "work", 1) for file in _files_of(temp, work) - before}
            finally:
                cat.close()
        staged = len(fresh.list(""))
    return _Unrecorded(canary, served, delegate_rows(spans), tables, rows, left, staged)


def test_a_run_with_no_card_buffer_delegates_and_stores_no_record(unrecorded: _Unrecorded) -> None:
    """Review focus 2 of the plan: a run with no card buffer still delegates. Its spans say `compared` for the first
    canary and `served` for the other match, the lake has the rows of the served match, and no row of the four
    tables is stored. The break: a run that needs its telemetry to compute."""
    cards = _cards()
    assert _sources(unrecorded.spans["ops_delegate_matches"]) == {
        **{(unrecorded.canary, name): ("compared", None) for name in cards},
        **{(unrecorded.served, name): ("served", None) for name in cards},
    }
    assert unrecorded.rows == {(name, unrecorded.served): STEP_ROWS[("idsse", name)] for name in cards}
    assert unrecorded.tables == {table: [] for table in history.DELEGATE_TABLES}


def test_fanout_leaves_no_file(unrecorded: _Unrecorded) -> None:
    """T19: on an encrypted lake, a fan-out makes the bytes of its bundles in memory, and it reads the results of
    its jobs into memory. A delegated compute phase leaves no file in the temp folder and in its work folder that a
    local phase of the same lake does not leave. The break: rows of a private match in a plain file of the host."""
    assert unrecorded.staged > 0  # the delegated phase did stage files and read results
    assert unrecorded.left["delegated"] - unrecorded.left["local"] == set()


def test_job_that_outlives_its_run(tmp_path: Path) -> None:
    """T42: a run ends while its jobs are active: the lake has their `launched` rows and no end of them. The next
    run cancels them at its first opening and records the end of each, with the id of the run that launched it. The
    break: a job with no end in the lake, whose spend reads "at most" for ever."""
    kit = _empty_lake(tmp_path / "lake")
    adapters: dict[ModuleId, Any] = {"gradientsports_public": fixture_adapters()["gradientsports_public"]}
    store = FolderStore(tmp_path / "bucket")
    first, second = new_run_id(NOW), new_run_id(NOW)
    seen: dict[str, list[tuple[str, str, str, str, str | None]]] = {}
    with FolderExecutor(store, hold=True) as jobs:  # a job that is held never ends by itself
        for run_id in (first, second):
            delegation = JobDelegation(FANOUT_TEST_CONFIG, kit.storage, lambda: (jobs, store), sleep=_short_wait)
            result = _a_run(kit, adapters, run_id=run_id, delegation=delegation, observed=True)
            assert result.status == "ok", _errors_of(result)
            rows = sorted(
                _lake_tables(kit, JOB_TABLE)[JOB_TABLE], key=lambda row: (row["run_id"] != first, row["job_id"])
            )
            seen[run_id] = [
                (row["row_kind"], row["job_id"], row["run_id"], row["launched_run_id"], row["end_class"])
                for row in rows
            ]
        cancelled = list(jobs.cancelled)
    # the first run: one job for each step, and the single match of the lake is the first canary of both
    of_first = [("launched", "job-1", first, first, None), ("launched", "job-2", first, first, None)]
    assert seen[first] == of_first
    # the second run: the `shape_graphs` card of the match is stale again (a fact of this lake), so it has one job
    assert seen[second] == [
        *of_first,
        ("ended", "job-1", second, first, "cancelled"),
        ("ended", "job-2", second, first, "cancelled"),
        ("launched", "job-3", second, second, None),
    ]
    assert cancelled == ["job-1", "job-2"]


# --- delegate prove (delegation spec D19, §5.3, U11; test T34; plan Task 12, decision 20) --------------------------
#
# A proof computes chosen matches in jobs and compares their rows with the rows that the lake holds. The breaks these
# catch: a proof that writes into the lake or saves a setting; a proof that takes a stored result of a fan-out, or
# whose jobs write where a fan-out reads; a job of a proof that the cleaning of a fan-out would cancel; a difference
# that a proof does not name with its match and its card; a card with no reference in the lake that is computed, or
# that passes as proven; a failed job, a lost unit or a refused match that reads as equal; a proof that leaves its
# folder or its jobs; and a proof that uploads into a bucket that is not private or not of this lake.

OTHER_LAKE = "f" * 32
#: The wait limit of a step in the tests of the waits, and the longest time with no answer of a port.
WAIT_LIMIT_SECONDS = 300
OUTAGE_SECONDS = 90


def _schemas() -> dict[str, pa.Schema]:
    return {name: card.schema for name, card in _cards().items()}


@dataclasses.dataclass(frozen=True)
class _Reference:
    """The match keys of each provider of a lake, and the rows that the lake holds for each card of each match."""

    keys: Mapping[str, Sequence[int]]
    rows: Mapping[tuple[str, int], pa.Table]

    def all_keys(self) -> list[int]:
        return sorted(key for found in self.keys.values() for key in found)


def _reference(kit: LakeKit, run_id: str) -> _Reference:
    cards = _cards()
    cat = kit.catalog(run_id=run_id)
    try:
        keys = {provider: sorted(match_keys(cat.conn, provider).values()) for provider in PROVIDERS}
        rows = {
            (name, key): lake_rows(cat.conn, card, key)
            for name, card in cards.items()
            for found in keys.values()
            for key in found
        }
    finally:
        cat.close()
    return _Reference(keys, rows)


def _shifted(table: pa.Table, by: float) -> pa.Table:
    """The table with `by` added to `control_fraction` in its first row."""
    values: list[Any] = table["control_fraction"].to_pylist()
    values[0] += by
    position = table.schema.get_field_index("control_fraction")
    return table.set_column(position, table.schema.field(position), pa.array(values, table.schema.field(position).type))


def _reversed(table: pa.Table) -> pa.Table:
    return table.take(pa.array(range(table.num_rows - 1, -1, -1)))


class _ScriptedProof:
    """`delegate prove` on a lake, with jobs that start no process. At the first state read of a job, the job writes
    its results and ends. By default the first unit of a match gives the rows that the lake holds for a card, and
    each other unit of the match is empty: the join of the units then has the rows of the lake, in their order.

    `rows` changes the rows of one card of one match. `outcomes` gives another outcome to each unit of one card of
    one match: `raised`, None for a lost unit, or `refused` for a refusal of the job. `end_class` is the end of each
    job; None leaves each job running. `files` has the job file of each job that answered.
    """

    def __init__(
        self,
        kit: LakeKit,
        reference: _Reference,
        store: FolderStore,
        work: Path,
        executor: ScriptedExecutor | None = None,
    ) -> None:
        self.kit, self.reference, self.store, self.work = kit, reference, store, work
        self.executor = executor if executor is not None else ScriptedExecutor(store)
        self.lines: list[dict[str, Any]] = []
        self.rows: dict[tuple[int, str], Callable[[pa.Table], pa.Table]] = {}
        self.outcomes: dict[tuple[int, str], str | None] = {}
        self.end_class: EndClass | None = "completed"
        self.files: dict[str, JobFile] = {}
        self.code: int | None = None  # the exit code of the last proof
        self.executor.raises["state"] = self._answer

    def _first_units(self) -> dict[tuple[int, str], str]:
        """The first unit of each card of each match, by its name, over the jobs that the proof has launched."""
        first: dict[tuple[int, str], str] = {}
        for job_id in self.executor.job_ids():
            job = self.executor.job_file(job_id)
            for unit in job.units:
                name = job.unit_of(unit).name
                for card in unit.cards:
                    first[unit.match_key, card] = min(first.get((unit.match_key, card), name), name)
        return first

    def _answer(self, job_id: str) -> None:
        if self.end_class is None or job_id in self.files or job_id not in self.executor.job_ids():
            return
        job = self.executor.job_file(job_id)
        self.files[job_id] = job
        first = self._first_units()

        def outcome(unit: JobUnit, card: str) -> str | None:
            place = (unit.match_key, card)
            if place in self.outcomes:
                return None if self.outcomes[place] == "refused" else self.outcomes[place]
            return "rows" if first[place] == job.unit_of(unit).name else "empty"

        def rows(unit: JobUnit, card: str) -> pa.Table:
            table = self.reference.rows[card, unit.match_key]
            change = self.rows.get((unit.match_key, card))
            return table if change is None else change(table)

        if self.end_class == "completed":
            write_results(self.store, job, job_id, _schemas(), outcome=outcome, rows=rows)
            self._refuse(job, job_id)
        self.executor.time.seconds += 5.0  # the time that the job ran
        self.executor.end(job_id, self.end_class)

    def _refuse(self, job: JobFile, job_id: str) -> None:
        """Write the refusal of each card of each unit that the test names as refused, as a worker does."""
        for unit in job.units:
            for card in unit.cards:
                if self.outcomes.get((unit.match_key, card), "") != "refused":
                    continue
                key = job.match(unit.match_key).keys[card]
                refusal = Refusal(
                    code_id=job.code_id, match_key=unit.match_key, job_id=job_id, reason="key", keys={card: "0" * 64}
                )
                path = result_under(
                    job.result_root,
                    refusal_path(job.code_id, card, unit.match_key, key, job.unit_of(unit).name, unit.attempt),
                )
                target = self.store.root.joinpath(*path.split("/"))
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(refusal_bytes(refusal))

    def prove(self, matches: Any, config: DelegateConfig = FANOUT_TEST_CONFIG, **options: Any) -> int:
        options.setdefault("sleep", _short_wait)
        options.setdefault("ports", lambda: (self.executor, self.store))
        self.code = prove(
            self.kit.storage,
            self.kit.settings,
            config,
            matches=matches,
            env={},
            work_dir=self.work,
            out=lambda line: self.lines.append(json.loads(line)),
            **options,
        )
        return self.code

    def events(self, name: str) -> list[dict[str, Any]]:
        return [line for line in self.lines if line["event"] == name]

    def cards(self) -> dict[tuple[int, str], dict[str, Any]]:
        return {(int(line["match_key"]), str(line["card"])): line for line in self.events("card")}

    def summary(self) -> dict[str, Any]:
        (line,) = self.events("summary")
        return line


@pytest.fixture(scope="module")
def reference(lake: LakeKit) -> _Reference:
    return _reference(lake, "run-reference")


@pytest.fixture
def proof(lake: LakeKit, reference: _Reference, tmp_path: Path) -> _ScriptedProof:
    return _ScriptedProof(lake, reference, FolderStore(tmp_path / "bucket"), tmp_path / "work")


def _waiting(seconds: int = WAIT_LIMIT_SECONDS) -> DelegateConfig:
    """The block of the tests of the waits: a short wait limit and a short outage limit."""
    hf = FANOUT_TEST_CONFIG.hf.model_copy(update={"fanout_seconds": seconds, "api_outage_seconds": OUTAGE_SECONDS})
    return FANOUT_TEST_CONFIG.model_copy(update={"hf": hf})


def test_a_proof_says_first_that_it_plans(
    proof: _ScriptedProof, reference: _Reference, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The plan hashes the input of every match, which took 8 minutes for 169 matches in run 2. The first line comes
    before it. The break: a command that looks dead for the time of its plan."""
    told: list[list[str]] = []
    plan = prove_module.plan_step

    def planning(*args: Any, **options: Any) -> Any:
        told.append([str(line["event"]) for line in proof.lines])
        return plan(*args, **options)

    monkeypatch.setattr(prove_module, "plan_step", planning)
    assert proof.prove([reference.keys["skillcorner"][0]]) == 0
    assert told == [["planning"], ["planning"]]
    assert [line["event"] for line in proof.lines[:3]] == ["planning", "proof", "opened"]


def test_a_proof_with_the_rows_of_the_lake(proof: _ScriptedProof, reference: _Reference) -> None:
    """Each card of two named matches is equal: exit 0. The jobs of the proof have its label and its folder."""
    idsse, skillcorner = reference.keys["idsse"][0], reference.keys["skillcorner"][0]
    assert proof.prove([skillcorner, idsse]) == 0
    (opening,) = proof.events("proof")
    assert (opening["matches"], opening["bucket"]) == (sorted([idsse, skillcorner]), "test/test")
    assert (opening["tolerance"], opening["cell_tolerance"], opening["cell_rows"]) == (1e-6, 1 / 1600, 10_000)
    proof_id = str(opening["proof"])
    (opened,) = proof.events("opened")
    assert (opened["lake"], opened["code_id"]) == (read_lake_id(proof.kit.storage), code_archive()[1])
    cards = proof.cards()
    assert set(cards) == {(key, name) for key in (idsse, skillcorner) for name in _cards()}
    for (key, name), line in cards.items():
        expected = ("equal", reference.rows[name, key].num_rows, 0.0, True, "")
        found = (line["result"], line["rows"], line["largest_difference"], line["row_order_equal"], line["reason"])
        assert found == expected, (key, name)
        assert line["cell_rows"] == 0
    summary = proof.summary()
    assert (summary["result"], summary["largest_difference"], summary["row_order_equal"]) == ("equal", 0.0, True)
    assert summary["cards"] == {"equal": 6, "different": 0, "refused": 0, "not_proven": 0, "not_current": 0}
    assert (summary["jobs"], summary["left"]) == (len(proof.executor.requests), 0)
    # the units of spec D6, for each step of each match
    units = {(str(line["step"]), str(line["provider"])): line for line in proof.events("match")}
    assert {place: line["units"] for place, line in units.items()} == {
        (step, provider): UNIT_NAMES[step, provider]
        for step in (FRAME_STEP, LINE_BREAKING)
        for provider in ("idsse", "skillcorner")
    }
    assert all(line["form"] == "period" and line["player_rows"] > 0 and line["periods"] for line in units.values())
    # the jobs: the labels of a proof, its folder and one attempt
    assert len(proof.files) == len(proof.executor.requests) > 0
    for request in proof.executor.requests:
        assert set(request.labels) == {LAKE_LABEL, PROOF_LABEL, STEP_LABEL}  # no `run`: no fan-out cancels the job
        assert (request.labels[LAKE_LABEL], request.labels[PROOF_LABEL]) == (opened["lake"], proof_id)
    assert {request.labels[STEP_LABEL] for request in proof.executor.requests} == {
        step_slug(FRAME_STEP),
        step_slug(LINE_BREAKING),
    }
    for job in proof.files.values():
        assert job.result_root == proof_prefix(proof_id)
        assert {unit.attempt for unit in job.units} == {1}
    assert [line["end_class"] for line in proof.events("job")] == ["completed"] * len(proof.files)
    # the end: the folder of the proof and its run parts are gone; the mark, the code and the stored parts stay
    left = proof.store.paths()
    assert OWNER_MARK in left and code_path(str(opened["code_id"])) in left
    assert not [path for path in left if path.startswith(("out/", "in/fanouts/"))]
    assert len([path for path in left if path.startswith("in/bundles/") and path.endswith(PART_MANIFEST)]) == 2
    assert proof.executor.cancelled == []


@pytest.fixture(scope="module")
def mixed(lake: LakeKit, reference: _Reference, tmp_path_factory: pytest.TempPathFactory) -> _ScriptedProof:
    """One proof of every match of the lake, with a case in the cards of the IDSSE copies: a difference inside the
    tolerance, another row order, a lost unit, a difference above the tolerance, a unit that raised and a refusal."""
    root = tmp_path_factory.mktemp("mixed")
    found = _ScriptedProof(lake, reference, FolderStore(root / "bucket"), root / "work")
    _first, near, far = reference.keys["idsse"]
    found.rows[near, "pitch_control"] = lambda table: _shifted(table, 5e-7)
    found.rows[near, "shape_graphs"] = _reversed
    found.outcomes[near, LINE_BREAKING] = None
    found.rows[far, "pitch_control"] = lambda table: _shifted(table, 0.01)
    found.outcomes[far, "shape_graphs"] = "raised"
    found.outcomes[far, LINE_BREAKING] = "refused"
    found.prove("all")
    return found


def test_a_proof_of_all_matches_names_each_card(mixed: _ScriptedProof, reference: _Reference) -> None:
    assert mixed.code == 1
    assert mixed.events("proof")[0]["matches"] == reference.all_keys()
    first, near, far = reference.keys["idsse"]
    cards = mixed.cards()
    results = {place: line["result"] for place, line in cards.items()}
    others = [first, *reference.keys["skillcorner"], *reference.keys["gradientsports"]]
    (gradientsports,) = reference.keys["gradientsports"]
    assert results == {
        **{
            (key, name): "equal"
            for key in others
            for name in _cards()
            if (key, name) != (gradientsports, "shape_graphs")
        },
        (near, "pitch_control"): "equal",
        (near, "shape_graphs"): "equal",
        (near, LINE_BREAKING): "not_proven",
        (far, "pitch_control"): "different",
        (far, "shape_graphs"): "not_proven",
        (far, LINE_BREAKING): "refused",
    }
    summary = mixed.summary()
    assert summary["result"] == "different"
    assert summary["cards"] == {"equal": 10, "different": 1, "refused": 1, "not_proven": 2, "not_current": 1}


def test_prove_finds_a_difference(mixed: _ScriptedProof, reference: _Reference) -> None:
    """The line of the card names the match, the card and the difference. A difference inside the tolerance is equal,
    and the line names it too (spec D9)."""
    _first, near, far = reference.keys["idsse"]
    cards = mixed.cards()
    inside, outside = cards[near, "pitch_control"], cards[far, "pitch_control"]
    assert inside["largest_difference"] == pytest.approx(5e-7, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]
    assert (inside["result"], inside["row_order_equal"]) == ("equal", True)
    assert (outside["match_key"], outside["card"], outside["step"]) == (far, "pitch_control", FRAME_STEP)
    assert outside["largest_difference"] == pytest.approx(0.01, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]
    assert "control_fraction" in outside["reason"] and "tolerance" in outside["reason"]
    assert (inside["cell_rows"], outside["cell_rows"]) == (0, 1)  # `_shifted` moves one row
    assert outside["rows"] == reference.rows["pitch_control", far].num_rows
    summary = mixed.summary()
    assert summary["largest_difference"] == pytest.approx(0.01, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]


def test_a_proof_reports_the_row_order(mixed: _ScriptedProof, reference: _Reference) -> None:
    """Spec U11: the order is no part of the rule, and the proof reports it."""
    _first, near, _far = reference.keys["idsse"]
    card = mixed.cards()[near, "shape_graphs"]
    assert (card["result"], card["row_order_equal"], card["largest_difference"]) == ("equal", False, 0.0)
    assert mixed.summary()["row_order_equal"] is False


def test_a_proof_names_a_card_with_no_result(mixed: _ScriptedProof, reference: _Reference) -> None:
    _first, near, far = reference.keys["idsse"]
    cards = mixed.cards()
    assert cards[near, LINE_BREAKING]["reason"] == "unit_lost"
    assert cards[far, "shape_graphs"]["reason"] == "unit_raised: ValueError"
    assert "key" in cards[far, LINE_BREAKING]["reason"] and "refused" in cards[far, LINE_BREAKING]["reason"]
    # a unit line has the facts of a unit that ended: its outcome, its times, its peak and its CPU model
    units = [line for line in mixed.events("unit") if (line["match_key"], line["card"]) == (near, "pitch_control")]
    assert [line["unit"] for line in units] == ["p1", "p2"]
    assert [line["outcome"] for line in units] == ["rows", "empty"]
    assert all(line["peak_bytes"] > 0 and line["cpu_model"] and line["seconds"] for line in units)


def test_a_proof_of_all_matches_names_a_card_that_is_not_current(mixed: _ScriptedProof, reference: _Reference) -> None:
    """A fact of this lake: the `shape_graphs` card of the Gradient Sports match has no row, so it is never current.
    The proof names it and computes it in no unit. With `--all` it does not fail the proof alone."""
    (gradientsports,) = reference.keys["gradientsports"]
    assert [
        (line["step"], line["match_key"], line["cards"], line["reason"]) for line in mixed.events("not_current")
    ] == [(FRAME_STEP, gradientsports, ["shape_graphs"], "stale")]
    cards_of_units = {
        card for job in mixed.files.values() for unit in job.units_of(gradientsports) for card in unit.cards
    }
    assert cards_of_units == {"pitch_control", LINE_BREAKING}


def test_prove_refuses_a_match_that_is_not_current(proof: _ScriptedProof, reference: _Reference) -> None:
    """Plan decision 20: the lake holds no reference for a card that is not current. A proof of a named match with
    such a card fails, and it proves the other cards of the match."""
    (gradientsports,) = reference.keys["gradientsports"]
    assert proof.prove([gradientsports]) == 1
    assert [(line["cards"], line["reason"]) for line in proof.events("not_current")] == [(["shape_graphs"], "stale")]
    assert {place: line["result"] for place, line in proof.cards().items()} == {
        (gradientsports, "pitch_control"): "equal",
        (gradientsports, LINE_BREAKING): "equal",
    }
    summary = proof.summary()
    assert (summary["result"], summary["cards"]["not_current"], summary["cards"]["equal"]) == ("incomplete", 1, 2)


def test_the_sample_of_a_proof(proof: _ScriptedProof, reference: _Reference) -> None:
    """Plan decision 20: the match with the fewest and the match with the most player rows of each provider. The
    three IDSSE matches have equal rows, so the sample has the first and the last of them. The store of this test is
    not private, so the proof stops after its choice."""
    proof.store.private_now = False
    assert proof.prove("sample") == 1
    idsse = reference.keys["idsse"]
    expected = sorted([idsse[0], idsse[-1], *reference.keys["skillcorner"], *reference.keys["gradientsports"]])
    assert proof.events("proof")[0]["matches"] == expected


def test_prove_of_a_match_that_the_lake_does_not_have(proof: _ScriptedProof) -> None:
    with pytest.raises(ValueError, match="999999"):
        proof.prove([999_999])
    assert [line["event"] for line in proof.lines] == ["planning"]
    assert (proof.store.calls, proof.executor.calls) == ([], [])


@pytest.mark.parametrize("private_puts", [0, 1])
def test_prove_stops_when_the_bucket_is_not_private(
    proof: _ScriptedProof, reference: _Reference, private_puts: int
) -> None:
    """Spec D13: a store that is not private, or that stops being private after the first put, gets no further put
    and no launch."""
    proof.store.private_now = private_puts > 0

    def after_a_put(_path: str) -> None:
        proof.store.private_now = False  # the put of this call is made: the check came before it

    proof.store.raises["put"] = after_a_put
    assert proof.prove([reference.keys["skillcorner"][0]]) == 1
    (stopped,) = proof.events("stopped")
    assert stopped["kind"] == kinds.NOT_PRIVATE and "not private" in stopped["message"]
    assert proof.store.puts() == [OWNER_MARK][:private_puts]
    assert proof.executor.requests == [] and proof.cards() == {}
    assert proof.summary()["result"] == "stopped"


def test_prove_stops_on_the_mark_of_another_lake(proof: _ScriptedProof, reference: _Reference) -> None:
    check_owner(proof.store, OTHER_LAKE)
    proof.store.calls.clear()
    assert proof.prove([reference.keys["skillcorner"][0]]) == 1
    (stopped,) = proof.events("stopped")
    assert stopped["kind"] == kinds.WRONG_LAKE and OTHER_LAKE in stopped["message"]
    assert (proof.store.puts(), proof.executor.requests, proof.store.paths()) == ([], [], [OWNER_MARK])


@pytest.mark.parametrize("given", ["a maker that raises", "no maker"])
def test_a_proof_names_ports_that_cannot_be_opened(proof: _ScriptedProof, given: str) -> None:
    """A proof with no port ends as a fan-out does: `delegate_unavailable`, with the phase and the cause, and a
    summary. With no `ports` the proof makes the HF ports, which need the two tokens of its environment (spec D12):
    the environment of this proof has none."""

    def closed() -> tuple[Executor, StagingStore]:
        raise PortUnavailable(TOKEN, "open")

    assert proof.prove("sample", ports=closed if given == "a maker that raises" else None) == 1
    assert [line["event"] for line in proof.lines] == ["planning", "proof", "stopped", "summary"]
    (stopped,) = proof.events("stopped")
    assert (stopped["kind"], stopped["message"]) == (kinds.UNAVAILABLE, f"open: {TOKEN}")
    summary = proof.summary()
    assert (summary["result"], summary["jobs"], summary["left"]) == ("stopped", 0, 0)
    assert (proof.store.calls, proof.executor.calls, proof.store.paths()) == ([], [], [])


def test_a_proof_names_another_row_count(proof: _ScriptedProof, reference: _Reference) -> None:
    """A unit that lost a row: the line names the rows of the lake and the rows of the units."""
    skillcorner = reference.keys["skillcorner"][0]
    held = reference.rows["pitch_control", skillcorner].num_rows
    proof.rows[skillcorner, "pitch_control"] = lambda table: table.slice(1)
    assert proof.prove([skillcorner]) == 1
    card = proof.cards()[skillcorner, "pitch_control"]
    assert (card["result"], card["rows"], card["largest_difference"]) == ("different", held, 0.0)
    assert card["reason"] == f"the lake holds {held} rows, and the units gave {held - 1} rows"
    assert proof.summary()["result"] == "different"


def test_a_proof_names_a_job_that_failed_and_launches_it_once(proof: _ScriptedProof, reference: _Reference) -> None:
    proof.end_class = "out_of_memory"
    skillcorner = reference.keys["skillcorner"][0]
    assert proof.prove([skillcorner]) == 1
    assert {line["reason"] for line in proof.cards().values()} == {"job_failed: out_of_memory"}
    assert {line["result"] for line in proof.cards().values()} == {"not_proven"}
    jobs = proof.events("job")
    assert [line["end_class"] for line in jobs] == ["out_of_memory"] * len(jobs)
    assert {(line["queue_seconds"], line["run_seconds"]) for line in jobs} == {(0.0, 5.0)}
    assert len(proof.executor.requests) == len(jobs) == len(proof.events("launched"))  # no second launch
    assert proof.summary()["result"] == "incomplete"


def test_a_proof_stops_its_wait_at_the_limit_and_cancels_its_jobs(proof: _ScriptedProof, reference: _Reference) -> None:
    proof.end_class = None  # no job ends
    clock = FakeTime()
    assert proof.prove([reference.keys["skillcorner"][0]], _waiting(), clock=clock.clock, sleep=clock.sleep) == 1
    assert {line["reason"] for line in proof.cards().values()} == {"wait_limit"}
    assert set(clock.sleeps) == {30.0} and sum(clock.sleeps) == 2 * WAIT_LIMIT_SECONDS  # each step waits to its limit
    assert proof.executor.cancelled == proof.executor.job_ids() != []
    assert not [path for path in proof.store.paths() if path.startswith(("out/", "in/fanouts/"))]
    assert (proof.summary()["result"], proof.summary()["left"]) == ("incomplete", 0)


def test_a_proof_waits_longer_after_a_rate_limit(proof: _ScriptedProof, reference: _Reference) -> None:
    clock = FakeTime()
    refused = [PortUnavailable(RATE_LIMIT, "state"), PortUnavailable(RATE_LIMIT, "state")]

    def state(job_id: str) -> BaseException | None:
        if refused:
            return refused.pop()
        proof._answer(job_id)  # pyright: ignore[reportPrivateUsage]
        return None

    proof.executor.raises["state"] = state
    assert proof.prove([reference.keys["skillcorner"][0]], _waiting(), clock=clock.clock, sleep=clock.sleep) == 0
    assert clock.sleeps == [60.0, 120.0]


def test_a_proof_stops_after_a_long_outage(proof: _ScriptedProof, reference: _Reference) -> None:
    clock = FakeTime()
    proof.executor.raises["state"] = PortUnavailable(NO_ANSWER, "state")
    assert proof.prove([reference.keys["skillcorner"][0]], _waiting(), clock=clock.clock, sleep=clock.sleep) == 1
    (stopped,) = proof.events("stopped")
    assert stopped["kind"] == kinds.UNAVAILABLE and NO_ANSWER in stopped["message"]
    assert sum(clock.sleeps) == OUTAGE_SECONDS
    # the proof launched nothing for its second step
    assert {request.labels[STEP_LABEL] for request in proof.executor.requests} == {step_slug(FRAME_STEP)}
    assert proof.executor.cancelled == proof.executor.job_ids()
    # the end of the proof waits for the port no second time, and it says that a job can still write
    (left,) = proof.events("left")
    assert ["its end is not known" in what for what in left["what"]] == [True] * len(proof.executor.job_ids())
    assert (proof.summary()["result"], proof.summary()["left"]) == ("stopped", len(left["what"]))


def test_a_proof_goes_on_after_a_rate_limit_of_each_call(proof: _ScriptedProof, reference: _Reference) -> None:
    """DEL-IMPL-04: each call of the two ports gets the answer 429 once, also outside the wait for the jobs. The proof
    makes the call again and gives its result. The break: one such answer stops a proof of hours, and its end deletes
    the results that the jobs had made."""
    clock = FakeTime()
    refused: list[str] = []

    def once(name: str) -> Callable[[Any], BaseException | None]:
        def raises(argument: Any) -> BaseException | None:
            if name not in refused:
                refused.append(name)
                return PortUnavailable(RATE_LIMIT, name)
            if name == "state":
                proof._answer(argument)  # pyright: ignore[reportPrivateUsage]
            return None

        return raises

    calls = {"private", "put", "list", "read", "delete"}, {"launch", "state", "active", "storage_used_bytes"}
    proof.store.raises.update({name: once(name) for name in calls[0]})
    proof.executor.raises.update({name: once(name) for name in calls[1]})
    assert proof.prove([reference.keys["skillcorner"][0]], clock=clock.clock, sleep=clock.sleep) == 0
    assert set(refused) == calls[0] | calls[1]
    assert {line["phase"] for line in proof.events("waiting")} == set(refused)
    assert (proof.summary()["result"], proof.summary()["left"]) == ("equal", 0)


def test_a_proof_deletes_its_folder_after_the_ends_of_its_jobs(
    proof: _ScriptedProof, reference: _Reference, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DEL-IMPL-05: a cancelled job writes on until it has ended. The proof waits for the end, and then it deletes its
    folder. The break: rows of a private match stay in the bucket after a proof that says that nothing is left."""
    proof.end_class = None  # no job ends by itself
    clock = FakeTime()
    waited: list[int] = []
    monkeypatch.setattr(proof.executor, "cancel", proof.executor.cancelled.append)

    def on_sleep(number: int) -> None:
        if not proof.executor.cancelled:
            return
        waited.append(number)
        if len(waited) == 2:
            root = proof_prefix(str(proof.events("proof")[0]["proof"]))
            for job_id in proof.executor.job_ids():
                proof.store.put(f"{root}late-{job_id}", b"x")
                proof.executor.end(job_id, "cancelled")

    clock.on_sleep = on_sleep
    assert proof.prove([reference.keys["skillcorner"][0]], _waiting(), clock=clock.clock, sleep=clock.sleep) == 1
    assert len(waited) == 2
    assert not [path for path in proof.store.paths() if path.startswith(("out/", "in/fanouts/"))]
    assert (proof.summary()["result"], proof.summary()["left"]) == ("incomplete", 0)


@pytest.mark.parametrize("found", [True, False], ids=["its job came", "no job came"])
def test_a_proof_ends_the_job_of_a_launch_with_no_answer(
    proof: _ScriptedProof, reference: _Reference, found: bool
) -> None:
    """D15, D19: the second launch of a proof gets no answer, so the proof has no id of a job that can exist. At its end
    it looks for an active job with its own label, and it cancels that job and waits for it. With no such job it says
    that one can still come, and it fails. The break: a job with no owner that writes rows of the lake into the
    folder of the proof after the delete."""
    clock = FakeTime()
    launch, tried = proof.executor.launch, list[str]()

    def no_answer(request: JobRequest) -> str:
        tried.append(request.job_file)
        if found:
            now = proof.executor.time.now()
            foreign = {**request.labels, PROOF_LABEL: "another"}
            proof.executor.others += [
                JobState("lost", "running", None, dict(request.labels), now, now, None),
                JobState("of-another-proof", "running", None, foreign, now, now, None),
            ]
        raise PortUnavailable(NO_ANSWER, "launch")

    proof.executor.launch = no_answer  # type: ignore[method-assign]
    assert proof.prove([reference.keys["skillcorner"][0]], clock=clock.clock, sleep=clock.sleep) == 1
    proof.executor.launch = launch  # type: ignore[method-assign]
    assert len(tried) == 1
    assert proof.executor.cancelled == (["lost"] if found else [])
    assert proof.summary()["result"] == "stopped"
    if found:
        assert proof.events("left") == []
    else:
        (left,) = proof.events("left")
        (what,) = left["what"]
        assert "can still start" in what and proof_prefix(str(proof.events("proof")[0]["proof"])) in what
        assert proof.summary()["left"] == 1


def test_a_proof_names_no_launch_that_it_did_not_make(proof: _ScriptedProof, reference: _Reference) -> None:
    """The privacy read before the first launch gets no answer, so no launch call is made, and no job can come. The
    break: a proof that sends its operator to a purge for a job that never was."""
    clock, put = FakeTime(), proof.store.put

    def putting(path: str, data: bytes) -> None:
        put(path, data)
        if "/jobs/" in path:
            proof.store.raises["private"] = PortUnavailable(NO_ANSWER, "private")

    proof.store.put = putting  # type: ignore[method-assign]
    matches = [reference.keys["skillcorner"][0]]
    assert proof.prove(matches, _waiting(), clock=clock.clock, sleep=clock.sleep) == 1
    (stopped,) = proof.events("stopped")
    assert stopped["message"].startswith(f"private: {NO_ANSWER}")
    assert (proof.executor.requests, proof.events("left")) == ([], [])


def test_a_proof_deletes_a_run_part_that_went_up_in_part(proof: _ScriptedProof, reference: _Reference) -> None:
    """The upload of the run part stops at its manifest, the last file. The proof noted the run part before the upload,
    so its end deletes the files that did go up. The break: a note after the upload, so tables of the lake stay in the
    bucket after a proof that says that nothing is left."""
    clock = FakeTime()

    def no_manifest(path: str) -> BaseException | None:
        manifest = path.startswith(FANOUT_ROOT) and path.endswith("/" + PART_MANIFEST)
        return PortUnavailable(NO_ANSWER, "put") if manifest else None

    proof.store.raises["put"] = no_manifest
    assert proof.prove([reference.keys["skillcorner"][0]], clock=clock.clock, sleep=clock.sleep) == 1
    of_run_part = [path for path in proof.store.puts() if path.startswith(FANOUT_ROOT)]
    assert not of_run_part[0].endswith(PART_MANIFEST) and of_run_part[-1].endswith(PART_MANIFEST)
    assert proof.store.paths(FANOUT_ROOT) == []
    assert (proof.summary()["result"], proof.summary()["left"]) == ("stopped", 0)


def test_a_proof_names_what_its_end_left(proof: _ScriptedProof, reference: _Reference) -> None:
    """A proof that cannot delete its folder says so and fails: its folder holds rows of the lake."""
    clock = FakeTime()
    proof.store.raises["delete"] = PortUnavailable(NO_ANSWER, "delete")
    assert proof.prove([reference.keys["skillcorner"][0]], clock=clock.clock, sleep=clock.sleep) == 1
    (left,) = proof.events("left")
    proof_id = str(proof.events("proof")[0]["proof"])
    assert any(proof_prefix(proof_id) in what for what in left["what"])
    summary = proof.summary()
    assert (summary["result"], summary["left"]) == ("equal", len(left["what"]))
    assert [path for path in proof.store.paths() if path.startswith(proof_prefix(proof_id))]


@pytest.mark.parametrize("limit", [STORAGE_LIMIT, ACCOUNT_CAP])
def test_a_proof_holds_the_limits_of_an_opening(
    lake: LakeKit, reference: _Reference, tmp_path: Path, limit: str
) -> None:
    """Spec D14: the storage limit and the cap of the active jobs of the account hold for a proof."""
    hf = FANOUT_TEST_CONFIG.hf
    store = FolderStore(tmp_path / "bucket")
    running = [
        JobState(f"other-{number}", "running", None, {}, NOW, NOW, None) for number in range(hf.account_jobs_cap)
    ]
    executor = (
        ScriptedExecutor(store, storage_used=hf.storage_limit_bytes)
        if limit == STORAGE_LIMIT
        else ScriptedExecutor(store, others=running)
    )
    found = _ScriptedProof(lake, reference, store, tmp_path / "work", executor)
    assert found.prove([reference.keys["skillcorner"][0]]) == 1
    (stopped,) = found.events("stopped")
    assert stopped["kind"] == kinds.UNAVAILABLE and limit in stopped["message"]
    assert (found.store.puts(), executor.requests, executor.cancelled) == ([OWNER_MARK], [], [])


def test_a_proof_counts_the_account_after_its_staging(proof: _ScriptedProof, reference: _Reference) -> None:
    """Spec D14: the jobs that another program starts during the uploads of a proof count. A proof has no staging
    limit, so its uploads can take hours. The break: a count from before them."""
    put = proof.store.put
    running = [
        JobState(f"other-{number}", "running", None, {}, NOW, NOW, None)
        for number in range(FANOUT_TEST_CONFIG.hf.account_jobs_cap)
    ]

    def putting(path: str, data: bytes) -> None:
        put(path, data)
        if path.startswith("in/bundles/"):  # the owner mark is written before each count
            proof.executor.others = running

    proof.store.put = putting  # type: ignore[method-assign]
    assert proof.prove([reference.keys["skillcorner"][0]]) == 1
    (stopped,) = proof.events("stopped")
    assert stopped["kind"] == kinds.UNAVAILABLE and ACCOUNT_CAP in stopped["message"]
    assert (proof.executor.requests, proof.executor.cancelled) == ([], [])


def test_a_proof_cancels_no_further_job_after_an_outage(
    proof: _ScriptedProof, reference: _Reference, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The end of a proof with a dead API tries one cancel, and it names each job that can still write. The break: a
    proof that holds the run lease for four minutes for each job."""
    monkeypatch.setattr(predict, "_JOB_SECONDS", 1e-9)  # each unit gets a job of its own
    clock = FakeTime()
    tried: list[str] = []

    def dead(job_id: str) -> BaseException:
        tried.append(job_id)
        return PortUnavailable(NO_ANSWER, "cancel")

    def no_state(_job_id: str) -> BaseException:
        return PortUnavailable(NO_ANSWER, "state")

    proof.executor.raises["cancel"], proof.executor.raises["state"] = dead, no_state
    matches = [reference.keys["skillcorner"][0], reference.keys["gradientsports"][0]]
    assert proof.prove(matches, _waiting(), clock=clock.clock, sleep=clock.sleep) == 1
    jobs = proof.executor.job_ids()
    assert len(jobs) > 1
    assert tried == jobs[:1]
    (left,) = proof.events("left")
    assert [what.split(" is not cancelled")[0] for what in left["what"][: len(jobs)]] == [f"the job {j}" for j in jobs]


def test_a_proof_computes_a_step_that_is_blocked(proof: _ScriptedProof, reference: _Reference) -> None:
    """A block stops a fan-out, and a proof is the tool that finds its cause: the proof names the block and goes on."""
    block(proof.store, code_archive()[1], FRAME_STEP, ())
    assert proof.prove([reference.keys["skillcorner"][0]]) == 0
    assert [line["step"] for line in proof.events("blocked")] == [FRAME_STEP]
    assert proof.summary()["cards"]["equal"] == 3
    assert block_path(code_archive()[1], FRAME_STEP) in proof.store.paths()  # the block stays


# --- a proof with real jobs, and a proof against a changed lake ---------------------------------------------------


class _WatchedStore(FolderStore):
    """A folder store that keeps what it held at the first delete: the objects of a proof before its end."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.before_the_end: list[str] | None = None
        self.job_files: list[JobFile] = []

    def delete(self, paths: Sequence[str]) -> None:
        if self.before_the_end is None:
            self.before_the_end = self.paths()
            self.job_files = [
                JobFile.model_validate_json(self.root.joinpath(path).read_bytes())
                for path in self.paths("in/fanouts/")
                if "/jobs/" in path
            ]
        super().delete(paths)


def _lake_files(kit: LakeKit) -> dict[str, str]:
    """The SHA-256 of each file of the lake, without the working copies of the tests and the lease folder."""
    found: dict[str, str] = {}
    for file in kit.base.rglob("*"):
        path = file.relative_to(kit.base).as_posix()
        if file.is_file() and not path.startswith("work/") and "/lease/" not in f"/{path}":
            found[path] = hashlib.sha256(file.read_bytes()).hexdigest()
    return found


@dataclasses.dataclass(frozen=True)
class _Proofs:
    """What three proofs left on a lake of their own, with one SkillCorner match and no lake id at its start.

    `real` is a proof with real jobs. `again` is a proof with scripted jobs on the same store, after valid results
    with other rows were written where a fan-out reads. `changed` is a proof after one `control_fraction` of the
    lake changed: its jobs answer with the rows that the lake held before."""

    match: int
    reference: _Reference
    lake_id_before: str | None
    files_before: Mapping[str, str]
    files_after: Mapping[str, str]
    real_code: int
    real_lines: Sequence[Mapping[str, Any]]
    real_requests: Sequence[JobRequest]
    real_store: _WatchedStore
    objects_after_real: Sequence[str]
    stored_results: Sequence[str]
    again: _ScriptedProof
    again_code: int
    results_after_again: Sequence[str]
    changed: _ScriptedProof
    changed_code: int


@pytest.fixture(scope="module")
def proofs(tmp_path_factory: pytest.TempPathFactory) -> _Proofs:
    kit = lake_with_one_run(tmp_path_factory, ("skillcorner_public",))
    root = tmp_path_factory.mktemp("proofs")
    lake_id_before = read_lake_id(kit.storage)
    files_before = _lake_files(kit)
    store = _WatchedStore(root / "bucket")
    real_lines: list[dict[str, Any]] = []
    with FolderExecutor(store) as jobs:
        real_code = prove(
            kit.storage,
            kit.settings,
            FANOUT_TEST_CONFIG,
            matches="all",
            env={},
            work_dir=root / "work-real",
            out=lambda line: real_lines.append(json.loads(line)),
            ports=lambda: (jobs, store),
            sleep=_short_wait,
        )
        real_requests = list(jobs.requests)
    files_after = _lake_files(kit)
    objects_after_real = sorted(item.path for item in store.list(""))
    reference = _reference(kit, "run-reference")
    (match,) = reference.keys["skillcorner"]
    # valid results with other rows, where a fan-out reads them: a proof must not take them
    for number, job in enumerate(store.job_files):
        stored = job.model_copy(update={"result_root": RESULT_ROOT})
        write_results(store, stored, f"job-of-a-fan-out-{number}", _schemas(), fraction=0.125)
    stored_results = store.paths(RESULT_ROOT)
    store.calls.clear()
    again = _ScriptedProof(kit, reference, store, root / "work-again")
    again_code = again.prove([match])
    results_after_again = store.paths(RESULT_ROOT)
    # one changed row of the lake, published
    card = _cards()["pitch_control"]
    cat = kit.catalog(run_id="run-change")
    try:
        first_row = cat.conn.execute(
            f"SELECT period, frame, canonical_team_key FROM lake.main.{card.output_table} "  # noqa: S608
            "WHERE canonical_match_key = ? ORDER BY period, frame, canonical_team_key LIMIT 1",
            [match],
        ).fetchone()
        assert first_row is not None
        changed_rows = cat.conn.execute(
            f"UPDATE lake.main.{card.output_table} SET control_fraction = control_fraction + 0.25 "  # noqa: S608
            "WHERE canonical_match_key = ? AND period IS NOT DISTINCT FROM ? AND frame IS NOT DISTINCT FROM ? "
            "AND canonical_team_key IS NOT DISTINCT FROM ?",
            [match, *first_row],
        ).fetchone()
        assert changed_rows is not None and int(changed_rows[0]) == 1
        kit.commit(cat)
    finally:
        cat.close()
    changed = _ScriptedProof(kit, reference, FolderStore(root / "bucket-changed"), root / "work-changed")
    changed_code = changed.prove([match])
    return _Proofs(
        match,
        reference,
        lake_id_before,
        files_before,
        files_after,
        real_code,
        real_lines,
        real_requests,
        store,
        objects_after_real,
        stored_results,
        again,
        again_code,
        results_after_again,
        changed,
        changed_code,
    )


def test_prove(proofs: _Proofs) -> None:
    """T34, with real jobs: each row of each card of the match is equal, so the proof ends with exit 0. Its lines
    name the largest difference of `control_fraction` and whether the row order was equal."""
    assert proofs.real_code == 0, proofs.real_lines
    lines = proofs.real_lines
    cards = {(int(line["match_key"]), str(line["card"])): line for line in lines if line["event"] == "card"}
    assert set(cards) == {(proofs.match, name) for name in _cards()}
    for (key, name), line in cards.items():
        assert (line["result"], line["rows"]) == ("equal", proofs.reference.rows[name, key].num_rows), name
        assert line["largest_difference"] == 0.0, name  # the jobs ran on the CPU of the run of the lake
        assert isinstance(line["row_order_equal"], bool), name
    (summary,) = [line for line in lines if line["event"] == "summary"]
    assert (summary["result"], summary["largest_difference"], summary["left"]) == ("equal", 0.0, 0)
    assert summary["cards"] == {"equal": 3, "different": 0, "refused": 0, "not_proven": 0, "not_current": 0}
    assert summary["row_order_equal"] == all(line["row_order_equal"] for line in cards.values())
    units = [line for line in lines if line["event"] == "unit"]
    assert {line["outcome"] for line in units} <= {"rows", "empty"} and units
    # the units of this proof ran on this host: Windows gives no peak, and a unit line then says so with a null
    if peak_rss_mb() is None:
        assert {line["peak_bytes"] for line in units} == {None}
    else:
        assert all(line["peak_bytes"] > 0 for line in units)
    assert all(line["cpu_model"] for line in units)
    assert [line["end_class"] for line in lines if line["event"] == "job"] == ["completed"] * len(proofs.real_requests)


def test_a_proof_uses_its_own_folder(proofs: _Proofs) -> None:
    """The results of the jobs of a proof are under the folder of the proof only, and the folder is gone at the end.
    The mark, the code and the stored part of the match stay: the next fan-out uses them."""
    (opening,) = [line for line in proofs.real_lines if line["event"] == "proof"]
    proof_id = str(opening["proof"])
    before = proofs.real_store.before_the_end
    assert before is not None
    results = [path for path in before if path.startswith("out/")]
    assert results and all(path.startswith(proof_prefix(proof_id)) for path in results)
    assert [path for path in results if path.endswith(MANIFEST_NAME)]
    assert {job.result_root for job in proofs.real_store.job_files} == {proof_prefix(proof_id)}
    for request in proofs.real_requests:
        assert set(request.labels) == {LAKE_LABEL, PROOF_LABEL, STEP_LABEL}
        assert request.labels[PROOF_LABEL] == proof_id
    after = proofs.objects_after_real
    assert not [path for path in after if path.startswith(("out/", "in/fanouts/"))]
    assert OWNER_MARK in after
    assert len([path for path in after if path.startswith("in/bundles/") and path.endswith(PART_MANIFEST)]) == 1
    assert len([path for path in after if path.startswith("in/code/")]) == 1


def test_a_proof_changes_no_file_of_the_lake_and_makes_the_lake_id(proofs: _Proofs) -> None:
    """T34: no row, no table and no setting. Each file of the lake has the bytes that it had, and the lake has one
    new object: its id (spec D13, D19)."""
    assert proofs.lake_id_before is None
    made = read_lake_id(proofs.again.kit.storage)
    assert made is not None
    (opened,) = [line for line in proofs.real_lines if line["event"] == "opened"]
    assert opened["lake"] == made
    before, after = proofs.files_before, proofs.files_after
    assert {path: after.get(path) for path in before} == dict(before)  # the catalog, the data and the saved config
    assert len(set(after) - set(before)) == 1, sorted(set(after) - set(before))
    assert json.loads(proofs.real_store.read(OWNER_MARK))["lake_id"] == made  # the bucket has the owner mark


def test_a_proof_takes_no_stored_result(proofs: _Proofs) -> None:
    """Valid results with other rows are where a fan-out reads them. The proof reads none of them and writes none:
    it launches each unit, and its cards are equal. It uploads no stored part again."""
    assert proofs.stored_results and proofs.results_after_again == proofs.stored_results
    again = proofs.again
    assert proofs.again_code == 0, again.lines
    assert {line["result"] for line in again.cards().values()} == {"equal"} and len(again.cards()) == 3
    touched = [path for call, path in again.store.calls if call in ("read", "list", "delete", "put")]
    assert not [path for path in touched if path.startswith(RESULT_ROOT)]
    launched = {card for job in again.files.values() for unit in job.units for card in unit.cards}
    assert launched == set(_cards())
    assert [line["uploaded_matches"] for line in again.events("staged")] == [0, 0]
    assert [path for path in again.store.puts() if path.startswith("in/bundles/")] == []


def test_prove_finds_a_changed_row_of_the_lake(proofs: _Proofs) -> None:
    """One `control_fraction` of the lake changed after the run. The card stays current (its key is the key of its
    input), and the proof finds the difference: exit 1, with the match, the card and the difference."""
    assert proofs.changed_code == 1
    cards = proofs.changed.cards()
    line = cards[proofs.match, "pitch_control"]
    assert (line["result"], line["match_key"], line["card"]) == ("different", proofs.match, "pitch_control")
    assert line["largest_difference"] == pytest.approx(0.25, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]
    assert {name: found["result"] for (_key, name), found in cards.items() if name != "pitch_control"} == {
        "shape_graphs": "equal",
        LINE_BREAKING: "equal",
    }
    assert proofs.changed.events("not_current") == []
    assert proofs.changed.summary()["result"] == "different"
