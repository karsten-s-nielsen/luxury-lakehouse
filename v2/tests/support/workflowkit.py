"""Card telemetry rows for tests (telemetry spec B7, B10): a helper module, not a test.

`visit`, `unit` and `count` make one row of `ops_card_matches`, `ops_card_runs` and `ops_card_counts`; `seed` writes
them, and `seed_many` writes the many rows of a large run. `fanout`, `job`, `delegated` and `result` make one row of
`ops_delegate_fanouts`, `ops_delegate_jobs`, `ops_delegate_matches` and `ops_delegate_units` (delegation spec D17),
and `seed_delegation` writes them. `seed_card_history` writes the
history of many runs, with the two dimension tables that name its matches. `create_views` makes the two read-model
views with plain DuckDB, from the SQL of the two dbt models. It is for a test that must not run a dbt build (the unit
tests, and the page latency test): `tests/e2e/test_dbt_handoff.py` builds the same two files with dbt, so the SQL has
one source.

`as_release_before` turns the lake of a test into one that release 0.4.4 wrote, the release before the compute
delegation (delegation plan decision 30): the two views from the model files of that release, which are kept in
`tests/fixtures/release_0_4_4/`, and no table of the delegation.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

import duckdb
import pyarrow as pa
from lakekit import LakeKit

from lakehouse.cards import SLICE_CARDS
from lakehouse.observability import TaskRow, write_task_rows
from lakehouse.runs.dbt import project_dir
from lakehouse.runs.history import DELEGATE_TABLES, TABLES, RunRow, create_card_tables, write_card_rows, write_run
from lakehouse.telemetry import AttributeValue, ResourceAttributeName

__all__ = [
    "HF",
    "LOCAL",
    "NEW_VIEW_COLUMNS",
    "RELEASE_BEFORE",
    "T0",
    "WORKFLOW_VIEWS",
    "as_release_before",
    "count",
    "create_views",
    "delegated",
    "fanout",
    "job",
    "publish_release_before",
    "result",
    "seed",
    "seed_card_history",
    "seed_delegation",
    "seed_many",
    "unit",
    "visit",
]

#: The start of the first seeded run; a row's `at` is in seconds after it.
T0: Final = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
#: The run context of an HF Jobs run on `cpu-basic`, at 0.01 USD an hour.
HF: Final[dict[str, Any]] = {
    "platform": "hf_jobs",
    "platform_source": "detected",
    "instance_type": "cpu-basic",
    "cpu_model": "AMD EPYC 7R13",
    "cpu_arch": "amd64",
    "os_type": "linux",
    "cpu_count": 2,
    "service_version": "0.2.0",
    "rate_usd_per_hour": 0.01,
    "rate_table_date": "2026-10-26",
}
#: The run context of a run on a local machine, with the platform by default: no instance type and no rate.
LOCAL: Final[dict[str, Any]] = HF | {
    "platform": "local",
    "platform_source": "default",
    "instance_type": None,
    "cpu_model": "Apple M4",
    "cpu_arch": "arm64",
    "os_type": "darwin",
    "cpu_count": 10,
    "rate_usd_per_hour": None,
}
#: The resource attributes of a run on a local machine, as `platform_info.resource_attributes` gives them.
LOCAL_RESOURCE: Final[dict[ResourceAttributeName, AttributeValue]] = {
    "service.name": "lakehouse",
    "service.version": "0.2.0",
    "lakehouse.platform": "local",
    "lakehouse.platform_source": "default",
    "lakehouse.cpu_count": 8,
    "host.arch": "arm64",
    "os.type": "darwin",
}
WORKFLOW_VIEWS: Final = ("fct_workflow_matches", "fct_workflow_runs")
#: The model files of the two views as release 0.4.4 has them: the release before the compute delegation.
RELEASE_BEFORE: Final = Path(__file__).resolve().parents[1] / "fixtures" / "release_0_4_4"
#: The columns that the compute delegation adds to the two views (delegation spec D23).
NEW_VIEW_COLUMNS: Final[Mapping[str, tuple[str, ...]]] = {
    "fct_workflow_matches": ("computed_in", "unit_seconds", "cpu_model"),
    "fct_workflow_runs": ("served_matches", "job_spend_usd", "job_spend_final"),
}
_DAY: Final = 86_400.0

_SOURCE: Final = re.compile(r"\{\{ source\('ops', '(\w+)'\) \}\}")
_REF: Final = re.compile(r"\{\{ ref\('(\w+)'\) \}\}")


def _span_id(*parts: object) -> str:
    """A span id (16 hex characters) that is the same in every process for the same parts."""
    return hashlib.sha256("|".join(str(part) for part in parts).encode("utf-8")).hexdigest()[:16]


def visit(
    run: str,
    card: str,
    match_key: int,
    outcome: str = "written",
    *,
    at: float = 0.0,
    rows: int = 10,
    times: tuple[int, int, int, int] = (5, 100, 800, 95),
    step: str | None = None,
    error_type: str | None = None,
) -> dict[str, Any]:
    """One `ops_card_matches` row. `times` is (check, build, score, write) in milliseconds; `at` is seconds after T0.
    A failed visit has the error type `ValueError` unless `error_type` names another."""
    check, build, score, write = times
    return {
        "run_id": run,
        "card": card,
        "step": step or card,
        "match_key": match_key,
        "visibility": "public",
        "outcome": outcome,
        "rows": rows if outcome == "written" else 0,
        "check_ms": check,
        "build_ms": build,
        "score_ms": score,
        "write_ms": write,
        "error_type": error_type or ("ValueError" if outcome == "failed" else None),
        "started_at": T0 + timedelta(seconds=at),
        "trace_id": "0" * 32,
        "span_id": _span_id(run, card, match_key),
    }


def unit(
    run: str,
    card: str,
    *,
    unit: str = "step",
    state: str = "ok",
    at: float = 0.0,
    duration_ms: int = 10_000,
    deferred: int = 0,
    context: Mapping[str, Any] = HF,
    code_digest: str | None = "digest-1",
    library_versions: str | None = "silly-kicks=4.145.0",
    backend: str | None = "numba",
    span_id: str | None = None,
    step: str | None = None,
) -> dict[str, Any]:
    """One `ops_card_runs` row: a card's part of a finished step, or one build of a dbt model (`unit="dbt_model"`).
    `step` is the name of the step or of the step group; with None it is the card."""
    model = unit == "dbt_model"
    return {
        "run_id": run,
        "card": card,
        "unit": unit,
        "name": step or card,
        "layer": None if model else 1,
        "state": state,
        "matches": None if model else 0,
        "rows": None if model else 0,
        "empty_matches": None if model else 0,
        "failed_matches": None if model else 0,
        "deferred_matches": None if model else deferred,
        "backend": None if model else backend,
        "library_versions": None if model else library_versions,
        "code_digest": None if model else code_digest,
        "started_at": T0 + timedelta(seconds=at),
        "duration_ms": duration_ms,
        **context,
        "trace_id": "0" * 32,
        "span_id": span_id or _span_id(run, card, at),
    }


def count(run: str, card: str, match_key: int, kind: str, reason: str, items: int) -> dict[str, Any]:
    """One `ops_card_counts` row."""
    return {"run_id": run, "card": card, "match_key": match_key, "kind": kind, "reason": reason, "items": items}


def fanout(
    run: str,
    step: str,
    end_state: str = "complete",
    *,
    at: float = 0.0,
    counts: tuple[int, int, int, int, int, int, int, int] = (0, 0, 0, 0, 0, 0, 0, 0),
) -> dict[str, Any]:
    """One `ops_delegate_fanouts` row. `counts` is (stale matches, matches that needed a job, units, jobs, served
    matches, compared matches, local matches, matches with no plan); `at` is seconds after T0."""
    stale, job_matches, units, jobs, served, compared, local, no_plan = counts
    return {
        "run_id": run,
        "step": step,
        "code_id": "c" * 64,
        "opened_at": T0 + timedelta(seconds=at),
        "budget_seconds": 3600.0,
        "stale_matches": stale,
        "job_matches": job_matches,
        "units": units,
        "jobs": jobs,
        "served_matches": served,
        "compared_matches": compared,
        "local_matches": local,
        "no_plan_matches": no_plan,
        "plan_seconds": 1.0,
        "stage_seconds": 2.0,
        "wait_seconds": 3.0,
        "uploaded_bytes": 0,
        "comparisons": 0,
        "largest_difference": None,
        "differences": "[]",
        "end_state": end_state,
        "trace_id": "0" * 32,
        "span_id": _span_id(run, step, "fanout"),
    }


def job(
    run: str,
    job_id: str,
    kind: str = "launched",
    *,
    step: str | None = "line_breaking",
    launched_by: str | None = None,
    timeout: int | None = 7200,
    rate: float | None = 0.03,
    started: float | None = None,
    ended: float | None = None,
    end_class: str | None = None,
    created: float | None = 0.0,
) -> dict[str, Any]:
    """One `ops_delegate_jobs` row, that the run `run` wrote: a `launched` row, or an `ended` row with the end class
    `end_class`. `launched_by` is the run that launched the job; with None it is `run`. `started` and `ended` are
    seconds after T0, and None is a time that the record of the job does not have. So is `created`, which only an
    `ended` row has. `rate` is in USD for an hour."""
    return {
        "run_id": run,
        "row_kind": kind,
        "job_id": job_id,
        "launched_run_id": launched_by or run,
        "step": step,
        "flavor": "cpu-upgrade",
        "timeout_seconds": timeout,
        "created_at": T0 + timedelta(seconds=created) if kind == "ended" and created is not None else None,
        "started_at": None if started is None else T0 + timedelta(seconds=started),
        "ended_at": None if ended is None else T0 + timedelta(seconds=ended),
        "end_class": end_class,
        "rate_usd_per_hour": rate,
        "rate_table_date": "2026-10-26",
        "trace_id": "0" * 32,
        "span_id": _span_id(run, job_id, kind),
    }


def delegated(
    run: str,
    card: str,
    match_key: int,
    source: str = "served",
    *,
    step: str | None = None,
    reason: str | None = None,
    unit_seconds: float = 111.0,
    cpu_model: str = "AMD EPYC 7R13",
) -> dict[str, Any]:
    """One `ops_delegate_matches` row: where the rows of one stale card of one match came from in the run (`served`,
    `compared` or `local`). A `local` row has the reason `no_job` unless `reason` names another. A `served` row has
    the seconds and the CPU model of its units; the defaults are those of one `result` row."""
    served = source == "served"
    return {
        "run_id": run,
        "step": step or card,
        "card": card,
        "match_key": match_key,
        "source": source,
        "reason": reason or ("no_job" if source == "local" else None),
        "unit_seconds": unit_seconds if served else None,
        "cpu_model": cpu_model if served else None,
        "trace_id": "0" * 32,
        "span_id": _span_id(run, card, match_key, "source"),
    }


def result(
    run: str,
    card: str,
    match_key: int,
    job_id: str,
    *,
    period: int | None = 1,
    attempt: int = 1,
    outcome: str = "rows",
    seconds: tuple[float, float, float] = (1.0, 10.0, 100.0),
    cpu_model: str = "AMD EPYC 7R13",
    step: str | None = None,
) -> dict[str, Any]:
    """One `ops_delegate_units` row: the result of one unit of the job `job_id` for one card, that the run `run`
    read. `seconds` is (check, build, score). `period` None is a unit of the whole match."""
    check, build, score = seconds
    return {
        "run_id": run,
        "step": step or card,
        "card": card,
        "match_key": match_key,
        "period": period,
        "attempt": attempt,
        "job_id": job_id,
        "outcome": outcome,
        "rows": 10 if outcome == "rows" else 0,
        "check_seconds": check,
        "build_seconds": build,
        "score_seconds": score,
        "peak_bytes": None,
        "cpu_model": cpu_model,
        "error_type": "ValueError" if outcome == "raised" else None,
        "trace_id": "0" * 32,
        "span_id": _span_id(run, card, match_key, period, attempt, job_id),
    }


def seed_delegation(
    conn: duckdb.DuckDBPyConnection,
    *,
    fanouts: Iterable[Mapping[str, Any]] = (),
    jobs: Iterable[Mapping[str, Any]] = (),
    sources: Iterable[Mapping[str, Any]] = (),
    results: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Write rows of the four tables of the delegation (a table is made when it is absent): fan-out rows, job rows,
    the source rows of `delegated` and the unit rows of `result`."""
    write_card_rows(conn, "ops_delegate_fanouts", list(fanouts))
    write_card_rows(conn, "ops_delegate_jobs", list(jobs))
    write_card_rows(conn, "ops_delegate_matches", list(sources))
    write_card_rows(conn, "ops_delegate_units", list(results))


def seed(
    conn: duckdb.DuckDBPyConnection,
    *,
    visits: Iterable[Mapping[str, Any]] = (),
    units: Iterable[Mapping[str, Any]] = (),
    counts: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Write card rows to the three tables (they are made when they are absent)."""
    write_card_rows(conn, "ops_card_matches", list(visits))
    write_card_rows(conn, "ops_card_runs", list(units))
    write_card_rows(conn, "ops_card_counts", list(counts))


def seed_many(
    conn: duckdb.DuckDBPyConnection,
    *,
    visits: Iterable[Mapping[str, Any]] = (),
    units: Iterable[Mapping[str, Any]] = (),
    counts: Iterable[Mapping[str, Any]] = (),
) -> None:
    """As `seed`, for the rows of a large run. `seed` binds one parameter for each value, which takes about one
    second for 4 000 visits. This writes the rows of each table from one Arrow table, also with one statement, so a
    table gets one data file for each call, as it does from a run."""
    create_card_tables(conn)
    for table, rows in (("ops_card_matches", visits), ("ops_card_runs", units), ("ops_card_counts", counts)):
        found = list(rows)
        if not found:
            continue
        names = [name for name, _ in TABLES[table]]
        columns = ", ".join(f'"{name}"' for name in names)
        conn.register("seeded_card_rows", pa.table({name: [row[name] for row in found] for name in names}))
        try:
            conn.execute(f"INSERT INTO lake.main.{table} ({columns}) SELECT {columns} FROM seeded_card_rows")  # noqa: S608 - constant names
        finally:
            conn.unregister("seeded_card_rows")


def view_sql(name: str, folder: Path | None = None) -> str:
    """The SQL of one read-model view for the catalog `lake`: the text of its model file, with each `source` and
    `ref` call replaced by the name of its relation. `folder` holds the model file; with None it is the folder of
    the dbt project."""
    sql = ((folder or project_dir() / "models" / "gold") / f"{name}.sql").read_text(encoding="utf-8")
    sql = _REF.sub(r"lake.main.\1", _SOURCE.sub(r"lake.main.\1", sql))
    if "{{" in sql or "{%" in sql:
        raise ValueError(f"{name}.sql holds dbt code that this helper does not render")
    return sql


def create_views(conn: duckdb.DuckDBPyConnection) -> None:
    """Make the three card tables and the two read-model views in the catalog `lake`, without dbt (`view_sql`)."""
    create_card_tables(conn)
    for name in WORKFLOW_VIEWS:
        conn.execute(f"CREATE OR REPLACE VIEW lake.main.{name} AS {view_sql(name)}")


def as_release_before(conn: duckdb.DuckDBPyConnection) -> None:
    """Make the lake of `conn` one that the release before the compute delegation wrote (delegation plan decision
    30): each of the two views is the view of that release, without the six new columns, and the four tables of the
    delegation are gone. The card rows stay. It is the lake that a new release meets between its deploy and its
    first run."""
    for name in WORKFLOW_VIEWS:
        conn.execute(f"CREATE OR REPLACE VIEW lake.main.{name} AS {view_sql(name, RELEASE_BEFORE)}")
    for table in DELEGATE_TABLES:
        conn.execute(f"DROP TABLE IF EXISTS lake.main.{table}")


def seed_card_history(kit: LakeKit, *, runs: int, matches: Mapping[str, int], now: datetime) -> None:
    """`runs` runs of the calculation layer, one for each of the days before `now`. In each run, each compute card
    visits the count of matches that `matches` gives for it (none for a card that it does not name): it writes one
    match in five and finds the others current, and dbt builds each of its cards once. A run is one insert for each
    card table, so each table holds one data file for a run, as published runs leave them. The two dimension tables
    name the matches, as the gold layer does."""
    compute = [card.id for card in SLICE_CARDS if card.type == "compute"]
    built = [
        card.id
        for card in SLICE_CARDS
        if card.type in ("view", "mart") or (card.type == "source" and not card.outputs.tables)
    ]
    top = max(matches.values(), default=0)
    width = max(2, len(str(runs - 1)))
    first = (now - T0).total_seconds() - runs * _DAY  # the builders count seconds from T0
    cat = kit.catalog(run_id="seed-card-history")
    try:
        create_views(cat.conn)
        cat.conn.execute(
            "CREATE TABLE lake.main.dim_teams AS SELECT i AS team_key, 'Team ' || i AS team_name FROM range(40) AS t(i)"
        )
        cat.conn.execute(
            "CREATE TABLE lake.main.dim_matches AS "
            "SELECT i AS match_key, i % 40 AS home_team_key, (i + 7) % 40 AS away_team_key, "
            "DATE '2024-06-14' AS match_date "
            "FROM range(1, ?) AS t(i)",
            [top + 1],
        )
        for number in range(runs):
            run, at = f"seeded-{number:0{width}d}", first + number * _DAY
            started = T0 + timedelta(seconds=at)
            write_run(
                cat.conn,
                RunRow(run, "schedule", "ok", None, started, started + timedelta(hours=1), top, 0, 0, 0, 0, 0),
            )
            visited = [(card, match) for card in compute for match in range(1, matches.get(card, 0) + 1)]
            seed_many(
                cat.conn,
                visits=[
                    visit(
                        run,
                        card,
                        match,
                        "written" if (match + number) % 5 == 0 else "done",
                        at=at + match,
                        times=(5 + match % 7, 100, 700 + (match * 7 + number) % 300, 95),
                    )
                    for card, match in visited
                ],
                units=[
                    *(unit(run, card, at=at, duration_ms=600_000) for card in compute),
                    *(unit(run, card, unit="dbt_model", at=at + 3_000, duration_ms=2_000) for card in built),
                ],
                counts=[
                    row
                    for card, match in visited
                    for row in (
                        count(run, card, match, "input", "", 1_000),
                        *([count(run, card, match, "rejected", "unlinked_action", 3)] if match % 25 == 0 else []),
                    )
                ],
            )
        kit.commit(cat)
    finally:
        cat.close()


def publish_release_before(kit: LakeKit, run_id: str = "r1") -> None:
    """Publish a lake that the release before the compute delegation wrote (`as_release_before`), with one run that
    the run pages show: its history row, its task row with a process cost of 0.02 USD, and one visit of
    `pitch_control`. The name of its step holds no word that the public page refuses."""
    cat = kit.catalog(run_id=f"seed-{run_id}")
    try:
        create_views(cat.conn)
        write_run(cat.conn, RunRow(run_id, "schedule", "ok", None, T0, T0 + timedelta(minutes=5), 1, 0, 0, 0, 0, 0))
        seed(cat.conn, visits=[visit(run_id, "pitch_control", 1)], units=[unit(run_id, "pitch_control")])
        as_release_before(cat.conn)
        kit.commit(cat)
    finally:
        cat.close()
    row = TaskRow(
        run_id=run_id,
        task="lakehouse.run",
        parent_task=None,
        layer=None,
        started_at=T0.isoformat(),
        duration_seconds=12.5,
        row_count=None,
        state="ok",
        visibility=None,
        execution_context="hf_job",
        flavour="cpu-basic",
        cost_usd=0.02,
        cost_error=None,
    )
    write_task_rows(kit.storage, run_id, [row])
