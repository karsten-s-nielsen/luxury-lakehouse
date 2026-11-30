"""Card telemetry rows for tests (telemetry spec B7, B10): a helper module, not a test.

`visit`, `unit` and `count` make one row of `ops_card_matches`, `ops_card_runs` and `ops_card_counts`; `seed` writes
them, and `seed_many` writes the many rows of a large run. `seed_card_history` writes the history of many runs, with
the two dimension tables that name its matches. `create_views` makes the two read-model views with plain
DuckDB, from the SQL of the two dbt models. It is for a test that must not run a dbt build (the unit tests, and the
page latency test): `tests/e2e/test_dbt_handoff.py` builds the same two files with dbt, so the SQL has one source.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Final

import duckdb
import pyarrow as pa
from lakekit import LakeKit

from lakehouse.cards import SLICE_CARDS
from lakehouse.runs.dbt import project_dir
from lakehouse.runs.history import TABLES, RunRow, create_card_tables, write_card_rows, write_run
from lakehouse.telemetry import AttributeValue, ResourceAttributeName

__all__ = [
    "HF",
    "LOCAL",
    "T0",
    "WORKFLOW_VIEWS",
    "count",
    "create_views",
    "seed",
    "seed_card_history",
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
) -> dict[str, Any]:
    """One `ops_card_runs` row: a card's part of a finished step, or one build of a dbt model (`unit="dbt_model"`)."""
    model = unit == "dbt_model"
    return {
        "run_id": run,
        "card": card,
        "unit": unit,
        "name": card,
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


def view_sql(name: str) -> str:
    """The SQL of one read-model view for the catalog `lake`: the text of its model file, with each `source` and
    `ref` call replaced by the name of its relation."""
    sql = (project_dir() / "models" / "gold" / f"{name}.sql").read_text(encoding="utf-8")
    sql = _REF.sub(r"lake.main.\1", _SOURCE.sub(r"lake.main.\1", sql))
    if "{{" in sql or "{%" in sql:
        raise ValueError(f"{name}.sql holds dbt code that this helper does not render")
    return sql


def create_views(conn: duckdb.DuckDBPyConnection) -> None:
    """Make the three card tables and the two read-model views in the catalog `lake`, without dbt (`view_sql`)."""
    create_card_tables(conn)
    for name in WORKFLOW_VIEWS:
        conn.execute(f"CREATE OR REPLACE VIEW lake.main.{name} AS {view_sql(name)}")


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
