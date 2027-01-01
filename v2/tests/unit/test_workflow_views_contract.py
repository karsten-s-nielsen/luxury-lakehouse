"""The contracts of the two read-model views of the calc-layer telemetry (telemetry spec B10).

A dbt build enforces the names and the types (the e2e tier). The first tests read the model file only: every column
has a type and a description, a time or a cost column names its unit, and the column list is the one that the service
reads. A column that goes away or changes its name breaks the Workflows page, so the list is pinned here.

The second part makes the two views on a small lake, from the SQL of the two model files and without a dbt build
(`workflowkit.create_views`). It holds what the views say of a run that delegated (delegation spec D17 and D23, T39):
where the rows of a visit were computed, the times of a run without its served visits, and the spend of its HF Jobs.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

import duckdb
import pytest
import yaml
from lakekit import LakeKit
from workflowkit import NEW_VIEW_COLUMNS, T0, create_views, delegated, job, result, seed, seed_delegation, unit, visit

from lakehouse.delegate.report import run_job_spend
from lakehouse.observability import JobSpendUnknownError
from lakehouse.runs.dbt import project_dir

_MATCH_COLUMNS = (
    "run_id",
    "card",
    "step",
    "match_key",
    "visibility",
    "outcome",
    "rows",
    "check_ms",
    "build_ms",
    "score_ms",
    "write_ms",
    "process_ms",
    "error_type",
    "started_at",
    "trace_id",
    "span_id",
    "computed_in",
    "unit_seconds",
    "cpu_model",
)
_RUN_COLUMNS = (
    "run_id",
    "card",
    "state",
    "started_at",
    "duration_ms",
    "builds",
    "layer",
    "matches_written",
    "matches_done",
    "matches_empty",
    "matches_failed",
    "matches_deferred",
    "served_matches",
    "rows",
    "check_ms",
    "build_ms",
    "score_ms",
    "write_ms",
    "process_ms",
    "first_written_seconds",
    "median_written_seconds",
    "p90_written_seconds",
    "median_done_check_seconds",
    "items_input",
    "items_excluded",
    "items_rejected",
    "items_warning",
    "backend",
    "library_versions",
    "code_digest",
    "platform",
    "platform_source",
    "instance_type",
    "cpu_model",
    "cpu_arch",
    "os_type",
    "cpu_count",
    "service_version",
    "rate_usd_per_hour",
    "rate_table_date",
    "cost_usd",
    "cost_note",
    "job_spend_usd",
    "job_spend_final",
    "changed_library_versions",
    "changed_backend",
    "changed_platform",
    "changed_instance_type",
    "changed_processor",
    "changed_service_version",
    "changed_code_digest",
)
_VIEWS = {"fct_workflow_matches": _MATCH_COLUMNS, "fct_workflow_runs": _RUN_COLUMNS}


def _columns(model: str) -> list[dict[str, Any]]:
    declared = yaml.safe_load((project_dir() / "models" / "gold" / "_gold__models.yml").read_text(encoding="utf-8"))
    found = [entry for entry in declared["models"] if entry["name"] == model]
    assert len(found) == 1, f"{model} is declared {len(found)} times in _gold__models.yml"
    return list(found[0]["columns"])


@pytest.mark.parametrize("model", sorted(_VIEWS))
def test_a_workflow_view_has_the_columns_of_the_read_model_in_order(model: str) -> None:
    assert tuple(column["name"] for column in _columns(model)) == _VIEWS[model]


@pytest.mark.parametrize("model", sorted(_VIEWS))
def test_every_column_of_a_workflow_view_has_a_type_and_a_description(model: str) -> None:
    for column in _columns(model):
        assert column.get("data_type"), f"{model}.{column['name']} has no data type"
        assert len(str(column.get("description", "")).split()) >= 3, f"{model}.{column['name']} is not described"


@pytest.mark.parametrize("model", sorted(_VIEWS))
def test_a_time_or_a_cost_column_of_a_workflow_view_names_its_unit(model: str) -> None:
    # A first-time reader must know what the number is (UI rule: scale and direction).
    units = {"_ms": "millisecond", "_seconds": "second", "_usd": "USD", "_usd_per_hour": "USD"}
    for column in _columns(model):
        for suffix, word in units.items():
            if str(column["name"]).endswith(suffix):
                assert word.lower() in str(column["description"]).lower(), f"{model}.{column['name']}: no {word}"


def test_a_state_or_an_outcome_column_names_every_value_and_the_good_one() -> None:
    [state] = [column for column in _columns("fct_workflow_runs") if column["name"] == "state"]
    assert all(f"`{value}`" in state["description"] for value in ("ok", "partial", "failed", "open"))
    assert "good value" in state["description"]
    [outcome] = [column for column in _columns("fct_workflow_matches") if column["name"] == "outcome"]
    assert all(f"`{value}`" in outcome["description"] for value in ("written", "done", "empty", "failed", "abandoned"))
    [note] = [column for column in _columns("fct_workflow_runs") if column["name"] == "cost_note"]
    assert all(
        f"`{value}`" in note["description"]
        for value in ("run not finished", "not priced", "unknown instance type", "no match visited")
    )


def _one_line(text: object) -> str:
    return " ".join(str(text).split())


def test_the_visibility_of_a_visit_is_a_copy_and_its_two_texts_say_so() -> None:
    """Spec O16: `ops_card_matches.visibility` is the visibility of the match at the time of the visit. No code
    updates it when a match changes its visibility (S1 changes `ops_matches`). So it must never decide who may see a
    row. The text of the column says so in the table and in the view, where a reader of the model meets it."""
    [column] = [column for column in _columns("fct_workflow_matches") if column["name"] == "visibility"]
    declared = yaml.safe_load((project_dir() / "models" / "gold" / "_ops__sources.yml").read_text(encoding="utf-8"))
    [table] = [
        table for source in declared["sources"] for table in source["tables"] if table["name"] == "ops_card_matches"
    ]
    [copy] = [column for column in table.get("columns", []) if column["name"] == "visibility"]
    for told in (_one_line(column["description"]), _one_line(copy["description"])):
        assert "at the time of the visit" in told, told
        assert "No code updates it" in told, told
        assert "`ops_matches`" in told and "who may see a row" in told, told


# --- the views of a run that delegated (delegation spec D17, D23; T39) -----------------------------------------------

#: The step group of the two frame cards: the step of their jobs, of their visits and of their run rows.
_GROUP = "pitch_control+shape_graphs"
_FRAME_CARDS = ("pitch_control", "shape_graphs")
#: The four times of a served visit in milliseconds: the run checked and wrote, and it did not build or score.
_SERVED = (5, 0, 0, 95)
_NEW_TYPES = {
    "fct_workflow_matches": {"computed_in": "varchar", "unit_seconds": "double", "cpu_model": "varchar"},
    "fct_workflow_runs": {"served_matches": "bigint", "job_spend_usd": "double", "job_spend_final": "boolean"},
}


@contextmanager
def _lake(kit: LakeKit) -> Generator[duckdb.DuckDBPyConnection]:
    """A working catalog with the card tables, the tables of the delegation and the two views."""
    with kit.working("views") as cat:
        create_views(cat.conn)
        yield cat.conn


def _read(conn: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = conn.execute(sql)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def _visits(conn: duckdb.DuckDBPyConnection, run: str, card: str) -> dict[int, tuple[Any, ...]]:
    """Match -> (computed in, unit seconds, CPU model) of the visits of a card in a run. A visit has one row."""
    rows = _read(conn, "SELECT * FROM lake.main.fct_workflow_matches")
    found = [row for row in rows if (row["run_id"], row["card"]) == (run, card)]
    visits = {row["match_key"]: (row["computed_in"], row["unit_seconds"], row["cpu_model"]) for row in found}
    assert len(visits) == len(found)
    return visits


def _runs(conn: duckdb.DuckDBPyConnection) -> dict[tuple[str, str], dict[str, Any]]:
    """(run, card) -> the row of the runs view."""
    return {(row["run_id"], row["card"]): row for row in _read(conn, "SELECT * FROM lake.main.fct_workflow_runs")}


def _spends(conn: duckdb.DuckDBPyConnection) -> dict[tuple[str, str], tuple[Any, Any]]:
    """(run, card) -> (the job spend in USD, whether it is final)."""
    return {pair: (row["job_spend_usd"], row["job_spend_final"]) for pair, row in _runs(conn).items()}


def _frame_run(run: str, *, at: float = 0.0) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """One visit and the finished step of each of the two frame cards in a run."""
    visits = [visit(run, card, 1, at=at, step=_GROUP) for card in _FRAME_CARDS]
    return visits, [unit(run, card, at=at, step=_GROUP) for card in _FRAME_CARDS]


@pytest.mark.parametrize("model", sorted(_VIEWS))
def test_view_columns(kit: LakeKit, model: str) -> None:
    """The six new columns have their types in the view, and the contract of the models file names the same types.
    The view gives its columns in the order of the contract: a dbt build with an enforced contract needs that."""
    with _lake(kit) as conn:
        described = {str(row[0]): str(row[1]).lower() for row in conn.execute(f"DESCRIBE lake.main.{model}").fetchall()}
    declared = {column["name"]: str(column["data_type"]).lower() for column in _columns(model)}
    assert tuple(_NEW_TYPES[model]) == NEW_VIEW_COLUMNS[model]
    for name, kind in _NEW_TYPES[model].items():
        assert (described[name], declared[name]) == (kind, kind), name
    assert tuple(described) == _VIEWS[model]


def test_computed_in(kit: LakeKit) -> None:
    """T39: a visit is `job` only when the card has a `served` row for the match in the run. A compared match, a match
    of the local loop and a match that the fan-out never saw are `run`, with no unit second and no CPU model. A
    served visit has the unit seconds and the CPU model of its own row. The break: a compared match that reads as
    computed in a job, or a visit that counts twice."""
    with _lake(kit) as conn:
        seed(
            conn,
            visits=[
                visit("r1", "pitch_control", 1, times=_SERVED, step=_GROUP),
                *(visit("r1", "pitch_control", match, at=match, step=_GROUP) for match in (2, 3, 4)),
                visit("r1", "shape_graphs", 2, at=2, step=_GROUP),
                visit("r2", "pitch_control", 2, at=60, step=_GROUP),
            ],
        )
        two_models = "AMD EPYC 7R13, Intel Xeon 8375C"
        first = delegated("r1", "pitch_control", 1, step=_GROUP, unit_seconds=211.0, cpu_model=two_models)
        seed_delegation(
            conn,
            sources=[
                first,
                first,  # a row that is stored twice gives no second visit
                delegated("r1", "pitch_control", 2, "compared", step=_GROUP),
                delegated("r1", "pitch_control", 3, "local", step=_GROUP),
                # the same match is served for another card of the run, and for the same card in another run
                delegated("r1", "shape_graphs", 2, step=_GROUP, unit_seconds=24.5),
                delegated("r2", "pitch_control", 2, step=_GROUP, unit_seconds=222.0),
            ],
            # a compared match has unit rows, and the run computed its rows
            results=[result("r1", "pitch_control", 2, "j1", period=1, step=_GROUP)],
        )
        assert _visits(conn, "r1", "pitch_control") == {
            1: ("job", 211.0, two_models),
            2: ("run", None, None),
            3: ("run", None, None),
            4: ("run", None, None),
        }
        assert _visits(conn, "r1", "shape_graphs") == {2: ("job", 24.5, "AMD EPYC 7R13")}
        assert _visits(conn, "r2", "pitch_control") == {2: ("job", 222.0, "AMD EPYC 7R13")}


def test_median_leaves_out_served_visits(kit: LakeKit) -> None:
    """T39: the times of a written match of a run are those of the visits that the run computed. A served visit has
    no build time and no score time: in the median it reads as a fast compute of the run (spec D23). The run counts
    its served visits apart. The break: a median of 0.6 s, a 90th percentile of 0.92 s and a first match of 0.1 s."""
    computed = {3: (5, 100, 800, 95), 4: (5, 100, 400, 95), 5: (5, 100, 600, 95)}  # 1.0 s, 0.6 s and 0.8 s
    with _lake(kit) as conn:
        seed(
            conn,
            visits=[
                *(visit("r1", "pitch_control", match, at=match, times=_SERVED, step=_GROUP) for match in (1, 2)),
                *(
                    visit("r1", "pitch_control", match, at=match, times=times, step=_GROUP)
                    for match, times in computed.items()
                ),
                visit("r1", "pitch_control", 6, "done", at=6, times=(7, 0, 0, 0), step=_GROUP),
                # each written match of this card came from a job
                *(visit("r1", "shape_graphs", match, at=match, times=_SERVED, step=_GROUP) for match in (1, 2)),
            ],
            units=[unit("r1", card, step=_GROUP) for card in _FRAME_CARDS],
        )
        seed_delegation(
            conn, sources=[delegated("r1", card, match, step=_GROUP) for card in _FRAME_CARDS for match in (1, 2)]
        )
        runs = _runs(conn)
    told = (
        "matches_written",
        "served_matches",
        "first_written_seconds",
        "median_written_seconds",
        "p90_written_seconds",
    )
    pitch = runs["r1", "pitch_control"]
    assert [pitch[name] for name in told] == [5, 2, pytest.approx(1.0), pytest.approx(0.8), pytest.approx(0.96)]
    assert pitch["median_done_check_seconds"] == pytest.approx(0.007)
    assert [runs["r1", "shape_graphs"][name] for name in told] == [2, 2, None, None, None]


def test_job_spend_of_a_run(kit: LakeKit) -> None:
    """T39 (spec D17): the spend of a job counts for the run that launched it, also when a later run wrote its end.
    The cards of a job share its spend by their unit seconds, and a result that two runs read counts once. With no
    unit row the cards of the step share it in equal parts. A spend with no known end is the cost of the whole time
    limit, and it is not final. The break: a spend in the run that read the end, or a card with the whole spend."""
    with _lake(kit) as conn:
        first, second = _frame_run("r1"), _frame_run("r2", at=3600)
        seed(
            conn,
            visits=[*first[0], *second[0], visit("r1", "line_breaking", 1), visit("r2", "line_breaking", 1, at=3600)],
            units=[*first[1], *second[1], unit("r1", "line_breaking"), unit("r2", "line_breaking", at=3600)],
        )
        seed_delegation(
            conn,
            jobs=[
                # 0.03 USD: one hour at 0.03 USD an hour
                job("r1", "j1", step=_GROUP),
                job("r1", "j1", "ended", step=_GROUP, started=0, ended=3600, end_class="completed"),
                # 0.015 USD: half an hour. The next run read its end
                job("r1", "j2", step=_GROUP),
                job("r2", "j2", "ended", step=_GROUP, launched_by="r1", started=0, ended=1800, end_class="cancelled"),
                # at most 0.06 USD: no end, so the time limit of two hours
                job("r1", "j3", step="line_breaking"),
            ],
            results=[
                # the unit seconds of j1: 90 for the one card, 30 for the other
                result("r1", "pitch_control", 1, "j1", seconds=(0.0, 30.0, 60.0), step=_GROUP),
                result("r1", "shape_graphs", 1, "j1", seconds=(0.0, 10.0, 20.0), step=_GROUP),
                # the next run read the same result of j1: it is no second result
                result("r2", "pitch_control", 1, "j1", seconds=(0.0, 30.0, 60.0), step=_GROUP),
            ],
        )
        spends = _spends(conn)
    assert spends == {
        ("r1", "pitch_control"): (pytest.approx(0.0225 + 0.0075), True),
        ("r1", "shape_graphs"): (pytest.approx(0.0075 + 0.0075), True),
        ("r1", "line_breaking"): (pytest.approx(0.06), False),
        ("r2", "pitch_control"): (0.0, True),
        ("r2", "shape_graphs"): (0.0, True),
        ("r2", "line_breaking"): (0.0, True),
    }


def test_cards_with_no_unit_second_share_a_job_in_equal_parts(kit: LakeKit) -> None:
    """A job whose unit rows have no second (each unit found its result current, or raised at once) is shared in equal
    parts by the cards that have a unit row: the step has three cards here, and two of them were in the job."""
    with _lake(kit) as conn:
        step = "a+b+c"
        seed(conn, units=[unit("r1", card, step=step) for card in ("a", "b", "c")])
        seed_delegation(
            conn,
            jobs=[
                job("r1", "j1", step=step),
                job("r1", "j1", "ended", step=step, started=0, ended=3600, end_class="failed"),
            ],
            results=[
                result("r1", "a", 1, "j1", outcome="raised", seconds=(0.0, 0.0, 0.0), step=step),
                result("r1", "b", 1, "j1", outcome="raised", seconds=(0.0, 0.0, 0.0), step=step),
            ],
        )
        spends = _spends(conn)
    assert spends == {
        ("r1", "a"): (pytest.approx(0.015), True),
        ("r1", "b"): (pytest.approx(0.015), True),
        ("r1", "c"): (0.0, True),
    }


_SPEND_CASES = [
    # a job that ran: its rate for its run time, final
    job("r1", "ran"),
    job("r1", "ran", "ended", started=10, ended=1810, end_class="completed"),
    # a job that never ran: no spend, final
    job("r1", "never"),
    job("r1", "never", "ended", end_class="cancelled"),
    # a job with no end: at most its time limit
    job("r1", "active", timeout=3600),
    # a job that HF no longer knows: at most its time limit
    job("r1", "gone", timeout=1800),
    job("r2", "gone", "ended", launched_by="r1", timeout=1800, end_class="unknown", created=None),
    # a job whose record has a start and no end: at most its time limit
    job("r1", "open", timeout=900),
    job("r1", "open", "ended", timeout=900, started=10, end_class="failed"),
    # two runs read the end of one job: the row with both times is its record
    job("r1", "twice"),
    job("r2", "twice", "ended", launched_by="r1", end_class="unknown", created=None),
    job("r3", "twice", "ended", launched_by="r1", started=0, ended=600, end_class="completed"),
    # a job with no `launched` row: the run that launched it is the one of its label
    job("r3", "label", "ended", launched_by="r2", started=0, ended=7200, end_class="timeout", rate=0.6),
    # the jobs of a second run, one of them of another step
    job("r2", "other", step=_GROUP, rate=0.6),
    job("r2", "other", "ended", step=_GROUP, started=0, ended=360, end_class="completed", rate=0.6),
]


def test_spend_sql_equals_the_view(kit: LakeKit) -> None:
    """Plan decision 24: the view has the rule of the spend of a job a second time, because a dbt model imports no
    Python. On one lake with a job of each case of the rule, the spend of each run in the view (the sum over its
    cards, and whether each part is final) is the spend that `status` and the run pages read (`run_job_spend`)."""
    cards = ("line_breaking", *_FRAME_CARDS)
    with _lake(kit) as conn:
        for run in ("r1", "r2", "r3"):
            frames = _frame_run(run)
            seed(
                conn,
                visits=[*frames[0], visit(run, "line_breaking", 1)],
                units=[*frames[1], unit(run, "line_breaking")],
            )
        seed_delegation(conn, jobs=_SPEND_CASES)
        runs = _runs(conn)
        expected = {run: run_job_spend(conn, run) for run in ("r1", "r2", "r3")}
    assert {run: spend and spend.jobs for run, spend in expected.items()} == {"r1": 6, "r2": 2, "r3": None}
    assert expected["r1"] is not None and not expected["r1"].final
    assert expected["r2"] is not None and expected["r2"].final
    for run, spend in expected.items():
        parts = [runs[run, card] for card in cards]
        assert sum(part["job_spend_usd"] for part in parts) == pytest.approx(spend.usd if spend else 0.0, abs=1e-9), run
        assert all(part["job_spend_final"] for part in parts) is (spend.final if spend else True), run


def test_a_run_that_has_only_a_job_spend_for_a_card_is_an_open_run(kit: LakeKit) -> None:
    """A run was killed after it launched its jobs and before it stored a row of the step. The next run records the
    end of each job, for the run of its label. That run has no other row of the cards: the view gives it one for each
    card of the step, so no sum over the runs of a card leaves out the spend (spec G12). The row is `open`, at the
    time of the first job. A run with no row and no job time has no place on a time axis: the view has no row."""
    with _lake(kit) as conn:
        frames = _frame_run("r2", at=7200)
        seed(conn, visits=frames[0], units=frames[1])
        seed_delegation(
            conn,
            jobs=[
                job(
                    "r2",
                    "j1",
                    "ended",
                    step=_GROUP,
                    launched_by="r1",
                    started=900,
                    ended=2700,
                    created=600,
                    end_class="cancelled",
                ),
                job(
                    "r2", "j2", "ended", step=_GROUP, launched_by="r1", started=None, created=300, end_class="cancelled"
                ),
                job("r0", "j3", step=_GROUP),  # launched, and no row tells a time of the run
            ],
        )
        runs = _runs(conn)
    assert sorted(runs) == [
        ("r1", "pitch_control"),
        ("r1", "shape_graphs"),
        ("r2", "pitch_control"),
        ("r2", "shape_graphs"),
    ]
    for card in _FRAME_CARDS:
        row = runs["r1", card]
        assert (row["state"], row["started_at"]) == ("open", T0 + timedelta(seconds=300))
        assert (row["job_spend_usd"], row["job_spend_final"]) == (pytest.approx(0.0075), True)
        assert (row["cost_usd"], row["cost_note"]) == (None, "run not finished")
        assert (row["matches_written"], row["served_matches"], row["builds"]) == (0, 0, 0)
        assert (runs["r2", card]["job_spend_usd"], runs["r2", card]["job_spend_final"]) == (0.0, True)


def test_a_job_spend_that_is_not_known_is_null_and_not_final(kit: LakeKit) -> None:
    """A job row with no rate (a flavour that the dated rate table does not hold) has no spend. The spend of its card
    is then not known: null and not final, never the sum of the other jobs and never a zero (the rule of `cost_usd`).
    A card of the run whose jobs have a spend keeps its number."""
    with _lake(kit) as conn:
        frames = _frame_run("r1")
        seed(
            conn, visits=[*frames[0], visit("r1", "line_breaking", 1)], units=[*frames[1], unit("r1", "line_breaking")]
        )
        seed_delegation(
            conn,
            jobs=[
                job("r1", "j1", step=_GROUP, rate=None),
                job("r1", "j1", "ended", step=_GROUP, started=0, ended=3600, end_class="completed", rate=None),
                job("r1", "j2", step=_GROUP),
                job("r1", "j2", "ended", step=_GROUP, started=0, ended=3600, end_class="completed"),
                job("r1", "j3", step="line_breaking"),
                job("r1", "j3", "ended", step="line_breaking", started=0, ended=3600, end_class="completed"),
            ],
        )
        spends = _spends(conn)
        with pytest.raises(JobSpendUnknownError, match="j1"):
            run_job_spend(conn, "r1")
    assert spends == {
        ("r1", "pitch_control"): (None, False),
        ("r1", "shape_graphs"): (None, False),
        ("r1", "line_breaking"): (pytest.approx(0.03), True),
    }


def test_a_lake_with_no_row_of_the_delegation_has_no_job_in_its_views(kit: LakeKit) -> None:
    """A lake that never delegated has the four tables with no row. Each visit is of the run, and each card of a run
    has a job spend of 0 that is final. A dbt model visits no match, so its count of served matches is null."""
    with _lake(kit) as conn:
        frames = _frame_run("r1")
        seed(conn, visits=frames[0], units=[*frames[1], unit("r1", "dim_matches", unit="dbt_model")])
        assert set(_visits(conn, "r1", "pitch_control").values()) == {("run", None, None)}
        runs = _runs(conn)
    assert {pair: row["served_matches"] for pair, row in runs.items()} == {
        ("r1", "pitch_control"): 0,
        ("r1", "shape_graphs"): 0,
        ("r1", "dim_matches"): None,
    }
    assert {(row["job_spend_usd"], row["job_spend_final"]) for row in runs.values()} == {(0.0, True)}
