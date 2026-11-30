"""The contracts of the two read-model views of the calc-layer telemetry (telemetry spec B10).

A dbt build enforces the names and the types (the e2e tier). These tests read the model file only: every column has a
type and a description, a time or a cost column names its unit, and the column list is the one that the service
reads. A column that goes away or changes its name breaks the Workflows page, so the list is pinned here.
"""

from __future__ import annotations

from typing import Any

import pytest
import yaml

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
        for suffix, unit in units.items():
            if str(column["name"]).endswith(suffix):
                assert unit.lower() in str(column["description"]).lower(), f"{model}.{column['name']}: no {unit}"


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
