"""The dbt model spans: one finished span for each model that dbt timed, inside the run's dbt span (telemetry spec B2).

dbt times each node itself and writes the times to `run_results.json`. The run reads them after a build and records
a span with those times, so the run timeline and the card rows show each model build.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from opentelemetry.trace import StatusCode

from lakehouse.runs import dbt as dbt_module
from lakehouse.runs.dbt import DbtNodeResult, record_model_spans
from lakehouse.telemetry import install_providers, step_span

_LOG = logging.getLogger("lakehouse.test")
T0 = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)


def _node(unique_id: str, status: str, *, start: datetime | None, end: datetime | None) -> DbtNodeResult:
    return DbtNodeResult(unique_id, status, None, started_at=start, completed_at=end)


def _run_dbt_step(*, results: list[DbtNodeResult]) -> tuple[Any, ...]:
    """The spans of one dbt step of a run whose build gave `results`."""
    providers = install_providers("memory")
    try:
        with step_span("lakehouse.run.dbt", {"lakehouse.layer": "dbt"}, log=_LOG):
            record_model_spans(results, log=_LOG)
        assert providers.span_exporter is not None
        return providers.span_exporter.get_finished_spans()
    finally:
        install_providers("off")


def _attributes(span: Any) -> dict[str, Any]:
    return dict(span.attributes or {})


def test_each_timed_model_result_becomes_a_span_inside_the_dbt_span() -> None:
    spans = _run_dbt_step(
        results=[
            _node("model.lakehouse.fct_actions", "success", start=T0, end=T0 + timedelta(seconds=3)),
            _node("model.lakehouse.dim_teams", "success", start=T0, end=T0 + timedelta(seconds=1)),
        ]
    )
    models = {_attributes(s)["lakehouse.model"]: s for s in spans if s.name == "lakehouse.dbt.model"}
    assert _attributes(models["fct_actions"])["lakehouse.card"] == "fct_actions"
    assert "lakehouse.card" not in _attributes(models["dim_teams"])
    parent = next(s for s in spans if s.name == "lakehouse.run.dbt")
    assert all(s.parent.span_id == parent.context.span_id for s in models.values())
    assert models["fct_actions"].end_time - models["fct_actions"].start_time == 3_000_000_000  # the times of dbt
    assert models["fct_actions"].start_time == int(T0.timestamp()) * 1_000_000_000


@pytest.mark.parametrize(
    ("status", "state", "error"),
    [
        ("success", "ok", False),
        ("error", "failed", True),
        ("skipped", "skipped", False),
        ("partial success", "failed", True),
    ],
)
def test_the_state_of_a_model_span_is_ok_failed_or_skipped(status: str, state: str, error: bool) -> None:
    spans = _run_dbt_step(results=[_node("model.lakehouse.fct_actions", status, start=T0, end=T0)])
    (model,) = [s for s in spans if s.name == "lakehouse.dbt.model"]
    assert _attributes(model)["lakehouse.state"] == state
    assert (model.status.status_code is StatusCode.ERROR) == error


def test_a_model_without_timing_gets_no_span_and_one_warning_line(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        spans = _run_dbt_step(results=[_node("model.lakehouse.fct_actions", "skipped", start=None, end=None)])
    assert not [s for s in spans if s.name == "lakehouse.dbt.model"]
    assert [getattr(r, "model", None) for r in caplog.records if r.msg == "dbt model without timing"] == ["fct_actions"]


def test_a_node_that_is_not_a_model_gets_no_span_and_no_warning(caplog: pytest.LogCaptureFixture) -> None:
    # A dbt build also runs tests; the timeline and the cards hold models only.
    with caplog.at_level(logging.WARNING):
        spans = _run_dbt_step(
            results=[
                _node("test.lakehouse.not_null_fct_actions_action_id.1a2b3c", "pass", start=T0, end=T0),
                _node("test.lakehouse.unique_dim_teams_team_key.4d5e6f", "pass", start=None, end=None),
                _node("dbt", "error", start=None, end=None),  # the row that a failed dbt invocation gives
            ]
        )
    assert not [s for s in spans if s.name == "lakehouse.dbt.model"]
    assert not [r for r in caplog.records if r.msg == "dbt model without timing"]


def test_a_build_with_no_run_results_gives_no_model_span() -> None:
    assert not [s for s in _run_dbt_step(results=[]) if s.name == "lakehouse.dbt.model"]


def _run_results(tmp_path: Path, nodes: list[dict[str, Any]]) -> Path:
    (tmp_path / "run_results.json").write_text(json.dumps({"results": nodes}), encoding="utf-8")
    return tmp_path


def test_the_node_times_are_the_execute_entry_of_dbts_timing(tmp_path: Path) -> None:
    target = _run_results(
        tmp_path,
        [
            {
                "unique_id": "model.lakehouse.fct_actions",
                "status": "success",
                "message": "OK",
                "timing": [
                    {
                        "name": "compile",
                        "started_at": "2026-11-25T03:00:00.000000Z",
                        "completed_at": "2026-11-25T03:00:00.500000Z",
                    },
                    {
                        "name": "execute",
                        "started_at": "2026-11-25T03:00:00.500000Z",
                        "completed_at": "2026-11-25T03:00:03.750000Z",
                    },
                ],
            },
            {"unique_id": "model.lakehouse.dim_teams", "status": "skipped", "message": None, "timing": []},
            {"unique_id": "model.lakehouse.dim_players", "status": "success", "message": None},
        ],
    )
    results, _raw = dbt_module._results(target)  # pyright: ignore[reportPrivateUsage]
    timed, skipped, untimed = results
    assert timed.started_at == datetime(2026, 11, 25, 3, 0, 0, 500000, tzinfo=UTC)
    assert timed.completed_at == datetime(2026, 11, 25, 3, 0, 3, 750000, tzinfo=UTC)
    assert (skipped.started_at, skipped.completed_at) == (None, None)
    assert (untimed.started_at, untimed.completed_at) == (None, None)
    assert (timed.unique_id, timed.status, timed.message) == ("model.lakehouse.fct_actions", "success", "OK")


def test_a_time_that_cannot_be_read_gives_no_time_and_does_not_fail_the_build(tmp_path: Path) -> None:
    target = _run_results(
        tmp_path,
        [
            {
                "unique_id": "model.lakehouse.fct_actions",
                "status": "success",
                "timing": [{"name": "execute", "started_at": "yesterday", "completed_at": None}],
            }
        ],
    )
    (result,), _raw = dbt_module._results(target)  # pyright: ignore[reportPrivateUsage]
    assert (result.started_at, result.completed_at) == (None, None)
