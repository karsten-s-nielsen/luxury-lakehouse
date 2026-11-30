"""The compute budget against the job's own time limit (telemetry spec R4).

`budget_seconds` plus `startup_allowance_seconds` must stay within the job's timeout (ADR-017). HF Jobs gives a job
its limit in `HF_JOB_TIMEOUT`. A run that would pass that limit is killed, so it loses its last matches and its run
row. So the run fits its budget to the limit at its start, and stops at its own deadline.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings

from lakehouse.compute.base import ComputeOutcome
from lakehouse.compute.control import ComputeControl
from lakehouse.config.model import ComputeConfig
from lakehouse.runs._common import RUN_LOGGER_NAME
from lakehouse.runs.budget import BudgetFit, fit_budget
from lakehouse.runs.dbt import DbtResult
from lakehouse.runs.run import RunResult, run_ingestion

CONFIG = ComputeConfig()  # budget 21300, startup allowance 300
T0 = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)


def test_the_defaults_of_this_file_are_the_defaults_of_the_config() -> None:
    assert (CONFIG.budget_seconds, CONFIG.startup_allowance_seconds) == (21300, 300)


@pytest.mark.parametrize(
    ("limit", "budget", "problem"),
    [
        (None, 21300, None),  # no limit: no check
        ("21600", 21300, None),  # it fits exactly
        ("30000", 21300, None),
        ("21599", 21299, "reduced"),  # one second short
        ("10000", 9700, "reduced"),  # the limit less the startup allowance
        ("300", 0, "reduced"),  # the allowance takes all of it
        ("100", 0, "reduced"),  # a budget is never below zero
        ("0", 0, "reduced"),
        ("6h", 21300, "unreadable"),
        ("", 21300, "unreadable"),
        ("21600.0", 21300, "unreadable"),
        ("-5", 21300, "unreadable"),
        (" 21600", 21300, "unreadable"),
        ("²", 21300, "unreadable"),  # a digit for `str.isdigit`, and not a number of seconds
    ],
)
def test_the_budget_fits_the_jobs_own_limit(limit: str | None, budget: int, problem: str | None) -> None:
    fit = fit_budget(CONFIG, limit)
    assert (fit.config.budget_seconds, fit.problem) == (budget, problem)


def test_a_fit_keeps_the_limit_that_it_read() -> None:
    assert fit_budget(CONFIG, None).limit_seconds is None
    assert fit_budget(CONFIG, "21600").limit_seconds == 21600
    assert fit_budget(CONFIG, "10000").limit_seconds == 10000
    assert fit_budget(CONFIG, "6h").limit_seconds is None  # nothing readable


def test_a_fit_that_changes_nothing_gives_the_same_configuration() -> None:
    for limit in (None, "21600", "6h"):
        assert fit_budget(CONFIG, limit).config is CONFIG


def test_a_reduced_budget_keeps_every_other_value() -> None:
    fit = fit_budget(CONFIG, "10000")
    assert fit == BudgetFit(
        config=CONFIG.model_copy(update={"budget_seconds": 9700}), limit_seconds=10000, problem="reduced"
    )
    assert fit.config.model_dump(exclude={"budget_seconds"}) == CONFIG.model_dump(exclude={"budget_seconds"})


def test_the_deadlines_of_a_layer_follow_the_smaller_budget() -> None:
    fit = fit_budget(CONFIG, "10000")
    control = ComputeControl.for_layer(
        fit.config, started_at=T0, layer=2, now=lambda: T0, stop=lambda: False, on_written=lambda: None
    )
    assert control.hard_deadline is not None and control.soft_deadline is not None
    assert (control.hard_deadline - T0).total_seconds() == 9700 - CONFIG.finish_reserve_seconds
    assert (control.hard_deadline - control.soft_deadline).total_seconds() == CONFIG.worst_match_seconds


def test_with_no_time_left_the_compute_starts_no_match() -> None:
    fit = fit_budget(CONFIG, "400")  # 100 s of budget, less than the reserves
    assert fit.config.budget_seconds == 100
    control = ComputeControl.for_layer(
        fit.config, started_at=T0, layer=1, now=lambda: T0, stop=lambda: False, on_written=lambda: None
    )
    assert control.may_start_match() is False


# --- the run fits its budget at its start, and tells what it did ------------------------------------------------------


class _Kept(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class _Step:
    """A compute step that keeps the control of its layer."""

    output_table, input_select = "recording_values", "+fct_tracking_frames"

    def __init__(self, layer: int, seen: dict[int, ComputeControl]) -> None:
        self.layer, self.name, self._seen = layer, f"recording_l{layer}", seen
        self.code_modules = {self.name: ("lakehouse.compute.control",)}

    def __call__(self, cat: Any, *, control: ComputeControl, **_: Any) -> ComputeOutcome:
        self._seen[self.layer] = control
        return ComputeOutcome(step=self.name, matches=0, rows=0, empty_matches=0, failed_matches=0)


def _dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
    return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")


def _run(kit: LakeKit, env: dict[str, str], **kwargs: Any) -> tuple[RunResult, list[tuple[Any, Any, Any]]]:
    """One run with `env`. It gives the result, and the limit, the configured budget and the budget in force of each
    `"compute budget"` log line of the run."""
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter("idsse_public", "idsse", "public", [entry("idsse_public", "J1")], {("J1", "events"): b"a"})
    kept, logger = _Kept(), logging.getLogger(RUN_LOGGER_NAME)
    logger.addHandler(kept)
    kwargs.setdefault("dbt", None)
    try:
        result = run_ingestion(
            storage=kit.storage,
            trigger="cli",
            adapters={"idsse_public": adapter},  # type: ignore[dict-item]
            parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
            now=lambda: NOW,
            work_dir=kit.base / "work",
            env=env,
            **kwargs,
        )
    finally:
        logger.removeHandler(kept)
    lines = [record.__dict__ for record in kept.records if record.getMessage() == "compute budget"]
    return result, [
        (line["limit_seconds"], line["configured_budget_seconds"], line["budget_seconds"]) for line in lines
    ]


def test_a_reduced_budget_records_one_compute_budget_warning_with_both_values(kit: LakeKit) -> None:
    result, lines = _run(kit, {"HF_JOB_TIMEOUT": "10000"})
    assert (result.status, result.errors) == ("ok", [])  # a warning: the run does not fail
    assert kit.recorded("compute_budget") == [
        (
            "warning",
            "the compute budget of 21300 s with the startup allowance of 300 s does not fit the job's limit of "
            "10000 s: the run uses a budget of 9700 s",
        )
    ]
    assert lines == [(10000, 21300, 9700)]


def test_a_local_run_records_nothing_for_the_budget(kit: LakeKit) -> None:
    result, lines = _run(kit, {"LAKEHOUSE_EXECUTION_CONTEXT": "local"})  # no limit is given: no check
    assert result.status == "ok"
    assert (kit.recorded("compute_budget"), lines) == ([], [])


def test_a_budget_that_fits_records_no_warning_and_one_line(kit: LakeKit) -> None:
    result, lines = _run(kit, {"HF_JOB_TIMEOUT": "21600"})
    assert result.status == "ok" and kit.recorded("compute_budget") == []
    assert lines == [(21600, 21300, 21300)]


def test_a_limit_that_the_run_cannot_read_records_one_warning_and_keeps_the_budget(kit: LakeKit) -> None:
    result, lines = _run(kit, {"HF_JOB_TIMEOUT": "6h"})
    assert (result.status, result.errors) == ("ok", [])
    assert kit.recorded("compute_budget") == [
        (
            "warning",
            "the job's limit HF_JOB_TIMEOUT='6h' is not a whole number of seconds: the run keeps its compute budget "
            "of 21300 s and does not know whether it fits",
        )
    ]
    assert lines == [(None, 21300, 21300)]


def test_the_compute_layers_of_a_run_use_the_budget_in_force(kit: LakeKit) -> None:
    seen: dict[int, ComputeControl] = {}
    result, _ = _run(kit, {"HF_JOB_TIMEOUT": "10000"}, dbt=_dbt, compute=[_Step(1, seen), _Step(2, seen)])
    assert result.status == "ok", result.errors
    budget_end = NOW + timedelta(seconds=9700)
    assert seen[2].hard_deadline == budget_end - timedelta(seconds=CONFIG.finish_reserve_seconds)
    assert seen[1].hard_deadline == budget_end - timedelta(
        seconds=CONFIG.finish_reserve_seconds + CONFIG.layer2_reserve_seconds
    )
