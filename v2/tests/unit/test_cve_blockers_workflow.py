"""The weekly CVE review runs the v2 probe in a job of its own, and v2 CI runs when that workflow changes (ADR-020).
The same job writes the age table of the skip-key libraries and of the version caps (`scripts/held_versions.py`), and
the probe and the table each run whatever the other gave.

Both workflow files live outside v2/. In CI (the environment variable CI is set) each must exist, so that the guard
cannot pass by not finding them. A copy of v2/ with no repository around it skips with a reason; the Mac run gets the
two files from the same tree as v2/.
"""

from __future__ import annotations

import os
from typing import Any

import pytest
import yaml
from sourcekit import V2_ROOT

_WORKFLOWS = V2_ROOT.parent / ".github" / "workflows"
_REVIEW = "cve-blocker-review.yml"
_V2_CI = "v2-ci.yml"
_PROBE_RUN = "uv run --isolated --no-project --python 3.12 python scripts/cve_blockers.py"
_TABLE_RUN = "uv run --isolated --no-project --python 3.12 python scripts/held_versions.py"


def _workflow(name: str) -> dict[Any, Any]:
    path = _WORKFLOWS / name
    if not path.exists():
        if os.environ.get("CI"):
            pytest.fail(f"{path} is missing in CI")
        pytest.skip(f"{path} is not here: a copy of v2/ alone")
    data: dict[Any, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return data


def _triggers(data: dict[Any, Any]) -> dict[str, Any]:
    """The `on:` block. PyYAML reads the key `on` as the boolean True (YAML 1.1)."""
    triggers: dict[str, Any] = data["on"] if "on" in data else data[True]
    return triggers


def test_the_weekly_review_runs_the_v2_probe_independently() -> None:
    job: dict[str, Any] = _workflow(_REVIEW)["jobs"]["check-v2-blockers"]
    assert "needs" not in job, "a failure of a v1 job must never skip the v2 re-test"
    assert job["defaults"]["run"]["working-directory"] == "v2"
    runs = [str(step.get("run", "")) for step in job["steps"]]
    assert "uv python install 3.12" in runs
    assert _PROBE_RUN in runs


def test_the_probe_and_the_age_table_each_run_whatever_the_other_gave() -> None:
    """GitHub skips a step after a failed one by default. The later of the two steps has the condition, so each of
    them runs, and the job fails when one of them fails."""
    job: dict[str, Any] = _workflow(_REVIEW)["jobs"]["check-v2-blockers"]
    steps: list[dict[str, Any]] = job["steps"]
    positions: list[int] = []
    for run in (_PROBE_RUN, _TABLE_RUN):
        found = [index for index, step in enumerate(steps) if step.get("run") == run]
        assert len(found) == 1, run
        positions += found
    assert steps[max(positions)].get("if") == "${{ !cancelled() }}"
    assert "continue-on-error" not in job
    assert all("continue-on-error" not in step for step in steps)


def test_v2_ci_runs_when_the_weekly_review_changes() -> None:
    triggers = _triggers(_workflow(_V2_CI))
    for event in ("push", "pull_request"):
        assert f".github/workflows/{_REVIEW}" in triggers[event]["paths"], event
