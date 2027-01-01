"""Each limit of the compute delegation names its evidence (delegation spec G11 and D14, test T22; plan Task 4).

A limit with no record behind it is a guess that nobody can check. So each constant of `delegate/limits.py`, each
numeric default of the two config models and each part of the rule between CPU models has an entry in `EVIDENCE`. The
entry starts with the id of its record and holds the value, so a changed value with an old evidence text fails here.

The deploy document has one row for each setting of the block `delegate`, with its default (plan Task 15). A changed
default with an old row fails here too.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Final

import pytest

from lakehouse.compute.backend import CPU_MODEL_CELL_ROWS, CPU_MODEL_CELL_TOLERANCE, CPU_MODEL_TOLERANCE
from lakehouse.config.model import DelegateConfig, DelegateHfConfig
from lakehouse.delegate import limits
from lakehouse.delegate.limits import EVIDENCE

RECORD = re.compile(r"(R\d+|P\d+|spec D\d+|ADR-023)\b")
DEPLOY_DOCUMENT: Final = Path(__file__).resolve().parents[2] / "docs" / "ops" / "deploy.md"
# One row of the settings table of the deploy document: the key and the default.
SETTING_ROW: Final = re.compile(r"^\| `(delegate\.[a-z_.]+)` \| ([^|\n]+) \|", re.MULTILINE)

# The table of the plan (Task 4) with the changes of its Task 19: the constant, its value, and the record that its
# evidence text starts with.
PLAN_TABLE = {
    "POLL_SECONDS": (30, "spec D15"),
    "POLL_SECONDS_MAX": (300, "spec D14"),
    "MOUNT_READS": (4, "R26"),
    "MOUNT_READ_SECONDS": (300, "R26"),
    "STORAGE_HEADROOM_BYTES": (20 * 10**9, "R26"),
    "MEMORY_RESERVE_BYTES": (4 * 2**30, "R15"),
    "JOB_TARGET_SECONDS": (900, "R15"),
    "JOB_CORES": (8, "R15"),
    "JOB_TIMEOUT_FLOOR_SECONDS": (1200, "spec D5"),
    "STAGE_TIME_SHARE": (0.5, "ADR-023"),
    # the key check of a match in a job: measured in run 3, and a limit like the others
    "KEY_CHECK_SHARE": (0.5, "ADR-023"),
    "WRITE_CHECK_WAIT_SECONDS": (30, "R26"),
    "WRITE_CHECK_ROUNDS": (3, "R26"),
    # the time limit of a unit in its job: named in plan Task 8, and a limit like the others (spec G11)
    "UNIT_TIME_FACTOR": (2, "ADR-023"),
    "UNIT_TIME_MARGIN_SECONDS": (300, "spec D14"),
    "API_REPEATS": (3, "spec D11"),
    "CLEAN_UP_SECONDS": (120, "spec D15"),
    # the planned upload of a fan-out before its storage check: named in plan Task 9, and a limit like the others
    "STAGED_BYTES_PER_PLAYER_ROW": (24, "ADR-023"),
    # the size of one upload call: found in run 2, and a limit like the others
    "UPLOAD_BATCH_BYTES": (32 * 2**20, "ADR-023"),
}


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _constants() -> dict[str, float]:
    """Every numeric constant of `limits.py`, by its name."""
    return {name: value for name, value in vars(limits).items() if name.isupper() and _is_number(value)}


def _defaults() -> dict[str, float]:
    """Every numeric default of the two config models, by its setting key."""
    found: dict[str, float] = {}
    for prefix, model in (("delegate.", DelegateConfig), ("delegate.hf.", DelegateHfConfig)):
        for name, field in model.model_fields.items():
            if _is_number(field.default):
                found[prefix + name] = field.default
    return found


def _limits() -> dict[str, float]:
    return {
        **_constants(),
        **_defaults(),
        "CPU_MODEL_TOLERANCE": CPU_MODEL_TOLERANCE,
        "CPU_MODEL_CELL_TOLERANCE": CPU_MODEL_CELL_TOLERANCE,
        "CPU_MODEL_CELL_ROWS": CPU_MODEL_CELL_ROWS,
    }


def _text_of(value: float) -> str:
    """The one form of a value in an evidence text: an integer with `,` between its thousands, a fraction as `%g`."""
    return f"{value:,}" if isinstance(value, int) else f"{value:g}"


def _holds(text: str, value: float) -> bool:
    """Whether `text` holds the value as a number of its own, not as a part of a longer number."""
    return re.search(rf"(?<![\w.,]){re.escape(_text_of(value))}(?!\d|[.,]\d)", text) is not None


def test_the_limits_are_the_table_of_the_plan() -> None:
    assert _constants() == {name: value for name, (value, _) in PLAN_TABLE.items()}
    for name, (_, record) in PLAN_TABLE.items():
        assert EVIDENCE[name].startswith(record + ":"), name


@pytest.mark.parametrize(
    "name",
    [
        "STAGED_BYTES_PER_PLAYER_ROW",
        "STAGE_TIME_SHARE",
        "KEY_CHECK_SHARE",
        "UNIT_TIME_FACTOR",
        "UNIT_TIME_MARGIN_SECONDS",
        "delegate.hf.stage_seconds",
    ],
)
def test_the_constants_of_run_3_name_it(name: str) -> None:
    """Plan Task 19 Step 7: a constant that run 3 sets, and one that it confirms, name the run. Neither is
    provisional any more."""
    assert "run 3" in EVIDENCE[name]
    assert "provisional" not in EVIDENCE[name] and "until" not in EVIDENCE[name]


@pytest.mark.parametrize("name", ["KEY_CHECK_SHARE", "delegate.hf.layer_time_share", "delegate.hf.fanout_seconds"])
def test_the_constants_of_run_4_name_it(name: str) -> None:
    """Plan Task 19 Step 10: a time limit of a fan-out that run 4 confirms names the run, and so does the share of a
    key check, whose exact peak run 4 measured. None is provisional any more."""
    assert "run 4" in EVIDENCE[name]
    assert "provisional" not in EVIDENCE[name] and "until" not in EVIDENCE[name]


def test_the_numeric_defaults_are_those_of_the_spec() -> None:
    """Spec D5 and D14, written out by hand: a new numeric setting must come here and into `EVIDENCE`."""
    assert _defaults() == {
        "delegate.min_matches": 4,
        "delegate.hf.max_jobs": 12,
        "delegate.hf.account_jobs_cap": 40,
        "delegate.hf.job_timeout_seconds": 7200,
        "delegate.hf.scheduling_timeout_seconds": 600,
        "delegate.hf.stage_seconds": 1800,
        "delegate.hf.api_outage_seconds": 600,
        "delegate.hf.storage_limit_bytes": 1_000_000_000_000,
        "delegate.hf.layer_time_share": 0.5,
        "delegate.hf.fanout_seconds": 7200,
    }


def test_each_limit_names_its_evidence() -> None:
    found = _limits()
    assert sorted(EVIDENCE) == sorted(found)  # no limit without an entry, and no entry of a limit that is gone
    for name, value in found.items():
        text = EVIDENCE[name]
        assert RECORD.match(text), f"{name}: the evidence text does not start with a record id: {text!r}"
        assert _holds(text, value), f"{name}: the evidence text does not hold the value {_text_of(value)}: {text!r}"
        assert text.endswith("."), name


@pytest.mark.parametrize(
    ("text", "value", "held"),
    [
        ("spec D15: a poll every 30 s.", 30, True),
        ("spec D15: a poll every 300 s.", 30, False),
        ("spec D15: 1,300 s.", 300, False),
        ("spec D15: 30,000 s.", 30, False),
        ("R26: 20,000,000,000 bytes (20 GB).", 20 * 10**9, True),
        ("R26: 20000000000 bytes.", 20 * 10**9, False),
        ("R19: 0.75 of the match.", 0.75, True),
        ("R19: 0.755 of the match.", 0.75, False),
        ("R19: 10.75 of the match.", 0.75, False),
        ("P6: 1e-06, about four times 2.6e-7.", 1e-6, True),
        ("P8: at most 12.", 12, True),
        ("R4: no number of its own.", 4, False),
        ("spec D15: nothing more.", 15, False),
    ],
)
def test_the_value_check_reads_whole_numbers(text: str, value: float, held: bool) -> None:
    """The check of this file can fail: a value inside a longer number is not the value."""
    assert _holds(text, value) is held


def _documented(value: object) -> str:
    """A default as the settings table of the deploy document writes it: a text in backticks, `none` for no value."""
    if value is None:
        return "none"
    return f"`{value}`" if isinstance(value, str) else str(value)


def test_the_deploy_document_gives_each_setting_with_its_default() -> None:
    """`docs/ops/deploy.md`, "Compute delegation to HF Jobs": one row for each key of the block `delegate`, and each
    row gives the default of the config model. A new key and a changed default must come into the document."""
    block = DelegateConfig().model_dump(mode="json")
    hf = block.pop("hf")
    expected = {f"delegate.{key}": _documented(value) for key, value in block.items()}
    expected |= {f"delegate.hf.{key}": _documented(value) for key, value in hf.items()}
    rows = SETTING_ROW.findall(DEPLOY_DOCUMENT.read_text(encoding="utf-8"))
    assert len(rows) == len({key for key, _ in rows}), "a key has two rows"
    assert {key: default.strip() for key, default in rows} == expected
