"""dbt sends no usage data (owner decision O17; plan Task 25).

The break this catches: dbt-core's anonymous usage tracking is on by default (`--send-anonymous-usage-stats`, a global
flag of each command). With it on, each run sends events about the run to dbt Labs and writes the tracking cookie
`.user.yml` into the profiles folder; the nightly of 2026-12-05 had one. dbt writes the cookie only when tracking is
on (`dbt/tracking.py`, `initialize_from_flags`), so its absence shows that tracking is off.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lakehouse.config.model import load_defaults
from lakehouse.runs.dbt import parse_manifest

# The names that turn dbt's tracking off from outside; the test removes them, so only the code can turn it off.
_TRACKING_OFF_NAMES = ("DBT_SEND_ANONYMOUS_USAGE_STATS", "DO_NOT_TRACK")


def test_dbt_writes_no_tracking_cookie(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _TRACKING_OFF_NAMES:
        monkeypatch.delenv(name, raising=False)
    work = tmp_path / "work"
    parse_manifest(work, caps=load_defaults("laptop").caps)
    assert (work / "profiles" / "profiles.yml").is_file()  # the folder that dbt was given
    assert not (work / "profiles" / ".user.yml").exists()
