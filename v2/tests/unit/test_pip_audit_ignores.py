"""The pip-audit wrapper: justified ignores only, no unexplained advisory, no stale ignore (spec §23.4)."""

from __future__ import annotations

from pathlib import Path

import pytest
from packaging.version import InvalidVersion, Version
from sourcekit import load_script

V2_ROOT = Path(__file__).resolve().parents[2]
IGNORES_FILE = V2_ROOT / "pip-audit-ignores.toml"


pip_audit = load_script("pip_audit")
cve_blockers = load_script("cve_blockers")

#: The entries that the weekly probe re-tests (ADR-020): each names a fixed release. Pinned as a set, so that a new
#: entry, or one that moves to the no-fix side, is a visible and reviewed change.
_EXPECTED_CHECKABLE_IDS = {
    "PYSEC-2026-327",  # deepdiff — taipy-common caps <=7.0.1
    "PYSEC-2026-2445",  # deepdiff — taipy-common caps <=7.0.1
    "PYSEC-2026-1383",  # flask-cors — taipy-gui caps <5.1
    "PYSEC-2026-1384",  # flask-cors — taipy-gui caps <5.1
    "PYSEC-2026-1385",  # flask-cors — taipy-gui caps <5.1
    "PYSEC-2026-89",  # markdown — taipy-gui caps <=3.6
    "PYSEC-2026-160",  # twisted — taipy-gui caps <24.8.0
    "CVE-2026-83813",  # twisted — taipy-gui caps <24.8.0
    "CVE-2026-115774",  # twisted — taipy-gui caps <24.8.0
    "CVE-2026-115775",  # twisted — taipy-gui caps <24.8.0
    "CVE-2026-115776",  # twisted — taipy-gui caps <24.8.0
    "CVE-2026-115778",  # twisted — taipy-gui caps <24.8.0
    "CVE-2026-115877",  # twisted — taipy-gui caps <24.8.0
    "GHSA-vpp8-g58w-m8mp",  # twisted — taipy-gui caps <24.8.0
}
#: The entries with no patched release (`fix_in = "NONE"`): the probe cannot test them.
_EXPECTED_UNFIXABLE_IDS = {"PYSEC-2026-4304"}  # twisted IMAP ReDoS: no release fixes it


def test_each_fix_in_is_a_version_or_the_no_fix_sentinel() -> None:
    """A free-text `fix_in` ("none listed") would be floored as a version and fail the weekly probe as UNKNOWN."""
    malformed: list[str] = []
    for entry in pip_audit.load_ignores(IGNORES_FILE):
        if entry.fix_in == cve_blockers.NO_FIX:
            continue
        try:
            Version(entry.fix_in)
        except InvalidVersion:
            malformed.append(f"{entry.id}: {entry.fix_in!r}")
    assert malformed == []


def test_the_probed_and_the_unfixable_ids_are_pinned() -> None:
    ignores = pip_audit.load_ignores(IGNORES_FILE)
    checkable = {entry.id for entry in ignores if cve_blockers.is_checkable(entry)}
    unfixable = {entry.id for entry in ignores if entry.fix_in == cve_blockers.NO_FIX}
    assert checkable == _EXPECTED_CHECKABLE_IDS
    assert unfixable == _EXPECTED_UNFIXABLE_IDS


def test_ignore_file_schema() -> None:
    ignores = pip_audit.load_ignores(IGNORES_FILE)
    assert ignores
    ids = [entry.id for entry in ignores]
    assert len(ids) == len(set(ids))
    for entry in ignores:
        for field in pip_audit.REQUIRED_FIELDS:
            assert str(getattr(entry, field)).strip(), f"{entry.id}: empty {field}"


def test_load_rejects_missing_field(tmp_path: Path) -> None:
    path = tmp_path / "ignores.toml"
    path.write_text('[[ignore]]\nid = "X-1"\npackage = "p 1.0"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="X-1"):
        pip_audit.load_ignores(path)


def test_load_rejects_duplicate_id(tmp_path: Path) -> None:
    entry = (
        '[[ignore]]\nid = "X-1"\npackage = "p 1.0"\nfix_in = "2.0"\nblocked_by = "b"\n'
        'justification = "j"\nreview_trigger = "r"\n'
    )
    path = tmp_path / "ignores.toml"
    path.write_text(entry + entry, encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate"):
        pip_audit.load_ignores(path)


def _ignore(ident: str) -> object:
    return pip_audit.Ignore(
        id=ident, package="p 1.0", fix_in="2.0", blocked_by="b", justification="j", review_trigger="r"
    )


def test_evaluate_flags_unexplained_and_stale() -> None:
    reported = [
        pip_audit.Finding(package="a", version="1.0", id="A-1", aliases=()),
        pip_audit.Finding(package="b", version="1.0", id="B-1", aliases=("C-1",)),
    ]
    result = pip_audit.evaluate(reported, [_ignore("C-1"), _ignore("D-1")])
    assert [finding.id for finding in result.unexplained] == ["A-1"]
    assert [entry.id for entry in result.stale] == ["D-1"]


def test_evaluate_clean_when_every_finding_is_explained() -> None:
    reported = [pip_audit.Finding(package="a", version="1.0", id="A-1", aliases=())]
    result = pip_audit.evaluate(reported, [_ignore("A-1")])
    assert not result.unexplained
    assert not result.stale
