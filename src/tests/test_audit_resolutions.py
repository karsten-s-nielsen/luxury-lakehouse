"""Auditing every RESOLUTION, not just the environment CI happens to install.

`pyproject.toml` declares ``taipy-app`` / ``dbt`` / ``sdk`` as CONFLICTING extras, so no single
environment can hold them all — uv writes a forked lock instead. That is exactly why an
installed-environment audit cannot cover this project: for three of the four resolutions there
is no environment to install. Measured 2026-08-11, the base environment reported 7 findings
across 5 packages while the ``taipy-app`` resolution — the one the Space actually deploys —
reported **17 across 11**.

The resolver work is not exercised here (that is the workflow's job, minutes per resolution).
What IS exercised is the pure core, plus the two properties whose failure would make the whole
audit dishonest:

* the local-version rewrite must be REPORTED, never silent — it substitutes what is audited
* the resolution list must stay a partition of what we ship, not a subset someone trimmed
"""

from __future__ import annotations

import hashlib
import inspect
import json
import re
import subprocess
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from scripts.audit_resolutions import (
    OWNER_HOLDS,
    RESOLUTIONS,
    SPACE_REPOS,
    AuditResult,
    Finding,
    HeldTarget,
    Outcome,
    OwnerHold,
    _export_cmd,
    audit,
    bound_diagnostics,
    classify_audit,
    held_block,
    held_note,
    hold_void_reasons,
    known_targets,
    label,
    main,
    new_findings,
    parse_suppressed_count,
    require_complete_report,
    requirements_sha256,
    strip_local_versions,
    unknown_hold_targets,
)

_REPO = Path(__file__).resolve().parents[2]


class TestStripLocalVersions:
    """A PEP 440 local version exists on no index, so PyPI cannot audit it.

    Under ``--disable-pip`` that costs the ONE package — ``Dependency not found on PyPI and
    could not be audited: torch (2.11.0+cu128)``, which ``--strict`` still turns into a failed
    run (measured 2026-08-12). Before ``--disable-pip`` it aborted the ENTIRE audit at the
    dry-run install. The blast radius shrank; the need to strip did not.
    """

    def test_the_real_torch_pin_is_rewritten(self) -> None:
        out, notes = strip_local_versions("torch==2.11.0+cu128\nnumpy==1.26.4\n")
        assert "torch==2.11.0\n" in out
        assert "+cu128" not in out
        assert notes == ["torch==2.11.0+cu128 -> torch==2.11.0"]

    def test_every_substitution_is_reported(self) -> None:
        """A security gate that silently substitutes its input is the failure mode this repo
        keeps paying for. The caller prints these on every run."""
        _, notes = strip_local_versions("a==1.0+abc\nb==2.0+def\n")
        assert len(notes) == 2

    def test_plain_pins_are_untouched(self) -> None:
        text = "numpy==1.26.4\npandas==2.2.2\n"
        out, notes = strip_local_versions(text)
        assert out == text
        assert notes == []

    def test_environment_markers_survive(self) -> None:
        """Dropping a marker would audit a package on platforms we never ship it to."""
        out, _ = strip_local_versions('torch==2.11.0+cu128 ; python_version < "3.11"\n')
        assert out == 'torch==2.11.0 ; python_version < "3.11"\n'

    def test_a_version_containing_no_local_segment_is_left_alone(self) -> None:
        out, notes = strip_local_versions("torch==2.11.0\n")
        assert out == "torch==2.11.0\n"
        assert notes == []

    def test_the_rewrite_is_generic_not_torch_specific(self) -> None:
        """Hard-coding torch would let the next local-versioned package fail as a mystery."""
        out, notes = strip_local_versions("some-pkg==1.2.3+localbuild\n")
        assert out == "some-pkg==1.2.3\n"
        assert notes == ["some-pkg==1.2.3+localbuild -> some-pkg==1.2.3"]


class TestResolutionCoverage:
    def test_every_conflicting_extra_is_audited(self) -> None:
        """The resolutions must cover what we ship. `taipy-app` is a superset of the others
        TODAY (measured: dbt and sdk contributed zero new advisory ids), but auditing only it
        would make a future dbt- or sdk-only advisory invisible by construction.

        Derived from pyproject's declared conflicts rather than hard-coded, so adding a fourth
        conflicting extra fails here instead of silently going unaudited.

        Compared against the RAW extras, not against ``label()``. ``export_resolution`` builds
        ``--extra <extra>``, so the extra string is what actually reaches uv; ``label()`` is
        display-only (``extra or "base"``). Asserting against labels passes only because
        ``label()`` is identity for every non-None value, so renaming one for readability would
        fail this test over a change that broke nothing.

        This is the ONLY coverage assertion of its kind. A second copy belongs in no other class:
        `TestDevGroupExclusion` asserts the export FLAG, which is a different property, and two
        copies that disagree on their comparison basis leave a reader unable to tell which one is
        authoritative on the day either fails.
        """
        pyproject = (_REPO / "pyproject.toml").read_text(encoding="utf-8")
        conflicts = re.search(r"conflicts = \[(.*?)\n\]", pyproject, re.DOTALL)
        assert conflicts is not None, "pyproject no longer declares [tool.uv] conflicts"
        declared = set(re.findall(r'extra = "([^"]+)"', conflicts.group(1)))
        # A regex that matches an empty block would make every assertion below vacuously true —
        # the way this test would quietly stop testing anything at all.
        assert declared, "the conflicts block parsed but yielded no extras — the regex is stale"
        unaudited = sorted(declared - set(RESOLUTIONS))
        assert not unaudited, f"conflicting extras never audited: {unaudited}"

    def test_the_base_resolution_is_included(self) -> None:
        """Base is what the installed-environment audit already covers; keeping it here means
        one command reproduces the whole picture locally."""
        assert None in RESOLUTIONS
        assert label(None) == "base"

    def test_resolution_labels_are_unique(self) -> None:
        labels = [label(r) for r in RESOLUTIONS]
        assert len(labels) == len(set(labels)), labels


_CLEAN_REPORT = '{"dependencies": [{"name": "flask", "version": "3.1.3", "vulns": []}], "fixes": []}'
_VULNERABLE_REPORT = (
    '{"dependencies": [{"name": "flask", "version": "3.1.1", "vulns": [{"id": "PYSEC-2026-2151"}]}], "fixes": []}'
)


class TestAuditClassification:
    """A failure to RUN must never be reported as vulnerabilities FOUND.

    On 2026-08-11 a FileNotFoundError in the project build made the job print
    `FAIL: unignored findings in 4 resolution(s): base, taipy-app, dbt, sdk` — four fabricated
    CVE regressions. This is the same BLOCKED/UNKNOWN rule check_cve_blockers.py already applies.
    """

    def test_clean_audit_is_clean(self) -> None:
        assert classify_audit(0, _CLEAN_REPORT).outcome is Outcome.CLEAN

    def test_findings_are_findings(self) -> None:
        assert classify_audit(1, _VULNERABLE_REPORT).outcome is Outcome.FINDINGS

    def test_output_that_is_not_json_is_unknown(self) -> None:
        """The audit did not run. Reporting this as FINDINGS cries wolf; as CLEAN it certifies
        a claim nothing tested."""
        result = classify_audit(1, "FileNotFoundError: Forced include not found: ...")
        assert result.outcome is Outcome.UNKNOWN
        assert "did not produce a JSON report" in result.detail

    def test_zero_exit_with_unparseable_output_is_also_unknown(self) -> None:
        """Exit code alone decides nothing — the report is the evidence."""
        assert classify_audit(0, "").outcome is Outcome.UNKNOWN

    def test_no_findings_but_nonzero_exit_is_unknown(self) -> None:
        """Self-contradictory: the shape a partial --strict collection failure takes. Reading it
        as CLEAN certifies a set pip-audit is saying it could not fully assess."""
        assert classify_audit(1, _CLEAN_REPORT).outcome is Outcome.UNKNOWN

    def test_a_truncated_package_list_says_so(self) -> None:
        """Same rule as the diagnostic bound: truncate if you must, never silently. The count is
        always exact; only the sample of names is capped."""
        deps = [{"name": f"pkg{i}", "version": "1.0", "vulns": [{"id": "X"}]} for i in range(9)]
        result = classify_audit(1, json.dumps({"dependencies": deps, "fixes": []}))
        assert result.detail.startswith("9 package(s) with unignored advisories:")
        assert "and 4 more" in result.detail

    def test_outcomes_format_and_compare_consistently(self) -> None:
        """A ``str``-mixin enum on 3.10 gives `Outcome.CLEAN` from str() and `CLEAN` from an
        f-string unless __str__ is overridden. The summary prints these into a fixed-width
        column, so the two must agree."""
        assert str(Outcome.CLEAN) == "CLEAN"
        assert f"{Outcome.UNKNOWN:9s}" == "UNKNOWN  "
        assert Outcome.FINDINGS == "FINDINGS"


#: The line that pip-audit prints before its summary sentence when it runs with `--no-deps`.
_NO_DEPS_WARNING = "WARNING:pip_audit._cli:--no-deps is supported\n"


class TestFindingsAsData:
    """The one-line detail names five packages. A hold compares each advisory with a recorded
    baseline, so the result also carries each finding, each skipped dependency and the count of
    suppressed advisories as data."""

    def test_each_advisory_of_each_package_is_carried(self) -> None:
        dependencies = [
            {
                "name": f"pkg{i}",
                "version": "1.0",
                "vulns": [{"id": f"CVE-2026-{i}", "aliases": [f"GHSA-{i}"]}],
            }
            for i in range(12)
        ]
        dependencies[0]["vulns"].append({"id": "PYSEC-2026-99"})  # an advisory with no `aliases` key
        result = classify_audit(1, json.dumps({"dependencies": dependencies, "fixes": []}))
        assert result.outcome is Outcome.FINDINGS
        assert len(result.findings) == 13
        assert result.findings[0] == Finding("pkg0", "1.0", "CVE-2026-0", ("GHSA-0",))
        assert result.findings[1] == Finding("pkg0", "1.0", "PYSEC-2026-99", ())
        assert result.findings[-1].package == "pkg11"
        assert "and 7 more" in result.detail

    def test_the_aliases_of_a_finding_are_sorted(self) -> None:
        """pip-audit writes the aliases in the order of a set, which changes from run to run.

        Read on 2026-12-26: two audits of one requirements file gave the two aliases of 17 findings
        in the other order. A recorded baseline and the HELD block must not change with that order.
        """

        def findings(aliases: list[str]) -> tuple[Finding, ...]:
            vuln = {"id": "PYSEC-2026-4177", "aliases": aliases}
            dependency = {"name": "urllib3", "version": "2.7.0", "vulns": [vuln]}
            return classify_audit(1, json.dumps({"dependencies": [dependency], "fixes": []})).findings

        expected = (Finding("urllib3", "2.7.0", "PYSEC-2026-4177", ("CVE-2026-97689", "GHSA-vxq7-64xx-v4gw")),)
        assert findings(["GHSA-vxq7-64xx-v4gw", "CVE-2026-97689"]) == expected
        assert findings(["CVE-2026-97689", "GHSA-vxq7-64xx-v4gw"]) == expected

    def test_a_clean_report_has_no_finding(self) -> None:
        assert classify_audit(0, _CLEAN_REPORT).findings == ()

    def test_a_skipped_dependency_is_carried(self) -> None:
        report = json.dumps({"dependencies": [{"name": "torch", "skip_reason": "not on PyPI"}], "fixes": []})
        assert classify_audit(0, report).skipped == ("torch",)

    @pytest.mark.parametrize(
        ("stderr", "count"),
        [
            (_NO_DEPS_WARNING + "Found 69 known vulnerabilities, ignored 88 in 10 packages", 88),
            (_NO_DEPS_WARNING + "Found 1 known vulnerability, ignored 88 in 1 package", 88),
            (_NO_DEPS_WARNING + "No known vulnerabilities found, 88 ignored", 88),
            (_NO_DEPS_WARNING + "Found 69 known vulnerabilities in 10 packages", 0),
            (_NO_DEPS_WARNING + "Found 1 known vulnerability in 1 package", 0),
            (_NO_DEPS_WARNING + "No known vulnerabilities found", 0),
            (_NO_DEPS_WARNING + "ERROR: everything is on fire", None),
            (_NO_DEPS_WARNING, None),
            ("", None),
        ],
    )
    def test_the_summary_sentence_gives_the_suppressed_count(self, stderr: str, count: int | None) -> None:
        assert parse_suppressed_count(stderr) == count
        assert classify_audit(0, _CLEAN_REPORT, stderr).suppressed == count


class TestDiagnosticsAreRetained:
    """The evidence must survive the subprocess boundary.

    Dropping stderr in `audit()` is irreversible; declining to print it is a policy the caller
    can change. An UNKNOWN reading "pip-audit did not produce a JSON report (exit 1)" with the
    traceback discarded tells the reader to fix the runner while withholding the only evidence
    for doing so.
    """

    def test_stderr_never_changes_the_verdict(self) -> None:
        """Diagnostics are evidence for humans, NEVER input to the verdict.

        Matching prose would make a security gate depend on an upstream tool's wording, which is
        not an API (spec D2). The one stderr signal that must count — a dependency that could not
        be collected — already reaches us structurally, as a non-zero exit under --strict.
        """
        noises = (
            "ERROR: everything is on fire\nNo solution found when resolving dependencies",
            # The suppressed count is read from these sentences. It is information only.
            "Found 69 known vulnerabilities, ignored 88 in 10 packages",
            "No known vulnerabilities found, 88 ignored",
        )
        for noise in noises:
            for code, out in ((0, _CLEAN_REPORT), (1, _VULNERABLE_REPORT), (1, "not json"), (1, _CLEAN_REPORT)):
                assert classify_audit(code, out, "").outcome is classify_audit(code, out, noise).outcome

    def test_stderr_is_carried_on_an_unknown(self) -> None:
        result = classify_audit(1, "boom", "Traceback (most recent call last):\n  FileNotFoundError")
        assert "FileNotFoundError" in result.diagnostics

    def test_unparseable_stdout_is_evidence_too(self) -> None:
        """When stdout is not a report it is the other half of what the tool said. Keeping only
        stderr would discard it."""
        result = classify_audit(1, "Forced include not found: dbt_packages", "")
        assert "Forced include not found" in result.diagnostics
        assert "not a JSON report" in result.diagnostics

    def test_a_parseable_report_is_not_dumped_into_diagnostics(self) -> None:
        """On a parseable run stdout IS the report; adding it here would bury the diagnostics."""
        result = classify_audit(0, _CLEAN_REPORT, "some progress output")
        assert "dependencies" not in result.diagnostics
        assert "some progress output" in result.diagnostics


class TestDevGroupExclusion:
    """Dev tooling is python-ci.yml's surface, not this job's.

    Measured 2026-08-11: `uv export --extra taipy-app` yields 237 packages, with
    --no-default-groups 141. The 96-package delta is the dev group. Auditing it here made torch
    and setuptools advisories read as production exposure when the Space contains neither.

    No coverage assertion lives in this class — `TestResolutionCoverage` owns that property, and
    a second copy of it was merged away rather than added (see that test's docstring).
    """

    def test_every_export_excludes_default_groups(self) -> None:
        for extra in RESOLUTIONS:
            assert "--no-default-groups" in _export_cmd(extra), f"{label(extra)} would include dev"

    def test_the_flag_is_unconditional(self) -> None:
        """Anti-drift, asserted on BEHAVIOUR and SIGNATURE — never by scraping the source.

        The flag must not depend on the argument (so exhaustive inputs, including an invented
        extra), and no second parameter may exist for it to depend on (so a future
        `_export_cmd(extra, include_dev=False)` cannot reopen the defect while the loop above
        still passes).
        """
        for extra in (None, "taipy-app", "dbt", "sdk", "not-a-real-extra"):
            assert "--no-default-groups" in _export_cmd(extra), f"omitted for {extra!r}"
        params = inspect.signature(_export_cmd).parameters
        assert list(params) == ["extra"], f"unexpected parameters: {list(params)}"

    def test_no_dev_target_is_defined(self) -> None:
        """B3, the other half of this decision: python-ci.yml audits the installed env on EVERY
        PR — 216 packages with markers evaluated for linux — and all four forks' dev-side
        packages are inside it, 0 uncovered, measured 2026-08-11. A dev target here would add no
        coverage and would give one advisory two owners.

        Lives here rather than in TestResolutionCoverage because it is not a coverage claim: it
        asserts an ABSENCE that the exclusion above depends on for its justification.
        """
        assert not [r for r in RESOLUTIONS if r and "dev" in r]


class TestAuditNeverResolves:
    """The gate audits a LOCKED file; it must never dry-run-install it to find out what is in it.

    pip-audit 2.10.1 gates its venv-free path on ``--disable-pip``
    (``_dependency_source/requirement.py:161``); ``--no-deps`` only AUTHORIZES that flag and does
    not imply it. Without it pip-audit builds a throwaway venv and installs the whole resolution
    into it — which is how `cve-blocker-review.yml` failed on EVERY target from the day it was
    created: the venv's ``ensurepip --upgrade --default-pip`` exits 1 under the uv-managed CPython
    on the runner, so all four resolutions classified UNKNOWN and the gate never once reached a
    verdict. `audit()`'s own docstring already claimed this behaviour ("audits the pinned lines as
    given ... re-resolving would both be slower and audit versions we do not ship"); the argv did
    not implement it.

    Measured 2026-08-12, `sdk` resolution: **36s -> 1s**. The audited set is unchanged — base
    resolution yields 55 dependencies, 0 skipped, and the same PYSEC-2026-3552 on cryptography
    49.0.0 either way. Environment markers are still evaluated on the venv-free path
    (``requirement.py:319``), so the marker semantics `audit()` documents survive.
    """

    def test_the_audit_never_invokes_pips_resolver(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Asserted on the argv actually handed to the subprocess, not on the source text."""
        captured: list[list[str]] = []

        def _fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            captured.append(list(cmd))
            return subprocess.CompletedProcess(
                cmd, 0, '{"dependencies": [{"name": "x", "version": "1", "vulns": []}]}', ""
            )

        monkeypatch.setattr(subprocess, "run", _fake_run)
        audit(Path("requirements.txt"))

        assert captured, "audit() did not invoke a subprocess at all"
        assert "--disable-pip" in captured[0], (
            f"pip-audit will dry-run-install the resolution into a throwaway venv: argv={captured[0]}"
        )


class TestDeployedSpaceTarget:
    """Audit what is DEPLOYED, not a fresh resolve.

    `hf_taipy_app/requirements.txt` is generated at deploy time by `uv pip compile`, which always
    takes the newest satisfying release — so two deploys of the SAME commit can ship different
    versions. Re-compiling at audit time would certify a pin set that may never have existed in
    production. `manage_space.py` uploads the folder via `upload_folder` and `requirements.txt` is
    not in IGNORE_PATTERNS, so the real pin set is one download away.

    Nothing else observes this surface: no dependabot ecosystem covers `hf_taipy_app/`, its
    requirements file is gitignored *specifically* to hide it from dependabot-pip, and `uv.lock`
    is a different resolution.
    """

    def test_both_spaces_are_targeted(self) -> None:
        ids = dict(SPACE_REPOS)
        assert ids["space-production"] == "luxury-lakehouse/soccer-analytics-app"
        assert ids["space-staging"] == "luxury-lakehouse/staging"

    def test_space_ids_match_manage_space(self) -> None:
        """The repo ids live in manage_space.py. Hard-coding a second copy that drifts is how an
        audit silently starts watching a Space that no longer exists."""
        src = (_REPO / "scripts" / "manage_space.py").read_text(encoding="utf-8")
        for _, repo_id in SPACE_REPOS:
            assert repo_id in src, f"{repo_id} not found in manage_space.py"

    def test_only_accepts_a_space_name(self) -> None:
        """`--only space-production` must be a legal target, not an `unknown target` exit.

        The Spaces are not in RESOLUTIONS, so the pre-existing filter rejected them.
        """
        assert "space-production" in known_targets()
        assert "space-staging" in known_targets()
        for extra in RESOLUTIONS:
            assert label(extra) in known_targets()

    def test_an_unknown_only_is_still_rejected(self) -> None:
        """A typo'd --only must ERROR, never audit an empty set and exit 0.

        A gate that passes by auditing nothing is worse than one that fails loudly.
        """
        assert main(["--only", "not-a-target"]) == 1


class TestBoundDiagnostics:
    def test_short_output_is_untouched(self) -> None:
        assert bound_diagnostics("a\nb\nc") == "a\nb\nc"

    def test_both_ends_survive_and_the_elision_is_announced(self) -> None:
        """A resolver error leads with its summary; a traceback ends with the exception type.
        Keeping one end would lose the answer for one of the two failures this gate sees.

        The count is stated because a size bound is itself something that can hide the answer —
        a silent truncation would be a quieter version of the bug retention fixes.
        """
        text = "\n".join(f"line{i}" for i in range(100))
        out = bound_diagnostics(text, head=3, tail=2)
        assert out.startswith("line0\nline1\nline2\n")
        assert out.endswith("line98\nline99")
        assert "... 95 line(s) omitted ..." in out

    def test_the_boundary_case_keeps_everything(self) -> None:
        text = "\n".join(f"line{i}" for i in range(5))
        assert bound_diagnostics(text, head=3, tail=2) == text


_REQUIREMENTS = "flask==3.1.1\n"
_RECORDED = date(2026, 12, 25)
_EXPIRES = date(2027, 3, 25)
_DAY_BEFORE = date(2027, 3, 24)

#: One advisory of a report: the package, its version, the advisory id and the aliases.
_Row = tuple[str, str, str, list[str]]

#: One advisory with one alias for each of twelve packages, then a second advisory of the first package.
_TWELVE: tuple[_Row, ...] = (
    *((f"pkg{i}", "1.0", f"CVE-2026-{i}", [f"GHSA-{i}"]) for i in range(12)),
    ("pkg0", "1.0", "PYSEC-2026-99", []),
)


def _report(rows: Sequence[_Row]) -> str:
    """A pip-audit JSON report of such rows: one dependency for each package and version, in row order."""
    dependencies: dict[tuple[str, str], dict[str, Any]] = {}
    for package, version, advisory, aliases in rows:
        dependency = dependencies.setdefault((package, version), {"name": package, "version": version, "vulns": []})
        dependency["vulns"].append({"id": advisory, "aliases": aliases})
    return json.dumps({"dependencies": list(dependencies.values()), "fixes": []})


def _findings(rows: Sequence[_Row]) -> tuple[Finding, ...]:
    return tuple(Finding(package, version, advisory, tuple(aliases)) for package, version, advisory, aliases in rows)


def _hold(baseline: Sequence[_Row] | None = None, *, sha256: str | None = None) -> OwnerHold:
    """A hold of the requirements `_REQUIREMENTS`, with the baseline `_TWELVE` unless the caller gives another."""
    return OwnerHold(
        sha256=requirements_sha256(_REQUIREMENTS) if sha256 is None else sha256,
        reason="the owner holds this Space",
        reference="TODO.md D67",
        recorded=_RECORDED,
        expires=_EXPIRES,
        baseline=_findings(_TWELVE if baseline is None else baseline),
    )


class TestOwnerHold:
    """The owner can hold a deployed Space on its requirements for a limited time (ADR-075). The
    findings of a held target are reported apart, and they do not fail the job. A hold is void
    when the requirements change or on its expiry date, and it never covers a lock resolution or
    a report that is not complete."""

    def test_the_sha256_is_over_the_utf8_bytes_of_the_text(self) -> None:
        assert requirements_sha256("é\n") == hashlib.sha256(b"\xc3\xa9\n").hexdigest()

    def test_the_day_before_the_expiry_date_holds(self) -> None:
        assert hold_void_reasons(_hold(), requirements=_REQUIREMENTS, today=_DAY_BEFORE) == ()

    @pytest.mark.parametrize("today", [_EXPIRES, date(2027, 3, 29)])
    def test_the_expiry_date_and_each_later_day_are_void(self, today: date) -> None:
        reasons = hold_void_reasons(_hold(), requirements=_REQUIREMENTS, today=today)
        assert reasons == ("the hold expired on 2027-03-25",)

    def test_other_requirements_are_void(self) -> None:
        other = "flask==3.1.3\n"
        reasons = hold_void_reasons(_hold(), requirements=other, today=_RECORDED)
        assert len(reasons) == 1
        assert reasons[0].startswith("the deployed requirements.txt changed (sha256 ")
        assert reasons[0] == (
            f"the deployed requirements.txt changed (sha256 {requirements_sha256(other)}, "
            f"the hold records {requirements_sha256(_REQUIREMENTS)})"
        )

    def test_both_broken_conditions_give_both_reasons(self) -> None:
        reasons = hold_void_reasons(_hold(), requirements="flask==3.1.3\n", today=_EXPIRES)
        assert len(reasons) == 2
        assert reasons[0].startswith("the deployed requirements.txt changed (sha256 ")
        assert reasons[1] == "the hold expired on 2027-03-25"

    def test_a_finding_outside_the_baseline_is_new(self) -> None:
        baseline = _findings(_TWELVE)
        extra = Finding("pkg3", "1.0", "CVE-2026-500", ("GHSA-500",))
        assert new_findings([*baseline, extra], baseline) == (extra,)

    def test_an_alias_in_the_baseline_is_not_new(self) -> None:
        renamed = Finding("pkg3", "1.0", "PYSEC-2026-7", ("CVE-2026-3", "GHSA-3"))
        assert new_findings([renamed], _findings(_TWELVE)) == ()

    def test_the_same_id_on_another_version_is_new(self) -> None:
        moved = Finding("pkg3", "1.1", "CVE-2026-3", ("GHSA-3",))
        assert new_findings([moved], _findings(_TWELVE)) == (moved,)

    def test_a_skipped_dependency_makes_the_report_incomplete(self) -> None:
        result = require_complete_report(AuditResult(Outcome.FINDINGS, "x", "evidence", skipped=("torch",)))
        assert result.outcome is Outcome.UNKNOWN
        assert "torch" in result.detail
        assert result.diagnostics == "evidence"
        complete = AuditResult(Outcome.FINDINGS, "x", "evidence")
        assert require_complete_report(complete) is complete

    def test_a_lock_resolution_cannot_be_held(self) -> None:
        assert unknown_hold_targets({"space-production": _hold()}) == []
        for name in (label(r) for r in RESOLUTIONS):
            assert unknown_hold_targets({name: _hold()}) == [name]

    def test_each_key_of_the_real_registry_is_a_space_target(self) -> None:
        assert unknown_hold_targets(OWNER_HOLDS) == []

    def test_the_real_registry_holds_the_production_space_only(self) -> None:
        """Each change of a hold is a change of this test too, so a diff shows it (ADR-075). No clock is read."""
        assert set(OWNER_HOLDS) == {"space-production"}
        hold = OWNER_HOLDS["space-production"]
        assert re.fullmatch(r"[0-9a-f]{64}", hold.sha256)
        assert hold.reference == "TODO.md D67"
        assert hold.reason.strip()
        assert hold.recorded < hold.expires == date(2027, 3, 25)
        assert hold.baseline

    def test_the_block_lists_each_package_version_and_id(self) -> None:
        stderr = "Found 13 known vulnerabilities, ignored 88 in 12 packages"
        held = HeldTarget("space-production", _hold(_TWELVE[:-1]), classify_audit(1, _report(_TWELVE), stderr))
        block = held_block(held)
        lines = block.splitlines()
        assert lines[0] == "  HELD space-production: 1 new finding(s); 13 finding(s) in 12 package(s)"
        assert lines[1:5] == [
            "    reason: the owner holds this Space",
            "    reference: TODO.md D67",
            "    recorded: 2026-12-25; the hold ends on 2027-03-25",
            "    suppressed: 88",
        ]
        for package, version, advisory, _ in _TWELVE:
            assert f"{package} {version} {advisory}" in block
        assert block.count("NEW ") == 1
        assert "        pkg0 1.0 CVE-2026-0 (aliases: GHSA-0)" in lines
        assert "    NEW pkg0 1.0 PYSEC-2026-99" in lines
        assert len(lines) == 5 + 13
        not_reported = HeldTarget("space-production", _hold(), classify_audit(1, _report(_TWELVE)))
        assert held_block(not_reported).splitlines()[4] == "    suppressed: not reported"

    def test_the_note_names_each_held_target_with_its_counts(self) -> None:
        stderr = "Found 13 known vulnerabilities, ignored 88 in 12 packages"
        held = HeldTarget("space-production", _hold(_TWELVE[:-1]), classify_audit(1, _report(_TWELVE), stderr))
        assert held_note([held]) == "HELD, not counted as clean: space-production (13 finding(s), 1 new)"
        assert held_note([]) == ""


_MODULE = "scripts.audit_resolutions"
_NOTE = "HELD, not counted as clean: space-production (13 finding(s), 0 new)"
_VOID_ROW = "  VOID     space-production: the hold expired on 2027-03-25"


def _with_a_skipped_dependency(report: str) -> str:
    """`report` with one more dependency, which pip-audit skipped."""
    data = json.loads(report)
    data["dependencies"].append({"name": "torch", "skip_reason": "not on PyPI"})
    return json.dumps(data)


def _run(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    stdout: str,
    stderr: str = "",
    returncode: int = 1,
    hold: OwnerHold | None = None,
    today: date = _RECORDED,
) -> tuple[int, str]:
    """The exit code and the captured stderr of `main` for the held target `space-production`.

    The fetch gives `_REQUIREMENTS`, and the audit gives the result of the given pip-audit output.
    """
    monkeypatch.setattr(f"{_MODULE}.fetch_space_requirements", lambda repo_id: _REQUIREMENTS)
    monkeypatch.setattr(f"{_MODULE}.audit", lambda path: classify_audit(returncode, stdout, stderr))
    code = main(["--only", "space-production"], holds={"space-production": hold or _hold()}, today=today)
    return code, capsys.readouterr().err


class TestHeldTargetInMain:
    """`main` reports a held Space target apart and does not fail the job for its findings.

    Each test passes its own registry and its own date. None compares the real hold with the real
    clock: a test that did would fail on the expiry date of the hold with no change of the code.
    """

    @pytest.fixture(autouse=True)
    def _no_step_summary(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)

    def test_a_held_target_lists_each_finding_and_stays_green(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_report(_TWELVE))
        assert code == 0
        for package, version, advisory, _ in _TWELVE:
            assert f"{package} {version} {advisory}" in err
        assert "  HELD space-production: 0 new finding(s); 13 finding(s) in 12 package(s)" in err.splitlines()
        assert err.splitlines()[-1] == (
            "OK: 0 target(s) clean against the shared ignore list (0 lock resolution(s), 0 deployed Space(s)). " + _NOTE
        )

    def test_a_held_target_with_no_finding_is_listed(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_CLEAN_REPORT, returncode=0)
        assert code == 0
        assert "  HELD space-production: 0 new finding(s); 0 finding(s) in 0 package(s)" in err.splitlines()
        assert err.splitlines()[-1].startswith("OK: 0 target(s) clean")

    def test_a_new_finding_is_marked_and_stays_green(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_report(_TWELVE), hold=_hold(_TWELVE[:-1]))
        assert code == 0
        assert "    NEW pkg0 1.0 PYSEC-2026-99" in err.splitlines()
        assert err.rstrip("\n").endswith("space-production (13 finding(s), 1 new)")

    @pytest.mark.parametrize(
        ("stderr", "line"),
        [
            ("Found 13 known vulnerabilities, ignored 88 in 12 packages", "    suppressed: 88"),
            ("Found 1 known vulnerability, ignored 88 in 1 package", "    suppressed: 88"),
            ("No known vulnerabilities found, 88 ignored", "    suppressed: 88"),
            ("Found 13 known vulnerabilities in 12 packages", "    suppressed: 0"),
            ("", "    suppressed: not reported"),
        ],
    )
    def test_the_suppressed_number_never_changes_the_exit(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], stderr: str, line: str
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_report(_TWELVE), stderr=stderr)
        assert code == 0
        assert line in err.splitlines()

    def test_the_hold_ends_on_its_expiry_date(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_report(_TWELVE), today=_DAY_BEFORE)
        assert code == 0
        assert "VOID" not in err
        code, err = _run(monkeypatch, capsys, stdout=_report(_TWELVE), today=_EXPIRES)
        assert code == 1
        assert _VOID_ROW in err.splitlines()
        assert "HELD space-production" not in err

    def test_a_void_hold_with_a_clean_audit_fails_too(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_CLEAN_REPORT, returncode=0, today=_EXPIRES)
        assert code == 1
        assert _VOID_ROW in err.splitlines()
        assert "Remove its record from OWNER_HOLDS" in err
        assert "HELD space-production" not in err

    @pytest.mark.parametrize(("stdout", "returncode"), [(_report(_TWELVE), 1), (_CLEAN_REPORT, 0)])
    def test_changed_requirements_fail_whatever_the_audit_found(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], stdout: str, returncode: int
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=stdout, returncode=returncode, hold=_hold(sha256="0" * 64))
        assert code == 1
        assert "  VOID     space-production: the deployed requirements.txt changed" in err
        assert "Remove its record from OWNER_HOLDS" in err
        assert "FAIL: 1 target(s) not clean:" in err.splitlines()
        assert "HELD space-production" not in err

    @pytest.mark.parametrize(("stdout", "returncode"), [(_report(_TWELVE[:1]), 1), (_CLEAN_REPORT, 0)])
    def test_a_skipped_dependency_fails_the_job(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], stdout: str, returncode: int
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout=_with_a_skipped_dependency(stdout), returncode=returncode)
        assert code == 1
        assert "  UNKNOWN  space-production: the report skipped 1 dependency(ies): torch" in err.splitlines()
        assert "HELD space-production" not in err

    def test_an_unknown_outcome_fails_the_job(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, err = _run(monkeypatch, capsys, stdout="not json")
        assert code == 1
        assert "  UNKNOWN  space-production:" in err
        assert "HELD space-production" not in err

    def test_a_failed_fetch_fails_the_job(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        def _no_fetch(repo_id: str) -> str:
            raise OSError("no network")

        monkeypatch.setattr(f"{_MODULE}.fetch_space_requirements", _no_fetch)
        code = main(["--only", "space-production"], holds={"space-production": _hold()}, today=_RECORDED)
        err = capsys.readouterr().err
        assert code == 1
        assert "  UNKNOWN  space-production: could not fetch requirements.txt" in err
        assert "HELD space-production" not in err

    def test_a_hold_on_a_lock_resolution_is_refused(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        calls: list[str | None] = []

        def _audit_resolution(extra: str | None, *, tmp_dir: Path) -> tuple[AuditResult, list[str]]:
            calls.append(extra)
            return classify_audit(0, _CLEAN_REPORT), []

        monkeypatch.setattr(f"{_MODULE}.audit_resolution", _audit_resolution)
        code = main(["--only", "base"], holds={"base": _hold()}, today=_RECORDED)
        assert code == 1
        assert calls == []
        assert "an owner hold can cover a deployed Space only: base" in capsys.readouterr().err

    def test_a_finding_elsewhere_still_fails_the_job(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        staging = [(0, _CLEAN_REPORT)]

        def _audit(path: Path) -> AuditResult:
            if "space-production" in path.name:
                return classify_audit(1, _report(_TWELVE))
            return classify_audit(*staging[0])

        monkeypatch.setattr(
            f"{_MODULE}.audit_resolution", lambda extra, *, tmp_dir: (classify_audit(0, _CLEAN_REPORT), [])
        )
        monkeypatch.setattr(f"{_MODULE}.fetch_space_requirements", lambda repo_id: _REQUIREMENTS)
        monkeypatch.setattr(f"{_MODULE}.audit", _audit)
        holds = {"space-production": _hold()}

        assert main([], holds=holds, today=_RECORDED) == 0
        assert capsys.readouterr().err.splitlines()[-1] == (
            "OK: 5 target(s) clean against the shared ignore list (4 lock resolution(s), 1 deployed Space(s)). " + _NOTE
        )

        staging[0] = (1, _VULNERABLE_REPORT)
        assert main([], holds=holds, today=_RECORDED) == 1
        err = capsys.readouterr().err
        assert "FAIL: 1 target(s) not clean:" in err.splitlines()
        assert "  FINDINGS space-staging: " in err
        assert err.splitlines()[-1] == _NOTE

    def test_the_step_summary_holds_the_uncut_block_and_the_final_line(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
    ) -> None:
        summary = tmp_path / "summary.md"
        summary.write_text("# an earlier step\n", encoding="utf-8")
        monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
        code, _ = _run(monkeypatch, capsys, stdout=_report(_TWELVE))
        assert code == 0
        text = summary.read_text(encoding="utf-8")
        assert text.startswith("# an earlier step\n")
        for package, version, advisory, _ in _TWELVE:
            assert f"{package} {version} {advisory}" in text
        assert "OK: 0 target(s) clean" in text
        assert _NOTE in text
        assert text.count("```") == 2
