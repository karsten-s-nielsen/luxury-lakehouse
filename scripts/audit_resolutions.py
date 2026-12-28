"""Audit every RESOLUTION in ``uv.lock``, not just the environment CI happens to install.

Rationale: the ADR-075 amendment (2026-08-11), "Audit RESOLUTIONS, not the environment that
happens to be installed".

WHY THIS EXISTS
---------------
``uv run pip-audit`` audits the *installed* environment, which is the base resolution plus the
dev group. Production is not that environment. The Taipy Space deploys with the ``taipy-app``
extra, and measured 2026-08-11 that resolution carries **17 findings across 11 packages**
against the base environment's 7 across 5 — eight advisories that CI had never once looked at,
including a high-severity Taipy issue with no patched release.

`pyproject.toml` declares ``taipy-app`` / ``dbt`` / ``sdk`` as CONFLICTING extras, so no single
environment can contain them all; uv writes a forked lock instead. That is precisely why an
installed-environment audit cannot cover the project — there is no environment to install. Each
fork has to be exported and audited on its own.

Measured coverage on 2026-08-11 — ``taipy-app`` is a superset today, but the others are audited
anyway so that a future dbt- or sdk-only advisory is not invisible by construction:

===========  ==================  ==========
resolution   findings/packages   new ids
===========  ==================  ==========
base                7 / 5        (baseline)
taipy-app          17 / 11       8
dbt                 8 / 6        0
sdk                 6 / 5        0
===========  ==================  ==========

THREE OUTCOMES, DECIDED FROM THE REPORT
---------------------------------------
Every target resolves to exactly one ``Outcome``, and the distinction between the last two is the
reason this module was rewritten:

============  ==============================================================================
``CLEAN``     pip-audit produced a report and no dependency carries an unignored advisory.
``FINDINGS``  pip-audit produced a report and something in it is vulnerable. Act on the CVE.
``UNKNOWN``   pip-audit did not reach a verdict. **This is an infrastructure failure, not a
              set of CVE regressions.** Fix the runner; read nothing into it until you have.
============  ==============================================================================

On 2026-08-11 the job's first run on a GitHub runner printed ``FAIL: unignored findings in 4
resolution(s): base, taipy-app, dbt, sdk``. There were no findings. ``audit()`` had built the
editable install, hit the hatchling force-include of the gitignored ``dbt_project/dbt_packages``,
and ``main()`` mapped the non-zero exit to "vulnerabilities found" — four fabricated CVE
regressions from one missing directory. This is the ``BLOCKED``/``UNKNOWN`` rule
``check_cve_blockers.py`` already applies (*"unverifiable is not the same as verified-good"*),
which had not been carried across to its sibling.

Two properties follow, and both are enforced by tests rather than by convention:

* **The verdict comes from the JSON report, never from the exit code and never from prose.**
  Matching an upstream tool's wording would make a security gate depend on something that is not
  an API. The one stderr signal that must count — a dependency that could not be collected —
  arrives structurally instead, as a non-zero exit under ``--strict``.
  (``test_stderr_never_changes_the_verdict``)
* **The evidence travels with the verdict.** ``AuditResult.diagnostics`` carries what the tool
  actually said, and it is printed on any non-CLEAN outcome. Dropping it at the subprocess
  boundary is irreversible; declining to print it is a policy the caller can change. An UNKNOWN
  reading "fix the runner" with the traceback discarded is an instruction with no evidence.

The suppressed count is the one number that is read from stderr, because the JSON report does not
hold it (``parse_suppressed_count``). It is information only, and no outcome depends on it.

Where output is elided — the diagnostic bound, the named-package list — the amount dropped is
always stated. A silent truncation is a quieter version of the same bug.

OWNER HOLDS
-----------
The owner can hold a deployed Space on its requirements for a limited time (``OWNER_HOLDS``,
ADR-075). A held Space target lists each finding in a block of its own (``HELD``), with the reason
and the dates of the hold, and it does not fail the job. A finding that the baseline of the hold
does not hold is marked ``NEW``. The final line names each held target, and its count of clean
targets leaves them out.

A hold is void when the deployed ``requirements.txt`` changes or on its expiry date. Then the job
fails, whatever the audit found, and the output asks for the removal of the record. A hold never
covers ``UNKNOWN``, a report that skipped a dependency, or a lock resolution. ``HELD`` is not an
``Outcome``: the outcome of a held target is still decided from its report.

THE LOCAL-VERSION PROXY (an approximation, deliberately visible)
---------------------------------------------------------------
A PEP 440 local version cannot be audited: PyPI carries no such release. Under ``--disable-pip``
(see `audit`) pip-audit says so per-package, and ``--strict`` turns that into a failed run —
measured 2026-08-12:

    ERROR: torch: Dependency not found on PyPI and could not be audited: torch (2.11.0+cu128)

Before ``--disable-pip`` the same pin aborted the ENTIRE audit at the dry-run install
(``Could not find a version that satisfies the requirement torch==2.11.0+cu128``). The blast
radius shrank from the run to the one package; the need to strip did not go away.

Our torch comes from the ``pytorch-cu128`` index. Two options were measured:

* ``--extra-index-url https://download.pytorch.org/whl/cu128`` — pip then RESOLVES it, but
  pip-audit still reports ``Dependency not found on PyPI and could not be audited``, so torch
  stays unaudited (16 findings / 10 packages). It fixes the abort, not the blind spot. **Moot
  since ``--disable-pip``: no index is consulted for resolution because pip is never invoked.**
* Strip the local segment, auditing ``torch==2.11.0`` as a proxy — 17 / 11, and torch's
  advisory (PYSEC-2025-194) is found.

We strip. ``2.11.0+cu128`` is the same upstream source tree as ``2.11.0`` at the same version,
so advisories apply identically; the local segment records the CUDA build, not different code.
This IS an approximation, so every strip is logged on every run rather than done quietly — a
security gate that silently substitutes its input is the failure mode this repo keeps paying
for. Without it torch is skipped entirely, which is strictly worse and was the status quo.

WHAT IS AUDITED IS PLATFORM-DEPENDENT — A LOCAL PASS IS NOT A CI PASS
---------------------------------------------------------------------
``pip-audit -r`` evaluates environment markers, so the set it audits depends on the machine
running it. The export is platform-independent; the audit is not.

Measured 2026-08-11, markers evaluated per platform:

===========  ==========  ===========  ============  ==========================
resolution   exported    linux (CI)   win (local)   audited ONLY on linux
===========  ==========  ===========  ============  ==========================
base                55           54            55   --
taipy-app          141          140           141   --
dbt                116          115           114   jeepney, secretstorage
sdk                 62           61            62   --
===========  ==========  ===========  ============  ==========================

`jeepney` and `secretstorage` are `sys_platform == 'linux'`: the weekly job audits them and no
local run on Windows ever will. `colorama` and `pywin32-ctypes` are the mirror image — audited
locally, never by CI, and harmless because neither can execute in the Space's linux container.

**The weekly linux job is the authority; a local run is a convenience approximation.** A local
"all targets CLEAN" is evidence, not proof. This is recorded rather than papered over for the same
reason the local-version proxy above is logged on every run: a gate whose coverage differs from
what the reader assumes is the failure mode this repo keeps paying for.

Usage::

    uv run python scripts/audit_resolutions.py              # all resolutions
    uv run python scripts/audit_resolutions.py --only taipy-app
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import textwrap
import traceback
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from enum import Enum
from pathlib import Path

from scripts.pip_audit_ignores import flags, load_ignores

_REPO = Path(__file__).resolve().parents[1]

#: ``None`` is the base resolution (no extra). Order is deliberate: the production surface
#: first, so its output is at the top of a failing log.
RESOLUTIONS: tuple[str | None, ...] = (None, "taipy-app", "dbt", "sdk")

#: The deployed Spaces, audited as their own targets. Ids are duplicated from
#: ``manage_space.py`` and asserted equal by test rather than imported: this script runs under
#: ``uv run --no-project``, so the wheel — and anything importing it — is off sys.path on a clean
#: runner. An audit pointed at a stale Space id passes forever while watching nothing.
SPACE_REPOS: tuple[tuple[str, str], ...] = (
    ("space-production", "luxury-lakehouse/soccer-analytics-app"),
    ("space-staging", "luxury-lakehouse/staging"),
)


@dataclass(frozen=True)
class Finding:
    """One advisory of one package in a pip-audit report.

    ``aliases`` holds the other ids of the same advisory, sorted. pip-audit keeps them in a set and
    writes them in the order of that set, which changes from run to run (measured 2026-12-26: two
    audits of one requirements file gave the two aliases of 17 findings in the other order). A
    recorded baseline and the HELD block must not change with that order.
    """

    package: str
    version: str
    advisory_id: str
    aliases: tuple[str, ...] = ()


@dataclass(frozen=True)
class OwnerHold:
    """The decision of the owner to keep one deployed Space on its requirements for a limited time.

    ``sha256`` is that of the deployed ``requirements.txt`` (``requirements_sha256``). ``recorded``
    is the day of the audit that gave ``baseline``. ``expires`` is the first day on which the hold
    is void. ``baseline`` holds each finding that the audit reported for the target on the day of
    the record.
    """

    sha256: str
    reason: str
    reference: str
    recorded: date
    expires: date
    baseline: tuple[Finding, ...]


@dataclass(frozen=True)
class HeldTarget:
    """A Space target whose hold applies, with the audit result that the hold covers."""

    name: str
    hold: OwnerHold
    result: AuditResult


#: The owner holds, by target name. A hold covers a deployed Space target only, never a lock
#: resolution and never ``UNKNOWN``. It ends when the deployed requirements change or on its
#: expiry date (ADR-075). ``test_each_key_of_the_real_registry_is_a_space_target`` guards the keys.
OWNER_HOLDS: Mapping[str, OwnerHold] = {
    "space-production": OwnerHold(
        sha256="46868cdf9d4d770f07c5dc4d1a02574b6c6d0f7082aee43f34877ba484b566b5",  # pragma: allowlist secret
        reason=(
            "The owner holds the production Space on its 2026-09-01 code and requirements until the dev data "
            "layer of its next deploy exists."
        ),
        reference="TODO.md D67",
        recorded=date(2026, 12, 26),
        expires=date(2027, 3, 25),
        baseline=(
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4366", ("CVE-2026-111064", "GHSA-5wr8-gcqf-gqf3")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4365", ("CVE-2026-111063", "GHSA-494j-54xm-rwp3")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4368", ("CVE-2026-111066", "GHSA-9xw5-w5jj-pvcg")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4369", ("CVE-2026-111748", "GHSA-f9xw-jh8m-3mwq")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4370", ("CVE-2026-111749", "GHSA-gx76-c99x-2c96")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4367", ("CVE-2026-111065", "GHSA-6cjc-53gc-5rqm")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4371", ("CVE-2026-111750", "GHSA-pqxq-w44r-73xw")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4389", ("CVE-2026-123817", "GHSA-2g87-pp6c-29x5")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4394", ("CVE-2026-128127", "GHSA-24c4-3p7v-29cm")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4393", ("CVE-2026-128126", "GHSA-xgw8-8ccx-rmqh")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4391", ("CVE-2026-128124", "GHSA-jm3w-gw2p-xjfj")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4395", ("CVE-2026-128128", "GHSA-3rp8-rxj8-mvjw")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4392", ("CVE-2026-128125", "GHSA-5pv8-vvhc-h7jv")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4398", ("CVE-2026-128130", "GHSA-28qf-cpwq-vmc2")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4400", ("CVE-2026-128132", "GHSA-5rmc-48h2-hvcm")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4397", ("CVE-2026-128129", "GHSA-pw86-h8fm-j323")),
            Finding("aiohttp", "3.14.3", "PYSEC-2026-4399", ("CVE-2026-128131", "GHSA-h4cc-hm5h-fmm9")),
            Finding("anyio", "4.13.0", "PYSEC-2026-4025", ("CVE-2026-63374", "GHSA-82r6-8w77-94w6")),
            Finding("anyio", "4.13.0", "PYSEC-2026-4024", ("CVE-2026-64847", "GHSA-5p39-cfhj-2xmp")),
            Finding("certifi", "2026.4.22", "PYSEC-2026-4320", ("GHSA-6q48-6c7w-9gw2",)),
            Finding("certifi", "2026.4.22", "PYSEC-2026-4320", ("GHSA-6q48-6c7w-9gw2",)),
            Finding("filelock", "3.29.0", "CVE-2026-112936", ("GHSA-j8f7-rjxc-mr56",)),
            Finding("gitpython", "3.1.59", "PYSEC-2026-3984", ("CVE-2026-87819", "GHSA-g5vv-9gxw-82hx")),
            Finding("gitpython", "3.1.59", "PYSEC-2026-3982", ("CVE-2026-87817", "GHSA-239g-whfq-7xj9")),
            Finding("gitpython", "3.1.59", "PYSEC-2026-3984", ("CVE-2026-87819", "GHSA-g5vv-9gxw-82hx")),
            Finding("gitpython", "3.1.59", "PYSEC-2026-3983", ("CVE-2026-87818", "GHSA-whh4-5q6c-9v3x")),
            Finding("gitpython", "3.1.59", "CVE-2026-114145", ("GHSA-83vg-56qc-22m7",)),
            Finding("gitpython", "3.1.59", "CVE-2026-110859", ("GHSA-23mf-xhv8-69c2",)),
            Finding("gitpython", "3.1.59", "CVE-2026-110858", ("GHSA-f9j4-qggq-h239",)),
            Finding("gitpython", "3.1.59", "CVE-2026-110856", ("GHSA-m64x-33q8-m5h7",)),
            Finding("gitpython", "3.1.59", "CVE-2026-110857", ("GHSA-w8jc-g24h-crhw",)),
            Finding("gitpython", "3.1.59", "CVE-2026-110855", ("GHSA-fx3j-rwgx-fr94",)),
            Finding("msgpack", "1.2.1", "CVE-2026-114613", ("GHSA-j586-36cw-2gc2",)),
            Finding("multidict", "6.7.1", "PYSEC-2026-4244", ("CVE-2026-104874", "GHSA-54p9-h82j-f925")),
            Finding("pyasn1", "0.6.4", "CVE-2026-119196", ("GHSA-2qm8-x737-gmw5",)),
            Finding("pyasn1", "0.6.4", "CVE-2026-119194", ("GHSA-fm9c-5rcf-2q5p",)),
            Finding("pyasn1", "0.6.4", "CVE-2026-119197", ("GHSA-mm57-4v3p-rchx",)),
            Finding("pyasn1", "0.6.4", "CVE-2026-119195", ("GHSA-9m75-vc3g-4x39",)),
            Finding("sqlparse", "0.6.0", "CVE-2026-112307", ("GHSA-xmww-55xg-h3vc",)),
            Finding("urllib3", "2.7.0", "PYSEC-2026-4177", ("CVE-2026-97689", "GHSA-vxq7-64xx-v4gw")),
            Finding("urllib3", "2.7.0", "PYSEC-2026-4176", ("CVE-2026-97688", "GHSA-gh4c-6fx4-qh6g")),
            Finding("urllib3", "2.7.0", "PYSEC-2026-4175", ("CVE-2026-97687", "GHSA-8988-9cw3-xx77")),
            Finding("werkzeug", "3.1.8", "PYSEC-2026-4312", ("CVE-2026-102598", "GHSA-g6x2-hccm-hh4m")),
        ),
    ),
}

#: A pinned requirement carrying a PEP 440 local version (``name==1.2.3+local``). Anchored per
#: line; the trailing group stops at whitespace or a marker so ``; python_version < "3.11"``
#: survives untouched.
_LOCAL_VERSION_RE = re.compile(r"^(?P<pin>[A-Za-z0-9._-]+==[^+\s;]+)\+(?P<local>[A-Za-z0-9.]+)", re.MULTILINE)

_EXPORT_TIMEOUT_S = 300
_AUDIT_TIMEOUT_S = 1800

#: Pinned deliberately. pip-audit's JSON shape and --strict semantics are the gate's contract;
#: a silent upgrade could change either. Bump this in a reviewed commit, never implicitly.
_PIP_AUDIT_VERSION = "2.10.1"

#: Both ends of a captured stream are kept when it is too long to print whole. Two ends because
#: the two failures this gate sees put the answer in different places: a uv resolver error leads
#: with its summary, a Python traceback ends with the exception type and message.
_DIAGNOSTIC_HEAD_LINES = 20
_DIAGNOSTIC_TAIL_LINES = 20

#: How many vulnerable packages the one-line detail names before saying "and N more". Same rule
#: as the diagnostic bound: truncate if you must, but never silently.
_MAX_NAMED_PACKAGES = 5


#: The two forms of the summary sentence that pip-audit prints to stderr. The part with the count
#: of ignored advisories is absent when pip-audit ignored none.
_FOUND_SUMMARY_RE = re.compile(
    r"^Found \d+ known vulnerabilit(?:y|ies)(?:, ignored (?P<ignored>\d+))? in \d+ packages?", re.MULTILINE
)
_CLEAN_SUMMARY_RE = re.compile(r"^No known vulnerabilities found(?:, (?P<ignored>\d+) ignored)?", re.MULTILINE)


class Outcome(str, Enum):
    """What the audit concluded. An enum, not three bare strings, so a typo'd comparison is a
    type error rather than a silently-False one.

    ``str`` mixin because Python 3.10 has no ``StrEnum`` and the summary formats these into a
    fixed-width column. ``__str__`` is overridden so ``str(x)`` and ``f"{x}"`` agree — without it
    3.10 gives ``Outcome.CLEAN`` for the first and ``CLEAN`` for the second.
    """

    CLEAN = "CLEAN"
    FINDINGS = "FINDINGS"
    UNKNOWN = "UNKNOWN"

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True)
class AuditResult:
    """One target's verdict, together with the evidence behind it.

    ``diagnostics`` is what the tool actually said. It is carried here rather than dropped at the
    subprocess boundary because discarding it there is irreversible, whereas declining to print
    it is a policy the caller can change. An UNKNOWN that says "fix the runner" while withholding
    the traceback is an instruction with no evidence.

    It is NEVER an input to ``outcome`` — see ``classify_audit``.

    ``findings``, ``skipped`` and ``suppressed`` are filled for each parseable report. ``findings``
    holds each advisory of each package, uncut and in report order; ``detail`` names at most
    ``_MAX_NAMED_PACKAGES`` packages. ``skipped`` holds each dependency that pip-audit could not
    audit. ``suppressed`` is the count of advisories that ``--ignore-vuln`` removed, or ``None``
    when pip-audit did not print its summary sentence.
    """

    outcome: Outcome
    detail: str
    diagnostics: str = ""
    findings: tuple[Finding, ...] = ()
    skipped: tuple[str, ...] = ()
    suppressed: int | None = None


def _collect_diagnostics(stderr: str, *, unparsed_stdout: str = "") -> str:
    """Gather the tool output a human needs when the verdict is not CLEAN.

    stderr always. stdout ONLY when it failed to parse as the JSON report: at that point it is
    not a report, it is evidence, and keeping just one of the two streams would discard half of
    what the tool said. On a parseable run stdout is the report itself and adding it here would
    bury the diagnostics in it.
    """
    parts: list[str] = []
    if unparsed_stdout.strip():
        parts.append(f"--- stdout (not a JSON report) ---\n{unparsed_stdout.strip()}")
    if stderr.strip():
        parts.append(f"--- stderr ---\n{stderr.strip()}")
    return "\n".join(parts)


def bound_diagnostics(
    text: str,
    *,
    head: int = _DIAGNOSTIC_HEAD_LINES,
    tail: int = _DIAGNOSTIC_TAIL_LINES,
) -> str:
    """Keep both ends of a long diagnostic blob, and SAY how much was dropped.

    A size bound is itself something that can hide the answer, so the elision is always
    announced. Silent truncation would be a quieter version of the bug that retaining
    diagnostics fixes.
    """
    lines = text.strip().splitlines()
    if len(lines) <= head + tail:
        return "\n".join(lines)
    omitted = len(lines) - head - tail
    return "\n".join([*lines[:head], f"... {omitted} line(s) omitted ...", *lines[-tail:]])


def parse_suppressed_count(stderr: str) -> int | None:
    """The count of advisories that pip-audit ignored, read from its summary sentence.

    A sentence with no ignored part gives 0. No sentence gives ``None``: the count is then not
    known. The count is information only. No outcome depends on it.
    """
    match = _FOUND_SUMMARY_RE.search(stderr) or _CLEAN_SUMMARY_RE.search(stderr)
    if match is None:
        return None
    return int(match.group("ignored") or 0)


def classify_audit(returncode: int, stdout: str, stderr: str = "") -> AuditResult:
    """Decide from the REPORT, never from the exit code and never from prose.

    pip-audit -f json emits ``{"dependencies": [{"name", "version", "vulns"}], "fixes": []}``, and
    it REMOVES ignored advisories from that report (verified 2026-08-11: ``--ignore-vuln`` on a
    ``flask==3.1.1`` requirements file yields exit 0 and ``"vulns": []``). So an empty vulns list
    across every dependency is the clean signal, and no cross-referencing against the ignore file
    is needed. If the structure is absent the tool did not complete, whatever it exited with.

    ``stderr`` is accepted so the returned result carries the evidence and the suppressed count
    (``parse_suppressed_count``, information only), and for NO other reason. It is never an input
    to the outcome. Matching it for the verdict would make a security gate depend on an upstream
    tool's wording, which is not an API — the one stderr signal that must affect the verdict,
    "dependency could not be collected", already reaches us structurally as a non-zero exit under
    ``--strict``. Enforced by ``test_stderr_never_changes_the_verdict``.
    """
    try:
        report = json.loads(stdout)
        deps = report["dependencies"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return AuditResult(
            Outcome.UNKNOWN,
            f"pip-audit did not produce a JSON report (exit {returncode})",
            _collect_diagnostics(stderr, unparsed_stdout=stdout),
        )
    diagnostics = _collect_diagnostics(stderr)
    if not isinstance(deps, list):
        return AuditResult(
            Outcome.UNKNOWN,
            f"pip-audit's JSON has no dependencies array (exit {returncode})",
            diagnostics,
        )
    vulnerable = [d for d in deps if d.get("vulns")]
    findings = tuple(
        Finding(d["name"], d["version"], vuln["id"], tuple(sorted(vuln.get("aliases", ()))))
        for d in vulnerable
        for vuln in d["vulns"]
    )
    skipped = tuple(d["name"] for d in deps if "skip_reason" in d)
    suppressed = parse_suppressed_count(stderr)
    if vulnerable:
        shown = vulnerable[:_MAX_NAMED_PACKAGES]
        names = ", ".join(f"{d['name']} {d['version']}" for d in shown)
        if len(vulnerable) > len(shown):
            names += f", and {len(vulnerable) - len(shown)} more"
        detail = f"{len(vulnerable)} package(s) with unignored advisories: {names}"
        return AuditResult(Outcome.FINDINGS, detail, diagnostics, findings, skipped, suppressed)
    if returncode != 0:
        # A parseable report with no findings AND a non-zero exit is self-contradictory — the
        # shape a partial --strict collection failure takes. Reading it as CLEAN would certify
        # a set pip-audit is itself telling us it could not fully assess.
        return AuditResult(
            Outcome.UNKNOWN,
            f"pip-audit reported no findings but exited {returncode}",
            diagnostics,
            findings,
            skipped,
            suppressed,
        )
    detail = f"{len(deps)} package(s) audited, no unignored advisories"
    return AuditResult(Outcome.CLEAN, detail, diagnostics, findings, skipped, suppressed)


def label(extra: str | None) -> str:
    """Human name for a resolution."""
    return extra or "base"


def strip_local_versions(requirements: str) -> tuple[str, list[str]]:
    """Drop PEP 440 local segments from pinned requirements.

    Returns the rewritten text and a description of every substitution made, so the caller can
    report them. Generic rather than torch-specific: any local version aborts ``pip-audit -r``
    the same way, and hard-coding one package would let the next one fail as a mystery.
    """
    substitutions: list[str] = []

    def _replace(match: re.Match[str]) -> str:
        substitutions.append(f"{match.group('pin')}+{match.group('local')} -> {match.group('pin')}")
        return match.group("pin")

    return _LOCAL_VERSION_RE.sub(_replace, requirements), substitutions


def _export_cmd(extra: str | None) -> list[str]:
    """Build the ``uv export`` argv for one resolution.

    ``--no-default-groups`` is UNCONDITIONAL. uv export includes dependency groups by default, and
    this project's dev group is ~96 packages of test/lint/ML tooling that no deployed artifact
    contains — ``torch``, the ``nvidia-*-cu12`` CUDA stack, ``pytest``, ``ruff``, ``pyright``,
    ``scikit-learn``, ``openevolve``, and ``pip-audit`` itself. Auditing them here reported dev
    tooling as PRODUCTION exposure.

    Dev tooling is audited by ``python-ci.yml`` against the installed environment on every PR — a
    superset of every fork's dev-side, measured 2026-08-11 with markers evaluated for the runner's
    platform (216 packages, 0 uncovered across all four forks) — so re-auditing it weekly here
    would add no coverage while giving one advisory two owners.

    Split from execution so the flags are unit-testable without spawning uv.
    """
    cmd = [
        "uv",
        "export",
        "--no-hashes",
        "--no-emit-project",
        "--format",
        "requirements-txt",
        "--no-default-groups",
    ]
    if extra is not None:
        cmd += ["--extra", extra]
    return cmd


def export_resolution(extra: str | None) -> str:
    """``uv export`` one resolution as pinned requirements.

    ``--no-hashes`` because pip-audit's resolver rejects a partially-hashed file, and
    ``--no-emit-project`` because the project itself is not on any index (it would abort the
    audit exactly as an unresolvable local version does).
    """
    cmd = _export_cmd(extra)
    result = subprocess.run(  # noqa: S603 — fixed argv built from a module constant, no shell
        cmd,
        cwd=_REPO,
        capture_output=True,
        text=True,
        check=False,
        timeout=_EXPORT_TIMEOUT_S,
    )
    if result.returncode != 0:
        raise RuntimeError(f"uv export failed for {label(extra)}: {result.stderr.strip()}")
    return result.stdout


def audit(requirements_path: Path) -> AuditResult:
    """Run pip-audit over a requirements file and classify the result.

    ``--no-project`` so uv does NOT build the editable install: pip-audit audits a requirements
    FILE and never needed the project. Building it hits the hatchling force-include of the
    gitignored ``dbt_project/dbt_packages`` and fails on any clean checkout.

    ``--no-deps`` audits the pinned lines as given. The file is a complete locked resolution,
    so re-resolving would both be slower and audit versions we do not ship.

    ``--disable-pip`` is what actually DELIVERS that. pip-audit 2.10.1 gates its venv-free path
    on this flag alone (``_dependency_source/requirement.py:161``); ``--no-deps`` merely makes
    the flag legal to pass. Without it pip-audit builds a throwaway venv and installs the whole
    resolution into it to discover versions this file already pins — and the venv's
    ``ensurepip`` bootstrap exits 1 under the uv-managed CPython on the runner, which is why
    every target of `cve-blocker-review.yml` classified UNKNOWN from the day it was created.
    Measured 2026-08-12 on `sdk`: 36s -> 1s, same dependency set, same findings, 0 skipped.

    ``--strict`` so a dependency that could not be collected fails instead of passing as clean.
    ``pip-audit`` is PINNED — an unpinned security tool changes behaviour under the gate silently.
    """
    cmd = [
        "uv",
        "run",
        "--no-project",
        "--with",
        f"pip-audit=={_PIP_AUDIT_VERSION}",
        "pip-audit",
        "-r",
        str(requirements_path),
        "--no-deps",
        "--disable-pip",
        "--strict",
        "-f",
        "json",
        *flags(load_ignores()),
    ]
    result = subprocess.run(  # noqa: S603 — argv from a constant plus the generated ignore flags
        cmd,
        cwd=_REPO,
        capture_output=True,
        text=True,
        check=False,
        timeout=_AUDIT_TIMEOUT_S,
    )
    return classify_audit(result.returncode, result.stdout, result.stderr)


def fetch_space_requirements(repo_id: str) -> str:
    """Download the ``requirements.txt`` a Space is actually running.

    No token. Both Spaces are public, and ``huggingface_hub`` picks up a cached CLI login on its
    own if one exists.

    Deliberately NOT ``ingestion.utils.resolve_hf_token()``: it is declared ``-> str`` and returns
    the EMPTY STRING when nothing is found, which reaches ``hf_hub_download`` as ``token=""`` and
    builds a bare ``Bearer`` header — the ``httpx.LocalProtocolError`` footgun AGENTS.md's
    Orchestration Discipline documents. Passing nothing lets the library decide. It also cannot be
    imported here: this script runs under ``uv run --no-project``, so the wheel is not on
    ``sys.path`` on a clean runner.

    Imported inside the function so the module stays importable without ``huggingface_hub`` —
    every OTHER target must still audit when only this dependency is missing.
    """
    from huggingface_hub import hf_hub_download

    path = hf_hub_download(repo_id=repo_id, repo_type="space", filename="requirements.txt")
    return Path(path).read_text(encoding="utf-8")


def known_targets() -> list[str]:
    """Every legal ``--only`` value: the lock resolutions plus the deployed Spaces.

    Kept as one function so the argparse help text and the validity check cannot disagree — a
    name accepted by one and rejected by the other is how ``--only`` starts silently auditing
    nothing.
    """
    return [label(r) for r in RESOLUTIONS] + [n for n, _ in SPACE_REPOS]


def audit_resolution(extra: str | None, *, tmp_dir: Path) -> tuple[AuditResult, list[str]]:
    """Export, de-localise and audit one resolution."""
    exported = export_resolution(extra)
    rewritten, substitutions = strip_local_versions(exported)
    path = tmp_dir / f"requirements-{label(extra)}.txt"
    path.write_text(rewritten, encoding="utf-8")
    return audit(path), substitutions


def report_diagnostics(name: str, result: AuditResult) -> None:
    """Print the captured tool output for a verdict that is not CLEAN.

    Only when it is not CLEAN: pip-audit writes progress to stderr, and 163 clean packages of it
    is how a log stops being read.
    """
    if not result.diagnostics:
        return
    print(f"  --- {name}: captured tool output ---", file=sys.stderr)
    print(textwrap.indent(bound_diagnostics(result.diagnostics), "  "), file=sys.stderr)


def requirements_sha256(text: str) -> str:
    """The sha256 of the UTF-8 bytes of a ``requirements.txt`` text.

    The text is the one that ``fetch_space_requirements`` returns, before ``strip_local_versions``:
    a hold records the file that the Space deploys, not the text that the audit reads.
    """
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def unknown_hold_targets(holds: Mapping[str, OwnerHold]) -> list[str]:
    """Each key of ``holds`` that is not a deployed Space target, sorted. A lock resolution is one."""
    spaces = {name for name, _ in SPACE_REPOS}
    return sorted(name for name in holds if name not in spaces)


def hold_void_reasons(hold: OwnerHold, *, requirements: str, today: date) -> tuple[str, ...]:
    """Why ``hold`` no longer applies: one text for each broken condition, or ``()`` while it holds.

    A hold applies while the deployed requirements have the recorded sha256 and ``today`` is
    before the expiry date.
    """
    reasons: list[str] = []
    now = requirements_sha256(requirements)
    if now != hold.sha256:
        reasons.append(f"the deployed requirements.txt changed (sha256 {now}, the hold records {hold.sha256})")
    if today >= hold.expires:
        reasons.append(f"the hold expired on {hold.expires.isoformat()}")
    return tuple(reasons)


def _advisory_ids(finding: Finding) -> set[str]:
    return {finding.advisory_id, *finding.aliases}


def new_findings(findings: Sequence[Finding], baseline: Sequence[Finding]) -> tuple[Finding, ...]:
    """Each finding that the baseline does not hold.

    A finding matches the baseline when a baseline finding of the same package and version shares
    an id with it. The ids are the advisory id and the aliases, on both sides: a feed that changes
    the first id of an advisory then makes no false new finding.
    """
    known: dict[tuple[str, str], set[str]] = {}
    for recorded in baseline:
        known.setdefault((recorded.package, recorded.version), set()).update(_advisory_ids(recorded))
    return tuple(f for f in findings if not _advisory_ids(f) & known.get((f.package, f.version), set()))


def require_complete_report(result: AuditResult) -> AuditResult:
    """``result`` unchanged when its report skipped no dependency; else ``UNKNOWN``.

    pip-audit runs with ``--strict`` and stops on a dependency that it cannot audit. This rule
    keeps a hold safe if that option goes: a hold never covers a report that is not complete.
    """
    if not result.skipped:
        return result
    detail = f"the report skipped {len(result.skipped)} dependency(ies): {', '.join(result.skipped)}"
    return dataclasses.replace(result, outcome=Outcome.UNKNOWN, detail=detail)


def _finding_text(finding: Finding) -> str:
    aliases = f" (aliases: {', '.join(finding.aliases)})" if finding.aliases else ""
    return f"{finding.package} {finding.version} {finding.advisory_id}{aliases}"


def held_block(held: HeldTarget) -> str:
    """The report of one held target: the counts, the hold, then each finding. No list is cut.

    A finding that the baseline of the hold does not hold has ``NEW`` in front of it.
    """
    findings = held.result.findings
    fresh = new_findings(findings, held.hold.baseline)
    packages = {(f.package, f.version) for f in findings}
    suppressed = "not reported" if held.result.suppressed is None else str(held.result.suppressed)
    lines = [
        f"  HELD {held.name}: {len(fresh)} new finding(s); {len(findings)} finding(s) in {len(packages)} package(s)",
        f"    reason: {held.hold.reason}",
        f"    reference: {held.hold.reference}",
        f"    recorded: {held.hold.recorded.isoformat()}; the hold ends on {held.hold.expires.isoformat()}",
        f"    suppressed: {suppressed}",
    ]
    marked = set(fresh)
    lines += [f"{'    NEW ' if f in marked else '        '}{_finding_text(f)}" for f in findings]
    return "\n".join(lines)


def held_note(held: Sequence[HeldTarget]) -> str:
    """The part of the final line that names each held target with its counts; empty for none."""
    if not held:
        return ""
    parts = [
        f"{h.name} ({len(h.result.findings)} finding(s), {len(new_findings(h.result.findings, h.hold.baseline))} new)"
        for h in held
    ]
    return "HELD, not counted as clean: " + "; ".join(parts)


#: The explanation that follows the failure list when a hold is void.
_VOID_ADVICE = (
    "VOID: the owner hold no longer applies. Remove its record from OWNER_HOLDS in "
    "scripts/audit_resolutions.py, or ask the owner for a new one."
)


def write_step_summary(blocks: Sequence[str], final: str) -> None:
    """Append each HELD block and the final text to the step summary of the GitHub job, uncut.

    Does nothing when ``GITHUB_STEP_SUMMARY`` is not set. The job log holds the same text; the
    summary puts a hold in front of the reader of a green run.
    """
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    body = "\n".join([*blocks, final])
    with open(path, "a", encoding="utf-8") as summary:
        summary.write(f"```text\n{body}\n```\n")


def main(
    argv: list[str] | None = None,
    *,
    holds: Mapping[str, OwnerHold] | None = None,
    today: date | None = None,
) -> int:
    """Audit each resolution; non-zero if any reports a finding that neither the ignore list nor
    an owner hold covers. ``holds`` and ``today`` default to ``OWNER_HOLDS`` and the UTC date of now."""
    parser = argparse.ArgumentParser(description="Audit every uv.lock resolution, not just the installed env")
    known = known_targets()
    parser.add_argument("--only", help=f"audit a single target ({', '.join(known)})")
    args = parser.parse_args(argv)

    # Rejected BEFORE any filtering. A bare in-loop `continue` would turn a typo'd --only into
    # "audited nothing, exited 0" — a gate that passes by auditing an empty set.
    if args.only and args.only not in known:
        print(f"ERROR: unknown target {args.only!r}", file=sys.stderr)
        return 1

    holds = OWNER_HOLDS if holds is None else holds
    today = datetime.now(timezone.utc).date() if today is None else today
    # Refused BEFORE each audit. A hold on a lock resolution would never be read below, so it
    # would look like a hold and cover nothing.
    misplaced = unknown_hold_targets(holds)
    if misplaced:
        print(f"ERROR: an owner hold can cover a deployed Space only: {', '.join(misplaced)}", file=sys.stderr)
        return 1

    targets = tuple(r for r in RESOLUTIONS if not args.only or label(r) == args.only)
    spaces = tuple((n, r) for n, r in SPACE_REPOS if not args.only or n == args.only)

    # Each target that is not clean, one time, and the rows of the failure list: a void hold
    # adds a row for each reason to the row of the result.
    failed: list[str] = []
    rows: list[tuple[str, str, str]] = []
    held: list[HeldTarget] = []
    with tempfile.TemporaryDirectory() as tmp:
        for extra in targets:
            name = label(extra)
            print(f"\n=== auditing resolution: {name} ===", file=sys.stderr)
            result, substitutions = audit_resolution(extra, tmp_dir=Path(tmp))
            for note in substitutions:
                print(f"  local-version proxy: {note}", file=sys.stderr)
            print(f"  {result.outcome}: {result.detail}", file=sys.stderr)
            if result.outcome is not Outcome.CLEAN:
                report_diagnostics(name, result)
                failed.append(name)
                rows.append((str(result.outcome), name, result.detail))

        for name, repo_id in spaces:
            print(f"\n=== auditing deployed artifact: {name} ({repo_id}) ===", file=sys.stderr)
            try:
                text = fetch_space_requirements(repo_id)
            except Exception as exc:  # noqa: BLE001 — a fetch failure proves nothing either way
                # The traceback IS the evidence: "no module named huggingface_hub" and "the Space
                # was deleted" are the same one-line UNKNOWN without it. A hold does not cover
                # it: without the text, nobody knows if the hold still applies.
                unfetched = AuditResult(
                    Outcome.UNKNOWN,
                    f"could not fetch requirements.txt: {exc}",
                    traceback.format_exc(),
                )
                print(f"  {unfetched.outcome}: {unfetched.detail}", file=sys.stderr)
                report_diagnostics(name, unfetched)
                failed.append(name)
                rows.append((str(unfetched.outcome), name, unfetched.detail))
                continue
            rewritten, subs = strip_local_versions(text)
            path = Path(tmp) / f"requirements-{name}.txt"
            path.write_text(rewritten, encoding="utf-8")
            for note in subs:
                print(f"  local-version proxy: {note}", file=sys.stderr)
            result = audit(path)
            hold = holds.get(name)
            void: tuple[str, ...] = ()
            if hold is not None:
                # The sha256 is that of the fetched text, not of the text that the audit read.
                result = require_complete_report(result)
                void = hold_void_reasons(hold, requirements=text, today=today)
            print(f"  {result.outcome}: {result.detail}", file=sys.stderr)
            if result.outcome is not Outcome.CLEAN:
                report_diagnostics(name, result)
            if hold is not None and not void and result.outcome is not Outcome.UNKNOWN:
                held.append(HeldTarget(name, hold, result))
                print(held_block(held[-1]), file=sys.stderr)
                continue
            if result.outcome is not Outcome.CLEAN:
                rows.append((str(result.outcome), name, result.detail))
            rows.extend(("VOID", name, reason) for reason in void)
            if result.outcome is not Outcome.CLEAN or void:
                failed.append(name)

    blocks = [held_block(target) for target in held]
    note = held_note(held)
    print(file=sys.stderr)
    if failed:
        kinds = {kind for kind, _, _ in rows}
        listing = [f"FAIL: {len(failed)} target(s) not clean:"]
        listing += [f"  {kind:8s} {name}: {detail}" for kind, name, detail in rows]
        print("\n".join(listing), file=sys.stderr)
        if str(Outcome.FINDINGS) in kinds:
            print(
                "\nFINDINGS: add each advisory to .pip-audit-ignores.yml with a blocked_by "
                "re-derived by EXECUTION (scripts/check_cve_blockers.py), or take the fix.",
                file=sys.stderr,
            )
        if str(Outcome.UNKNOWN) in kinds:
            print(
                "\nUNKNOWN means the audit did not run — this is an infrastructure failure, "
                "NOT a set of CVE regressions. Fix the runner before reading anything into it. "
                "The captured tool output is printed above each UNKNOWN.",
                file=sys.stderr,
            )
        if "VOID" in kinds:
            print(f"\n{_VOID_ADVICE}", file=sys.stderr)
        if note:
            # The last line of a failed run too, so that a hold is never out of sight.
            print(f"\n{note}", file=sys.stderr)
            listing.append(note)
        write_step_summary(blocks, "\n".join(listing))
        return 1
    # Counts BOTH kinds, and leaves out each held target: it is not clean. Reporting only
    # len(targets) would say "4 clean" after auditing six, which is the same class of
    # under-report the UNKNOWN outcome exists to prevent.
    clean_spaces = len(spaces) - len(held)
    final = (
        f"OK: {len(targets) + clean_spaces} target(s) clean against the shared ignore list "
        f"({len(targets)} lock resolution(s), {clean_spaces} deployed Space(s))."
    )
    if note:
        final += f" {note}"
    print(final, file=sys.stderr)
    write_step_summary(blocks, final)
    return 0


if __name__ == "__main__":
    sys.exit(main())
