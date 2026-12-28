"""Re-test each v2 pip-audit ignore's blocker, and each v2 version cap, by execution (ADR-020).

Run from v2/, as the weekly job runs it: `uv run --isolated --no-project --python 3.12 python scripts/cve_blockers.py`.
The probe reads two record files: `pip-audit-ignores.toml` and `dependency-caps.toml`.

Each entry of `pip-audit-ignores.toml` claims that taking its fix is not free. For each entry that names a fixed
release (`fix_in`), this probe floors the package at that release, as a constraint in a temporary copy of
`pyproject.toml` and `uv.lock`, resolves the copy with `uv lock`, and gives one of four outcomes. They have the meaning
of the v1 probe (`scripts/check_cve_blockers.py` at the repository root):

- BLOCKED: uv finds no solution, so the cap still binds; the entry holds.
- COLLATERAL: it resolves only by moving other packages, or by dropping the target; the entry holds.
- MOVED: it resolves with no other change, so the fix is free; take it, and drop the entry.
- UNKNOWN: any other result (a failed resolve, a timeout, a package that is not in the lock); there is no verdict.

The run fails on MOVED and on UNKNOWN. An entry whose `fix_in` is NONE (no patched release exists) is not probed;
`tests/unit/test_pip_audit_ignores.py` pins those ids.

Each record of `dependency-caps.toml` claims that a package cannot go to its first capped version, because another
dependency refuses that version (Dependabot spec of 2026-12-25, D3). For each record, the probe floors the package at
that version and resolves the copy. The floor replaces the exact pin of a direct dependency, and it is a constraint for
a transitive package. Each other direct pin stays exact, so a cap that only a newer dbt-core lifts shows in the first
week after v2 takes that dbt-core. For a cap, the outcomes mean:

- BLOCKED: uv finds no solution, so the cap still binds; the record holds. Only this outcome passes.
- MOVED: the capped version resolves with no other change, so the cap ended. Remove its record, and for a direct
  dependency also its major-only `ignore` item in `.github/dependabot.yml`.
- COLLATERAL: the capped version resolves and other packages move. The cap ended too.
- UNKNOWN: there is no verdict: a failed resolve, a timeout, a package that is not in the lock, a package that
  resolves below its first capped version, or a direct dependency without exactly one exact pin line.

The run fails when the caps file is absent, cannot be read or has no record; it then makes no resolve. `--only` probes
one advisory and no cap, and it does not read the caps file.

The probe never changes the checked-out files. It imports only the standard library, because CI runs it in a bare
interpreter with no project environment.
"""

from __future__ import annotations

import argparse
import importlib.util
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import ModuleType
from typing import Final, Protocol

V2_ROOT: Final = Path(__file__).resolve().parents[1]
IGNORES_NAME: Final = "pip-audit-ignores.toml"
NO_FIX: Final = "NONE"
DEFAULT_TIMEOUT_S: Final = 900
_NO_SOLUTION: Final = "No solution found when resolving"
_CONSTRAINTS_RE: Final = re.compile(r"^constraint-dependencies\s*=\s*\[", re.MULTILINE)
_TOOL_UV_RE: Final = re.compile(r"^\[tool\.uv\][ \t]*$", re.MULTILINE)
_NAME_END_RE: Final = re.compile(r"[^A-Za-z0-9._-]")
# A requirement that is an exact pin and no more: no marker and no second clause. Group 1 is its name with its extras.
_EXACT_PIN_RE: Final = re.compile(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*\s*(?:\[[^\]]*\])?)\s*==\s*[0-9A-Za-z.!+_-]+\s*")


def _load_sibling(name: str) -> ModuleType:
    """Load the sibling script `<name>.py` by its path: `scripts/` is not a package. A record file has one reader."""
    path = Path(__file__).resolve().with_name(f"{name}.py")
    spec = importlib.util.spec_from_file_location(f"v2_{name}", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


# `dependency_caps.py` is the one reader of the caps file. It also has the one name form and the one order of releases
# of the two weekly scripts.
_CAPS: Final = _load_sibling("dependency_caps")
CAPS_NAME: Final[str] = _CAPS.CAPS_NAME
_normalize: Final[Callable[[str], str]] = _CAPS.normalize
_release_key: Final[Callable[[str], tuple[tuple[int, ...], int] | None]] = _CAPS.release_key


class Outcome(StrEnum):
    """The verdict of one probe."""

    BLOCKED = "BLOCKED"
    COLLATERAL = "COLLATERAL"
    MOVED = "MOVED"
    UNKNOWN = "UNKNOWN"


#: The two outcomes that mean "the entry still holds".
PASSING: Final = frozenset({Outcome.BLOCKED, Outcome.COLLATERAL})


class Entry(Protocol):
    """The fields of an ignore entry that the probe reads (`pip_audit.Ignore` has them)."""

    @property
    def id(self) -> str: ...

    @property
    def package(self) -> str: ...

    @property
    def fix_in(self) -> str: ...

    @property
    def blocked_by(self) -> str: ...

    @property
    def review_trigger(self) -> str: ...


@dataclass(frozen=True)
class Result:
    """One entry's verdict, with the floor it tried and the other packages that moved."""

    id: str
    floor: str
    outcome: Outcome
    detail: str
    changes: tuple[str, ...] = ()


class CapRecord(Protocol):
    """The fields of a cap record that the probe reads (`dependency_caps.Cap` has them)."""

    @property
    def package(self) -> str: ...

    @property
    def first_capped(self) -> str: ...

    @property
    def requirement(self) -> str: ...

    @property
    def ends_when(self) -> str: ...


@dataclass(frozen=True)
class CapPlan:
    """How the probe tests one cap: its floor, and the text of the project file that holds the floor. `pyproject` is
    None when the cap cannot be tested, and `reason` says why."""

    package: str
    first_capped: str
    floor: str
    direct: bool
    pyproject: str | None
    reason: str = ""


@dataclass(frozen=True)
class Attempt:
    """One finished `uv lock` on a temporary copy: `after` holds the new lock, or None after a failed resolve."""

    returncode: int
    output: str
    after: dict[str, tuple[str, ...]] | None


type LockRunner = Callable[[Path, int], subprocess.CompletedProcess[str]]


def is_checkable(entry: Entry) -> bool:
    """False only for an entry with no patched release (`fix_in` is NONE): there is no version to floor to."""
    return entry.fix_in.strip() != NO_FIX


def package_name(entry: Entry) -> str:
    """The PEP 503 name of the entry's package (`package` reads "<name> <version>")."""
    return _normalize(entry.package.split()[0])


def lock_versions(lock_text: str) -> dict[str, tuple[str, ...]]:
    """Each package of a uv.lock with its versions (a package can have one version for each resolution fork)."""
    found: dict[str, set[str]] = {}
    for package in tomllib.loads(lock_text).get("package", []):
        found.setdefault(_normalize(str(package["name"])), set()).add(str(package.get("version", "")))
    return {name: tuple(sorted(versions)) for name, versions in found.items()}


def graph_changes(
    before: dict[str, tuple[str, ...]], after: dict[str, tuple[str, ...]], target: str
) -> tuple[list[str], bool]:
    """The other packages whose versions changed, and whether the target left the lock."""
    changes = [
        f"{name}: {', '.join(before.get(name, ())) or 'ABSENT'} -> {', '.join(after.get(name, ())) or 'REMOVED'}"
        for name in sorted(before.keys() | after.keys())
        if name != target and before.get(name) != after.get(name)
    ]
    return changes, target not in after


def inject_constraint(pyproject_text: str, requirement: str) -> str:
    """Add `requirement` to `[tool.uv] constraint-dependencies`: to the list if it exists, else to `[tool.uv]`, else to
    a new `[tool.uv]` table. A constraint floors a version without adding a direct dependency."""
    listed = _CONSTRAINTS_RE.search(pyproject_text)
    if listed is not None:
        return f'{pyproject_text[: listed.end()]}\n    "{requirement}",\n{pyproject_text[listed.end() :]}'
    line = f'constraint-dependencies = ["{requirement}"]'
    table = _TOOL_UV_RE.search(pyproject_text)
    if table is not None:
        return f"{pyproject_text[: table.end()]}\n{line}{pyproject_text[table.end() :]}"
    return f"{pyproject_text.rstrip()}\n\n[tool.uv]\n{line}\n"


def classify(returncode: int, output: str, *, changes: Sequence[str], target_vanished: bool) -> tuple[Outcome, str]:
    """Map one `uv lock` result onto an outcome. A clean exit alone is not MOVED: no other package may move."""
    if returncode != 0:
        if _NO_SOLUTION in output:
            return Outcome.BLOCKED, "uv reports no solution: the cap still binds"
        return Outcome.UNKNOWN, f"uv lock failed for a reason that is not unsatisfiability (exit {returncode})"
    if target_vanished:
        return Outcome.COLLATERAL, f"resolved, but the target left the lock ({len(changes)} other change(s))"
    if changes:
        return Outcome.COLLATERAL, f"resolved only by moving {len(changes)} other package(s)"
    return Outcome.MOVED, "resolves with no other change: take the fix, and drop the entry"


def run_uv_lock(project: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
    """Run `uv lock` in `project`; uv comes from PATH, as in every v2 workflow."""
    return subprocess.run(
        ["uv", "lock"],  # noqa: S607 - uv comes from PATH, as in each v2 workflow
        cwd=project,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_s,
    )


def attempt(project: Path, pyproject_text: str, *, run_lock: LockRunner, timeout_s: int) -> Attempt | None:
    """Resolve a temporary copy of the project whose `pyproject.toml` is `pyproject_text`. None after a timeout."""
    with tempfile.TemporaryDirectory(prefix="cve-blockers-") as tmp:
        work = Path(tmp)
        shutil.copy2(project / "uv.lock", work / "uv.lock")
        (work / "pyproject.toml").write_text(pyproject_text, encoding="utf-8")
        try:
            done = run_lock(work, timeout_s)
        except subprocess.TimeoutExpired:
            return None
        after = lock_versions((work / "uv.lock").read_text(encoding="utf-8")) if done.returncode == 0 else None
        return Attempt(done.returncode, done.stdout + done.stderr, after)


def _no_verdict(timeout_s: int) -> str:
    return f"uv lock exceeded {timeout_s} s: no verdict"


def probe(
    entry: Entry, *, project: Path, run_lock: LockRunner = run_uv_lock, timeout_s: int = DEFAULT_TIMEOUT_S
) -> Result:
    """Floor the entry's package at `fix_in` in a temporary copy of the project, resolve the copy, and classify it."""
    package = package_name(entry)
    floor = f"{package}>={entry.fix_in.strip()}"
    before = lock_versions((project / "uv.lock").read_text(encoding="utf-8"))
    if package not in before:
        return Result(entry.id, floor, Outcome.UNKNOWN, f"{package} is not in uv.lock, so a constraint on it is inert")
    floored = inject_constraint((project / "pyproject.toml").read_text(encoding="utf-8"), floor)
    done = attempt(project, floored, run_lock=run_lock, timeout_s=timeout_s)
    if done is None:
        return Result(entry.id, floor, Outcome.UNKNOWN, _no_verdict(timeout_s))
    changes, vanished = graph_changes(before, done.after, package) if done.after is not None else ([], False)
    outcome, detail = classify(done.returncode, done.output, changes=changes, target_vanished=vanished)
    return Result(entry.id, floor, outcome, detail, tuple(changes))


def _declared(pyproject_text: str) -> list[str]:
    """Each requirement of `[project] dependencies` and of each list of `[dependency-groups]`: the direct ones."""
    data = tomllib.loads(pyproject_text)
    found: list[str] = list(data.get("project", {}).get("dependencies", []))
    for group in data.get("dependency-groups", {}).values():
        found.extend(item for item in group if isinstance(item, str))
    return found


def _requirement_name(requirement: str) -> str:
    """The PEP 503 name of a requirement: its text up to the first character that a name cannot hold."""
    return _normalize(_NAME_END_RE.split(requirement.strip(), maxsplit=1)[0])


def _pin_replaced(pyproject_text: str, package: str, own: Sequence[str], first_capped: str) -> tuple[str | None, str]:
    """The project file with the one exact pin of a direct dependency replaced by its floor, or None and the reason.
    The file text changes in one place only, so the pin must be one requirement, and its quoted text one line."""
    pins = [(requirement, found[1]) for requirement in own if (found := _EXACT_PIN_RE.fullmatch(requirement))]
    lines = pyproject_text.count(f'"{pins[0][0]}"') if len(pins) == 1 else len(pins)
    if lines != 1:
        return None, (
            f"{package} has {lines} exact pin lines in pyproject.toml, not 1 "
            '(a pin line holds "<name>==<version>" in double quotes): no floor can replace its pin'
        )
    [(pin, name)] = pins
    return pyproject_text.replace(f'"{pin}"', f'"{name.strip()}>={first_capped}"'), ""


def plan_caps(
    caps: Sequence[CapRecord], *, pyproject_text: str, locked: Mapping[str, tuple[str, ...]]
) -> list[CapPlan]:
    """One plan for each record, in the order of the file; it runs no process. The floor replaces the exact pin of a
    direct dependency: a constraint beside an exact pin has no solution, and would read as a cap that binds."""
    declared = _declared(pyproject_text)
    plans: list[CapPlan] = []
    for cap in caps:
        package = _normalize(cap.package)
        floor = f"{package}>={cap.first_capped}"
        own = [requirement for requirement in declared if _requirement_name(requirement) == package]
        if package not in locked:
            pyproject, reason = None, f"{package} is not in uv.lock, so a floor on it is inert"
        elif own:
            pyproject, reason = _pin_replaced(pyproject_text, package, own, cap.first_capped)
        else:
            pyproject, reason = inject_constraint(pyproject_text, floor), ""
        plans.append(CapPlan(package, cap.first_capped, floor, bool(own), pyproject, reason))
    return plans


def probe_cap(
    plan: CapPlan, *, project: Path, run_lock: LockRunner = run_uv_lock, timeout_s: int = DEFAULT_TIMEOUT_S
) -> Result:
    """Resolve a temporary copy of the project with the floor of the plan, and classify it. A resolve that succeeds
    ends the cap only when the package is in the new lock at its first capped version or above."""
    ident = f"cap {plan.package}"
    if plan.pyproject is None:
        return Result(ident, plan.floor, Outcome.UNKNOWN, plan.reason)
    before = lock_versions((project / "uv.lock").read_text(encoding="utf-8"))
    done = attempt(project, plan.pyproject, run_lock=run_lock, timeout_s=timeout_s)
    if done is None:
        return Result(ident, plan.floor, Outcome.UNKNOWN, _no_verdict(timeout_s))
    if done.after is None:
        outcome, detail = classify(done.returncode, done.output, changes=(), target_vanished=False)
        return Result(ident, plan.floor, outcome, detail)
    changes, vanished = graph_changes(before, done.after, plan.package)
    if vanished:
        return Result(ident, plan.floor, Outcome.UNKNOWN, f"resolved, but {plan.package} left the lock", tuple(changes))
    first = _release_key(plan.first_capped)
    resolved = done.after[plan.package]
    keys = [_release_key(version) for version in resolved]
    if first is None or any(key is None or key < first for key in keys):
        at = f"{plan.package} {', '.join(resolved)}"
        detail = f"resolved with {at}, which is not a final release at or above {plan.first_capped}: no verdict"
        return Result(ident, plan.floor, Outcome.UNKNOWN, detail, tuple(changes))
    detail = (
        f"the cap ended: {plan.package} {plan.first_capped} or newer resolves now; remove its record from {CAPS_NAME}"
    )
    if plan.direct:
        detail += " and its ignore item from .github/dependabot.yml"
    return Result(ident, plan.floor, Outcome.COLLATERAL if changes else Outcome.MOVED, detail, tuple(changes))


def _report(result: Result) -> None:
    sys.stdout.write(f"{result.id}: {result.floor}: {result.outcome}: {result.detail}\n")
    for change in result.changes:
        sys.stdout.write(f"    {change}\n")


def main(argv: Sequence[str] | None = None, *, project: Path = V2_ROOT, run_lock: LockRunner = run_uv_lock) -> int:
    """Probe each checkable entry, and then each cap. Return 1 for an entry whose outcome is not BLOCKED or COLLATERAL,
    for a cap whose outcome is not BLOCKED, and for a defect of the caps file; 2 for an unknown --only."""
    parser = argparse.ArgumentParser(
        description="Re-test each v2 pip-audit ignore's blocker, and each v2 version cap (ADR-020)"
    )
    parser.add_argument("--only", help="probe a single advisory id; it probes no cap")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_S, help="seconds for each resolve")
    args = parser.parse_args(argv)
    entries: list[Entry] = _load_sibling("pip_audit").load_ignores(project / IGNORES_NAME)
    caps: Sequence[CapRecord] = ()
    if args.only is not None:
        entries = [entry for entry in entries if entry.id == args.only]
        if not entries:
            sys.stderr.write(f"no ignore entry has the id {args.only}\n")
            return 2
    else:
        try:
            caps = _CAPS.load_caps(project / CAPS_NAME)
        except (OSError, ValueError) as error:
            sys.stderr.write(f"{CAPS_NAME}: {error}\n")
            return 1
    failed = 0
    for entry in entries:
        if not is_checkable(entry):
            sys.stdout.write(f"{entry.id}: not probed: no patched release\n")
            continue
        result = probe(entry, project=project, run_lock=run_lock, timeout_s=args.timeout)
        _report(result)
        if result.outcome not in PASSING:
            failed += 1
            sys.stdout.write(f"    blocked_by: {entry.blocked_by}\n    review_trigger: {entry.review_trigger}\n")
    plans = plan_caps(
        caps,
        pyproject_text=(project / "pyproject.toml").read_text(encoding="utf-8"),
        locked=lock_versions((project / "uv.lock").read_text(encoding="utf-8")),
    )
    for cap, plan in zip(caps, plans, strict=True):
        result = probe_cap(plan, project=project, run_lock=run_lock, timeout_s=args.timeout)
        _report(result)
        if result.outcome is not Outcome.BLOCKED:
            failed += 1
            sys.stdout.write(f"    requirement: {cap.requirement}\n    ends_when: {cap.ends_when}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
