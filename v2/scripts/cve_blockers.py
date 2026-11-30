"""Re-test each v2 pip-audit ignore's blocker by execution (ADR-020).

Run from v2/, as the weekly job runs it: `uv run --isolated --no-project --python 3.12 python scripts/cve_blockers.py`.

Each entry of `pip-audit-ignores.toml` claims that taking its fix is not free. For each entry that names a fixed
release (`fix_in`), this probe floors the package at that release, as a constraint in a temporary copy of
`pyproject.toml` and `uv.lock`, resolves the copy with `uv lock`, and gives one of four outcomes. They have the meaning
of the v1 probe (`scripts/check_cve_blockers.py` at the repository root):

- BLOCKED: uv finds no solution, so the cap still binds; the entry holds.
- COLLATERAL: it resolves only by moving other packages, or by dropping the target; the entry holds.
- MOVED: it resolves with no other change, so the fix is free; take it, and drop the entry.
- UNKNOWN: any other result (a failed resolve, a timeout, a package that is not in the lock); there is no verdict.

The run fails on MOVED and on UNKNOWN. An entry whose `fix_in` is NONE (no patched release exists) is not probed;
`tests/unit/test_pip_audit_ignores.py` pins those ids. The probe never changes the checked-out files. It imports only
the standard library, because CI runs it in a bare interpreter with no project environment.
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
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import ModuleType
from typing import Final, Protocol

V2_ROOT: Final = Path(__file__).resolve().parents[1]
IGNORES_NAME: Final = "pip-audit-ignores.toml"
NO_FIX: Final = "NONE"
DEFAULT_TIMEOUT_S: Final = 900
_COPIED: Final = ("pyproject.toml", "uv.lock")
_NO_SOLUTION: Final = "No solution found when resolving"
_CONSTRAINTS_RE: Final = re.compile(r"^constraint-dependencies\s*=\s*\[", re.MULTILINE)
_TOOL_UV_RE: Final = re.compile(r"^\[tool\.uv\][ \t]*$", re.MULTILINE)
_SEPARATORS_RE: Final = re.compile(r"[-_.]+")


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


type LockRunner = Callable[[Path, int], subprocess.CompletedProcess[str]]


def is_checkable(entry: Entry) -> bool:
    """False only for an entry with no patched release (`fix_in` is NONE): there is no version to floor to."""
    return entry.fix_in.strip() != NO_FIX


def _normalize(name: str) -> str:
    return _SEPARATORS_RE.sub("-", name).lower()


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


def probe(
    entry: Entry, *, project: Path, run_lock: LockRunner = run_uv_lock, timeout_s: int = DEFAULT_TIMEOUT_S
) -> Result:
    """Floor the entry's package at `fix_in` in a temporary copy of the project, resolve the copy, and classify it."""
    package = package_name(entry)
    floor = f"{package}>={entry.fix_in.strip()}"
    before = lock_versions((project / "uv.lock").read_text(encoding="utf-8"))
    if package not in before:
        return Result(entry.id, floor, Outcome.UNKNOWN, f"{package} is not in uv.lock, so a constraint on it is inert")
    with tempfile.TemporaryDirectory(prefix="cve-blockers-") as tmp:
        work = Path(tmp)
        for name in _COPIED:
            shutil.copy2(project / name, work / name)
        pyproject = work / "pyproject.toml"
        pyproject.write_text(inject_constraint(pyproject.read_text(encoding="utf-8"), floor), encoding="utf-8")
        try:
            done = run_lock(work, timeout_s)
        except subprocess.TimeoutExpired:
            return Result(entry.id, floor, Outcome.UNKNOWN, f"uv lock exceeded {timeout_s} s: no verdict")
        changes: list[str] = []
        vanished = False
        if done.returncode == 0:
            after = lock_versions((work / "uv.lock").read_text(encoding="utf-8"))
            changes, vanished = graph_changes(before, after, package)
        outcome, detail = classify(
            done.returncode, done.stdout + done.stderr, changes=changes, target_vanished=vanished
        )
    return Result(entry.id, floor, outcome, detail, tuple(changes))


def _load_pip_audit() -> ModuleType:
    """Load the sibling `pip_audit.py` by its path: `scripts/` is not a package, and the ignore file has one reader."""
    path = Path(__file__).resolve().with_name("pip_audit.py")
    spec = importlib.util.spec_from_file_location("v2_pip_audit", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def main(argv: Sequence[str] | None = None, *, project: Path = V2_ROOT, run_lock: LockRunner = run_uv_lock) -> int:
    """Probe each checkable entry. Return 1 for an outcome other than BLOCKED or COLLATERAL; 2 for an unknown --only."""
    parser = argparse.ArgumentParser(description="Re-test each v2 pip-audit ignore's blocker (ADR-020)")
    parser.add_argument("--only", help="probe a single advisory id")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_S, help="seconds for each resolve")
    args = parser.parse_args(argv)
    entries: list[Entry] = _load_pip_audit().load_ignores(project / IGNORES_NAME)
    if args.only is not None:
        entries = [entry for entry in entries if entry.id == args.only]
        if not entries:
            sys.stderr.write(f"no ignore entry has the id {args.only}\n")
            return 2
    failed = 0
    for entry in entries:
        if not is_checkable(entry):
            sys.stdout.write(f"{entry.id}: not probed: no patched release\n")
            continue
        result = probe(entry, project=project, run_lock=run_lock, timeout_s=args.timeout)
        sys.stdout.write(f"{result.id}: {result.floor}: {result.outcome}: {result.detail}\n")
        for change in result.changes:
            sys.stdout.write(f"    {change}\n")
        if result.outcome not in PASSING:
            failed += 1
            sys.stdout.write(f"    blocked_by: {entry.blocked_by}\n    review_trigger: {entry.review_trigger}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
