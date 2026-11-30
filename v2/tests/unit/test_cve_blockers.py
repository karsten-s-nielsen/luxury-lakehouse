"""The v2 blocker probe (ADR-020): it re-tests each ignore's blocker on a temporary copy of the project, gives the four
outcomes of the v1 probe, and imports only the standard library (CI runs it in a bare interpreter)."""

from __future__ import annotations

import ast
import subprocess
import sys
import tomllib
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

import pytest
from sourcekit import V2_ROOT, load_script

Runner = Callable[[Path, int], "subprocess.CompletedProcess[str]"]

_PYPROJECT = (
    '[project]\nname = "demo"\nversion = "0.1.0"\nrequires-python = ">=3.12"\ndependencies = ["alpha==1.0"]\n\n'
    '[tool.uv]\noverride-dependencies = ["omega>=1"]\n'
)
_NO_SOLUTION = "  x No solution found when resolving dependencies:\n  ╰─▶ Because demo depends on alpha==1.0 ..."
_IGNORES = (
    '[[ignore]]\nid = "X-1"\npackage = "alpha 1.0"\nfix_in = "1.5"\nblocked_by = "b"\njustification = "j"\n'
    'review_trigger = "r"\n\n'
    '[[ignore]]\nid = "X-2"\npackage = "beta 2.0"\nfix_in = "NONE"\nblocked_by = "b"\njustification = "j"\n'
    'review_trigger = "r"\n'
)


def _lock(**versions: str) -> str:
    parts = ['version = 1\nrequires-python = ">=3.12"\n']
    parts += [f'\n[[package]]\nname = "{name}"\nversion = "{version}"\n' for name, version in versions.items()]
    return "".join(parts)


_BASE_LOCK = _lock(alpha="1.0", beta="2.0")


@pytest.fixture(scope="module")
def probe_mod() -> ModuleType:
    return load_script("cve_blockers")


@pytest.fixture(scope="module")
def pip_audit() -> ModuleType:
    return load_script("pip_audit")


def _project(tmp_path: Path, ignores: str = "") -> Path:
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(_PYPROJECT, encoding="utf-8")
    (project / "uv.lock").write_text(_BASE_LOCK, encoding="utf-8")
    if ignores:
        (project / "pip-audit-ignores.toml").write_text(ignores, encoding="utf-8")
    return project


def _entry(pip_audit: ModuleType, *, package: str = "alpha 1.0", fix_in: str = "1.5") -> object:
    return pip_audit.Ignore(
        id="X-1", package=package, fix_in=fix_in, blocked_by="b", justification="j", review_trigger="r"
    )


def _runner(
    *, returncode: int = 0, output: str = "", lock: str | None = None, calls: list[Path] | None = None
) -> Runner:
    def run(work: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
        del timeout_s
        if calls is not None:
            calls.append(work)
        if lock is not None:
            (work / "uv.lock").write_text(lock, encoding="utf-8")
        return subprocess.CompletedProcess(["uv", "lock"], returncode, stdout="", stderr=output)

    return run


def test_no_solution_gives_blocked(tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType) -> None:
    runner = _runner(returncode=1, output=_NO_SOLUTION)
    result = probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=runner)
    assert result.outcome == probe_mod.Outcome.BLOCKED
    assert result.floor == "alpha>=1.5"


def test_any_other_failure_gives_unknown_never_blocked(
    tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType
) -> None:
    runner = _runner(returncode=2, output="error: Failed to fetch: `https://pypi.org/simple/alpha/`")
    result = probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=runner)
    assert result.outcome == probe_mod.Outcome.UNKNOWN


def test_a_timeout_gives_unknown(tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType) -> None:
    def slow(work: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(["uv", "lock"], timeout_s)

    result = probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=slow, timeout_s=1)
    assert result.outcome == probe_mod.Outcome.UNKNOWN


def test_a_change_of_another_package_gives_collateral(
    tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType
) -> None:
    runner = _runner(lock=_lock(alpha="1.5", beta="3.0"))
    result = probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=runner)
    assert result.outcome == probe_mod.Outcome.COLLATERAL
    assert any("beta" in change for change in result.changes)


def test_a_target_that_leaves_the_lock_gives_collateral(
    tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType
) -> None:
    runner = _runner(lock=_lock(beta="2.0"))
    result = probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=runner)
    assert result.outcome == probe_mod.Outcome.COLLATERAL


def test_a_resolution_with_no_other_change_gives_moved(
    tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType
) -> None:
    runner = _runner(lock=_lock(alpha="1.5", beta="2.0"))
    result = probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=runner)
    assert result.outcome == probe_mod.Outcome.MOVED
    assert result.changes == ()


def test_a_package_not_in_the_lock_gives_unknown_without_a_resolve(
    tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType
) -> None:
    calls: list[Path] = []
    entry = _entry(pip_audit, package="gamma 1.0")
    result = probe_mod.probe(entry, project=_project(tmp_path), run_lock=_runner(calls=calls))
    assert result.outcome == probe_mod.Outcome.UNKNOWN
    assert calls == []


def test_the_resolve_sees_the_floor_in_the_copy(tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType) -> None:
    seen: list[str] = []

    def run(work: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
        seen.append((work / "pyproject.toml").read_text(encoding="utf-8"))
        return subprocess.CompletedProcess(["uv", "lock"], 1, stdout="", stderr=_NO_SOLUTION)

    probe_mod.probe(_entry(pip_audit), project=_project(tmp_path), run_lock=run)
    assert tomllib.loads(seen[0])["tool"]["uv"]["constraint-dependencies"] == ["alpha>=1.5"]


def test_the_probe_never_changes_the_project_files(
    tmp_path: Path, probe_mod: ModuleType, pip_audit: ModuleType
) -> None:
    project = _project(tmp_path)
    before = {name: (project / name).read_bytes() for name in ("pyproject.toml", "uv.lock")}
    calls: list[Path] = []
    runner = _runner(lock=_lock(alpha="1.5", beta="2.0"), calls=calls)
    probe_mod.probe(_entry(pip_audit), project=project, run_lock=runner)
    assert calls and calls[0] != project
    assert {name: (project / name).read_bytes() for name in ("pyproject.toml", "uv.lock")} == before


def test_inject_constraint_adds_the_list_to_tool_uv(probe_mod: ModuleType) -> None:
    data = tomllib.loads(probe_mod.inject_constraint(_PYPROJECT, "alpha>=1.5"))
    assert data["tool"]["uv"]["constraint-dependencies"] == ["alpha>=1.5"]
    assert data["tool"]["uv"]["override-dependencies"] == ["omega>=1"]


@pytest.mark.parametrize(
    "existing", ["constraint-dependencies = []\n", 'constraint-dependencies = [\n    "zeta>=2",\n]\n']
)
def test_inject_constraint_extends_an_existing_list(probe_mod: ModuleType, existing: str) -> None:
    data = tomllib.loads(probe_mod.inject_constraint(_PYPROJECT + existing, "alpha>=1.5"))
    assert "alpha>=1.5" in data["tool"]["uv"]["constraint-dependencies"]
    assert "override-dependencies" in data["tool"]["uv"]


def test_inject_constraint_adds_a_tool_uv_table(probe_mod: ModuleType) -> None:
    text = '[project]\nname = "demo"\nversion = "0.1.0"\n\n[tool.uv.sources]\nalpha = { index = "x" }\n'
    data = tomllib.loads(probe_mod.inject_constraint(text, "alpha>=1.5"))
    assert data["tool"]["uv"]["constraint-dependencies"] == ["alpha>=1.5"]
    assert data["tool"]["uv"]["sources"] == {"alpha": {"index": "x"}}


def test_a_no_fix_entry_is_not_probed(
    tmp_path: Path, probe_mod: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[Path] = []
    project = _project(tmp_path, _IGNORES)
    code = probe_mod.main([], project=project, run_lock=_runner(returncode=1, output=_NO_SOLUTION, calls=calls))
    assert code == 0
    assert len(calls) == 1  # X-1 only
    assert "X-2: not probed: no patched release" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("returncode", "output", "lock", "expected"),
    [
        (1, _NO_SOLUTION, None, 0),  # BLOCKED
        (0, "", _lock(alpha="1.5", beta="3.0"), 0),  # COLLATERAL
        (0, "", _lock(alpha="1.5", beta="2.0"), 1),  # MOVED
        (2, "error: network unreachable", None, 1),  # UNKNOWN
    ],
)
def test_main_returns_1_on_moved_or_unknown_and_0_on_blocked_or_collateral(
    tmp_path: Path, probe_mod: ModuleType, returncode: int, output: str, lock: str | None, expected: int
) -> None:
    runner = _runner(returncode=returncode, output=output, lock=lock)
    assert probe_mod.main([], project=_project(tmp_path, _IGNORES), run_lock=runner) == expected


def test_only_probes_one_entry_and_an_unknown_id_is_an_error(tmp_path: Path, probe_mod: ModuleType) -> None:
    """`--only` probes the named entry; a typo must not pass by probing nothing."""
    calls: list[Path] = []
    project = _project(tmp_path, _IGNORES)
    runner = _runner(returncode=1, output=_NO_SOLUTION, calls=calls)
    assert probe_mod.main(["--only", "X-1"], project=project, run_lock=runner) == 0
    assert len(calls) == 1
    assert probe_mod.main(["--only", "X-9"], project=project, run_lock=runner) == 2
    assert len(calls) == 1


def third_party_imports(source: str) -> set[str]:
    """Each top-level module that `source` imports and that the standard library does not hold."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            roots = {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
            roots = {node.module.split(".")[0]}
        else:
            continue
        found |= roots - set(sys.stdlib_module_names)
    return found


def test_the_import_check_reports_a_third_party_import() -> None:
    assert third_party_imports("import os\nimport packaging.version\nfrom yaml import safe_load\n") == {
        "packaging",
        "yaml",
    }


def test_the_probe_imports_only_the_standard_library() -> None:
    for name in ("cve_blockers", "pip_audit"):
        source = (V2_ROOT / "scripts" / f"{name}.py").read_text(encoding="utf-8")
        assert third_party_imports(source) == set(), name
