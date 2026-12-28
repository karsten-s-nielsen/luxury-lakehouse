"""The v2 blocker probe (ADR-020): it re-tests each ignore's blocker on a temporary copy of the project, gives the four
outcomes of the v1 probe, and imports only the standard library (CI runs it in a bare interpreter). It also re-tests
each version cap of `dependency-caps.toml` (spec D3 of the Dependabot resolution cycle): there only BLOCKED passes."""

from __future__ import annotations

import subprocess
import tomllib
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple

import pytest
from sourcekit import V2_ROOT, load_script, third_party_imports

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


class _Record(NamedTuple):
    """A cap record with the four fields that the probe reads."""

    package: str
    first_capped: str
    requirement: str = "omega requires an older one"
    ends_when: str = "v2 takes a newer omega"


def _cap(package: str, first_capped: str) -> str:
    record = _Record(package, first_capped)
    return "[[cap]]\n" + "".join(f'{field} = "{value}"\n' for field, value in record._asdict().items())


#: beta is transitive in `_BASE_LOCK`, and alpha is the direct pin of `_PYPROJECT`.
_BETA_CAP = _cap("beta", "3.0")
_NO_ADVISORY = "# no ignore entry\n"
_BOTH_LISTS = (
    '[project]\nname = "demo"\nversion = "0.1.0"\nrequires-python = ">=3.12"\ndependencies = ["alpha==1.0"]\n\n'
    '[dependency-groups]\ndev = ["alpha==1.0"]\n'
)


def _group_pin(group: str) -> str:
    """A project whose one pin of alpha is in a dependency group, with a comment after it and an included group."""
    return (
        '[project]\nname = "demo"\nversion = "0.1.0"\nrequires-python = ">=3.12"\ndependencies = []\n\n'
        f'[dependency-groups]\nlint = ["omega==2"]\n{group} = [\n    "alpha==1.0",  # the pin of the group\n'
        '    {include-group = "lint"},\n]\n'
    )


@pytest.fixture(scope="module")
def probe_mod() -> ModuleType:
    return load_script("cve_blockers")


@pytest.fixture(scope="module")
def pip_audit() -> ModuleType:
    return load_script("pip_audit")


def _project(tmp_path: Path, ignores: str = "", *, caps: str | None = _BETA_CAP, pyproject: str = _PYPROJECT) -> Path:
    """A project with the base lock. `caps=None` writes no `dependency-caps.toml`."""
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(pyproject, encoding="utf-8")
    (project / "uv.lock").write_text(_BASE_LOCK, encoding="utf-8")
    if ignores:
        (project / "pip-audit-ignores.toml").write_text(ignores, encoding="utf-8")
    if caps is not None:
        (project / "dependency-caps.toml").write_text(caps, encoding="utf-8")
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
    assert len(calls) == 2  # X-1 and the cap on beta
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
    advisory = _runner(returncode=returncode, output=output, lock=lock)
    cap = _runner(returncode=1, output=_NO_SOLUTION)  # the cap on beta holds in each case

    def run(work: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
        floored = "alpha>=1.5" in (work / "pyproject.toml").read_text(encoding="utf-8")
        return (advisory if floored else cap)(work, timeout_s)

    assert probe_mod.main([], project=_project(tmp_path, _IGNORES), run_lock=run) == expected


def test_only_probes_one_entry_and_an_unknown_id_is_an_error(tmp_path: Path, probe_mod: ModuleType) -> None:
    """`--only` probes the named entry; a typo must not pass by probing nothing. It probes no cap and does not read
    the caps file: the project has none."""
    calls: list[Path] = []
    project = _project(tmp_path, _IGNORES, caps=None)
    runner = _runner(returncode=1, output=_NO_SOLUTION, calls=calls)
    assert probe_mod.main(["--only", "X-1"], project=project, run_lock=runner) == 0
    assert len(calls) == 1
    assert probe_mod.main(["--only", "X-9"], project=project, run_lock=runner) == 2
    assert len(calls) == 1


def _plan(probe_mod: ModuleType, package: str, first_capped: str, pyproject: str = _PYPROJECT) -> Any:
    locked = probe_mod.lock_versions(_BASE_LOCK)
    [plan] = probe_mod.plan_caps([_Record(package, first_capped)], pyproject_text=pyproject, locked=locked)
    return plan


def test_a_cap_on_a_direct_dependency_replaces_its_exact_pin(probe_mod: ModuleType) -> None:
    for written in ("alpha", "Alpha[x]"):
        pyproject = _PYPROJECT.replace("alpha==1.0", f"{written}==1.0")
        plan = _plan(probe_mod, "alpha", "4.0", pyproject)
        assert (plan.package, plan.first_capped, plan.floor, plan.direct, plan.reason) == (
            "alpha",
            "4.0",
            "alpha>=4.0",
            True,
            "",
        )
        assert plan.pyproject == pyproject.replace(f"{written}==1.0", f"{written}>=4.0")  # nothing else changes
        data = tomllib.loads(plan.pyproject)
        assert data["project"]["dependencies"] == [f"{written}>=4.0"]
        assert "constraint-dependencies" not in data["tool"]["uv"]


def test_a_cap_on_a_dev_dependency_replaces_its_exact_pin(probe_mod: ModuleType) -> None:
    for group in ("dev", "docs"):  # a requirement of each dependency group is direct, as for Dependabot
        pyproject = _group_pin(group)
        plan = _plan(probe_mod, "alpha", "4.0", pyproject)
        assert plan.direct is True
        assert plan.pyproject == pyproject.replace("alpha==1.0", "alpha>=4.0")  # the comment after the pin stays
        assert tomllib.loads(plan.pyproject)["dependency-groups"][group] == ["alpha>=4.0", {"include-group": "lint"}]


def test_a_cap_on_a_transitive_package_adds_the_floor(probe_mod: ModuleType) -> None:
    plan = _plan(probe_mod, "beta", "3.0")
    assert (plan.floor, plan.direct, plan.reason) == ("beta>=3.0", False, "")
    data = tomllib.loads(plan.pyproject)
    assert data["project"]["dependencies"] == ["alpha==1.0"]
    assert data["tool"]["uv"]["constraint-dependencies"] == ["beta>=3.0"]


@pytest.mark.parametrize(
    ("pyproject", "lines"),
    [
        (_PYPROJECT.replace("alpha==1.0", "alpha>=1.0"), 0),
        (_BOTH_LISTS, 2),
        (_PYPROJECT.replace('"omega>=1"', '"alpha==1.0"'), 2),  # one pin, and its text also in the overrides
    ],
    ids=["no exact pin", "a pin in both lists", "the pin text on two lines"],
)
def test_a_direct_cap_without_exactly_one_pin_line_gives_unknown_without_a_resolve(
    tmp_path: Path, probe_mod: ModuleType, capsys: pytest.CaptureFixture[str], pyproject: str, lines: int
) -> None:
    calls: list[Path] = []
    project = _project(tmp_path, _NO_ADVISORY, caps=_cap("alpha", "4.0"), pyproject=pyproject)
    assert probe_mod.main([], project=project, run_lock=_runner(calls=calls)) == 1
    assert f"cap alpha: alpha>=4.0: UNKNOWN: alpha has {lines} exact pin lines" in capsys.readouterr().out
    assert calls == []


def test_a_cap_on_a_package_that_is_not_in_the_lock_gives_unknown_without_a_resolve(
    tmp_path: Path, probe_mod: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[Path] = []
    project = _project(tmp_path, _NO_ADVISORY, caps=_cap("gamma", "4.0"))
    assert probe_mod.main([], project=project, run_lock=_runner(calls=calls)) == 1
    assert "cap gamma: gamma>=4.0: UNKNOWN: gamma is not in uv.lock" in capsys.readouterr().out
    assert calls == []


@pytest.mark.parametrize(
    ("returncode", "output", "lock", "outcome"),
    [
        (1, _NO_SOLUTION, None, "BLOCKED"),
        (0, "", _lock(alpha="1.0", beta="3.0"), "MOVED"),
        (0, "", _lock(alpha="1.1", beta="3.1"), "COLLATERAL"),
        (0, "", _lock(alpha="1.0"), "UNKNOWN"),  # beta left the lock
        (0, "", _lock(alpha="1.0", beta="2.9"), "UNKNOWN"),  # below the first capped version: the floor did not bind
        (2, "error: network unreachable", None, "UNKNOWN"),
    ],
    ids=["no solution", "only beta moves", "alpha moves too", "beta left the lock", "beta below", "a network error"],
)
def test_only_a_cap_that_still_binds_passes(
    tmp_path: Path,
    probe_mod: ModuleType,
    capsys: pytest.CaptureFixture[str],
    returncode: int,
    output: str,
    lock: str | None,
    outcome: str,
) -> None:
    runner = _runner(returncode=returncode, output=output, lock=lock)
    code = probe_mod.main([], project=_project(tmp_path, _NO_ADVISORY), run_lock=runner)
    out = capsys.readouterr().out
    assert code == (0 if outcome == "BLOCKED" else 1)
    assert f"cap beta: beta>=3.0: {outcome}: " in out
    ended = outcome in ("MOVED", "COLLATERAL")
    assert ("the cap ended" in out, "remove its record from dependency-caps.toml" in out) == (ended, ended)
    assert ("    alpha: 1.0 -> 1.1\n" in out) == (outcome == "COLLATERAL")
    assert ("    requirement: " in out, "    ends_when: " in out) == (code == 1, code == 1)
    assert ".github/dependabot.yml" not in out  # a transitive cap has no ignore item


def test_a_timeout_of_a_cap_gives_unknown(
    tmp_path: Path, probe_mod: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    def slow(work: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(["uv", "lock"], timeout_s)

    assert probe_mod.main([], project=_project(tmp_path, _NO_ADVISORY), run_lock=slow) == 1
    assert "cap beta: beta>=3.0: UNKNOWN: " in capsys.readouterr().out


def test_a_first_capped_version_that_is_not_a_final_release_gives_unknown(
    tmp_path: Path, probe_mod: ModuleType
) -> None:
    """`load_caps` refuses such a record. The probe has no order for it, so it must not say that the cap ended."""
    plan = _plan(probe_mod, "beta", "3.0rc1")
    runner = _runner(lock=_lock(alpha="1.0", beta="3.0"))
    result = probe_mod.probe_cap(plan, project=_project(tmp_path), run_lock=runner)
    assert (result.id, result.floor, result.outcome) == ("cap beta", "beta>=3.0rc1", probe_mod.Outcome.UNKNOWN)


def test_the_end_of_a_direct_cap_names_the_record_and_the_ignore_item(
    tmp_path: Path, probe_mod: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, _NO_ADVISORY, caps=_cap("alpha", "4.0"))
    names = ("pyproject.toml", "uv.lock", "dependency-caps.toml")
    before = {name: (project / name).read_bytes() for name in names}
    seen: list[str] = []

    def run(work: Path, timeout_s: int) -> subprocess.CompletedProcess[str]:
        seen.append((work / "pyproject.toml").read_text(encoding="utf-8"))
        return _runner(lock=_lock(alpha="4.0.1", beta="2.0"))(work, timeout_s)

    assert probe_mod.main([], project=project, run_lock=run) == 1
    out = capsys.readouterr().out
    assert "cap alpha: alpha>=4.0: MOVED: the cap ended" in out
    assert "dependency-caps.toml" in out and ".github/dependabot.yml" in out
    assert [tomllib.loads(text)["project"]["dependencies"] for text in seen] == [["alpha>=4.0"]]
    assert {name: (project / name).read_bytes() for name in names} == before


@pytest.mark.parametrize(
    "caps", [None, "", "[[cap]", '[[cap]]\npackage = "beta"\n'], ids=["absent", "empty", "not TOML", "one field"]
)
def test_a_caps_file_that_is_absent_broken_or_empty_fails_the_run(
    tmp_path: Path, probe_mod: ModuleType, capsys: pytest.CaptureFixture[str], caps: str | None
) -> None:
    calls: list[Path] = []
    project = _project(tmp_path, _IGNORES, caps=caps)
    runner = _runner(returncode=1, output=_NO_SOLUTION, calls=calls)
    assert probe_mod.main([], project=project, run_lock=runner) == 1
    assert "dependency-caps.toml: " in capsys.readouterr().err
    assert calls == []  # no resolve of any kind


def test_the_import_check_reports_a_third_party_import() -> None:
    assert third_party_imports("import os\nimport packaging.version\nfrom yaml import safe_load\n") == {
        "packaging",
        "yaml",
    }


def test_the_probe_imports_only_the_standard_library() -> None:
    for name in ("cve_blockers", "pip_audit", "dependency_caps", "held_versions"):
        source = (V2_ROOT / "scripts" / f"{name}.py").read_text(encoding="utf-8")
        assert third_party_imports(source) == set(), name
