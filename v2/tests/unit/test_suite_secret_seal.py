"""The test suite stops depending on the operator's machine (local-install spec §13.1; plan Task 3).

Each test runs a small inner pytest session in a subprocess, with the seal of `tests/support/secretseal.py` as its
conftest and an environment that the test controls: a fake home folder, and a fixture credentials file with fake
values only. The breaks they catch: a default-tier test that loads the operator's real credentials file (the Mac's
holds the lake's key), an opt-in test that skips instead of failing without its secret, a test that sees a secret it
did not declare, and a CI run that selects the install tier.
"""

from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

from credkit import write_credentials
from secretseal import OPT_IN_MARKERS

from lakehouse.credentials import CREDENTIALS_FILE_ENV, SECRET_REGISTRY, default_credentials_path

V2 = Path(__file__).resolve().parents[2]
SUPPORT = V2 / "tests" / "support"
KEY = "f" * 64
OWNER = "fake-owner-token-0123456789"
GITHUB = "fake-github-token-0123456789"

INNER_CONFTEST = """\
from secretseal import check_declarations, declared_secrets_only, empty_credentials_file, register_markers


def pytest_configure(config):
    register_markers(config)


def pytest_collection_modifyitems(config, items):
    check_declarations(items)
"""


def _fake_home(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "home"
    home.mkdir(parents=True)
    return {
        "HOME": str(home),
        "USERPROFILE": str(home),
        "APPDATA": str(home / "AppData" / "Roaming"),
        "XDG_CONFIG_HOME": str(home / ".config"),
    }


def _inner(tmp_path: Path, tests: str, extra: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    project = tmp_path / "inner"
    project.mkdir(parents=True)
    (project / "conftest.py").write_text(INNER_CONFTEST, encoding="utf-8")
    (project / "test_inner.py").write_text(tests, encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if k not in SECRET_REGISTRY and k != CREDENTIALS_FILE_ENV}
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(SUPPORT), env.get("PYTHONPATH", "")) if p)
    env.update(extra)
    return subprocess.run(  # noqa: S603 - this interpreter's pytest on the test's own temp project, an argument list
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-rA", *args, str(project)],
        cwd=project,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )


def test_the_suite_never_reads_the_default_credentials_file(tmp_path: Path) -> None:
    home = _fake_home(tmp_path)
    write_credentials(default_credentials_path(home), f"LAKEHOUSE_ENCRYPTION_KEY={KEY}\n")
    tests = """\
import os
import subprocess
import sys

from lakehouse.logging import remove_secret_masking
from lakehouse.startup import start_process


def test_a_default_tier_test():
    try:
        start_process()  # the real start function, in this test's process
        assert "LAKEHOUSE_ENCRYPTION_KEY" not in os.environ
    finally:
        remove_secret_masking()
    code = (
        "from lakehouse.startup import start_process; start_process(); import os; "
        "print('KEY' if os.environ.get('LAKEHOUSE_ENCRYPTION_KEY') else 'NONE')"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=dict(os.environ))
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip().endswith("NONE"), done.stdout
"""
    done = _inner(tmp_path, tests, home)
    assert done.returncode == 0 and "1 passed" in done.stdout, done.stdout + done.stderr
    assert KEY not in done.stdout + done.stderr


def test_an_opt_in_test_gets_its_secrets_and_fails_without_them(tmp_path: Path) -> None:
    tests = f"""\
import os

import pytest

pytestmark = pytest.mark.live


@pytest.mark.secrets("PINING_FOR_THE_DATA_TOKEN")
def test_owner_tier():
    assert os.environ["PINING_FOR_THE_DATA_TOKEN"] == "{OWNER}"
"""
    file = write_credentials(tmp_path / "operator.env", f"PINING_FOR_THE_DATA_TOKEN={OWNER}\n")
    with_file = _inner(tmp_path / "a", tests, {**_fake_home(tmp_path / "a"), CREDENTIALS_FILE_ENV: str(file)})
    assert with_file.returncode == 0 and "1 passed" in with_file.stdout, with_file.stdout + with_file.stderr

    without = _inner(tmp_path / "b", tests, _fake_home(tmp_path / "b"))
    # the seal fails the test in its setup (pytest counts that as an error): the run is red, never skipped or passed
    assert without.returncode != 0, without.stdout
    assert "skipped" not in without.stdout and "passed" not in without.stdout, without.stdout
    assert "PINING_FOR_THE_DATA_TOKEN is required" in without.stdout


def test_a_test_sees_only_the_secrets_it_declares(tmp_path: Path) -> None:
    tests = """\
import os

import pytest

pytestmark = pytest.mark.live


@pytest.mark.secrets("PINING_FOR_THE_DATA_TOKEN")
def test_declares_one():
    assert "PINING_FOR_THE_DATA_TOKEN" in os.environ
    assert "GITHUB_TOKEN" not in os.environ
"""
    file = write_credentials(tmp_path / "operator.env", f"PINING_FOR_THE_DATA_TOKEN={OWNER}\nGITHUB_TOKEN={GITHUB}\n")
    extra = {**_fake_home(tmp_path), CREDENTIALS_FILE_ENV: str(file), "GITHUB_TOKEN": GITHUB}  # exported as well
    done = _inner(tmp_path, tests, extra)
    assert done.returncode == 0 and "1 passed" in done.stdout, done.stdout + done.stderr


def test_a_default_tier_test_cannot_declare_a_secret(tmp_path: Path) -> None:
    tests = """\
import pytest


@pytest.mark.secrets("HF_TOKEN")
def test_default_tier_with_a_secret():
    pass
"""
    done = _inner(tmp_path, tests, _fake_home(tmp_path))
    assert done.returncode != 0
    assert "may declare no secret" in done.stdout + done.stderr


def test_hf_launch_is_an_opt_in_tier(tmp_path: Path) -> None:
    """Delegation plan Task 14: the live test of real HF Jobs has the marker `hf_launch` and declares the two tokens
    of a launch. The seal knows the marker as an opt-in tier: a session with strict markers collects the test, the
    seal accepts its declaration, and the test gets the two values and no other secret of the file. The break: a
    test of real jobs that cannot declare its tokens, or that the seal runs with every secret of the operator."""
    jobs, staging = "fake-jobs-token-0123456789", "fake-staging-token-0123456789"
    tests = f"""\
import os

import pytest


@pytest.mark.hf_launch
@pytest.mark.secrets("LAKEHOUSE_HF_JOBS_TOKEN", "LAKEHOUSE_HF_STAGING_TOKEN")
def test_launch_tier():
    assert os.environ["LAKEHOUSE_HF_JOBS_TOKEN"] == "{jobs}"
    assert os.environ["LAKEHOUSE_HF_STAGING_TOKEN"] == "{staging}"
    assert "HF_TOKEN" not in os.environ
"""
    lines = f"LAKEHOUSE_HF_JOBS_TOKEN={jobs}\nLAKEHOUSE_HF_STAGING_TOKEN={staging}\nHF_TOKEN={OWNER}\n"
    file = write_credentials(tmp_path / "operator.env", lines)
    extra = {**_fake_home(tmp_path), CREDENTIALS_FILE_ENV: str(file)}
    done = _inner(tmp_path, tests, extra, "--strict-markers")
    assert done.returncode == 0 and "1 passed" in done.stdout, done.stdout + done.stderr


def test_each_opt_in_marker_is_in_the_marker_list_of_the_project() -> None:
    """The suite runs with strict markers: a tier of the seal that the project file does not list fails the
    collection of each test that has it. The text of `hf` names each tier that goes with it."""
    listed = tomllib.loads((V2 / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["pytest"]["ini_options"]
    texts = {line.partition(":")[0].partition("(")[0]: line for line in listed["markers"]}
    assert set(texts) >= OPT_IN_MARKERS
    assert texts["hf"].endswith("always with hf_job, hf_space or hf_launch")
    assert "LAKEHOUSE_HF_JOBS_TOKEN" in texts["hf_launch"] and "LAKEHOUSE_HF_STAGING_TOKEN" in texts["hf_launch"]


def test_ci_excludes_the_install_tier(tmp_path: Path) -> None:
    workflow = (V2.parent / ".github" / "workflows" / "v2-ci.yml").read_text(encoding="utf-8")
    match = re.search(r'pytest -m "([^"]+)"', workflow)
    assert match is not None, "the CI default tier has no -m expression"
    tests = """\
import pytest


def test_default_tier():
    pass


@pytest.mark.install
def test_install_tier():
    pass
"""
    done = _inner(tmp_path, tests, _fake_home(tmp_path), "-m", match.group(1))
    assert done.returncode == 0 and "1 passed" in done.stdout and "1 deselected" in done.stdout, done.stdout


def _environment_reads(tree: ast.AST) -> list[str]:
    """The constant names that `tree` reads as `os.environ.get(...)`, `os.environ[...]` or `os.getenv(...)`."""
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant):
            called = ast.unparse(node.func)
            if called in ("os.environ.get", "os.getenv"):
                names.append(str(node.args[0].value))
        elif isinstance(node, ast.Subscript) and ast.unparse(node.value) == "os.environ":
            if isinstance(node.slice, ast.Constant):
                names.append(str(node.slice.value))
    return names


def test_no_conftest_reads_a_registry_secret_from_the_environment() -> None:
    """A session fixture runs before the per-test seal, so it reads a secret through the seal (`secret_for_session`,
    or `declared_value` for an optional one), never through `os.environ` (plan Task 3; review A05)."""
    offenders = [
        f"{conftest.relative_to(V2).as_posix()}: {name}"
        for conftest in sorted((V2 / "tests").rglob("conftest.py"))
        for name in _environment_reads(ast.parse(conftest.read_text(encoding="utf-8")))
        if name in SECRET_REGISTRY
    ]
    assert offenders == []
