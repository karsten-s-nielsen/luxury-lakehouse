"""The install tier (local-install spec §16; plan Task 16). Run it on the install:
`LAKEHOUSE_CONFIG_DIR=<its config folder> uv run pytest -m install tests/install`; CI and the default tier leave it out.

The breaks these catch: an install that `doctor` passes only in a test; a scheduled task whose environment cannot get
a run as far as the lease; a run under the wrapper that fails where a plain run passes; a failed run that leaves no
trace or is never folded; and a deploy, a rollback and a deploy again that leave an install that `doctor` fails.
"""

from __future__ import annotations

import os
import secrets
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

import pytest
from credkit import write_credentials
from installkit import Install, child_env, credentials_env, json_lines, run_cli

from lakehouse.credentials import CREDENTIALS_FILE_ENV
from lakehouse.install.taskenv import task_child_environment

pytestmark = pytest.mark.install

_NOT_TREE = frozenset({".venv", "__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", "BUILD.json"})


def _failures(output: str) -> list[tuple[str, str, str]]:
    return [(c["id"], c["detail"], c["fix"]) for c in json_lines(output) if c.get("result") == "fail"]


def _without_modules(python: Path, env: dict[str, str]) -> None:
    """The throwaway lake runs no module: the tier proves the run path, not the ingestion."""
    shown = json_lines(run_cli(python, "config", "show", env=env).stdout)[-1]
    for module in shown["settings"]["modules"]:
        if module["active"]:
            done = run_cli(python, "config", "set", f"modules.{module['module_id']}.active", "false", env=env)
            assert done.returncode == 0, done.stdout + done.stderr


def _init(install: Install, env: Mapping[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    """`lakehouse init <args>` by the release's interpreter, with the install manifest's `uv` and `git`, so the tier
    does not depend on its caller's PATH: a scheduled task and an SSH command have the minimal PATH, which has no `uv`
    (owner decision O13)."""
    tools = install.manifest.tools
    named = ("--tool", f"uv={tools['uv']}", "--tool", f"git={tools['git']}")
    return run_cli(install.python, "init", *args, *named, env=env)


def test_doctor_is_clean_on_this_install(install: Install) -> None:
    done = run_cli(install.python, "doctor", "--json", env=credentials_env(install))
    assert json_lines(done.stdout), done.stdout + done.stderr
    assert _failures(done.stdout) == []


def test_preflight_with_the_task_environment_passes(install: Install) -> None:
    env = task_child_environment(install.manifest, os.environ, platform=sys.platform)
    done = run_cli(install.python, "run", "--preflight", env=env)
    assert done.returncode == 0, done.stdout + done.stderr


def test_a_button_style_run_and_a_forced_failure_on_a_throwaway_lake(install: Install, tmp_path: Path) -> None:
    keyed = write_credentials(tmp_path / "keyed.env", f"LAKEHOUSE_ENCRYPTION_KEY={secrets.token_hex(32)}\n")
    empty = write_credentials(tmp_path / "empty.env", "")
    env = child_env(LAKEHOUSE_CONFIG_DIR=str(tmp_path / "config"), **{CREDENTIALS_FILE_ENV: str(keyed)})
    python = install.python
    created = _init(install, env, "--lake", str(tmp_path / "lake"))
    assert created.returncode == 0, created.stdout + created.stderr
    _without_modules(python, env)
    log = tmp_path / "logs" / "button-runs.log"
    child = ("python", "-m", "lakehouse.cli", "run", "--trigger", "button")
    wrapped = run_cli(python, "--log", str(log), "--", *child, env=env, module="lakehouse.mask")
    assert wrapped.returncode == 0 and log.is_file(), (
        log.read_text(encoding="utf-8") if log.is_file() else wrapped.stderr
    )
    keyless = run_cli(python, "run", "--trigger", "button", env={**env, CREDENTIALS_FILE_ENV: str(empty)})
    assert keyless.returncode != 0  # the encrypted lake does not open without its key
    status = json_lines(run_cli(python, "status", "--json", env=env).stdout)[-1]
    newest = status["runs"][0]
    assert status["totals"]["failure_records"] == 1 and newest["status"] == "failed"
    assert "LAKEHOUSE_ENCRYPTION_KEY" in (newest["reason"] or "")
    folded = run_cli(python, "run", "--trigger", "button", env=env)
    assert folded.returncode == 0, folded.stdout + folded.stderr
    status = json_lines(run_cli(python, "status", "--json", env=env).stdout)[-1]
    assert status["totals"]["failure_records"] == 0  # the next run folded the record into the history
    assert newest["run_id"] in [run["run_id"] for run in status["runs"] if run["status"] == "failed"]


def _git(git: str, repo: Path, *args: str) -> str:
    done = subprocess.run([git, "-C", str(repo), *args], capture_output=True, text=True, check=True)  # noqa: S603
    return done.stdout.strip()


def _repo_of_the_release(install: Install, root: Path) -> Path:
    """A git repository whose `v2` is the tree of this install's release (the cycle's tree)."""
    git = install.manifest.tools["git"]
    release = install.python.parents[2]
    shutil.copytree(release, root / "v2", ignore=lambda folder, names: [n for n in names if n in _NOT_TREE])
    (root / ".gitattributes").write_text("* text=auto eol=lf\n", encoding="utf-8")
    for args in (
        ("init", "-q", "-b", "main"),
        ("config", "user.name", "tier"),
        ("config", "user.email", "tier@example.invalid"),
    ):
        _git(git, root, *args)
    _git(git, root, "add", "-A")
    _git(git, root, "commit", "-q", "-m", "the cycle's tree")
    return root


def test_deploy_rollback_round_trip_on_a_throwaway_root(install: Install, tmp_path: Path) -> None:
    git = install.manifest.tools["git"]
    repo = _repo_of_the_release(install, tmp_path / "repo")
    first = _git(git, repo, "rev-parse", "HEAD")
    (repo / "v2" / "deploy" / "tier-marker.txt").write_text("the second release\n", encoding="utf-8")
    _git(git, repo, "add", "-A")
    _git(git, repo, "commit", "-q", "-m", "a marker")
    second = _git(git, repo, "rev-parse", "HEAD")
    root, config = tmp_path / "install", tmp_path / "config"
    credentials = write_credentials(tmp_path / "credentials.env", "")
    env = child_env(LAKEHOUSE_CONFIG_DIR=str(config), **{CREDENTIALS_FILE_ENV: str(credentials)})
    python = install.python
    created = _init(install, env, "--lake", str(root / "lake"), "--install-root", str(root))
    assert created.returncode == 0, created.stdout + created.stderr
    _without_modules(python, env)
    account = run_cli(
        python, "account", "create", "tier", "--password-stdin", env=env, stdin=secrets.token_hex(16) + "\n"
    )
    assert account.returncode == 0, account.stdout + account.stderr
    hosts = tmp_path / "hosts.toml"
    hosts.write_text(
        f'[local.throwaway]\nssh = "local"\ninstall_root = "{root.as_posix()}"\nconfig_dir = "{config.as_posix()}"\n'
        'app_origin = "http://127.0.0.1:7860"\n',
        encoding="utf-8",
    )

    def deploy(*args: str) -> str:
        done = run_cli(python, "deploy", "throwaway", "--hosts", str(hosts), *args, env=env, cwd=repo)
        report = json_lines(done.stdout)[-1]
        assert done.returncode == 0 and report["status"] == "ok", done.stdout + done.stderr  # doctor ran: no failure
        return str(report["release"])

    tree_one = deploy("--commit", first)
    tree_two = deploy("--commit", second)
    assert (root / "releases" / tree_two / "deploy" / "tier-marker.txt").is_file()
    assert deploy("--rollback") == tree_one
    assert not (root / "current" / "deploy" / "tier-marker.txt").exists()
    assert deploy("--commit", second) == tree_two
