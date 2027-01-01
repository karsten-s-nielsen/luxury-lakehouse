"""The install tier's helpers (local-install spec §16; plan Task 16): find this install, run its CLI, read its JSON.

Each test of the tier runs the install's own interpreter, the release behind `current`, so it checks the deployed
code, not the test tree. The tier finds the install through its manifest (`install.json` beside `bootstrap.json`: the
folder of `LAKEHOUSE_CONFIG_DIR`, else the OS config folder) and fails, never skips, when there is none. A child of
these tests loads the install's own credentials file, as the install's tasks do; the test process itself reads no
secret, so the seal of `tests/conftest.py` holds for it.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest

from lakehouse.credentials import CREDENTIALS_FILE_ENV, default_credentials_path
from lakehouse.install.manifest import InstallManifest, manifest_path, read_manifest
from lakehouse.install.taskenv import install_python
from lakehouse.wrapper.release import resolve_release

__all__ = ["Install", "child_env", "credentials_env", "find_install", "json_lines", "run_cli"]

_TIMEOUT_S = 1800  # a deploy builds a virtual environment


@dataclass(frozen=True)
class Install:
    manifest: InstallManifest
    python: Path  # the interpreter of the release behind `current`
    credentials: Path  # the install's credentials file


def find_install() -> Install:
    path = manifest_path(os.environ)
    manifest = read_manifest(path)
    if manifest is None:
        pytest.fail(
            f"no install manifest at {path}: the install tier runs on an install; set LAKEHOUSE_CONFIG_DIR to its "
            "config folder (docs/ops/deploy.md)",
            pytrace=False,
        )
    python = resolve_release(install_python(Path(manifest.install_root)))
    if not python.is_file():
        pytest.fail(f"no release interpreter at {python}: lakehouse deploy <host> first", pytrace=False)
    named = manifest.credentials_file
    return Install(manifest, python, Path(named) if named else default_credentials_path(os.environ))


def child_env(**overrides: str) -> dict[str, str]:
    """This test's environment (sealed: no secret in it) with `overrides`, for a child of the install's CLI."""
    return {**os.environ, **overrides}


def credentials_env(install: Install) -> dict[str, str]:
    """The environment that runs the install's CLI as its operator does: its config folder and its credentials file."""
    config = manifest_path(os.environ).parent
    return child_env(LAKEHOUSE_CONFIG_DIR=str(config), **{CREDENTIALS_FILE_ENV: str(install.credentials)})


def run_cli(
    python: Path,
    *args: str,
    env: Mapping[str, str],
    stdin: str | None = None,
    cwd: Path | None = None,
    module: str = "lakehouse.cli",
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - the install's own interpreter, as an argument list
        [str(python), "-m", module, *args],
        env=dict(env),
        input=stdin,
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=_TIMEOUT_S,
        check=False,
    )


def json_lines(output: str) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for line in output.splitlines():
        if line.strip().startswith("{"):
            parsed = json.loads(line)
            if isinstance(parsed, dict):
                found.append(cast("dict[str, Any]", parsed))
    return found


def folder_link(link: Path, target: Path) -> None:
    """Make a link to a folder: a junction on Windows, which needs no right of an administrator."""
    if sys.platform == "win32":
        subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)], check=True, capture_output=True)  # noqa: S603, S607
    else:
        link.symlink_to(target, target_is_directory=True)
