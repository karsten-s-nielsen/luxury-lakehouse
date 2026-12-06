"""The task environment and the wrapper command of a local install (local-install spec §5, §7, §8).

One function builds the environment of every scheduled task, of the web service and of the Run button's runs, from
the install manifest alone: the manifest's non-secret environment, the two roots, and `LAKEHOUSE_CREDENTIALS_FILE`
when the install has a credentials file. The CLI and the web composition both call it, so they cannot differ, and no
secret of the installing shell reaches a task definition (spec §3.5). Every command runs under the process wrapper,
started through the install's `current` link; the wrapper starts its child from the resolved release (§5).
"""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from lakehouse.credentials import CREDENTIALS_FILE_ENV, SECRET_REGISTRY
from lakehouse.install.manifest import InstallManifest, manifest_path, read_manifest
from lakehouse.schedule.base import check_env
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV
from lakehouse.wrapper.release import CHILD_PYTHON, CURRENT_LINK, SAFE_PATH

__all__ = [
    "BUTTON_CHILD",
    "BUTTON_LOG",
    "MINIMAL_PATH",
    "SCHEDULE_CHILD",
    "SCHEDULE_LOG",
    "TASK_ENV_NAMES",
    "ScheduleSetup",
    "button_command",
    "default_button_command",
    "install_environment",
    "install_python",
    "schedule_setup",
    "task_child_environment",
    "task_command",
    "task_environment",
    "without_secrets",
]

# The scheduled run: `python` is the wrapper's own interpreter from the resolved release (wrapper/release.py), with
# `-P`, so the working folder is not on its `sys.path` (owner decision O16).
SCHEDULE_CHILD: Final = (CHILD_PYTHON, SAFE_PATH, "-m", "lakehouse.cli", "run", "--trigger", "schedule")
SCHEDULE_LOG: Final = "schedule.log"
# A Run-button run (spec §6.3) and its log.
BUTTON_CHILD: Final = (CHILD_PYTHON, SAFE_PATH, "-m", "lakehouse.cli", "run", "--trigger", "button")
BUTTON_LOG: Final = "button-runs.log"
# The folder of a system-mode task's rendered files, in the install folder (spec §7).
STAGED_FOLDER: Final = "staged"
# The names, beside `LAKEHOUSE_*`, that an install's environment may carry into its tasks.
TASK_ENV_NAMES: Final = frozenset({"UV_CACHE_DIR", "UV_PYTHON_INSTALL_DIR", "HF_HOME", "TMPDIR"})
# Names that the manifest holds in fields of their own, never in its environment.
_OWN_FIELDS: Final = frozenset({LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV, CREDENTIALS_FILE_ENV})
# The PATH of a launchd task and of an SSH command on the Mac; the checks run their tools by absolute path under it.
MINIMAL_PATH: Final = "/usr/bin:/bin:/usr/sbin:/sbin"
# launchd, systemd and cron give a task of a user these names of the user's own; the rest comes from the manifest.
_USER_NAMES: Final = ("HOME", "USER", "LOGNAME")


def install_environment(env: Mapping[str, str]) -> dict[str, str]:
    """The non-secret install variables of a shell's environment: `LAKEHOUSE_*` and `TASK_ENV_NAMES`, without the
    registry names, the secret-like names and the names that the manifest keeps in fields of their own."""
    chosen: dict[str, str] = {}
    for name, value in env.items():
        if not (name.startswith("LAKEHOUSE_") or name in TASK_ENV_NAMES):
            continue
        if name in SECRET_REGISTRY or name in _OWN_FIELDS:
            continue
        try:
            chosen.update(check_env({name: value}))
        except ValueError:  # a secret-like name never goes into a task: leaving it out is the rule, not a loss
            continue
    return chosen


def task_environment(manifest: InstallManifest) -> dict[str, str]:
    """The environment of every task of the install (spec §7): from the manifest only."""
    env = dict(manifest.environment)
    env[LAKE_ROOT_ENV] = manifest.lake_root
    env[RESTRICTED_ROOT_ENV] = manifest.restricted_root
    if manifest.credentials_file is not None:
        env[CREDENTIALS_FILE_ENV] = manifest.credentials_file
    return check_env(env)


def install_python(install_root: Path, *, platform: str | None = None) -> Path:
    """The install's interpreter through its `current` link."""
    if (platform or sys.platform) == "win32":
        return install_root / CURRENT_LINK / ".venv" / "Scripts" / "python.exe"
    return install_root / CURRENT_LINK / ".venv" / "bin" / "python"


def task_command(
    manifest: InstallManifest,
    *,
    log_name: str,
    child: Sequence[str],
    keep_alive: bool = False,
    hold_file: Path | None = None,
    platform: str | None = None,
) -> list[str]:
    """`<install root>/current/.venv/bin/python -P -m lakehouse.mask --log <log> [--keep-alive [--hold-file F]] --
    <child>`: the command of a scheduled task, of the web service and of a Run-button run. `-P` keeps the working
    folder off the wrapper's `sys.path` (owner decision O16); the child command carries its own."""
    command = [
        str(install_python(Path(manifest.install_root), platform=platform)),
        SAFE_PATH,
        "-m",
        "lakehouse.mask",
        "--log",
        str(Path(manifest.log_dir) / log_name),
    ]
    if keep_alive:
        command.append("--keep-alive")
    if hold_file is not None:
        command += ["--hold-file", str(hold_file)]
    return [*command, "--", *child]


def without_secrets(env: Mapping[str, str]) -> dict[str, str]:
    """An environment with every registry name removed: a child then loads the credentials file itself (spec §6.3)."""
    return {name: value for name, value in env.items() if name not in SECRET_REGISTRY}


def task_child_environment(manifest: InstallManifest, env: Mapping[str, str], *, platform: str) -> dict[str, str]:
    """The environment of the install's tasks, as close as a check can build it: the manifest's task environment. On
    POSIX it adds the OS managers' minimal PATH and the user's HOME, USER and LOGNAME. On Windows it adds the user's
    environment without a secret: Task Scheduler gives a task the user's environment block. `doctor` and `deploy`
    run their children with it."""
    task = task_environment(manifest)
    if platform == "win32":
        return {**without_secrets(env), **task}
    user = {name: env[name] for name in _USER_NAMES if env.get(name)}
    return {**user, **task, "PATH": MINIMAL_PATH}


@dataclass(frozen=True)
class ScheduleSetup:
    """What a schedule backend and its service need on this install: the task environment, the mode and the run-as
    account, the wrapper command (None: no manifest, the backend's own command), whether launchd keeps its native
    capture (in the run-as account's home, spec §5, owner decision O15), the folder of a system-mode task's rendered
    files, and the folder that the OS manager starts the task in (the install root; None: the manager's own, owner
    decision O16). The CLI and the web composition both build it here (spec §3.5)."""

    env: dict[str, str]
    system: bool
    run_as: str | None
    command: list[str] | None
    native_log: bool
    stage_folder: Path | None
    manifest: InstallManifest | None
    working_dir: Path | None


def schedule_setup(env: Mapping[str, str], *, lake_root: str, restricted_root: str) -> ScheduleSetup:
    """From the install manifest when the install has one (spec §7, §9); else from the shell's non-secret install
    variables and the roots, in user mode, with the backend's own command."""
    manifest = read_manifest(manifest_path(env))
    if manifest is None:
        task_env = {**install_environment(env), LAKE_ROOT_ENV: lake_root, RESTRICTED_ROOT_ENV: restricted_root}
        named = env.get(CREDENTIALS_FILE_ENV)
        if named:
            task_env[CREDENTIALS_FILE_ENV] = str(Path(named).absolute())
        return ScheduleSetup(
            env=check_env(task_env),
            system=False,
            run_as=None,
            command=None,
            native_log=False,
            stage_folder=None,
            manifest=None,
            working_dir=None,
        )
    return ScheduleSetup(
        env=task_environment(manifest),
        system=manifest.mode == "system",
        run_as=manifest.run_as,
        command=task_command(manifest, log_name=SCHEDULE_LOG, child=SCHEDULE_CHILD),
        native_log=True,
        stage_folder=Path(manifest.install_root) / STAGED_FOLDER,
        manifest=manifest,
        working_dir=Path(manifest.install_root),
    )


def default_button_command(env: Mapping[str, str]) -> list[str]:
    """The Run button's command without an install manifest: this interpreter runs the wrapper, which logs beside the
    bootstrap file. It reads no file."""
    log = manifest_path(env).parent / "logs" / BUTTON_LOG
    return [sys.executable, SAFE_PATH, "-m", "lakehouse.mask", "--log", str(log), "--", *BUTTON_CHILD]


def button_command(env: Mapping[str, str]) -> list[str]:
    """The Run button's command (spec §6.3): the install's wrapper command with the button log, or the default."""
    manifest = read_manifest(manifest_path(env))
    if manifest is None:
        return default_button_command(env)
    return task_command(manifest, log_name=BUTTON_LOG, child=BUTTON_CHILD)
