"""The task environment and the wrapper command of a local install (local-install spec §5, §7, §8; plan Task 8).

The breaks these catch: a task environment built from whatever the installing shell held (the CLI and the web
composition then differ, and the web's holds secrets: `wiring.py`, spec §3.5); a task that names a credentials file
that the install does not have (the default-path rule then cannot apply); and a task command that runs the CLI
directly instead of under the wrapper, so its output and its failures are lost (the Mac's nightly today).
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from clikit import Cli, FakeBackend, backend_factory

import lakehouse.schedule.base as schedule_base
import lakehouse.service.base as service_base
from lakehouse.credentials import CREDENTIALS_FILE_ENV, SECRET_REGISTRY
from lakehouse.install.manifest import InstallManifest, manifest_path, read_manifest, write_manifest
from lakehouse.install.taskenv import (
    BUTTON_CHILD,
    SCHEDULE_CHILD,
    button_command,
    default_button_command,
    schedule_setup,
    task_command,
    task_environment,
)
from lakehouse.schedule.base import default_command
from lakehouse.service.base import WEB_CHILD, service_command
from lakehouse.services.catalog import CatalogReads
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV
from lakehouse.wiring import build_services, doctor_context, open_lake
from lakehouse.wrapper.release import SAFE_PATH

ROOT = Path(sys.executable).parent / "install"  # an absolute folder on every OS


def _manifest(credentials_file: str | None) -> InstallManifest:
    return InstallManifest(
        kind="local",
        install_root=str(ROOT),
        lake_root=str(ROOT / "lake"),
        restricted_root=str(ROOT / "lake-restricted"),
        mode="user",
        run_as=None,
        environment={"TMPDIR": str(ROOT / "tmp"), "LAKEHOUSE_DUCKDB_EXTENSION_DIR": str(ROOT / "duckdb")},
        credentials_file=credentials_file,
        log_dir=str(ROOT / "logs"),
        app_port=7860,
        app_origins=[],
        tools={"uv": str(ROOT / "bin" / "uv"), "git": str(ROOT / "bin" / "git")},
        updated_at=datetime(2026, 12, 1, 9, 0, tzinfo=UTC),
    )


def test_task_environment_names_the_credentials_file_only_when_the_install_has_one() -> None:
    without = task_environment(_manifest(None))
    assert CREDENTIALS_FILE_ENV not in without
    assert without[LAKE_ROOT_ENV] == str(ROOT / "lake") and without[RESTRICTED_ROOT_ENV] == str(
        ROOT / "lake-restricted"
    )
    assert without["TMPDIR"] == str(ROOT / "tmp")
    path = str(ROOT / "config" / "credentials.env")
    assert task_environment(_manifest(path))[CREDENTIALS_FILE_ENV] == path


def test_the_task_command_runs_the_cli_under_the_wrapper() -> None:
    command = task_command(_manifest(None), log_name="schedule.log", child=SCHEDULE_CHILD, platform="darwin")
    wrapper = [str(ROOT / "current" / ".venv" / "bin" / "python"), SAFE_PATH, "-m", "lakehouse.mask"]
    assert command == [*wrapper, "--log", str(ROOT / "logs" / "schedule.log"), "--", *SCHEDULE_CHILD]
    service = task_command(
        _manifest(None),
        log_name="web.log",
        child=("python", SAFE_PATH, "-m", "lakehouse.web"),
        keep_alive=True,
        hold_file=ROOT / "run" / "web.hold",
        platform="win32",
    )
    assert service[0] == str(ROOT / "current" / ".venv" / "Scripts" / "python.exe")
    assert service[4:10] == [
        "--log",
        str(ROOT / "logs" / "web.log"),
        "--keep-alive",
        "--hold-file",
        str(ROOT / "run" / "web.hold"),
        "--",
    ]


def _interpreters(command: Sequence[str]) -> list[Sequence[str]]:
    """Each interpreter start of a command: the wrapper's, and its child's after `--` when there is one."""
    if "--" not in command:
        return [command]
    split = list(command).index("--")
    return [command[:split], command[split + 1 :]]


def test_every_python_command_of_the_install_keeps_its_working_folder_off_sys_path(tmp_path: Path) -> None:
    """Owner decision O16: each interpreter start of a task, the web service and a Run-button run has `-P` right after
    the interpreter, for the wrapper and for its child; without it the working folder (launchd's `/`) is on
    `sys.path`, and dbt's plugin scan listed `/home`, an autofs mount (the nightly of 2026-12-05)."""
    env = {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    without_manifest = [default_button_command(env), button_command(env), default_command()]
    write_manifest(manifest_path(env), _manifest(None))
    commands = [
        *without_manifest,
        task_command(_manifest(None), log_name="schedule.log", child=SCHEDULE_CHILD),
        service_command(_manifest(None)),
        button_command(env),
        list(SCHEDULE_CHILD),
        list(BUTTON_CHILD),
        list(WEB_CHILD),
    ]
    for command in commands:
        for started in _interpreters(command):
            assert list(started[1:3]) == [SAFE_PATH, "-m"], command


def test_the_schedule_setup_names_the_install_root_as_the_working_folder(tmp_path: Path) -> None:
    """Owner decision O16: the OS manager starts each task in the install root, not in `/` (launchd) or
    `C:\\Windows\\System32` (Task Scheduler). Without a manifest the setup names no folder."""
    env = {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    roots = {"lake_root": str(tmp_path / "lake"), "restricted_root": str(tmp_path / "lake-restricted")}
    assert schedule_setup(env, **roots).working_dir is None
    write_manifest(manifest_path(env), _manifest(None))
    assert schedule_setup(env, **roots).working_dir == ROOT


def test_schedule_install_hands_the_install_root_to_the_os_manager(tmp_path: Path) -> None:
    """Owner decision O16: the schedule's OS manager starts the task in the install root, so the CLI builds the
    backend with the manifest's install root as the working folder, as `doctor` does for its drift check."""
    env, root = _initialised(tmp_path, schedule=True)
    made: list[dict[str, object]] = []
    fake = FakeBackend()

    def make(**kwargs: object) -> FakeBackend:
        made.append(kwargs)
        return fake

    assert Cli(env, schedule_backend=make)("schedule", "install")[0] == 0
    assert made and {kwargs.get("working_dir") for kwargs in made} == {root}


def _initialised(tmp_path: Path, *, schedule: bool) -> tuple[dict[str, str], Path]:
    """An install that `init` made (its manifest names the install root), with the saved schedule on when asked."""
    env = {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    cli = Cli(env)
    assert cli("init", "--lake", str(tmp_path / "lake"))[0] == 0
    if schedule:
        assert cli("config", "set", "schedule.cron", "0 3 * * *")[0] == 0
        assert cli("config", "set", "schedule.enabled", "true")[0] == 0
    manifest = read_manifest(manifest_path(env))
    assert manifest is not None
    return env, Path(manifest.install_root)


def test_status_builds_the_schedule_backend_with_the_install_root(tmp_path: Path) -> None:
    """Owner decision O16 (reviews A-T25-01, B-T25-01): `status` renders the task for its drift line with the install
    root as the working folder, so a correct 0.3.2 task reads `current`."""
    env, root = _initialised(tmp_path, schedule=True)
    made: list[dict[str, object]] = []
    fake = FakeBackend()

    def make(**kwargs: object) -> FakeBackend:
        made.append(kwargs)
        return fake

    assert Cli(env, schedule_backend=make)("status", "--json")[0] == 0
    assert made and {kwargs.get("working_dir") for kwargs in made} == {root}


def test_doctor_builds_its_os_managers_with_the_install_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Owner decision O16 (reviews A-T25-01, B-T25-01): `doctor` renders the task and the service for its drift checks
    with the install root as the working folder; without it, every correct 0.3.2 install would read `stale`."""
    env, root = _initialised(tmp_path, schedule=True)
    made: dict[str, object] = {}

    def recorder(kind: str) -> Callable[..., FakeBackend]:
        def make(**kwargs: object) -> FakeBackend:
            made[kind] = kwargs.get("working_dir")
            return FakeBackend()

        return make

    monkeypatch.setattr(schedule_base, "backend_for_host", recorder("schedule"))
    monkeypatch.setattr(service_base, "service_for_host", recorder("service"))
    context = doctor_context(env, run_history=lambda _storage, _env: [])
    context.schedule_backend()
    context.service_backend()
    assert made == {"schedule": root, "service": root}


def test_the_web_builds_its_schedule_backend_with_the_install_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner decision O16 (reviews A-T25-01, B-T25-01): the Settings page installs or stages the task through this
    backend, so a backend without the install root would put a task in `/` again (the nightly of 2026-12-05)."""
    env, root = _initialised(tmp_path, schedule=True)
    made: list[object] = []

    def make(**kwargs: object) -> FakeBackend:
        made.append(kwargs.get("working_dir"))
        return FakeBackend()

    monkeypatch.setattr(schedule_base, "backend_for_host", make)
    storage, resolved = open_lake(env)
    with CatalogReads(storage) as reads:
        build_services(storage, resolved, env=env, catalog=reads)
    assert made == [root]


def test_the_cli_and_the_web_composition_build_the_same_task_environment(tmp_path: Path) -> None:
    env = {
        "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config"),
        "LAKEHOUSE_CACHE_DIR": str(tmp_path / "cache"),
        "TMPDIR": str(tmp_path / "tmp"),
        "LAKEHOUSE_SESSION_SECRET": "fake-session-secret-0123456789",
        "PINING_FOR_THE_DATA_TOKEN": "fake-pining-token-0123456789",
        "HF_TOKEN": "fake-hf-token-0123456789",
    }
    cli = Cli(env)
    assert cli("init", "--lake", str(tmp_path / "lake"))[0] == 0
    assert cli("config", "set", "schedule.cron", "0 3 * * *")[0] == 0
    assert cli("config", "set", "schedule.enabled", "true")[0] == 0
    fake = FakeBackend()
    assert Cli(env, schedule_backend=backend_factory(fake))("schedule", "install")[0] == 0
    [(_action, (_cron, _system, cli_env, _run_as))] = fake.calls
    storage, resolved = open_lake(env)
    with CatalogReads(storage) as reads:
        web_env = build_services(storage, resolved, env=env, catalog=reads).schedule.task_env
    assert cli_env == web_env
    assert not set(web_env) & set(SECRET_REGISTRY)
    assert web_env["TMPDIR"] == str(tmp_path / "tmp")
