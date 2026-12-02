"""The task environment and the wrapper command of a local install (local-install spec §5, §7, §8; plan Task 8).

The breaks these catch: a task environment built from whatever the installing shell held (the CLI and the web
composition then differ, and the web's holds secrets: `wiring.py`, spec §3.5); a task that names a credentials file
that the install does not have (the default-path rule then cannot apply); and a task command that runs the CLI
directly instead of under the wrapper, so its output and its failures are lost (the Mac's nightly today).
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path

from clikit import Cli, FakeBackend, backend_factory

from lakehouse.credentials import CREDENTIALS_FILE_ENV, SECRET_REGISTRY
from lakehouse.install.manifest import InstallManifest
from lakehouse.install.taskenv import SCHEDULE_CHILD, task_command, task_environment
from lakehouse.services.catalog import CatalogReads
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV
from lakehouse.wiring import build_services, open_lake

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
    wrapper = [str(ROOT / "current" / ".venv" / "bin" / "python"), "-m", "lakehouse.mask"]
    assert command == [*wrapper, "--log", str(ROOT / "logs" / "schedule.log"), "--", *SCHEDULE_CHILD]
    service = task_command(
        _manifest(None),
        log_name="web.log",
        child=("python", "-m", "lakehouse.web"),
        keep_alive=True,
        hold_file=ROOT / "run" / "web.hold",
        platform="win32",
    )
    assert service[0] == str(ROOT / "current" / ".venv" / "Scripts" / "python.exe")
    assert service[3:9] == [
        "--log",
        str(ROOT / "logs" / "web.log"),
        "--keep-alive",
        "--hold-file",
        str(ROOT / "run" / "web.hold"),
        "--",
    ]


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
