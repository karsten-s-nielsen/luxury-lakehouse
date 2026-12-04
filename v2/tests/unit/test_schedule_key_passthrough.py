"""S1 Task 5: the encryption key never reaches a scheduled task definition (plan T5, B-17/B-20).

The app does not populate the scheduled process's environment from a shell (launchd does not inherit one); the task
gets the install manifest's non-secret environment and loads the credentials file itself (local-install spec §7). The
app's job is to keep the key out of the manifest and out of the written task file.

The guards that this test bites: `install.taskenv.install_environment` drops every registry name when `init` writes
the manifest (remove that and the key lands in the manifest and the task env, so this test goes RED); and
`schedule.base.check_env`, which `task_environment` runs, refuses a registry name in any task environment.
"""

from __future__ import annotations

from pathlib import Path

from clikit import Cli, FakeBackend, backend_factory

from lakehouse.install.manifest import manifest_path, read_manifest
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV

_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"


def _env(tmp_path: Path) -> dict[str, str]:
    return {
        "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config"),
        "LAKEHOUSE_CACHE_DIR": str(tmp_path / "cache"),
        "USERNAME": "ops",
    }


def test_encryption_key_never_reaches_the_task_file(tmp_path: Path) -> None:
    env = {**_env(tmp_path), ENCRYPTION_KEY_ENV: _KEY, "PATH": "/bin"}
    Cli(env)("init", "--lake", str(tmp_path / "lake"))
    manifest = read_manifest(manifest_path(env))
    assert manifest is not None and ENCRYPTION_KEY_ENV not in manifest.environment
    assert _KEY not in manifest_path(env).read_text(encoding="utf-8")
    backend = FakeBackend()
    c = Cli(env, schedule_backend=backend_factory(backend))
    assert c("config", "set", "schedule.cron", "0 6 * * *")[0] == 0
    assert c("config", "set", "schedule.enabled", "true")[0] == 0
    code, [line] = c("schedule", "install")
    assert code == 0 and line["installed"] is True
    [(kind, (_cron, _system, task_env, _run_as))] = backend.calls
    assert kind == "install"
    assert ENCRYPTION_KEY_ENV not in task_env, "the encryption key must never be written to a task definition"
