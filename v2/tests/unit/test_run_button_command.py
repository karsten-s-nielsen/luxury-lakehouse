"""The Run button's command (local-install spec §6.3; plan Task 8).

The breaks this catches: a button run that sends its output to DEVNULL with no wrapper (a failed run then leaves no
reason: the Mac's 0 of 38 button runs); a run that inherits the web process's secrets, so a changed credentials file
meets a stale value (the equal-value rule then stops it); on Windows a run inside the service's job object, which a
service restart would kill; and on Windows a run that opens a console window, which takes the focus (owner, O8).
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from servicekit import HEART, beat_pid, console_window, kill, wait_gone, wrapper_pid

from lakehouse.credentials import SECRET_REGISTRY
from lakehouse.install.manifest import InstallManifest, manifest_path, write_manifest
from lakehouse.install.taskenv import BUTTON_CHILD, BUTTON_LOG, task_command
from lakehouse.services.runs import LocalRunTrigger
from lakehouse.wrapper.winjob import CREATE_BREAKAWAY_FROM_JOB

ROOT = Path(sys.executable).parent / "install"


def test_the_run_button_starts_the_wrapper_with_the_button_log_and_no_registry_names(tmp_path: Path) -> None:
    env = {
        "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config"),
        "TMPDIR": str(tmp_path / "tmp"),
        "LAKEHOUSE_SESSION_SECRET": "fake-session-secret-0123456789",
        "PINING_FOR_THE_DATA_TOKEN": "fake-pining-token-0123456789",
    }
    manifest = InstallManifest(
        kind="local",
        install_root=str(ROOT),
        lake_root=str(ROOT / "lake"),
        restricted_root=str(ROOT / "lake-restricted"),
        mode="system",
        run_as="ops",
        environment={},
        credentials_file=None,
        log_dir=str(ROOT / "logs"),
        app_port=7860,
        app_origins=[],
        tools={"uv": str(ROOT / "uv"), "git": str(ROOT / "git")},
        updated_at=datetime(2026, 12, 1, 9, 0, tzinfo=UTC),
    )
    write_manifest(manifest_path(env), manifest)
    calls: list[tuple[list[str], dict[str, Any]]] = []

    def popen(argv: list[str], **options: Any) -> None:
        calls.append((argv, options))

    assert LocalRunTrigger.for_install(env, popen=popen).start().started
    [(argv, options)] = calls
    assert argv == task_command(manifest, log_name=BUTTON_LOG, child=BUTTON_CHILD)
    assert not set(options["env"]) & set(SECRET_REGISTRY)
    assert options["env"]["TMPDIR"] == str(tmp_path / "tmp")
    assert options["stdout"] is subprocess.DEVNULL and options["stderr"] is subprocess.DEVNULL
    if sys.platform == "win32":
        assert options["creationflags"] & CREATE_BREAKAWAY_FROM_JOB
    else:
        assert options["start_new_session"] is True


@pytest.mark.windows
def test_a_button_run_opens_no_console_window(tmp_path: Path) -> None:
    """Owner decision O8: no console window may open, because it takes the focus. The button's wrapper starts through
    the venv's `python.exe`, a launcher that runs the interpreter as its own child. A detached launcher has no console,
    so Windows gives the wrapper a console with a window, and the run shares it (review LI-I01). A failure shows that
    window on the desktop (`SW_HIDE` does not hide it), so this test runs with the OS tests only (`LAKEHOUSE_OS_TESTS`,
    the owner's go on the owner's PC)."""
    heart = tmp_path / "heart.py"
    heart.write_text(HEART, encoding="utf-8")
    beat = tmp_path / "beat"
    command = [sys.executable, "-m", "lakehouse.mask", "--log", str(tmp_path / BUTTON_LOG), "--"]
    command += [sys.executable, str(heart), str(beat)]
    assert LocalRunTrigger(command=command, env=dict(os.environ)).start().started
    child = beat_pid(beat, within=60)
    try:
        assert console_window(beat) == "none"
    finally:
        kill(wrapper_pid(child))  # its job object ends the child with it
        wait_gone(child, within=30)
