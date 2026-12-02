"""The start function of every entry point (local-install spec §4.4; plan Task 2).

Each test names the break it catches: an entry point that reads settings before the credentials file is loaded, an
in-process test call that loads the operator's file, a credentials error that does not end in exit 2 with its line,
or a second secrets template beside the first.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from clikit import Cli
from credkit import write_credentials
from sourcekit import load_script

from lakehouse import cli
from lakehouse.credentials import CREDENTIALS_FILE_ENV, SECRET_REGISTRY, LoadedCredentials
from lakehouse.logging import active_masker, remove_secret_masking
from lakehouse.schedule import windows
from lakehouse.startup import StartResult, lake_root_hint, start_process

V2 = Path(__file__).resolve().parents[2]
VALUE = "fake-value-0123456789abcdef"


def _clean_env() -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if key not in SECRET_REGISTRY}


def test_start_process_loads_the_file_and_masks_its_values(tmp_path: Path) -> None:
    path = write_credentials(tmp_path / "credentials.env", f"HF_TOKEN={VALUE}\n")
    env = {CREDENTIALS_FILE_ENV: str(path)}
    try:
        started = start_process(env)
        assert env["HF_TOKEN"] == VALUE
        assert started.credentials.names == frozenset({"HF_TOKEN"})
        masker = active_masker()
        assert masker is not None and masker.mask_text(f"x {VALUE} y") == "x *** y"
    finally:
        remove_secret_masking()


def test_cli_main_with_injected_deps_loads_no_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = write_credentials(tmp_path / "credentials.env", f"HF_TOKEN={VALUE}\n")
    monkeypatch.setenv(CREDENTIALS_FILE_ENV, str(path))
    monkeypatch.delenv("HF_TOKEN", raising=False)
    Cli({CREDENTIALS_FILE_ENV: str(path), "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")})("config", "show")
    assert "HF_TOKEN" not in os.environ
    assert active_masker() is None


def test_cli_main_in_a_real_process_runs_the_start_function(tmp_path: Path) -> None:
    path = write_credentials(tmp_path / "credentials.env", f"HF_TOKN={VALUE}\n")  # an unknown name on line 1
    env = {**_clean_env(), CREDENTIALS_FILE_ENV: str(path), "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    done = subprocess.run(
        [sys.executable, "-m", "lakehouse.cli", "config", "show"], capture_output=True, text=True, env=env, timeout=120
    )
    assert done.returncode == 2
    lines = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
    assert any(line.get("status") == "error" and "line 1" in line.get("message", "") for line in lines), done.stdout
    assert VALUE not in done.stdout + done.stderr


def test_web_main_runs_the_start_function_before_serve(monkeypatch: pytest.MonkeyPatch) -> None:
    import lakehouse.web.__main__ as web_main

    calls: list[str] = []

    def started(env: Any = None) -> StartResult:
        calls.append("start")
        return StartResult(limit=None, credentials=LoadedCredentials(None, {}, frozenset(), ()))

    monkeypatch.setattr(web_main, "start_process", started)
    monkeypatch.setattr(web_main, "serve", lambda: calls.append("serve"))
    web_main.main()
    assert calls == ["start", "serve"]


def test_windows_task_entry_applies_its_env_then_starts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str | None] = []

    def started(env: Any = None) -> StartResult:
        seen.append(os.environ.get(CREDENTIALS_FILE_ENV))
        return StartResult(limit=None, credentials=LoadedCredentials(None, {}, frozenset(), ()))

    monkeypatch.setattr(cli, "start_process", started)
    monkeypatch.setenv(CREDENTIALS_FILE_ENV, "before")  # restored at teardown; the entry overwrites it
    monkeypatch.setenv("LAKEHOUSE_CONFIG_DIR", str(tmp_path / "config"))
    target = str(tmp_path / "credentials.env")
    windows.main(["--env", f"{CREDENTIALS_FILE_ENV}={target}", "--", "config", "show"])
    assert seen == [target]


def test_check_hf_token_runs_the_start_function(monkeypatch: pytest.MonkeyPatch) -> None:
    check_hf_token: Any = load_script("check_hf_token")
    calls: list[str] = []

    def started(env: Any = None) -> StartResult:
        calls.append("start")
        return StartResult(limit=None, credentials=LoadedCredentials(None, {}, frozenset(), ()))

    monkeypatch.setattr(check_hf_token, "start_process", started)
    monkeypatch.setattr(sys, "argv", ["check_hf_token.py", "--help"])
    with pytest.raises(SystemExit):
        check_hf_token.main()
    assert calls == ["start"]


def test_lake_root_hint_reads_a_local_env_root_and_never_an_hf_one(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    assert lake_root_hint({"LAKEHOUSE_LAKE_ROOT": str(lake), "LAKEHOUSE_RESTRICTED_ROOT": str(tmp_path / "r")}) == lake
    hf = {"LAKEHOUSE_LAKE_ROOT": "hf://buckets/o/lake", "LAKEHOUSE_RESTRICTED_ROOT": "hf://buckets/o/restricted"}
    assert lake_root_hint(hf) is None
    assert lake_root_hint({"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "no-bootstrap")}) is None


def test_credentials_example_names_every_registry_name_with_an_empty_value_and_a_comment() -> None:
    lines = (V2 / "deploy" / "credentials.example").read_text(encoding="utf-8").splitlines()
    names: list[str] = []
    for index, line in enumerate(lines):
        match = re.fullmatch(r"([A-Z][A-Z0-9_]*)=", line)
        if match:
            names.append(match.group(1))
            assert index > 0 and lines[index - 1].startswith("#"), f"{line} has no comment line above it"
        else:
            assert not line or line.startswith("#"), f"not a comment, a blank or NAME=: {line!r}"
    assert sorted(names) == sorted(SECRET_REGISTRY)


def test_the_old_secrets_template_is_gone() -> None:
    assert not (V2 / "deploy" / "lakehouse.env.example").exists()  # one template: credentials.example (spec §4.1)
