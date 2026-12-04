"""The install manifest and `lakehouse init` (local-install spec §9; plan Task 8).

The breaks these catch: a manifest that does not read back what was written, or that holds a secret name; an `init`
that records a tool by a bare name (a task and an SSH command have the minimal PATH, so a bare `uv` is not found
there); an `init` over SSH that cannot take the tools' paths; an `init` that guesses on when it finds no tool; and an
`init` on an existing lake that changes a lake file.
"""

from __future__ import annotations

import hashlib
import io
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest
from clikit import Cli
from credkit import write_credentials
from pydantic import ValidationError

import lakehouse.cli as cli_module
from lakehouse.credentials import CREDENTIALS_FILE_ENV
from lakehouse.install.manifest import InstallManifest, manifest_path, read_manifest, write_manifest

ABSOLUTE = Path(sys.executable).parent  # an absolute folder on every OS


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config"), "LAKEHOUSE_CACHE_DIR": str(tmp_path / "cache")}


def _manifest(**changes: object) -> InstallManifest:
    fields: dict[str, object] = {
        "kind": "local",
        "install_root": str(ABSOLUTE / "install"),
        "lake_root": str(ABSOLUTE / "install" / "lake"),
        "restricted_root": str(ABSOLUTE / "install" / "lake-restricted"),
        "mode": "system",
        "run_as": "ops",
        "environment": {"TMPDIR": str(ABSOLUTE / "tmp")},
        "credentials_file": None,
        "log_dir": str(ABSOLUTE / "install" / "logs"),
        "app_port": 7860,
        "app_origins": ["http://192.0.2.10:7860"],
        "tools": {"uv": str(ABSOLUTE / "uv"), "git": str(ABSOLUTE / "git")},
        "updated_at": datetime(2026, 12, 1, 9, 0, tzinfo=UTC),
        **changes,
    }
    return InstallManifest.model_validate(fields)


def _found_nothing(name: str) -> str | None:
    """The minimal PATH of a scheduled task or an SSH command: no tool is found on it."""
    return None


def _hashes(*folders: Path) -> dict[str, str]:
    return {
        str(path): hashlib.sha256(path.read_bytes()).hexdigest()
        for folder in folders
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }


def test_manifest_round_trips_and_refuses_secret_names(tmp_path: Path) -> None:
    path = tmp_path / "config" / "install.json"
    manifest = _manifest()
    write_manifest(path, manifest)
    assert read_manifest(path) == manifest
    assert read_manifest(tmp_path / "absent.json") is None
    for name in ("HF_TOKEN", "FOO_SECRET"):
        with pytest.raises(ValidationError, match=name):
            _manifest(environment={name: "x"})


def test_init_records_the_absolute_tool_paths(tmp_path: Path, env: dict[str, str]) -> None:
    code, [line] = Cli(env)("init", "--lake", str(tmp_path / "lake"))  # the kit's `which` finds both tools
    manifest = read_manifest(manifest_path(env))
    assert code == 0 and manifest is not None and line["manifest"] == str(manifest_path(env))
    assert set(manifest.tools) == {"uv", "git"}
    assert all(Path(found).is_absolute() for found in manifest.tools.values())
    assert (manifest.lake_root, manifest.install_root) == (str(tmp_path / "lake"), str(tmp_path))
    assert line["tools"] == manifest.tools  # the operator sees which uv and git the tasks will run (owner decision O13)


def test_the_cli_lookup_never_takes_a_tool_from_the_current_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`init` without --tool finds the tools on this process's PATH. Windows searches the current folder first for a
    bare name (unless NoDefaultCurrentDirectoryInExePath is set), so a uv.exe there hid the real uv and stopped init
    with a relative path (owner decision O13; the security review of PR #676)."""
    name = "uv.exe" if sys.platform == "win32" else "uv"
    for folder in (tmp_path / "here", tmp_path / "real"):
        folder.mkdir()
        (folder / name).write_bytes(b"")
        (folder / name).chmod(0o755)
    monkeypatch.chdir(tmp_path / "here")
    monkeypatch.setenv("PATH", str(tmp_path / "real"))
    monkeypatch.setenv("PATHEXT", ".COM;.EXE")
    monkeypatch.delenv("NoDefaultCurrentDirectoryInExePath", raising=False)
    which = cli_module.Deps(env={}, stdout=io.StringIO(), stdin=io.StringIO()).which  # the CLI's own lookup
    found = which("uv")
    assert found is not None and Path(found).is_absolute() and Path(found).samefile(tmp_path / "real" / name)


def test_init_takes_explicit_tool_paths_with_a_minimal_path(tmp_path: Path, env: dict[str, str]) -> None:
    uv, git = str(ABSOLUTE / "bin" / "uv"), str(ABSOLUTE / "usr" / "git")
    cli = Cli(env, which=_found_nothing)
    code, _ = cli("init", "--lake", str(tmp_path / "lake"), "--tool", f"uv={uv}", "--tool", f"git={git}")
    manifest = read_manifest(manifest_path(env))
    assert code == 0 and manifest is not None and manifest.tools == {"uv": uv, "git": git}


def test_init_without_a_findable_tool_stops_with_the_fix(tmp_path: Path, env: dict[str, str]) -> None:
    code, [line] = Cli(env, which=_found_nothing)("init", "--lake", str(tmp_path / "lake"))
    assert (code, line["status"]) == (2, "error")
    assert "--tool uv=<absolute path>" in line["message"]
    assert not manifest_path(env).exists() and not (tmp_path / "lake").exists()  # it stopped before any write


def test_a_tool_path_that_is_not_absolute_is_refused(tmp_path: Path, env: dict[str, str]) -> None:
    code, [line] = Cli(env)("init", "--lake", str(tmp_path / "lake"), "--tool", "uv=uv")
    assert (code, line["status"]) == (2, "error") and "not absolute" in line["message"]


@pytest.mark.parametrize(
    "tools",
    [
        {"uv": "/Volumes/Development/lakehouse/bin/uv", "git": "/usr/bin/git"},
        {"uv": r"C:\tools\uv.exe", "git": r"C:\Program Files\Git\cmd\git.exe"},
    ],
)
def test_a_tool_path_of_the_install_s_own_os_is_absolute_on_any_workstation(tools: dict[str, str]) -> None:
    """The deploy reads the install's manifest on the workstation, which can run another OS (Task 20: Windows read the
    Mac's `/Volumes/...` path as not absolute, and the first Mac deploy stopped). A path counts as absolute when it is
    absolute on POSIX or on Windows; a bare name still does not."""
    assert _manifest(tools=tools).tools == tools
    with pytest.raises(ValidationError, match="not absolute"):
        _manifest(tools={**tools, "uv": "uv"})


def test_init_refuses_a_tool_path_that_is_absolute_only_on_another_os(tmp_path: Path, env: dict[str, str]) -> None:
    """The writer checks the path on its own OS (reviews R3-C01, A11). The manifest's reader accepts either form,
    because a workstation of another OS reads it, but `init` writes for the OS that it runs on."""
    other = "/usr/bin/git" if sys.platform == "win32" else r"C:\tools\git.exe"
    code, [line] = Cli(env)("init", "--lake", str(tmp_path / "lake"), "--tool", f"git={other}")
    assert (code, line["status"]) == (2, "error") and "not absolute" in line["message"]
    assert not manifest_path(env).exists()


def test_init_again_keeps_the_credentials_file_of_the_manifest(tmp_path: Path, env: dict[str, str]) -> None:
    """`init` on an install, in a shell that does not name the credentials file, keeps the manifest's: the precedence
    of every field is the command line (here the shell's variable), then the existing manifest, then the default (plan
    Task 8 ruling 8a). The "Move a lake" recovery runs `init` again (review A, round 6)."""
    named = write_credentials(tmp_path / "secrets" / "operator.env", "")
    assert Cli({**env, CREDENTIALS_FILE_ENV: str(named)})("init", "--lake", str(tmp_path / "lake"))[0] == 0
    assert Cli(env)("init", "--lake", str(tmp_path / "lake"))[0] == 0
    manifest = read_manifest(manifest_path(env))
    assert manifest is not None and manifest.credentials_file == str(named)


def test_init_on_an_existing_lake_writes_only_the_manifest(tmp_path: Path, env: dict[str, str]) -> None:
    lake = tmp_path / "lake"
    assert Cli(env)("init", "--lake", str(lake))[0] == 0
    manifest_path(env).unlink()
    before = _hashes(lake, tmp_path / "lake-restricted")
    code, [line] = Cli(env)("init", "--lake", str(lake))
    assert (code, line["config"]) == (0, "kept")
    assert _hashes(lake, tmp_path / "lake-restricted") == before
    assert read_manifest(manifest_path(env)) is not None
