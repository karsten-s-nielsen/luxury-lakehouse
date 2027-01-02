"""The CLI (plan Task 26): every subcommand calls the services layer or the catalog functions, writes one JSON line
and exits 0 (ok), 1 (failed), 2 (usage, config or gating) or 3 (skipped: a run holds the lease).

The catalog functions and the run are fakes that record their call; the config, the decisions and the account go
through the real services on a lake that `lakehouse init` made. The two re-parse tests use a real local lake."""

from __future__ import annotations

import dataclasses
import json
import re
import shlex
import sys
import tomllib
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path
from typing import Any

import httpx2
import pytest
from clikit import Cli, FakeBackend, FakeHelperBackend, Recorder, backend_factory, refused_commands
from computekit import fake_bronze
from huggingface_hub.errors import HfHubHTTPError
from lakekit import LakeKit
from ledgerkit import http_error
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings, with_entry

from lakehouse import cli
from lakehouse.card_rows import CardRowBuffer
from lakehouse.catalog.cleanup import CleanupPreview, CleanupReport
from lakehouse.catalog.restore import RestoreRecord
from lakehouse.catalog.verify import VerifyReport
from lakehouse.catalog.working import VersionInfo
from lakehouse.compute.registry import DEFAULT_COMPUTE_STEPS
from lakehouse.config.model import DelegateConfig, DelegateHfConfig, load_defaults
from lakehouse.config.store import CONFIG_KEY
from lakehouse.errors import ConflictError, GuardStopError, LeaseMarkerError, NoAnswerError
from lakehouse.ids.keys import match_key
from lakehouse.install.manifest import InstallManifest, TaskRecord, manifest_path, read_manifest, write_manifest
from lakehouse.limits import OpenFileLimit
from lakehouse.resolve.decisions import DecisionStore, MustLink
from lakehouse.resolve.model import RecordRef
from lakehouse.runs.run import RunCounts, RunError, RunResult, reparse_matches, run_ingestion
from lakehouse.schedule.roothelper import SystemApply, setup_hint
from lakehouse.services.account import AccountService
from lakehouse.services.settings import SettingsService
from lakehouse.storage.base import Storage
from lakehouse.storage.keys import CanonicalKey
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, default_bootstrap_file, resolve_roots

PASSWORD = "correct horse battery staple"  # noqa: S105 - a test value  # pragma: allowlist secret


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    """A home of the test's own: a default path (the credentials file) never names the operator's (the Mac has one)."""
    return {
        "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config"),
        "LAKEHOUSE_CACHE_DIR": str(tmp_path / "cache"),
        "USERNAME": "ops",
        "HOME": str(tmp_path / "home"),
        "APPDATA": str(tmp_path / "appdata"),
    }


def _init(env: Mapping[str, str], lake: Path) -> None:
    code, [line] = Cli(env)("init", "--lake", str(lake))
    assert (code, line["status"]) == (0, "ok")


def _storage(lake: Path) -> LocalStorage:
    resolved = resolve_roots(cli_lake=str(lake), cli_restricted=None, env={}, bootstrap_file=lake / "none.json")
    return LocalStorage(resolved.roots)


def _settings(lake: Path) -> SettingsService:
    resolved = resolve_roots(cli_lake=str(lake), cli_restricted=None, env={}, bootstrap_file=lake / "none.json")
    return SettingsService(LocalStorage(resolved.roots), resolved)


# --- init and the roots ---------------------------------------------------------------------------------------------


def test_init_writes_bootstrap(tmp_path: Path, env: dict[str, str]) -> None:
    lake = tmp_path / "My Lake"
    code, [line] = Cli(env)("init", "--lake", str(lake))
    assert (code, line["command"], line["status"], line["config_version"]) == (0, "init", "ok", 1)
    restricted = tmp_path / "My Lake-restricted"
    assert lake.is_dir() and restricted.is_dir()
    resolved = resolve_roots(cli_lake=None, cli_restricted=None, env={}, bootstrap_file=default_bootstrap_file(env))
    assert (resolved.source, resolved.roots.lake.local_path, resolved.roots.restricted.local_path) == (
        "bootstrap",
        lake,
        restricted,
    )
    assert _settings(lake).load() == (load_defaults("laptop"), 1)
    code, [again] = Cli(env)("init", "--lake", str(lake), "--profile", "staging")
    assert (code, again["config_version"], again["config"]) == (0, 1, "kept")  # an existing config stays
    assert _settings(lake).load()[0] == load_defaults("laptop")


def test_init_profile_and_usage(tmp_path: Path, env: dict[str, str]) -> None:
    code, _ = Cli(env)("init", "--lake", str(tmp_path / "s"), "--profile", "staging")
    assert code == 0 and _settings(tmp_path / "s").load()[0] == load_defaults("staging")
    assert Cli(env)("init", "--lake", str(tmp_path / "h"), "--profile", "hf")[0] == 2  # HF buckets are the owner's
    assert Cli(env)("init")[0] == 2
    assert not (tmp_path / "h").exists()


_HF_ROOTS = ("--lake", "hf://buckets/ns/lake", "--restricted", "hf://buckets/ns/lake-restricted")


def _hf_cli(tmp_path: Path, env: dict[str, str]) -> tuple[Cli, list[ResolvedRoots]]:
    """A CLI whose `open_storage` serves the owner's EXISTING buckets from a local stand-in, and whose `init_lake`
    (the root creator) must never run for HF roots."""
    stand_in = tmp_path / "buckets"
    (stand_in / "lake").mkdir(parents=True)
    (stand_in / "restricted").mkdir(parents=True)
    opened: list[ResolvedRoots] = []

    def open_storage(resolved: ResolvedRoots, env: Mapping[str, str]) -> Storage:
        opened.append(resolved)
        lake, restricted = str(stand_in / "lake"), str(stand_in / "restricted")
        local = resolve_roots(cli_lake=lake, cli_restricted=restricted, env={}, bootstrap_file=stand_in)
        return LocalStorage(local.roots)

    def init_lake(*_: Any, **__: Any) -> Storage:
        raise AssertionError("init created roots for an HF lake (the owner creates the buckets)")

    hf = {**env, "HF_TOKEN": "hf_not_a_real_token"}
    return Cli(hf, open_storage=open_storage, init_lake=init_lake), opened


def test_init_saves_the_hf_defaults_on_existing_buckets(tmp_path: Path, env: dict[str, str]) -> None:
    # ADR-018 clean slate (owner 2026-11-06): an emptied HF lake gets its first config from `init --profile hf`. The
    # owner creates the buckets; init opens them (the token and the lease ledger are checked by `open_storage`), saves
    # the hf defaults, creates no root and writes no bootstrap file on the operator's machine.
    c, opened = _hf_cli(tmp_path, env)
    code, [line] = c("init", *_HF_ROOTS, "--profile", "hf")
    assert (code, line["status"], line["config"], line["config_version"]) == (0, "ok", "saved", 1)
    assert line["profile"] == "hf"
    assert [r.roots.lake.hf_bucket for r in opened] == ["ns/lake"]
    assert line["bootstrap_file"] is None and not default_bootstrap_file(env).exists()
    assert "warning" not in line  # the local-encryption warning is for local lakes only
    stored = LocalStorage(
        resolve_roots(
            cli_lake=str(tmp_path / "buckets" / "lake"),
            cli_restricted=str(tmp_path / "buckets" / "restricted"),
            env={},
            bootstrap_file=tmp_path / "none.json",
        ).roots
    )
    assert SettingsService(stored, opened[0]).load() == (load_defaults("hf"), 1)
    code, [again] = c("init", *_HF_ROOTS, "--profile", "hf")
    assert (code, again["config"], again["config_version"]) == (0, "kept", 1)  # an existing config is never overwritten


def test_init_profile_must_match_the_roots(tmp_path: Path, env: dict[str, str]) -> None:
    c, opened = _hf_cli(tmp_path, env)
    for profile in ("laptop", "staging"):
        code, [line] = c("init", *_HF_ROOTS, "--profile", profile)
        assert (code, line["status"]) == (2, "error") and "--profile hf" in line["message"], profile
    assert opened == []  # refused before the lake is opened


def test_global_root_flags_override_env(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "a")
    _init(env, tmp_path / "b")  # the bootstrap file now names b
    seen: list[Path | None] = []

    def verify(storage: Storage) -> VerifyReport:
        seen.append(storage.roots.lake.local_path)
        return VerifyReport(1, 0, 1, [])

    c = Cli({**env, "LAKEHOUSE_LAKE_ROOT": str(tmp_path / "a")}, verify=verify)
    assert c("verify")[0] == 0  # the environment beats the bootstrap file
    assert c("--lake", str(tmp_path / "b"), "verify")[0] == 0  # the flag beats the environment
    assert seen == [tmp_path / "a", tmp_path / "b"]
    code, [line] = c("--restricted", str(tmp_path / "x"), "verify")
    assert (code, line["status"]) == (2, "error") and "--lake" in line["message"]
    code, [line] = Cli(env)("--lake", str(tmp_path / "missing"), "verify")
    assert code == 2 and "does not exist" in line["message"]


# --- run, verify, restore, relocate, sweep ---------------------------------------------------------------------------


def test_run_builds_the_run_from_the_saved_config(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    run = Recorder(RunResult("run-1", "ok", RunCounts(added=2), []))
    adapters = Recorder({"idsse_public": "an adapter"})
    parsers = {"idsse": "a parser"}
    code, [line] = Cli(env, run=run, adapters=adapters, parsers=lambda: parsers)("run", "--trigger", "schedule")
    assert code == 0
    assert (line["command"], line["status"], line["run_id"], line["counts"]["added"]) == ("run", "ok", "run-1", 2)
    [call] = run.calls
    assert (call["trigger"], call["settings"], call["adapters"], call["parsers"]) == (
        "schedule",
        load_defaults("laptop"),
        {"idsse_public": "an adapter"},
        parsers,
    )
    assert call["storage"].roots.lake.local_path == tmp_path / "lake"
    assert call["compute"] == DEFAULT_COMPUTE_STEPS  # a CLI run executes the calc layer (spec D9)
    assert isinstance(call["card_rows"], CardRowBuffer)  # the run stores the card rows of its spans (spec B7)
    assert call["write_failures"]() == {}  # and it asks which per-run object could not be written (spec B9)
    assert adapters.calls[0]["args"] == (load_defaults("laptop"),)
    assert Cli(env, run=run, adapters=adapters, parsers=dict)("run")[0] == 0
    assert run.calls[-1]["trigger"] == "cli"


def test_run_and_reparse_give_the_delegation_of_the_deps(tmp_path: Path, env: dict[str, str]) -> None:
    """Delegation plan decision 29: `lakehouse run` and `lakehouse reparse` give the run the delegation object of
    `Deps.open_delegation`, which gets the saved config, the storage and the environment. With `delegate.mode: off`,
    the default, the real function gives None."""
    _init(env, tmp_path / "lake")
    result = RunResult("run-1", "ok", RunCounts(), [])
    run, reparse = Recorder(result), Recorder(result)
    c = Cli(env, run=run, reparse=reparse, adapters=Recorder({}), parsers=dict)
    assert (c("run")[0], c("reparse", "--all")[0]) == (0, 0)
    assert run.calls[0]["delegation"] is None
    assert reparse.calls[0]["delegation"] is None
    made = object()
    opener = Recorder(made)
    c = Cli(env, run=run, reparse=reparse, adapters=Recorder({}), parsers=dict, open_delegation=opener)
    assert (c("run")[0], c("reparse", "--all")[0]) == (0, 0)
    assert run.calls[1]["delegation"] is made
    assert reparse.calls[1]["delegation"] is made
    assert len(opener.calls) == 2
    for call, given in zip(opener.calls, (run.calls[1], reparse.calls[1]), strict=True):
        settings, storage, call_env = call["args"]
        assert settings == load_defaults("laptop")
        assert storage is given["storage"]
        assert call_env is given["env"]


@pytest.mark.parametrize(("status", "exit_code"), [("failed", 1), ("skipped", 3)])
def test_run_exit_codes(tmp_path: Path, env: dict[str, str], status: str, exit_code: int) -> None:
    _init(env, tmp_path / "lake")
    errors = [RunError("idsse_public", "J03WPY", "unmapped_field", "a field")] if status == "failed" else []
    run = Recorder(RunResult("run-2", status, RunCounts(failed=len(errors)), errors))  # type: ignore[arg-type]
    code, [line] = Cli(env, run=run, adapters=Recorder({}), parsers=dict)("run")
    assert (code, line["status"]) == (exit_code, status)
    assert [e["kind"] for e in line["errors"]] == [e.kind for e in errors]


def test_cli_run_exits_1_on_failed_marker_store(tmp_path: Path, env: dict[str, str]) -> None:
    """A failed run-anchor or marker store (T3 spec D5) reaches the generic `LakehouseError` branch: exit 1."""
    _init(env, tmp_path / "lake")
    message = "lease generation 1 could not store its run anchor or acquisition marker: OSError: disk full"

    def failing(**kwargs: Any) -> RunResult:
        raise LeaseMarkerError(message)

    code, [line] = Cli(env, run=failing, adapters=Recorder({}), parsers=dict)("run")
    assert (code, line["command"], line["status"], line["message"]) == (1, "run", "failed", message)


def test_verify_reports_problems(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    clean = Cli(env, verify=Recorder(VerifyReport(3, 40, 3, [])))
    code, [line] = clean("verify")
    assert (code, line["versions"], line["files"], line["current_seq"], line["problems"]) == (0, 3, 40, 3, [])
    broken = Cli(env, verify=Recorder(VerifyReport(3, 40, 3, ["version 2: the file lake:data/x is missing"])))
    code, [line] = broken("verify")
    assert (code, line["status"], line["problems"]) == (1, "failed", ["version 2: the file lake:data/x is missing"])


def test_restore(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    restore = Recorder(RestoreRecord("ops", NOW, 2, 4, [3], 1))
    code, [line] = Cli(env, restore=restore)("restore", "--to", "2")
    assert (code, line["restored_seq"], line["new_seq"], line["dropped_seqs"]) == (0, 2, 4, [3])
    [call] = restore.calls
    assert (call["target_seq"], call["operator"], call["settings"]) == (2, "ops", load_defaults("laptop"))
    assert Cli(env, restore=restore)("--operator", "karsten", "restore", "--to", "1")[0] == 0
    assert restore.calls[-1]["operator"] == "karsten"
    assert Cli(env, restore=restore)("restore")[0] == 2


def _version(seq: int) -> VersionInfo:
    key = CanonicalKey("lake", f"catalog/versions/{seq:012d}.ducklake")
    return VersionInfo(seq=seq, kind="run_end", key=key, sha256="0" * 64, size=1, published_at=NOW)


def test_relocate_moves_the_bootstrap(tmp_path: Path, env: dict[str, str]) -> None:
    old, new = tmp_path / "old", tmp_path / "new"
    _init(env, old)
    old.rename(new)
    (tmp_path / "old-restricted").rename(tmp_path / "new-restricted")
    relocate = Recorder(_version(7))
    code, [line] = Cli(env, relocate=relocate)("relocate", "--from", str(old), "--to", str(new))
    assert (code, line["seq"], line["bootstrap"]) == (0, 7, "updated")
    [call] = relocate.calls
    assert (call["old_roots"].lake.local_path, call["old_roots"].restricted.local_path) == (
        old,
        tmp_path / "old-restricted",
    )
    assert (call["new_roots"].lake.local_path, call["new_roots"].restricted.local_path) == (
        new,
        tmp_path / "new-restricted",
    )
    assert call["args"][0].roots == call["new_roots"]  # the storage is opened on the new roots
    resolved = resolve_roots(cli_lake=None, cli_restricted=None, env={}, bootstrap_file=default_bootstrap_file(env))
    assert resolved.roots.lake.local_path == new
    assert Cli(env, relocate=relocate)("--lake", str(new), "relocate", "--from", str(old), "--to", str(new))[0] == 2


def _moved_install(tmp_path: Path, env: Mapping[str, str], *, other_roots: bool = False) -> InstallManifest:
    """An install at `old` with its schedule and service installed, then the lake and its restricted folder moved to
    `new`. With `other_roots`, the manifest names roots that are not the old ones."""
    _init(env, tmp_path / "old")
    manifest = read_manifest(manifest_path(env))
    assert manifest is not None
    installed = TaskRecord(backend="test", label="test", digest="0")
    update: dict[str, object] = {"schedule": installed, "service": installed}
    if other_roots:
        update |= {"lake_root": str(tmp_path / "other"), "restricted_root": str(tmp_path / "other-restricted")}
    manifest = manifest.model_copy(update=update)
    write_manifest(manifest_path(env), manifest)
    (tmp_path / "old").rename(tmp_path / "new")
    (tmp_path / "old-restricted").rename(tmp_path / "new-restricted")
    return manifest


def test_relocate_keeps_the_install_manifest_in_step(tmp_path: Path, env: dict[str, str]) -> None:
    """Every task of a local install takes its roots from the install manifest (local-install spec §7, §9), so relocate
    rewrites them with the bootstrap file and names the commands that render the installed task files again (owner
    decision O9). Before it, a moved install kept the old roots, and `doctor` asked for a relocate again."""
    _moved_install(tmp_path, env)
    old, new = tmp_path / "old", tmp_path / "new"
    code, [line] = Cli(env, relocate=Recorder(_version(7)))("relocate", "--from", str(old), "--to", str(new))
    moved = read_manifest(manifest_path(env))
    assert moved is not None and (code, line["bootstrap"], line["manifest"]) == (0, "updated", "updated")
    assert (moved.lake_root, moved.restricted_root) == (str(new), str(tmp_path / "new-restricted"))
    for command in ("lakehouse schedule install", "lakehouse service install", "lakehouse doctor"):
        assert command in line["message"]
    assert refused_commands(line["message"]) == []


def test_relocate_without_the_install_config_folder_names_the_init_that_records_the_new_roots(
    tmp_path: Path, env: dict[str, str]
) -> None:
    """In a shell without the install's `LAKEHOUSE_CONFIG_DIR`, relocate finds neither the bootstrap file nor the
    manifest (review A15). The catalog moved and nothing records the new roots, and a second relocate is refused (its
    old roots no longer match), so the message names the config folder and the `init` that records them."""
    _moved_install(tmp_path, env)
    elsewhere = {**env, "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "another-config")}
    old, new = tmp_path / "old", tmp_path / "new"
    code, [line] = Cli(elsewhere, relocate=Recorder(_version(7)))("relocate", "--from", str(old), "--to", str(new))
    assert (code, line["bootstrap"], line["manifest"]) == (0, "unchanged", "absent")
    assert "LAKEHOUSE_CONFIG_DIR" in line["message"] and f"lakehouse init --lake {new}" in line["message"]
    assert refused_commands(line["message"]) == []


def test_relocate_from_the_config_folder_of_another_lake_names_the_init_too(
    tmp_path: Path, env: dict[str, str]
) -> None:
    """A config folder whose bootstrap file and manifest belong to another lake records nothing of this one either
    (review R6-C01: the message was only for a folder without a manifest)."""
    _moved_install(tmp_path, env)
    elsewhere = {**env, "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "another-config")}
    _init(elsewhere, tmp_path / "laptop-lake")
    old, new = tmp_path / "old", tmp_path / "new"
    code, [line] = Cli(elsewhere, relocate=Recorder(_version(7)))("relocate", "--from", str(old), "--to", str(new))
    assert (code, line["bootstrap"], line["manifest"]) == (0, "unchanged", "unchanged")
    assert "LAKEHOUSE_CONFIG_DIR" in line["message"] and refused_commands(line["message"]) == []


def _shell_words(line: str) -> list[str]:
    """The words of a command line as this machine's shell reads them (for paths without quotes in them)."""
    if sys.platform == "win32":
        return [quoted or plain for quoted, plain in re.findall(r'"([^"]*)"|(\S+)', line)]
    return shlex.split(line)


def test_relocate_prints_an_init_that_the_shell_reads_back_with_a_root_that_has_a_space(
    tmp_path: Path, env: dict[str, str]
) -> None:
    """Each root of the printed `init` is one word for this machine's shell (review R6-C02: a root with a space printed
    as two words, and `init` refused the rest)."""
    base = tmp_path / "with space"
    base.mkdir()
    _moved_install(base, env)
    elsewhere = {**env, "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "another-config")}
    old, new = base / "old", base / "new"
    code, [line] = Cli(elsewhere, relocate=Recorder(_version(7)))("relocate", "--from", str(old), "--to", str(new))
    command = line["message"].split(" and run ", 1)[1].split(" (deploy.md", 1)[0]
    assert code == 0 and _shell_words(command) == [
        "lakehouse",
        "init",
        "--lake",
        str(new),
        "--restricted",
        str(base / "new-restricted"),
    ]


def test_relocate_leaves_a_manifest_that_names_other_roots(tmp_path: Path, env: dict[str, str]) -> None:
    """A manifest that does not name the old roots is not the record of this lake: relocate leaves it as it is."""
    manifest = _moved_install(tmp_path, env, other_roots=True)
    old, new = tmp_path / "old", tmp_path / "new"
    code, [line] = Cli(env, relocate=Recorder(_version(7)))("relocate", "--from", str(old), "--to", str(new))
    assert (code, line["manifest"]) == (0, "unchanged") and "message" not in line
    assert read_manifest(manifest_path(env)) == manifest


def test_reparse_targets(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    reparse = Recorder(RunResult("run-3", "ok", RunCounts(changed=1), []))
    c = Cli(env, reparse=reparse, parsers=dict)
    assert c("reparse", "--match", "idsse:J03WPY")[0] == 0
    assert c("reparse", "--all")[0] == 0
    assert [call["target"] for call in reparse.calls] == [("idsse", "J03WPY"), "all"]
    assert all(call["compute"] == DEFAULT_COMPUTE_STEPS for call in reparse.calls)  # reparse runs the calc layer too
    assert all(isinstance(call["card_rows"], CardRowBuffer) for call in reparse.calls)
    assert all(call["write_failures"]() == {} for call in reparse.calls)
    for bad in (["reparse"], ["reparse", "--match", "J03WPY"], ["reparse", "--match", "nobody:1"]):
        assert c(*bad)[0] == 2
    assert len(reparse.calls) == 2


def test_sweep_needs_allow_large(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    orphan = CanonicalKey("lake", "data/bronze/x/900-v1-a.parquet")
    sweep = Recorder(
        CleanupReport(expired_snapshots=0, pruned_versions=[], ducklake_deleted=[], swept=[orphan], moved_not_found=[])
    )
    code, [line] = Cli(env, sweep=sweep)("sweep")
    assert code == 2 and "--allow-large" in line["message"] and sweep.calls == []
    code, [line] = Cli(env, sweep=sweep)("sweep", "--allow-large")
    assert (code, line["swept"]) == (0, ["lake:data/bronze/x/900-v1-a.parquet"])
    assert sweep.calls[0]["settings"] == load_defaults("laptop")
    assert sweep.calls[0]["expected"] is None


def _preview() -> CleanupPreview:
    return CleanupPreview(
        pruned_versions=[3],
        ducklake_listed=[CanonicalKey("lake", "data/ops/ops_runs/a.parquet")],
        doomed=[CanonicalKey("lake", "data/bronze/x/900-v1-a.parquet"), CanonicalKey("restricted", "data/r/b.parquet")],
        exempted=1,
        counted=1,
        objects_listed=40,
        max_fraction=0.1,
    )


def test_cli_sweep_dry_run_writes_the_list(tmp_path: Path, env: dict[str, str]) -> None:
    """`sweep --dry-run` (T12 plan Task 5 Step 3): no `--allow-large`, no sweep; it prints the counts and every key
    and writes the keys to the list file, one per line, for `--expect`."""
    _init(env, tmp_path / "lake")
    preview, sweep = Recorder(_preview()), Recorder(None)
    listed = tmp_path / "doomed.txt"
    code, [line] = Cli(env, sweep=sweep, sweep_preview=preview)("sweep", "--dry-run", "--list-file", str(listed))
    keys = [str(key) for key in _preview().keys()]
    assert (code, line["command"], line["status"], line["dry_run"]) == (0, "sweep", "ok", True)
    assert (line["doomed"], line["exempted"], line["counted"], line["objects_listed"]) == (2, 1, 1, 40)
    assert (line["pruned_versions"], line["ducklake_listed"], line["over_guard"]) == ([3], 1, False)
    assert (line["keys"], line["list_file"]) == (keys, str(listed))
    assert listed.read_bytes() == ("\n".join(keys) + "\n").encode()
    assert sweep.calls == [] and preview.calls[0]["settings"] == load_defaults("laptop")
    code, [line] = Cli(env, sweep=sweep, sweep_preview=Recorder(_preview()))("sweep", "--dry-run")
    assert (code, line["list_file"], line["keys"]) == (0, None, keys)  # the list file is optional


def test_cli_sweep_dry_run_flags_the_guard(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    over = dataclasses.replace(_preview(), counted=5)  # 5 > 0.1 x 40
    code, [line] = Cli(env, sweep_preview=Recorder(over))("sweep", "--dry-run")
    assert (code, line["over_guard"]) == (0, True)


def test_cli_sweep_expect_passes_the_list(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    listed = tmp_path / "doomed.txt"
    listed.write_bytes(b"lake:data/bronze/x/900-v1-a.parquet\n\nrestricted:data/r/b.parquet\n")
    sweep = Recorder(CleanupReport(0, [], [], [], []))
    code, _ = Cli(env, sweep=sweep)("sweep", "--allow-large", "--expect", str(listed))
    assert code == 0
    assert sweep.calls[0]["expected"] == frozenset(
        {CanonicalKey("lake", "data/bronze/x/900-v1-a.parquet"), CanonicalKey("restricted", "data/r/b.parquet")}
    )


def test_cli_sweep_unexpected_key_fails(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    listed = tmp_path / "doomed.txt"
    listed.write_bytes(b"lake:data/bronze/x/900-v1-a.parquet\n")

    def refuses(*args: Any, **kwargs: Any) -> CleanupReport:
        raise GuardStopError("the cleanup would delete 1 objects outside the expected list (lake:x); nothing deleted")

    code, [line] = Cli(env, sweep=refuses)("sweep", "--allow-large", "--expect", str(listed))
    assert (code, line["status"]) == (1, "failed") and "outside the expected list" in line["message"]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["sweep", "--expect", "x.txt"], "--expect"),
        (["sweep", "--dry-run", "--allow-large"], "--dry-run"),
        (["sweep", "--dry-run", "--expect", "x.txt"], "--dry-run"),
        (["sweep", "--allow-large", "--list-file", "x.txt"], "--list-file"),
        (["sweep", "--allow-large", "--expect", "missing.txt"], "missing.txt"),
        (["sweep", "--allow-large", "--expect", "bad.txt"], "invalid canonical key"),
        (["sweep", "--allow-large", "--expect", "empty.txt"], "no key"),
    ],
)
def test_cli_sweep_flag_errors(tmp_path: Path, env: dict[str, str], argv: list[str], message: str) -> None:
    _init(env, tmp_path / "lake")
    (tmp_path / "bad.txt").write_bytes(b"data/bronze/no-root.parquet\n")
    (tmp_path / "empty.txt").write_bytes(b"\n")
    argv = [str(tmp_path / arg) if arg.endswith(".txt") else arg for arg in argv]
    sweep, preview = Recorder(None), Recorder(None)
    code, [line] = Cli(env, sweep=sweep, sweep_preview=preview)(*argv)
    assert (code, line["status"]) == (2, "error") and message in line["message"]
    assert sweep.calls == preview.calls == []


def test_hf_catalog_commands_need_gateway(env: dict[str, str]) -> None:
    hf = {
        **env,
        "LAKEHOUSE_LAKE_ROOT": "hf://buckets/ns/lake",
        "LAKEHOUSE_RESTRICTED_ROOT": "hf://buckets/ns/lake-restricted",
        "HF_TOKEN": "hf_not_a_real_token",
    }
    opened: list[ResolvedRoots] = []

    def open_storage(resolved: ResolvedRoots, env: Mapping[str, str]) -> Storage:
        opened.append(resolved)
        raise AssertionError("the command opened the lake")

    restore, relocate, sweep, preview = Recorder(None), Recorder(None), Recorder(None), Recorder(None)
    prove, purge = Recorder(0), Recorder(0)
    c = Cli(
        hf,
        open_storage=open_storage,
        restore=restore,
        relocate=relocate,
        sweep=sweep,
        sweep_preview=preview,
        prove=prove,
        purge=purge,
    )
    commands = (
        ["restore", "--to", "2"],
        [
            "relocate",
            "--from",
            "hf://buckets/ns/old",
            "--from-restricted",
            "hf://buckets/ns/old-restricted",
            "--to",
            "hf://buckets/ns/lake",
            "--to-restricted",
            "hf://buckets/ns/lake-restricted",
        ],
        ["sweep", "--allow-large"],
        ["sweep", "--dry-run"],  # it holds the lease and opens a working catalog like the sweep
        ["delegate", "prove", "--all", "--namespace", "owner", "--bucket", "staging"],  # the same two things
        ["delegate", "purge"],  # it holds the lease
        ["delegate", "purge", "--blocks"],
    )
    for argv in commands:
        code, [line] = c(*argv)
        assert (code, line["status"]) == (2, "error"), argv
        assert "HF Job" in line["message"] and "HF_S3_ACCESS_KEY_ID" in line["message"], argv
    assert opened == [] and restore.calls == relocate.calls == sweep.calls == preview.calls == []
    assert prove.calls == purge.calls == []


# --- delegate prove, delegate purge (delegation spec D19; delegation plan Task 12) -----------------------------------

#: A value for the option of each key of `delegate.hf` that is not the default of the key.
_HF_OPTIONS = {
    "namespace": "owner",
    "bucket": "lake-staging",
    "flavor": "cpu-basic",
    "max_jobs": "3",
    "account_jobs_cap": "9",
    "job_timeout_seconds": "1300",
    "scheduling_timeout_seconds": "61",
    "stage_seconds": "7",
    "api_outage_seconds": "31",
    "storage_limit_bytes": "12345",
    "layer_time_share": "0.25",
    "fanout_seconds": "99",
}
_TARGET = ("--namespace", "owner", "--bucket", "lake-staging")


def _option(key: str) -> str:
    return "--" + key.replace("_", "-")


def test_cli_delegate_options(tmp_path: Path, env: dict[str, str]) -> None:
    """Spec D19: each setting of the `delegate` block has an option of `prove` with the name of its key, and `prove`
    saves no setting. So a proof runs on a lake whose saved config has no `delegate` block."""
    lake = tmp_path / "lake"
    _init(env, lake)
    assert set(_HF_OPTIONS) == set(DelegateHfConfig.model_fields)  # a new key of the block needs its option
    saved = _storage(lake).get("lake", CONFIG_KEY)
    prove = Recorder(0)
    argv = [part for key, value in _HF_OPTIONS.items() for part in (_option(key), value)]
    code, lines = Cli(env, prove=prove)("delegate", "prove", "--sample", "--min-matches", "2", *argv)
    assert (code, lines) == (0, [])
    [call] = prove.calls
    storage, settings, config = call["args"]
    expected = DelegateConfig.model_validate({"mode": "hf", "min_matches": 2, "hf": _HF_OPTIONS})
    assert config == expected and config.hf != DelegateHfConfig(namespace="owner", bucket="lake-staging")
    assert all(getattr(config.hf, key) != getattr(DelegateHfConfig(), key) for key in _HF_OPTIONS)
    assert isinstance(storage, LocalStorage) and settings == load_defaults("laptop")
    assert (call["matches"], call["env"]) == ("sample", env)
    assert _storage(lake).get("lake", CONFIG_KEY) == saved  # the command saves no setting


@pytest.mark.parametrize(
    ("chosen", "matches"),
    [(["--sample"], "sample"), (["--all"], "all"), (["--match", "5"], [5]), (["--match", "7", "--match", "5"], [7, 5])],
)
def test_cli_prove_takes_one_choice_of_matches(
    tmp_path: Path, env: dict[str, str], chosen: list[str], matches: object
) -> None:
    _init(env, tmp_path / "lake")
    prove = Recorder(0)
    assert Cli(env, prove=prove)("delegate", "prove", *chosen, *_TARGET)[0] == 0
    assert prove.calls[0]["matches"] == matches


@pytest.mark.parametrize(
    "chosen", [[], ["--sample", "--all"], ["--match", "5", "--all"], ["--match", "5", "--sample"], ["--match", "x"]]
)
def test_cli_prove_with_no_choice_or_two_choices_of_matches_is_a_usage_error(
    tmp_path: Path, env: dict[str, str], chosen: list[str]
) -> None:
    _init(env, tmp_path / "lake")
    prove = Recorder(0)
    code, lines = Cli(env, prove=prove)("delegate", "prove", *chosen, *_TARGET)
    assert code == 2 and prove.calls == []
    assert all("--match" in line["message"] and "--sample" in line["message"] for line in lines)


def test_cli_prove_takes_the_saved_block_for_an_option_that_is_not_given(tmp_path: Path, env: dict[str, str]) -> None:
    """After the deploy the block is saved: a proof then needs no option, and an option still wins."""
    _init(env, tmp_path / "lake")
    c = Cli(env, prove=(prove := Recorder(0)))
    for key, value in (("namespace", "owner"), ("bucket", "lake-staging"), ("max_jobs", "5")):
        assert c("config", "set", f"delegate.hf.{key}", value)[0] == 0
    assert c("config", "set", "delegate.min_matches", "6")[0] == 0
    assert c("delegate", "prove", "--all", "--bucket", "another")[0] == 0
    config = prove.calls[0]["args"][2]
    assert (config.mode, config.min_matches) == ("hf", 6)  # the saved mode is `off`: a proof always uses the jobs
    assert (config.hf.namespace, config.hf.bucket, config.hf.max_jobs) == ("owner", "another", 5)


def test_cli_prove_needs_the_namespace_and_the_bucket(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    prove = Recorder(0)
    for given in ([], ["--namespace", "owner"], ["--bucket", "lake-staging"]):
        code, [line] = Cli(env, prove=prove)("delegate", "prove", "--all", *given)
        assert (code, line["status"]) == (2, "error"), given
        assert "--namespace" in line["message"] and "--bucket" in line["message"], given
    assert prove.calls == []


@pytest.mark.parametrize(
    "bad",
    [
        ["--max-jobs", "0"],
        ["--max-jobs", "many"],
        ["--flavor", "a-gpu"],
        ["--layer-time-share", "1.5"],
        ["--bucket", "owner/lake-staging"],
        ["--min-matches", "0"],
    ],
)
def test_cli_prove_refuses_a_value_that_the_block_refuses(tmp_path: Path, env: dict[str, str], bad: list[str]) -> None:
    _init(env, tmp_path / "lake")
    prove = Recorder(0)
    code, [line] = Cli(env, prove=prove)("delegate", "prove", "--all", *_TARGET, *bad)
    assert (code, line["status"], prove.calls) == (2, "error", [])
    assert bad[0].lstrip("-").replace("-", "_") in line["message"]  # the key that the block names


def test_cli_prove_gives_the_lines_and_the_exit_code_of_the_proof(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    work: list[Path] = []

    def prove(*_: object, out: Callable[[str], None], work_dir: Path, **__: object) -> int:
        work.append(work_dir)
        assert work_dir.is_dir()
        out('{"event": "card", "result": "different"}')
        out('{"event": "summary", "result": "different"}')
        return 1

    code, lines = Cli(env, prove=prove)("delegate", "prove", "--all", *_TARGET)
    assert code == 1
    assert [line["event"] for line in lines] == ["card", "summary"]
    assert len(work) == 1 and not work[0].exists()  # a scratch folder of the proof: it is gone at the end


def test_cli_a_command_of_the_delegation_beside_a_run_is_skipped(tmp_path: Path, env: dict[str, str]) -> None:
    """T34, T35: a run holds the lease. The exit code is 3, as that of a run beside a run."""
    _init(env, tmp_path / "lake")

    def held(*_: object, **__: object) -> int:
        raise ConflictError("delegate prove needs the lease, and a run holds it: try again after that run")

    for argv in (["delegate", "prove", "--all", *_TARGET], ["delegate", "purge"], ["delegate", "purge", "--blocks"]):
        code, [line] = Cli(env, prove=held, purge=held)(*argv)
        assert (code, line["status"]) == (3, "skipped"), argv
        assert "lease" in line["message"]


@pytest.mark.parametrize(
    ("argv", "blocks_only"), [(["delegate", "purge"], False), (["delegate", "purge", "--blocks"], True)]
)
def test_cli_purge(
    tmp_path: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str], argv: list[str], blocks_only: bool
) -> None:
    """T35: `purge --blocks` reaches `purge(blocks_only=True)`. The question of the confirmation goes to the error
    stream, because each line of the output is a JSON document, and the answer is one line of the input."""
    _init(env, tmp_path / "lake")
    answers: list[str] = []

    def purge(
        *args: object, blocks_only: bool, confirm: Callable[[str], str], out: Callable[[str], None], **_: object
    ) -> int:
        storage, settings = args
        assert isinstance(storage, LocalStorage) and settings == load_defaults("laptop")
        answers.append(confirm("Type the name of the bucket: "))
        out(json.dumps({"event": "purged", "blocks_only": blocks_only}))
        return 0

    code, [line] = Cli(env, stdin="lake-staging\nmore\n", purge=purge)(*argv)
    assert (code, line) == (0, {"event": "purged", "blocks_only": blocks_only})
    assert answers == ["lake-staging"]
    assert capsys.readouterr().err == "Type the name of the bucket: "


def test_cli_purge_with_no_input_gives_an_empty_answer(tmp_path: Path, env: dict[str, str]) -> None:
    """A command with no terminal (a script) gets no answer: the empty answer confirms nothing."""
    _init(env, tmp_path / "lake")
    answers: list[str] = []

    def purge(*_: object, confirm: Callable[[str], str], **__: object) -> int:
        answers.append(confirm("?"))
        return 1

    assert Cli(env, purge=purge)("delegate", "purge")[0] == 1
    assert answers == [""]


def test_cli_delegate_stops_below_the_open_file_minimum(
    tmp_path: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """T12 spec D1: `delegate prove` and `delegate purge` open a catalog. Below the open-file minimum each stops
    with the configuration error, before its command starts. The break: a proof that fails in its middle on "too
    many open files", after it paid for its jobs."""
    _init(env, tmp_path / "lake")
    monkeypatch.setattr(cli, "raise_open_file_limit", lambda: OpenFileLimit(256, 1024, 1024))
    started: list[str] = []

    def command(*_: object, **__: object) -> int:
        started.append("started")
        return 0

    for argv in (["delegate", "prove", "--all", *_TARGET], ["delegate", "purge"]):
        code, [line] = Cli(env, prove=command, purge=command)(*argv)
        assert (code, line["status"]) == (2, "error"), argv
        assert "open-file limit" in line["message"], argv
    assert started == []


def test_cli_the_commands_of_the_delegation_are_real_by_default() -> None:
    """The defaults of `Deps` are the two commands, loaded at their call (they load the step modules)."""
    deps = cli.Deps(env={}, stdout=sys.stdout, stdin=sys.stdin)
    assert {deps.prove.__name__, deps.purge.__name__} == {"_prove", "_purge"}
    assert "delegate" in cli._CATALOG_COMMANDS  # pyright: ignore[reportPrivateUsage] - `prove` opens a catalog


# --- schedule, config, decisions, account ----------------------------------------------------------------------------


def test_schedule_install_uninstall_status(tmp_path: Path, env: dict[str, str]) -> None:
    """The mode and the task environment come from the install manifest (local-install spec §7, §9): user mode
    installs, system mode stages the files and prints the commands (no Python as root)."""
    passed = {"LAKEHOUSE_X": "1", "UV_CACHE_DIR": "u", "UV_PYTHON_INSTALL_DIR": "p", "HF_HOME": "h", "TMPDIR": "t"}
    shell = {**env, **passed, "PATH": "/bin", "OTHER": "o"}
    assert Cli(shell)("init", "--lake", str(tmp_path / "lake"))[0] == 0  # the manifest keeps the install variables
    backend = FakeBackend()
    c = Cli(shell, schedule_backend=backend_factory(backend))
    code, [line] = c("schedule", "install")
    assert code == 2 and "off" in line["message"] and backend.calls == []
    assert c("config", "set", "schedule.cron", "0 6 * * *")[0] == 0
    assert c("config", "set", "schedule.enabled", "true")[0] == 0
    code, [line] = c("schedule", "install", "--system", "--run-as", "ops")  # the manifest says user mode
    assert code == 2 and "lakehouse init --mode" in line["message"]
    code, [line] = c("schedule", "install")
    assert (code, line["mode"], line["installed"], line["cron"]) == (0, "user", True, "0 6 * * *")
    [(kind, (cron, system, task_env, run_as))] = backend.calls
    assert (kind, cron, system, run_as) == ("install", "0 6 * * *", False, None)
    assert task_env == {
        **passed,
        "LAKEHOUSE_CONFIG_DIR": env["LAKEHOUSE_CONFIG_DIR"],
        "LAKEHOUSE_CACHE_DIR": env["LAKEHOUSE_CACHE_DIR"],
        "LAKEHOUSE_LAKE_ROOT": str(tmp_path / "lake"),
        "LAKEHOUSE_RESTRICTED_ROOT": str(tmp_path / "lake-restricted"),
    }
    code, [line] = c("schedule", "status")
    assert (code, line["backend"], line["next_run"], line["drift"]) == (
        0,
        "systemd",
        "2026-10-28T06:00:00+00:00",
        "current",
    )
    assert c("schedule", "uninstall")[0] == 0 and backend.calls[-1] == ("uninstall", None)
    assert Cli(shell)("init", "--lake", str(tmp_path / "lake"), "--mode", "system", "--run-as", "ops")[0] == 0
    code, [line] = c("schedule", "install")
    assert (code, line["mode"], line["commands"]) == (0, "system", ["sudo install the task"])
    assert backend.calls[-1][0] == "stage" and all(kind != "install" for kind, _ in backend.calls[1:])
    code, [line] = c("schedule", "uninstall")
    assert (code, line["commands"]) == (0, ["sudo remove the task"])
    # status and uninstall never open the lake: a lost or disconnected lake can still lose its task
    nowhere = Cli(
        {**env, "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "no-bootstrap")}, schedule_backend=backend_factory(backend)
    )
    assert nowhere("schedule", "status")[0] == 0
    assert nowhere("schedule", "uninstall")[0] == 0 and backend.calls[-1] == ("uninstall", None)
    assert nowhere("schedule", "install")[0] == 2


@pytest.mark.parametrize(
    ("applied", "code"),
    [
        (SystemApply("current", "nothing to do"), 0),
        (SystemApply("applied", "launchd loaded the job"), 0),
        (SystemApply("stale", "the root helper is missing", setup_hint(None)), 1),
    ],
    ids=["current", "applied", "stale"],
)
def test_schedule_install_on_macos_system_mode_applies_through_the_root_helper(
    applied: SystemApply, code: int, tmp_path: Path, env: dict[str, str]
) -> None:
    """Owner decision O19: on macOS no root step waits for the owner. The JSON line names the helper's result and, when
    the helper is not set up, the one setup command; it has no `commands` and no `staged` key. A stale task fails the
    command and is not recorded in the manifest as installed."""
    shell = {**env, "PATH": "/bin"}
    assert Cli(shell)("init", "--lake", str(tmp_path / "lake"), "--mode", "system", "--run-as", "ops")[0] == 0
    backend, helper = FakeHelperBackend(applied), object()
    c = Cli(shell, schedule_backend=backend_factory(backend), root_helper=lambda: helper)
    assert c("config", "set", "schedule.cron", "0 6 * * *")[0] == 0
    assert c("config", "set", "schedule.enabled", "true")[0] == 0
    out, [line] = c("schedule", "install")
    assert (out, line["mode"], line["status"]) == (code, "system", "failed" if code else "ok")
    assert "commands" not in line and "staged" not in line
    assert (line["root"], line["detail"], line.get("setup")) == (applied.state, applied.detail, applied.setup)
    assert backend.calls == [("apply", ("0 6 * * *", "ops", helper))]
    manifest = read_manifest(manifest_path(shell))
    assert manifest is not None and (manifest.schedule is not None) == (applied.state != "stale")
    out, [line] = c("schedule", "uninstall")
    assert (out, line["root"], line.get("setup")) == (code, applied.state, applied.setup) and "commands" not in line
    assert backend.calls[-1] == ("remove", helper)


def test_config_show_and_set(tmp_path: Path, env: dict[str, str]) -> None:
    _init(env, tmp_path / "lake")
    c = Cli(env)
    code, [line] = c("config", "show")
    assert (code, line["version"], line["settings"]) == (0, 1, load_defaults("laptop").model_dump(mode="json"))
    assert c("config", "set", "raw_archive", "true") == (0, [{"command": "config", "status": "ok", "version": 2}])
    assert c("config", "set", "modules.gradientsports_public.active", "true")[0] == 0
    saved, version = _settings(tmp_path / "lake").load()
    assert (version, saved.raw_archive, saved.module("gradientsports_public").active) == (3, True, True)
    for bad in (
        ["config", "set", "retention.snapshot_days", "3"],  # not longer than the version retention
        ["config", "set", "nothing.here", "1"],
        ["config", "set", "modules.nobody.active", "true"],
        ["config", "set", "raw_archive"],
        ["config", "set", "--defaults", "staging", "raw_archive", "true"],
    ):
        assert c(*bad)[0] == 2, bad
    assert c("config", "set", "--defaults", "staging")[0] == 0
    assert _settings(tmp_path / "lake").load() == (load_defaults("staging"), 4)
    assert _settings(tmp_path / "lake").history()[0].saved_by == "ops"


def test_config_set_checkpoint_minutes(tmp_path: Path, env: dict[str, str]) -> None:
    """`lakehouse config set checkpoint.<field> <n>` sets the T3 checkpoint block (spec D1); 0 is refused."""
    _init(env, tmp_path / "lake")
    c = Cli(env)
    assert c("config", "set", "checkpoint.minutes", "10")[0] == 0
    saved, _ = _settings(tmp_path / "lake").load()
    assert saved.checkpoint.minutes == 10
    assert c("config", "set", "checkpoint.grace_minutes", "0")[0] == 2


def test_config_set_changes_a_limit(tmp_path: Path, env: dict[str, str]) -> None:
    """Delegation spec D18 and the owner's choice P8 (T36, review focus 3): the two job limits are plain settings.
    On a config that was saved before this release, with no `delegate` block, `config set` saves each of them."""
    lake = tmp_path / "lake"
    _init(env, lake)
    storage = _storage(lake)
    document = json.loads(storage.get("lake", CONFIG_KEY))
    del document["settings"]["delegate"]
    storage.put("lake", CONFIG_KEY, json.dumps(document).encode())
    c = Cli(env)
    assert c("config", "set", "delegate.hf.max_jobs", "25")[0] == 0
    assert c("config", "set", "delegate.hf.account_jobs_cap", "49")[0] == 0
    saved, _ = _settings(lake).load()
    assert (saved.delegate.hf.max_jobs, saved.delegate.hf.account_jobs_cap) == (25, 49)
    assert json.loads(storage.get("lake", CONFIG_KEY))["settings"]["delegate"]["hf"]["max_jobs"] == 25
    assert c("config", "set", "delegate.hf.max_jobs", "0")[0] == 2  # below the floor
    assert c("config", "set", "delegate.mode", "hf")[0] == 2  # no namespace and no bucket yet
    assert c("config", "set", "delegate.hf.jobs", "1")[0] == 2  # no such setting
    assert _settings(lake).load()[0] == saved  # a refused value saves nothing


def test_decisions_export_import(tmp_path: Path, env: dict[str, str]) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    _init(env, a)
    _init(env, b)
    decision = MustLink(
        entity="team",
        a=RecordRef("statsbomb", "1"),
        b=RecordRef("wyscout", "10"),
        decided_by="ops",
        decided_at=NOW,
        reason="same team",
    )
    DecisionStore(_storage(a)).add(decision)
    file = tmp_path / "decisions.json"
    assert Cli(env)("--lake", str(a), "decisions", "export", str(file)) == (
        0,
        [{"command": "decisions", "status": "ok", "exported": 1, "file": str(file)}],
    )
    assert Cli(env)("decisions", "import", str(file))[1][0]["imported"] == 1  # into b, from the bootstrap file
    assert Cli(env)("decisions", "import", str(file))[1][0]["imported"] == 0
    assert DecisionStore(_storage(b)).load().must_links == [decision]


def test_account_create(tmp_path: Path, env: dict[str, str]) -> None:
    lake = tmp_path / "lake"
    _init(env, lake)
    c = Cli(env, stdin=PASSWORD + "\n")
    code, [line] = c("account", "create", "ops", "--password-stdin")
    assert (code, line["username"]) == (0, "ops") and PASSWORD not in c.out.getvalue()
    assert AccountService(_storage(lake)).verify("ops", PASSWORD)
    code, [line] = Cli(env, stdin=PASSWORD + "\n")("account", "create", "other", "--password-stdin")
    assert code == 2 and "--replace" in line["message"]
    prompted = Cli(env, read_password=lambda: PASSWORD + " 2")
    assert prompted("account", "create", "other", "--replace")[0] == 0
    assert AccountService(_storage(lake)).verify("other", PASSWORD + " 2")
    assert Cli(env, stdin="short\n")("account", "create", "ops", "--password-stdin", "--replace")[0] == 2
    hf = {**env, "LAKEHOUSE_LAKE_ROOT": "hf://buckets/ns/l", "LAKEHOUSE_RESTRICTED_ROOT": "hf://buckets/ns/r"}
    code, [line] = Cli(hf, stdin=PASSWORD + "\n")("account", "create", "ops", "--password-stdin")
    assert code == 2 and "Hugging Face" in line["message"]


@pytest.mark.parametrize(
    ("error", "says", "changed"),
    [
        (httpx2.ReadTimeout("the read timed out"), "ReadTimeout: the read timed out", True),
        (NoAnswerError("scheduled job s1: suspend: HTTP 504"), "scheduled job s1: suspend: HTTP 504", True),
        (
            HfHubHTTPError("for https://cdn.example/a?Signature=x", response=http_error(HfHubHTTPError, 403).response),
            "HfHubHTTPError: for https://cdn.example/a",
            False,
        ),
    ],
    ids=["read_timeout", "named", "403"],
)
def test_a_failed_request_to_the_hub_is_one_json_line(
    env: dict[str, str], error: Exception, says: str, changed: bool
) -> None:
    """T12 (Hub client limits spec D7). The break: a traceback and no JSON line, which no reader of the command can
    use. Only for a missing answer, the line says that a change can have happened. No line holds the query of a URL,
    which can be a signature."""

    def checks(_env: Mapping[str, str], _hosts: Path | None) -> Any:
        raise error

    code, [line] = Cli(env, hf_doctor_checks=checks)("doctor", "--hf")
    assert (code, line["status"]) == (1, "failed")
    assert line["message"].startswith(says) and "Signature" not in line["message"]
    assert ("can have happened" in line["message"]) is changed


def test_console_script_and_module_entry() -> None:
    pyproject = tomllib.loads((Path(__file__).parents[2] / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["scripts"]["lakehouse"] == "lakehouse.cli:main"
    assert callable(cli.main)


# --- the re-parse from the archive, on a real lake -------------------------------------------------------------------


def _first_run(kit: LakeKit, adapters: list[FakeAdapter], parsers: Mapping[str, FakeParser]) -> None:
    result = run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={a.module_id: a for a in adapters},  # type: ignore[misc]
        parsers=parsers,  # type: ignore[arg-type]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    assert result.status == "ok"


def _no_adapter(*args: Any, **kwargs: Any) -> Any:
    raise AssertionError("the re-parse built an adapter")


def _reparse_cli(kit: LakeKit, env: Mapping[str, str], parsers: Mapping[str, FakeParser]) -> Callable[..., Any]:
    reparse = partial(reparse_matches, dbt=None, now=lambda: NOW)
    c = Cli(env, adapters=_no_adapter, parsers=lambda: parsers, reparse=reparse)
    return partial(c, "--lake", str(kit.roots.lake.local_path))


def test_reparse_from_archive_offline(kit: LakeKit, env: dict[str, str]) -> None:
    save_settings(kit.storage, [active("idsse_public"), active("skillcorner_public")], raw_archive=True)
    idsse = FakeAdapter(
        "idsse_public",
        "idsse",
        "public",
        [entry("idsse_public", "J03WPY"), entry("idsse_public", "J03WMX")],
        {("J03WPY", "events"): b"a\nb", ("J03WMX", "events"): b"c"},
    )
    skillcorner = FakeAdapter(
        "skillcorner_public",
        "skillcorner",
        "public",
        [entry("skillcorner_public", "1899585")],
        {("1899585", "events"): b"s"},
    )
    _first_run(kit, [idsse, skillcorner], {"idsse": FakeParser("idsse"), "skillcorner": FakeParser("skillcorner")})
    before = {p: fake_bronze(kit, p) for p in ("idsse", "skillcorner")}
    fetched = [list(idsse.fetched), list(skillcorner.fetched)]
    newer = {"idsse": FakeParser("idsse", version="2"), "skillcorner": FakeParser("skillcorner")}
    code, [line] = _reparse_cli(kit, env, newer)("reparse", "--all")
    assert (code, line["status"], line["counts"]["changed"], line["counts"]["unchanged"]) == (0, "ok", 2, 1)
    assert sorted(newer["idsse"].parsed) == ["J03WMX", "J03WPY"] and newer["skillcorner"].parsed == []
    assert [idsse.fetched, skillcorner.fetched] == fetched  # no source call
    assert {p: fake_bronze(kit, p) for p in ("idsse", "skillcorner")} == before


def test_reparse_after_private_move(kit: LakeKit, env: dict[str, str]) -> None:
    save_settings(kit.storage, [active("gradientsports_pining")], raw_archive=True)
    adapter = FakeAdapter(
        "gradientsports_pining",
        "gradientsports",
        "pining",
        [entry("gradientsports_pining", "3812", competition=("38", "2022"))],
        {("3812", "events"): b"line one\nline two"},
    )
    parsers = {"gradientsports": FakeParser("gradientsports")}
    _first_run(kit, [adapter], parsers)
    with_entry(adapter, "3812", visibility="private")
    _first_run(kit, [adapter], parsers)  # the move to the restricted root
    before = fake_bronze(kit, "gradientsports")
    again = {"gradientsports": FakeParser("gradientsports")}
    code, [line] = _reparse_cli(kit, env, again)("reparse", "--match", "gradientsports:3812")
    assert (code, line["counts"]["changed"]) == (0, 1) and again["gradientsports"].parsed == ["3812"]
    assert fake_bronze(kit, "gradientsports") == before
    prefix = f"{match_key('gradientsports', '3812')}-"

    def names(root: str) -> list[str]:
        return [i.key.rsplit("/", 1)[-1] for i in kit.storage.list(root, "data/bronze/")]  # type: ignore[arg-type]

    assert not [n for n in names("lake") if n.startswith(prefix)]
    assert [n for n in names("restricted") if n.startswith(prefix)]  # the bronze stays in the restricted root


def test_the_decisions_command_closes_its_reader(
    tmp_path: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Telemetry spec O15 rule 6: each builder of a reader closes it. The command builds the reader of its review
    service, so it closes that reader when the command ends."""
    from lakehouse.services.catalog import CatalogReads

    closed: list[CatalogReads] = []
    close = CatalogReads.close

    def recorded(self: CatalogReads) -> None:
        closed.append(self)
        close(self)

    monkeypatch.setattr(CatalogReads, "close", recorded)
    lake = tmp_path / "lake-of-the-decisions"
    _init(env, lake)
    file = tmp_path / "decisions.json"
    assert Cli(env)("--lake", str(lake), "decisions", "export", str(file))[0] == 0
    assert len(closed) == 1
    assert Cli(env)("--lake", str(lake), "decisions", "import", str(file))[0] == 0
    assert len(closed) == 2


def test_the_reader_of_the_decisions_command_reads_the_environment_of_the_command(
    tmp_path: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """One composition has one source of the environment (the author's finding of plan Task 40, the sibling of
    CALT-AM1-IMPL-A-C4): each command passes on the environment of the command, so the reader of the review service
    gets it too, with the encryption key that it holds."""
    from lakehouse.services.catalog import CatalogReads

    given: list[Mapping[str, str] | None] = []
    build = CatalogReads.__init__

    def recorded(self: CatalogReads, storage: Any, *, env: Mapping[str, str] | None = None) -> None:
        given.append(env)
        build(self, storage, env=env)

    monkeypatch.setattr(CatalogReads, "__init__", recorded)
    lake = tmp_path / "lake-of-the-decisions"
    _init(env, lake)
    file = tmp_path / "decisions.json"
    assert Cli(env)("--lake", str(lake), "decisions", "export", str(file))[0] == 0
    assert given == [env]
