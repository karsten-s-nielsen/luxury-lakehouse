"""`lakehouse run --preflight` (local-install spec §10.4; plan Task 10).

The breaks these catch: a preflight that takes the lease or writes to the lake (it runs beside the real schedule); one
that cannot say which secret is missing (the Mac's nightly failed on a missing key with no reason); a CLI form whose
exit code hides the failed step; and a doctor child whose output goes into the real task log instead of back to
doctor.
"""

from __future__ import annotations

import hashlib
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from clikit import Cli
from credkit import write_credentials
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings

from lakehouse.catalog.publish import CurrentPointer, read_current
from lakehouse.config.model import ModuleConfig, Settings
from lakehouse.credentials import CREDENTIALS_FILE_ENV
from lakehouse.ops.doctor import run_child_process
from lakehouse.ops.preflight import PREFLIGHT_STEPS, preflight
from lakehouse.runs.run import run_ingestion
from lakehouse.storage.base import Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV, ResolvedRoots

_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"


def _lake(kit: LakeKit) -> dict[str, str]:
    """A lake after one run, and the environment that names it and its (empty) credentials file."""
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public", "idsse", "public", [entry("idsse_public", "J03WPY")], {("J03WPY", "events"): b"a"}
    )
    result = run_ingestion(
        storage=kit.storage,
        trigger="schedule",
        adapters={adapter.module_id: adapter},  # type: ignore[dict-item]
        parsers={adapter.provider: FakeParser(adapter.provider)},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    assert result.status == "ok"
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    assert lake is not None and restricted is not None
    credentials = write_credentials(kit.base / "credentials.env", "")  # never the operator's own file
    return {LAKE_ROOT_ENV: str(lake), RESTRICTED_ROOT_ENV: str(restricted), CREDENTIALS_FILE_ENV: str(credentials)}


def _opening(storage: Storage) -> Callable[[ResolvedRoots, Mapping[str, str]], Storage]:
    """`open_storage` in a test: the kit's storage, whatever the roots."""

    def open_storage(resolved: ResolvedRoots, env: Mapping[str, str]) -> Storage:
        return storage

    return open_storage


def _never(storage: Storage, settings: Settings, module: ModuleConfig) -> int:
    raise AssertionError(f"no pining module is active, yet {module.module_id} was listed")


def _files(*folders: Path) -> dict[str, str]:
    return {
        str(path): hashlib.sha256(path.read_bytes()).hexdigest()
        for folder in folders
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }


def test_preflight_takes_no_lease_and_writes_nothing(kit: LakeKit) -> None:
    env = _lake(kit)
    lake, restricted = Path(env[LAKE_ROOT_ENV]), Path(env[RESTRICTED_ROOT_ENV])
    before = _files(lake, restricted)
    report = preflight(env, list_pining=_never, open_storage=_opening(kit.storage))
    assert report.ok, report.steps
    assert tuple(step.name for step in report.steps) == PREFLIGHT_STEPS
    assert _files(lake, restricted) == before  # no lease generation, no skip record, no write at all


def test_preflight_names_a_missing_key(kit: LakeKit) -> None:
    env = _lake(kit)

    def encrypted(storage: Storage) -> CurrentPointer:
        return read_current(storage).model_copy(update={"encrypted": True})

    report = preflight(env, list_pining=_never, open_storage=_opening(kit.storage), read_current=encrypted)
    failed = [step for step in report.steps if not step.ok]
    assert not report.ok and [step.name for step in failed] == ["encryption"]
    assert "LAKEHOUSE_ENCRYPTION_KEY" in failed[0].detail


def test_preflight_reaches_the_listing_of_each_active_pining_module(kit: LakeKit) -> None:
    env = _lake(kit)
    save_settings(kit.storage, [active("idsse_public"), active("idsse_pining")])
    listed: list[str] = []

    def listing(storage: Storage, settings: Settings, module: ModuleConfig) -> int:
        listed.append(module.module_id)
        return 4

    report = preflight(env, list_pining=listing, open_storage=_opening(kit.storage))
    assert report.ok and listed == ["idsse_pining"]
    assert report.steps[-1].detail == "idsse_pining: 4 tournaments (the public token)"


def test_run_preflight_prints_each_step_and_exits_0(kit: LakeKit) -> None:
    env = _lake(kit)
    code, lines = Cli(env, open_storage=_opening(kit.storage))("run", "--preflight")
    assert code == 0
    assert [line["preflight"] for line in lines[:-1]] == list(PREFLIGHT_STEPS)
    assert lines[-1] == {"command": "run", "status": "ok", "preflight": True}


def test_run_preflight_exits_1_and_names_the_failed_step(kit: LakeKit) -> None:
    env = {**_lake(kit), ENCRYPTION_KEY_ENV: _KEY}  # a key for an unencrypted lake: the fail-closed check
    code, lines = Cli(env, open_storage=_opening(kit.storage))("run", "--preflight")
    assert code == 1 and lines[-1]["status"] == "failed"
    assert lines[-1]["message"].startswith("encryption: ") and ENCRYPTION_KEY_ENV in lines[-1]["message"]


def test_preflight_child_runs_without_the_wrapper_and_returns_its_output(tmp_path: Path) -> None:
    env: dict[str, Any] = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "SYSTEMROOT": "C:\\Windows"}
    child = run_child_process([sys.executable, "-c", "print('preflight ok')"], env, tmp_path)
    assert (child.returncode, child.output.strip()) == (0, "preflight ok")
    assert "[lakehouse.mask]" not in child.output
