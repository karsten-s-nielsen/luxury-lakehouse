"""TODO V2-3: the dead compute setting goes (local-install spec §13.3, owner decision O5; plan Task 14).

`Settings` forbids unknown keys, so a saved config that still holds a retired key must load: the loader drops the key
and logs one warning that names it. `lakehouse config prune` saves the config without it (the owner's go, per lake).
The breaks these catch: a lake whose config no longer loads after the deploy; a prune that saves a new version when
nothing is retired, or that keeps the key; and a setting or a control field that comes back.
"""

from __future__ import annotations

import json
import logging
from dataclasses import fields
from pathlib import Path

import pytest
from clikit import Cli
from lakekit import LakeKit
from runkit import active, save_settings

from lakehouse.compute.control import ComputeControl
from lakehouse.config.model import ComputeConfig
from lakehouse.config.retired import RETIRED_KEYS
from lakehouse.config.store import CONFIG_KEY, HISTORY_PREFIX, ConfigStore
from lakehouse.storage.base import Storage
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV

RETIRED = "compute.check_every_frames"


def _with_the_retired_key(storage: Storage) -> int:
    """The saved config as a release before this cycle saved it: `compute.check_every_frames` in its settings."""
    save_settings(storage, [active("idsse_public")])
    document = json.loads(storage.get("lake", CONFIG_KEY))
    document["settings"]["compute"]["check_every_frames"] = 500
    storage.put("lake", CONFIG_KEY, json.dumps(document).encode("utf-8"))
    return int(document["version"])


def _history(storage: Storage) -> list[str]:
    return sorted(info.key for info in storage.list("lake", HISTORY_PREFIX))


def test_the_retired_key_is_named_with_its_reason() -> None:
    assert RETIRED in RETIRED_KEYS and "V2-3" in RETIRED_KEYS[RETIRED]


def test_a_config_with_a_retired_key_loads_and_warns(kit: LakeKit, caplog: pytest.LogCaptureFixture) -> None:
    version = _with_the_retired_key(kit.storage)
    store = ConfigStore(kit.storage)
    assert store.retired_keys() == [RETIRED]
    with caplog.at_level(logging.WARNING):
        settings, loaded = store.load()
    assert loaded == version and settings.compute.budget_seconds > 0
    warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1 and RETIRED in warnings[0].getMessage() + str(getattr(warnings[0], "key", ""))


def test_prune_saves_without_the_retired_key(kit: LakeKit, caplog: pytest.LogCaptureFixture) -> None:
    version = _with_the_retired_key(kit.storage)
    store = ConfigStore(kit.storage)
    pruned = store.prune(operator="ops")
    assert pruned == version + 1 and store.retired_keys() == []
    document = json.loads(kit.storage.get("lake", CONFIG_KEY))
    assert "check_every_frames" not in document["settings"]["compute"]
    assert document["saved_by"] == "ops" and any(RETIRED in change for change in document["changes"])
    with caplog.at_level(logging.WARNING):
        store.load()
    assert not [record for record in caplog.records if record.levelno == logging.WARNING]


def test_prune_without_a_retired_key_changes_nothing(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    store = ConfigStore(kit.storage)
    before, version = _history(kit.storage), store.load()[1]
    assert store.prune(operator="ops") == version and _history(kit.storage) == before


def test_config_prune_from_the_cli(kit: LakeKit, tmp_path: Path) -> None:
    version = _with_the_retired_key(kit.storage)
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    assert lake is not None and restricted is not None
    env = {LAKE_ROOT_ENV: str(lake), RESTRICTED_ROOT_ENV: str(restricted), "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "c")}

    def open_kit(resolved: object, env: object) -> Storage:
        return kit.storage

    code, [line] = Cli(env, open_storage=open_kit)("config", "prune")
    assert code == 0 and line["version"] == version + 1 and line["removed"] == [RETIRED]


def test_compute_control_has_no_check_every() -> None:
    assert "check_every" not in {field.name for field in fields(ComputeControl)}


def test_the_settings_model_has_no_check_every_frames() -> None:
    assert "check_every_frames" not in ComputeConfig.model_fields
