"""`lakehouse config prune --block delegate` (delegation spec D18, K10; plan Task 15).

`Settings` forbids unknown keys, and a save writes every block. So after the first config save of a release with the
`delegate` block, a release without the block cannot start on that lake. The rollback order of the deploy document
needs the saved config without the block, and this command saves it. The breaks these catch: a rollback that needs a
change of the config file by hand; a prune that turns a delegation off without a word; a prune that changes another
key; and a second prune that writes a version for nothing.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from clikit import lake_cli
from lakekit import LakeKit
from runkit import config_history, save_delegate, save_settings

from lakehouse.config.model import DelegateConfig, DelegateHfConfig, Settings
from lakehouse.config.store import CONFIG_KEY, HISTORY_PREFIX, ConfigStore
from lakehouse.storage.base import Storage

HF = DelegateHfConfig(namespace="some-namespace", bucket="lake-staging", max_jobs=25)


def _saved(storage: Storage, delegate: DelegateConfig) -> int:
    """A saved config with a `delegate` block, as this release saves one. It gives the version."""
    save_settings(storage, [])
    return save_delegate(storage, delegate)


def _document(storage: Storage, key: str = CONFIG_KEY) -> dict[str, Any]:
    return json.loads(storage.get("lake", key))


def test_a_save_of_this_release_writes_the_delegate_block(kit: LakeKit) -> None:
    """The cause of the command: a save writes the block also when each value is a default."""
    _saved(kit.storage, DelegateConfig())
    assert _document(kit.storage)["settings"]["delegate"]["mode"] == "off"


def test_prune_block_saves_the_config_without_the_delegate_block(kit: LakeKit) -> None:
    version = _saved(kit.storage, DelegateConfig(mode="off", hf=HF))
    before, history = _document(kit.storage), config_history(kit.storage)
    store = ConfigStore(kit.storage)
    assert store.prune_block("delegate", operator="ops") == version + 1
    after = _document(kit.storage)
    # the saved config has each key of the settings but the block: a release without the block knows each key
    assert set(after["settings"]) == set(Settings.model_fields) - {"delegate"}
    assert after["settings"] == {key: value for key, value in before["settings"].items() if key != "delegate"}
    assert (after["version"], after["saved_by"]) == (version + 1, "ops")
    assert len(after["changes"]) == 1 and "delegate" in after["changes"][0] and "rollback" in after["changes"][0]
    # this release still loads it: the block has its defaults
    settings, loaded = store.load()
    assert (settings.delegate, loaded) == (DelegateConfig(), version + 1)
    # the values of the block are still in the version before
    kept = _document(kit.storage, f"{HISTORY_PREFIX}{version:08d}.json")
    assert kept["settings"]["delegate"]["hf"]["bucket"] == "lake-staging"
    assert config_history(kit.storage) == [*history, f"{HISTORY_PREFIX}{version + 1:08d}.json"]


def test_prune_block_refuses_a_lake_that_delegates(kit: LakeKit) -> None:
    """The block of a lake with `mode: hf` is not removed: that would turn the delegation off without a word. The
    rollback order sets `delegate.mode off` first."""
    _saved(kit.storage, DelegateConfig(mode="hf", hf=HF))
    saved, history = kit.storage.get("lake", CONFIG_KEY), config_history(kit.storage)
    with pytest.raises(ValueError, match=r"lakehouse config set delegate\.mode off"):
        ConfigStore(kit.storage).prune_block("delegate", operator="ops")
    assert kit.storage.get("lake", CONFIG_KEY) == saved and config_history(kit.storage) == history


def test_prune_block_on_a_config_without_the_block_changes_nothing(kit: LakeKit) -> None:
    """A config that a release before this cycle saved has no block. A second prune finds none too."""
    version = _saved(kit.storage, DelegateConfig())
    store = ConfigStore(kit.storage)
    assert store.prune_block("delegate", operator="ops") == version + 1
    saved, history = kit.storage.get("lake", CONFIG_KEY), config_history(kit.storage)
    assert store.prune_block("delegate", operator="ops") == version + 1
    assert kit.storage.get("lake", CONFIG_KEY) == saved and config_history(kit.storage) == history


def test_prune_block_needs_an_operator_and_a_saved_config(kit: LakeKit) -> None:
    store = ConfigStore(kit.storage)
    with pytest.raises(FileNotFoundError, match="no config saved yet"):
        store.prune_block("delegate", operator="ops")
    _saved(kit.storage, DelegateConfig())
    with pytest.raises(ValueError, match="operator"):
        store.prune_block("delegate", operator="")


def test_prune_block_takes_only_a_block_of_a_rollback_order(kit: LakeKit) -> None:
    """`compute` is a block of the saved config, and no rollback order names it: the store refuses it and writes
    nothing."""
    version = _saved(kit.storage, DelegateConfig())
    store = ConfigStore(kit.storage)
    with pytest.raises(ValueError, match="no block that a rollback order names: delegate"):
        store.prune_block("compute", operator="ops")
    assert store.load()[1] == version
    assert "compute" in json.loads(kit.storage.get("lake", CONFIG_KEY))["settings"]


def test_a_save_after_the_prune_writes_the_block_again(kit: LakeKit) -> None:
    """The deploy document says so: no config is saved between the prune and the deploy of the older release."""
    version = _saved(kit.storage, DelegateConfig())
    store = ConfigStore(kit.storage)
    pruned = store.prune_block("delegate", operator="ops")
    settings, loaded = store.load()
    assert loaded == pruned == version + 1
    store.save(settings, expected_version=loaded, operator="ops")
    assert "delegate" in _document(kit.storage)["settings"]


def test_config_prune_block_from_the_cli(kit: LakeKit, tmp_path: Path) -> None:
    version = _saved(kit.storage, DelegateConfig(mode="off", hf=HF))
    cli = lake_cli(kit, tmp_path)
    code, [line] = cli("config", "prune", "--block", "delegate")
    assert (code, line["status"], line["action"]) == (0, "ok", "prune")
    assert (line["version"], line["removed"]) == (version + 1, ["delegate"])
    assert "delegate" not in _document(kit.storage)["settings"]
    # a second call removes nothing and saves nothing
    code, [line] = cli("config", "prune", "--block", "delegate")
    assert (code, line["version"], line["removed"]) == (0, version + 1, [])


def test_config_prune_block_from_the_cli_refuses_a_lake_that_delegates(kit: LakeKit, tmp_path: Path) -> None:
    _saved(kit.storage, DelegateConfig(mode="hf", hf=HF))
    code, [line] = lake_cli(kit, tmp_path)("config", "prune", "--block", "delegate")
    assert (code, line["status"]) == (2, "error")
    assert "lakehouse config set delegate.mode off" in line["message"]
    assert _document(kit.storage)["settings"]["delegate"]["mode"] == "hf"


def test_config_prune_takes_no_other_block(kit: LakeKit, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Only a block that a rollback order names can go: the parser refuses each other name."""
    version = _saved(kit.storage, DelegateConfig())
    assert lake_cli(kit, tmp_path)("config", "prune", "--block", "compute")[0] == 2
    assert "invalid choice" in capsys.readouterr().err
    assert _document(kit.storage)["version"] == version


def test_config_prune_with_no_block_keeps_the_delegate_block(kit: LakeKit, tmp_path: Path) -> None:
    """`lakehouse config prune` removes the retired keys, as before: it does not touch the block."""
    version = _saved(kit.storage, DelegateConfig())
    code, [line] = lake_cli(kit, tmp_path)("config", "prune")
    assert (code, line["version"], line["removed"]) == (0, version, [])
    assert "delegate" in _document(kit.storage)["settings"]
