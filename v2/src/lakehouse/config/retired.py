"""Config keys that v2 no longer reads (local-install spec §13.3).

`Settings` forbids unknown keys, so a saved config that still holds a retired key would not load. `ConfigStore` drops
each retired key on load with one warning, `lakehouse config prune` saves the config without them (the owner's go,
per lake), and `doctor` warns until that is done. Each key is a dotted path into the saved settings.

Rollback order: any order is safe. An older release fills the default when the key is gone; this release drops the
key when it is present.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, Final, cast

__all__ = ["RETIRED_KEYS", "retired_keys_in", "without_retired"]

RETIRED_KEYS: Final[Mapping[str, str]] = MappingProxyType(
    {"compute.check_every_frames": "removed 2026-12 (TODO V2-3): no scorer reads it since 2026-11-25"}
)


def _parent(settings: Mapping[str, Any], dotted: str) -> tuple[Mapping[str, Any] | None, str]:
    *parents, leaf = dotted.split(".")
    node: Mapping[str, Any] | None = settings
    for part in parents:
        child = None if node is None else node.get(part)
        node = cast("Mapping[str, Any]", child) if isinstance(child, Mapping) else None
    return node, leaf


def retired_keys_in(settings: Mapping[str, Any]) -> list[str]:
    """The retired keys that the saved settings hold."""
    found: list[str] = []
    for dotted in RETIRED_KEYS:
        parent, leaf = _parent(settings, dotted)
        if parent is not None and leaf in parent:
            found.append(dotted)
    return found


def without_retired(settings: Mapping[str, Any]) -> dict[str, Any]:
    """A copy of the saved settings without their retired keys."""
    cleaned: dict[str, Any] = copy.deepcopy(dict(settings))
    for dotted in retired_keys_in(cleaned):
        parent, leaf = _parent(cleaned, dotted)
        if isinstance(parent, dict):
            parent.pop(leaf, None)
    return cleaned
