"""`lakehouse run --preflight` (local-install spec §10.4).

It does what a run does before it takes the lease: it loads the credentials file (onto a copy of the environment, with
the same checks as the start function), resolves the roots, reads `CURRENT` and checks the roots against it, checks
the encryption against the key, and reaches the listing of each active pining module. It takes no lease and writes
nothing, so it runs safely beside the real schedule; `doctor` check 9 runs it in a child process with the scheduled
task's environment.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from lakehouse.catalog.publish import CurrentPointer, check_encryption, check_roots, read_current
from lakehouse.config.model import ModuleConfig, Settings
from lakehouse.config.store import ConfigStore
from lakehouse.credentials import CredentialsError, load_credentials
from lakehouse.errors import LakehouseError
from lakehouse.sources.base import ChannelAdapter
from lakehouse.sources.pining import PINING_PROVIDERS, token_from_env
from lakehouse.startup import lake_root_hint
from lakehouse.storage.base import Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.roots import ResolvedRoots, default_bootstrap_file, open_storage, resolve_roots

__all__ = [
    "PREFLIGHT_STEPS",
    "ListPining",
    "PreflightReport",
    "PreflightStep",
    "active_pining",
    "adapter_listing",
    "preflight",
]

OpenStorage = Callable[[ResolvedRoots, Mapping[str, str]], Storage]
# One read call of a pining module's listing, no download: the count of the tournaments that it lists.
ListPining = Callable[[Storage, Settings, ModuleConfig], int]

PREFLIGHT_STEPS: Final = ("credentials", "roots", "catalog", "encryption", "pining")
_PINING_MODULES: Final = frozenset(entry.module_id for entry in PINING_PROVIDERS)


@dataclass(frozen=True)
class PreflightStep:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class PreflightReport:
    steps: tuple[PreflightStep, ...]

    @property
    def ok(self) -> bool:
        return all(step.ok for step in self.steps)


def active_pining(settings: Settings) -> list[ModuleConfig]:
    """The active modules that read the pining API."""
    return [module for module in settings.modules if module.active and module.module_id in _PINING_MODULES]


def adapter_listing(adapters: Callable[..., Mapping[str, ChannelAdapter]], env: Mapping[str, str]) -> ListPining:
    """The pining listing through the module's own adapter: one preview call, no download. `adapters` builds the
    adapters of the saved config the way a run does (`lakehouse.wiring.build_adapters`); building calls no network."""

    def listing(storage: Storage, settings: Settings, module: ModuleConfig) -> int:
        return len(adapters(settings, env=env)[module.module_id].preview().tournaments)

    return listing


class _Steps:
    def __init__(self) -> None:
        self.steps: list[PreflightStep] = []

    def passed(self, name: str, detail: str) -> None:
        self.steps.append(PreflightStep(name, True, detail))

    def failed(self, name: str, detail: str) -> PreflightReport:
        self.steps.append(PreflightStep(name, False, detail))
        return self.report()

    def report(self) -> PreflightReport:
        return PreflightReport(tuple(self.steps))


def preflight(
    env: Mapping[str, str],
    *,
    list_pining: ListPining,
    open_storage: OpenStorage = open_storage,
    read_current: Callable[[Storage], CurrentPointer] = read_current,
) -> PreflightReport:
    """Every step up to the lease, in order; it stops at the first step that fails, because the later steps need it."""
    steps = _Steps()
    merged = dict(env)
    try:
        loaded = load_credentials(merged, lake_root=lake_root_hint(merged))
    except CredentialsError as exc:
        return steps.failed("credentials", str(exc))
    steps.passed("credentials", f"{len(loaded.names)} names from {loaded.path or 'no credentials file'}")
    try:
        resolved = resolve_roots(
            cli_lake=None, cli_restricted=None, env=merged, bootstrap_file=default_bootstrap_file(merged)
        )
    except (LakehouseError, ValueError) as exc:
        return steps.failed("roots", str(exc))
    folders = (resolved.roots.lake.local_path, resolved.roots.restricted.local_path)
    missing = [str(path) for path in folders if path is not None and not Path(path).is_dir()]
    if missing:
        return steps.failed("roots", f"not a folder: {', '.join(missing)}")
    steps.passed("roots", "both roots exist")
    try:
        storage = open_storage(resolved, merged)
        current = read_current(storage)
        check_roots(resolved.roots, current.storage_roots)
    except FileNotFoundError:
        steps.passed("catalog", "no catalog yet: the first run writes it")
        return steps.report()
    except (LakehouseError, ValueError, OSError) as exc:
        return steps.failed("catalog", str(exc))
    steps.passed("catalog", f"catalog version {current.seq}")
    try:
        check_encryption(recorded=current.encrypted, key_present=bool(merged.get(ENCRYPTION_KEY_ENV)))
    except LakehouseError as exc:
        return steps.failed("encryption", str(exc))
    steps.passed("encryption", "encrypted, with its key" if current.encrypted else "not encrypted, and no key is set")
    try:
        settings = ConfigStore(storage).load()[0]
        modules = active_pining(settings)
        counts = [f"{module.module_id}: {list_pining(storage, settings, module)} tournaments" for module in modules]
    except (LakehouseError, ValueError, OSError) as exc:
        return steps.failed("pining", str(exc))
    if not counts:
        steps.passed("pining", "no pining module is active")
    else:
        steps.passed("pining", f"{'; '.join(counts)} (the {token_from_env(merged).tier} token)")
    return steps.report()
