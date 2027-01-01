"""The composition root (plan Task 26): the real channel adapter of each module and the five provider parsers.

Adapters and parsers are independent packages (spec §6, an import-linter contract); this module is the one place that
knows both, and the CLI and the services' callers build the run from it. Building an adapter calls no network. The
pining token comes from the environment (owner, else list-only, else the documented public token); a GitHub token,
when set, only raises GitHub's rate limit.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from lakehouse.config.model import ModuleConfig, Settings
from lakehouse.ids.native import Provider
from lakehouse.net.http import HttpClient
from lakehouse.parsers.base import ProviderParser
from lakehouse.parsers.gradientsports import GradientSportsParser
from lakehouse.parsers.idsse import IdsseParser
from lakehouse.parsers.skillcorner import SkillCornerParser
from lakehouse.parsers.statsbomb import StatsBombParser
from lakehouse.parsers.wyscout import WyscoutParser
from lakehouse.services.account import AccountService
from lakehouse.sources.base import ChannelAdapter
from lakehouse.sources.cache import DiskCache
from lakehouse.sources.github import GitHubClient
from lakehouse.sources.gradientsports_public import GradientSportsPublicAdapter
from lakehouse.sources.idsse_public import IdssePublicAdapter
from lakehouse.sources.pining import PINING_PROVIDERS, PiningAdapter, token_from_env
from lakehouse.sources.skillcorner_public import SkillCornerPublicAdapter
from lakehouse.sources.statsbomb_public import StatsBombPublicAdapter
from lakehouse.sources.wyscout_public import WyscoutPublicAdapter
from lakehouse.storage.base import Storage
from lakehouse.storage.roots import ResolvedRoots, default_bootstrap_file, open_storage, resolve_roots

if TYPE_CHECKING:
    from lakehouse.install.manifest import InstallManifest
    from lakehouse.ops.doctor import DoctorContext
    from lakehouse.ops.doctor_hf import StagingSubject
    from lakehouse.services.catalog import CatalogReads
    from lakehouse.services.runs import RunSummary
    from lakehouse.ui.shell import Services

__all__ = [
    "build_account_service",
    "build_adapter",
    "build_adapters",
    "build_services",
    "cache_dir",
    "default_parsers",
    "doctor_context",
    "local_staging_subject",
    "open_lake",
]

# Derived from the single pining registry (sources.pining.PINING_PROVIDERS) so a new pining provider is declared in
# exactly one place; build_adapter maps `<provider>_pining` -> the shared PiningAdapter.
_PINING_PROVIDERS: dict[str, Provider] = {entry.module_id: entry.provider for entry in PINING_PROVIDERS}


def cache_dir(env: Mapping[str, str]) -> Path:
    """The listing cache: `LAKEHOUSE_CACHE_DIR`, else the user's cache folder (never the lake)."""
    chosen = env.get("LAKEHOUSE_CACHE_DIR")
    if chosen:
        return Path(chosen)
    if sys.platform == "win32":
        base = Path(env.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local")
    elif sys.platform == "darwin":
        base = Path.home() / "Library" / "Caches"
    else:
        base = Path(env.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    return base / "lakehouse" / "cache"


def build_adapter(
    module: ModuleConfig,
    *,
    settings: Settings,
    env: Mapping[str, str],
    cache: Path,
    http: HttpClient | None = None,
) -> ChannelAdapter:
    """The adapter of one module, with its listing cache under `cache/<module id>`."""
    client = http if http is not None else HttpClient()
    listing_cache = DiskCache(cache / module.module_id)
    module_id = module.module_id
    if module_id in _PINING_PROVIDERS:
        return PiningAdapter(
            _PINING_PROVIDERS[module_id],
            http=client,
            base_url=settings.pining_base_url,
            token=token_from_env(env),
            module=module,
        )
    github = GitHubClient(client, env.get("GITHUB_TOKEN") or None)
    if module_id == "statsbomb_public":
        return StatsBombPublicAdapter(github, module, listing_cache)
    if module_id == "skillcorner_public":
        return SkillCornerPublicAdapter(github, module, listing_cache)
    if module_id == "idsse_public":
        return IdssePublicAdapter(client, module, listing_cache)
    if module_id == "wyscout_public":
        return WyscoutPublicAdapter(client, module, listing_cache)
    if module_id == "gradientsports_public":
        return GradientSportsPublicAdapter(client, module, listing_cache)
    raise ValueError(f"no adapter for the module {module_id!r}")


def build_adapters(settings: Settings, *, env: Mapping[str, str] | None = None) -> dict[str, ChannelAdapter]:
    """The adapter of every module of the saved config (active or not: a pining module is listed for visibility)."""
    chosen = os.environ if env is None else env
    folder = cache_dir(chosen)
    client = HttpClient()
    return {
        module.module_id: build_adapter(module, settings=settings, env=chosen, cache=folder, http=client)
        for module in settings.modules
    }


def build_account_service(env: Mapping[str, str]) -> AccountService:
    """The local operator account of the lake that `env` resolves to (the web app's composition root for local mode)."""
    resolved = resolve_roots(cli_lake=None, cli_restricted=None, env=env, bootstrap_file=default_bootstrap_file(env))
    return AccountService(open_storage(resolved, env))


def default_parsers() -> dict[Provider, ProviderParser]:
    return {
        "statsbomb": StatsBombParser(),
        "wyscout": WyscoutParser(),
        "idsse": IdsseParser(),
        "skillcorner": SkillCornerParser(),
        "gradientsports": GradientSportsParser(),
    }


def open_lake(env: Mapping[str, str]) -> tuple[Storage, ResolvedRoots]:
    """Resolve the lake roots from the environment and open the storage (the web entrypoint's one lake-access seam)."""
    resolved = resolve_roots(cli_lake=None, cli_restricted=None, env=env, bootstrap_file=default_bootstrap_file(env))
    return open_storage(resolved, env), resolved


def _with_install_credentials(env: Mapping[str, str], manifest: InstallManifest | None) -> dict[str, str]:
    """`env` with the credentials file of the install's tasks loaded onto it (the manifest's file, spec §7), so that
    doctor opens the lake as a task does. Unchanged when that file cannot be loaded: check 5 (`secrets.file`) then
    reports the error with its fix."""
    from lakehouse.credentials import CREDENTIALS_FILE_ENV, CredentialsError, load_credentials

    chosen = dict(env)
    if manifest is None or manifest.credentials_file is None:
        return chosen
    trial = {**chosen, CREDENTIALS_FILE_ENV: manifest.credentials_file}
    try:
        load_credentials(trial)
    except CredentialsError:
        return chosen
    return trial


def local_staging_subject(env: Mapping[str, str]) -> StagingSubject | None:
    """The lake of the local install of this machine, for the check `hf.staging` of `lakehouse doctor --hf`
    (delegation spec D19), or None for a machine with no local install. The lake is the lake of the manifest. The
    environment holds the credentials file of the tasks of the install, so the check has the two tokens that a run of
    this install reads."""
    from lakehouse.install.manifest import manifest_path, read_manifest
    from lakehouse.ops.doctor_hf import StagingSubject

    manifest = read_manifest(manifest_path(env))
    if manifest is None or manifest.kind != "local":
        return None
    lake_env = _with_install_credentials(env, manifest)
    lake_root, restricted_root = manifest.lake_root, manifest.restricted_root

    def lake() -> Storage:
        bootstrap = default_bootstrap_file(lake_env)
        roots = resolve_roots(
            cli_lake=lake_root, cli_restricted=restricted_root, env=lake_env, bootstrap_file=bootstrap
        )
        return open_storage(roots, lake_env)

    return StagingSubject(f"the lake {lake_root} of this install", lake, lake_env)


def doctor_context(
    env: Mapping[str, str], *, run_history: Callable[[Storage, Mapping[str, str]], list[RunSummary]]
) -> DoctorContext:
    """The real outside calls of `lakehouse doctor` on this machine (local-install spec §10.2): the install as its
    manifest records it (roots, task environment, credentials file, OS task and service), and this machine's lake,
    processes, network and clock. `run_history` reads the run history through the catalog reader that the entry
    point builds (v2 AGENTS.md: one catalog reader); it gets the lake and doctor's environment."""
    from lakehouse.catalog.publish import roots_record
    from lakehouse.clock import utc_now
    from lakehouse.install.manifest import manifest_path, read_manifest
    from lakehouse.install.taskenv import schedule_setup
    from lakehouse.ops.doctor import DoctorContext, run_child_process
    from lakehouse.ops.preflight import adapter_listing
    from lakehouse.schedule.base import ScheduleBackend, backend_for_host
    from lakehouse.service.base import ServiceBackend, service_command, service_for_host

    manifest = read_manifest(manifest_path(env))
    checks_env = _with_install_credentials(env, manifest)

    def roots() -> ResolvedRoots:
        lake = manifest.lake_root if manifest is not None else None
        restricted = manifest.restricted_root if manifest is not None else None
        bootstrap = default_bootstrap_file(checks_env)
        return resolve_roots(cli_lake=lake, cli_restricted=restricted, env=checks_env, bootstrap_file=bootstrap)

    def schedule_backend() -> ScheduleBackend:
        record = roots_record(roots().roots)
        setup = schedule_setup(checks_env, lake_root=record["lake"], restricted_root=record["restricted"])
        return backend_for_host(command=setup.command, native_log=setup.native_log, working_dir=setup.working_dir)

    def service_backend() -> ServiceBackend:
        if manifest is None:  # the service checks skip an install without a manifest before they get here
            raise ValueError("the web service runs from an install: lakehouse init --lake <path> writes its manifest")
        return service_for_host(
            command=service_command(manifest), native_log=True, working_dir=Path(manifest.install_root)
        )

    return DoctorContext(
        env=checks_env,
        manifest=manifest,
        open_storage=lambda: open_storage(roots(), checks_env),
        schedule_backend=schedule_backend,
        service_backend=service_backend,
        clock=utc_now,
        run_child=run_child_process,
        history=lambda storage: run_history(storage, checks_env),
        account_exists=lambda storage: AccountService(storage).exists(),
        list_pining=adapter_listing(build_adapters, checks_env),
    )


def build_services(
    storage: Storage, resolved: ResolvedRoots, *, env: Mapping[str, str], catalog: CatalogReads
) -> Services:
    """The Ops services, one of each (plan Task 28/29). The composition root the web entrypoint uses: it reaches the
    lake packages so `lakehouse.web` need not. On an HF lake the run trigger and the schedule drive the owner-created
    HF job; on a local lake they run a detached process and the native OS task. `catalog` is the one catalog reader
    of the process (telemetry spec O15): each page service reads through it, and its builder closes it."""
    from lakehouse.services.filters import FilterService
    from lakehouse.services.modules import ModuleService
    from lakehouse.services.review import ReviewService
    from lakehouse.services.runs import HfRunTrigger, LocalRunTrigger, RunService
    from lakehouse.services.schedule import ScheduleService
    from lakehouse.services.settings import SettingsService
    from lakehouse.services.workflows import WorkflowService
    from lakehouse.ui.shell import Services

    on_hf = resolved.roots.lake.hf_bucket is not None
    settings = SettingsService(storage, resolved)
    adapters = build_adapters(settings.load()[0], env=env)

    def adapter_for(module: ModuleConfig) -> ChannelAdapter:
        return adapters[module.module_id]

    if on_hf:
        from lakehouse.schedule.hf_jobs import HfJobsSchedule

        hf_schedule = HfJobsSchedule.from_env(env)
        runs = RunService(storage, trigger=HfRunTrigger(hf_schedule), catalog=catalog)
        schedule = ScheduleService(settings, hf_schedule, env=env)
    else:
        from lakehouse.catalog.publish import roots_record
        from lakehouse.install.taskenv import schedule_setup
        from lakehouse.schedule.base import backend_for_host
        from lakehouse.schedule.roothelper import RootHelper

        # one builder of the task environment and the mode for the CLI and the web (local-install spec §3.5, §7); on
        # macOS system mode the Settings page applies the schedule through the root helper (owner decision O19)
        record = roots_record(resolved.roots)
        setup = schedule_setup(env, lake_root=record["lake"], restricted_root=record["restricted"])
        runs = RunService(storage, trigger=LocalRunTrigger.for_install(env), catalog=catalog)
        schedule = ScheduleService(
            settings,
            backend_for_host(command=setup.command, native_log=setup.native_log, working_dir=setup.working_dir),
            env=setup.env,
            system=setup.system,
            run_as=setup.run_as,
            stage_folder=setup.stage_folder,
            helper=RootHelper(),
        )
    return Services(
        settings=settings,
        modules=ModuleService(storage, env=env, catalog=catalog),
        filters=FilterService(storage, adapter_for, catalog=catalog),
        runs=runs,
        review=ReviewService(storage, catalog=catalog),
        schedule=schedule,
        workflows=WorkflowService(storage, catalog=catalog),
    )
