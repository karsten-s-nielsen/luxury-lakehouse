"""The `lakehouse` command (spec §10, §13.2, §17, §18, §19; plan Task 26).

Every subcommand calls the services layer or the catalog and run functions, never a store directly. Each one writes
one JSON line with its result to stdout (the logs are JSON lines too) and exits with:

- 0: done;
- 1: failed (a failed run, a `verify` problem, a guard stop, an integrity error);
- 2: usage, config or gating (a missing root, an invalid value, a command that HF allows only in a Job);
- 3: skipped (a run holds the lease: try again after it).

The roots resolve as a pair from `--lake` / `--restricted`, then `LAKEHOUSE_LAKE_ROOT` / `LAKEHOUSE_RESTRICTED_ROOT`,
then the bootstrap file that `lakehouse init` writes (§10.5). On HF, `restore`, `relocate` and `sweep --allow-large`
write catalog-control objects, `sweep --dry-run` and `delegate prove` hold the lease and open a working catalog like
the sweep, and `delegate purge` holds the lease. So they run only inside an HF Job that holds the gateway key
(§29.9); without it they stop before the lake is opened.
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import cached_property
from pathlib import Path
from typing import Any, Final, TextIO, cast, get_args

import httpx2
from pydantic import ValidationError

from lakehouse.card_rows import CardRowBuffer
from lakehouse.catalog.cleanup import CleanupPreview, CleanupReport, sweep_now, sweep_preview
from lakehouse.catalog.publish import read_current, roots_record
from lakehouse.catalog.relocate import relocate as relocate_lake
from lakehouse.catalog.restore import RestoreRecord
from lakehouse.catalog.restore import restore as restore_version
from lakehouse.catalog.verify import VerifyReport, verify_lake
from lakehouse.catalog.working import VersionInfo
from lakehouse.clock import utc_now
from lakehouse.compute.base import Delegation
from lakehouse.compute.registry import DEFAULT_COMPUTE_STEPS
from lakehouse.config.model import DelegateConfig, DelegateHfConfig, InstallKind, Settings, load_defaults
from lakehouse.config.store import PRUNABLE_BLOCKS
from lakehouse.credentials import CREDENTIALS_FILE_ENV, default_credentials_path
from lakehouse.delegate.open import open_delegation
from lakehouse.deploy.archive import repo_root, v2_tree
from lakehouse.deploy.build import stamp_release
from lakehouse.deploy.hf import HF_HOSTS, SpaceKind, deploy_space, deploy_token, space_api
from lakehouse.deploy.hosts import LOCAL_SSH, HfTarget, find_hf_target, load_hosts
from lakehouse.deploy.local import DeployMode
from lakehouse.deploy.local import deploy as deploy_to_host
from lakehouse.deploy.remote import LocalRemote, Remote, SshRemote
from lakehouse.deploy.rootsetup import prepare_root_setup, refuse_this_machine
from lakehouse.deploy.switch import WrapperHold, activate
from lakehouse.errors import (
    ConfigError,
    ConflictError,
    DeployError,
    LakehouseError,
    MissingRootError,
    RootMismatchError,
)
from lakehouse.formats import refused_fields
from lakehouse.ids.native import Provider
from lakehouse.install.manifest import (
    TOOLS,
    InstallManifest,
    TaskRecord,
    manifest_path,
    read_manifest,
    write_manifest,
)
from lakehouse.install.taskenv import STAGED_FOLDER, ScheduleSetup, install_environment, schedule_setup
from lakehouse.install.tools import find_tool_on_path
from lakehouse.limits import raise_open_file_limit, require_open_file_minimum
from lakehouse.ops.doctor import CheckResult, doctor_table, run_local_checks
from lakehouse.ops.doctor_hf import HfDoctorContext, StagingSubject, run_hf_checks
from lakehouse.ops.preflight import adapter_listing, preflight
from lakehouse.ops.status import DEFAULT_RUNS, ScheduleLine, status_json, status_report, status_text
from lakehouse.parsers.base import ProviderParser
from lakehouse.runs.run import ReparseTarget, RunResult, Trigger, exit_code, new_run_id, reparse_matches, run_ingestion
from lakehouse.schedule.base import TASK_NAME, ScheduleBackend, backend_for_host, rendered_digest
from lakehouse.schedule.roothelper import RootHelper, SystemApply
from lakehouse.service.base import (
    SERVICE_NAME,
    HelperService,
    ServiceBackend,
    StagedService,
    hold_path,
    service_command,
    service_environment,
    service_for_host,
)
from lakehouse.services.account import AccountService
from lakehouse.services.catalog import CatalogReads
from lakehouse.services.review import ReviewService
from lakehouse.services.runs import LocalRunTrigger, RunService, RunSummary
from lakehouse.services.schedule import ScheduleService, last_result_text
from lakehouse.services.settings import TIMELINE_LIMIT, SettingsService
from lakehouse.services.workflows import WorkflowService
from lakehouse.sources.base import ChannelAdapter
from lakehouse.startup import start_process
from lakehouse.storage.base import Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV, resolve_encryption_key
from lakehouse.storage.hub import error_text, no_clear_answer
from lakehouse.storage.keys import CanonicalKey
from lakehouse.storage.lease import own_holder_id
from lakehouse.storage.roots import (
    LAKE_ROOT_ENV,
    S3_ACCESS_KEY_ID_ENV,
    S3_SECRET_ACCESS_KEY_ENV,
    ResolvedRoots,
    default_bootstrap_file,
    init_lake,
    normalise_root,
    open_storage,
    resolve_roots,
    write_bootstrap,
)
from lakehouse.wiring import build_adapters, default_parsers, doctor_context, local_staging_subject
from lakehouse.wrapper.hold import hold_service, release_hold

__all__ = ["Deps", "build_parser", "main"]

_PROVIDERS: Final[frozenset[str]] = frozenset(get_args(Provider))
# `init` creates local roots (laptop, staging); for HF roots (`--profile hf`) the owner creates the buckets and init
# only saves their first config (ADR-018 clean slate).
_INIT_PROFILES: Final = ("laptop", "staging", "hf")
# The non-secret variables a scheduled task gets from the environment that installs it (§18), besides `LAKEHOUSE_*`.
# The web app's port and LAN origins (`web/main.py`, `web/socket.py`): the manifest records them for the service.
_PORT_ENV: Final = "APP_PORT"
_ORIGINS_ENV: Final = "LAKEHOUSE_APP_ORIGINS"
# how long `service restart` waits for the wrapper's acknowledgement of the hold (spec §8)
_HOLD_TIMEOUT_S: Final = 60.0
_DEFAULT_PORT: Final = 7860
# the commands that open a catalog: they stop below the open-file minimum (T12 spec D1)
_CATALOG_COMMANDS: Final = frozenset(
    {"init", "run", "reparse", "verify", "restore", "relocate", "sweep", "delegate", "decisions", "status"}
)


class UsageError(ValueError):
    """A command that cannot run as given: exit code 2, with the message."""


def _prompt_password() -> str:
    first = getpass.getpass("Operator password: ")
    if getpass.getpass("Repeat the password: ") != first:
        raise UsageError("the two passwords differ")
    return first


def _which(name: str) -> str | None:
    """A tool in the absolute folders of this process's PATH, never in the current folder (owner decision O13). init
    records it by its absolute path."""
    return find_tool_on_path(name, os.environ, windows=sys.platform == "win32")


def _prove(*args: Any, **options: Any) -> int:
    """`delegate.prove.prove`, loaded at its call: a command that does not delegate loads no code of the fan-out,
    as a run with `delegate.mode: off` loads none (`delegate.open`)."""
    from lakehouse.delegate.prove import prove

    return prove(*args, **options)


def _purge(*args: Any, **options: Any) -> int:
    """`delegate.purge.purge`, loaded at its call (see `_prove`)."""
    from lakehouse.delegate.purge import purge

    return purge(*args, **options)


def _local_doctor_checks(env: Mapping[str, str]) -> list[CheckResult]:
    """`lakehouse doctor`: every local check of this machine's install, in the order of spec §10.2. The CLI is the
    entry point, so it builds the doctor run's catalog reader and closes it (v2 AGENTS.md: one catalog reader)."""
    with ExitStack() as readers:

        def run_history(storage: Storage, checks_env: Mapping[str, str]) -> list[RunSummary]:
            catalog = readers.enter_context(CatalogReads(storage, env=checks_env))
            return RunService(storage, trigger=LocalRunTrigger(), catalog=catalog).history()

        return run_local_checks(doctor_context(env, run_history=run_history))


def _hf_doctor_checks(env: Mapping[str, str], hosts_file: Path | None) -> list[CheckResult]:
    """`doctor --hf` on this machine: the HF target of the hosts file, read with the tokens of this machine, and the
    staging bucket of each lake that this machine knows (delegation spec D19): the lake of its local install, and the
    lake of the HF target. A machine whose hosts file names no HF target skips the checks of the target."""
    from lakehouse.schedule.hf_jobs import HfJobsSchedule  # the jobs seam: the Hub client only when it is asked for

    target, no_target = find_hf_target(hosts_file, env=env)

    def named() -> HfTarget:
        if target is None:  # each check of the target skips before it asks for the lake or the jobs
            raise ConfigError(no_target)
        return target

    def lake() -> Storage:
        chosen = named()
        lake_root, restricted = f"hf://buckets/{chosen.lake_bucket}", f"hf://buckets/{chosen.restricted_bucket}"
        bootstrap = default_bootstrap_file(env)
        return open_storage(
            resolve_roots(cli_lake=lake_root, cli_restricted=restricted, env=env, bootstrap_file=bootstrap), env
        )

    def jobs() -> HfJobsSchedule:
        return HfJobsSchedule.for_job(env, named().scheduled_job_id)

    def main_tree() -> str | None:
        try:
            return v2_tree("main", repo=repo_root(Path.cwd()))
        except DeployError:  # no clone here, or no main: the build comparison with main is left out
            return None

    local = local_staging_subject(env)
    lakes = [] if local is None else [local]
    if target is not None:
        lakes.append(StagingSubject(f"the HF lake {target.lake_bucket}", lake, env))
    context = HfDoctorContext(
        env=env,
        target=target,
        api=space_api(),
        jobs=jobs,
        open_lake=lake,
        main_tree=main_tree,
        no_target=no_target,
        staging=tuple(lakes),
    )
    return run_hf_checks(context)


@dataclass(frozen=True)
class Deps:
    """What the CLI calls: the real functions by default, fakes in the tests."""

    env: Mapping[str, str]
    stdout: TextIO
    stdin: TextIO
    open_storage: Callable[[ResolvedRoots, Mapping[str, str]], Storage] = open_storage
    init_lake: Callable[..., Storage] = init_lake
    run: Callable[..., RunResult] = run_ingestion
    reparse: Callable[..., RunResult] = reparse_matches
    open_delegation: Callable[[Settings, Storage, Mapping[str, str]], Delegation | None] = open_delegation
    restore: Callable[..., RestoreRecord] = restore_version
    relocate: Callable[..., VersionInfo] = relocate_lake
    sweep: Callable[..., CleanupReport] = sweep_now
    sweep_preview: Callable[..., CleanupPreview] = sweep_preview
    prove: Callable[..., int] = _prove
    purge: Callable[..., int] = _purge
    verify: Callable[[Storage], VerifyReport] = verify_lake
    adapters: Callable[..., Mapping[str, ChannelAdapter]] = build_adapters
    parsers: Callable[[], Mapping[Provider, ProviderParser]] = default_parsers
    schedule_backend: Callable[..., ScheduleBackend] = backend_for_host
    read_password: Callable[[], str] = _prompt_password
    which: Callable[[str], str | None] = _which
    service_backend: Callable[..., ServiceBackend] = service_for_host
    doctor_checks: Callable[[Mapping[str, str]], list[CheckResult]] = _local_doctor_checks
    hf_doctor_checks: Callable[[Mapping[str, str], Path | None], list[CheckResult]] = _hf_doctor_checks
    root_helper: Callable[[], RootHelper] = RootHelper


class _Context:
    """One command's view of the roots, the lake and the operator; the lake opens only when a command reads it."""

    def __init__(self, deps: Deps, args: argparse.Namespace) -> None:
        self.deps = deps
        self.env = deps.env
        self.args = args
        self.bootstrap_file = default_bootstrap_file(deps.env)

    def resolve(self, lake: str | None, restricted: str | None) -> ResolvedRoots:
        return resolve_roots(cli_lake=lake, cli_restricted=restricted, env=self.env, bootstrap_file=self.bootstrap_file)

    @cached_property
    def resolved(self) -> ResolvedRoots:
        return self.resolve(self.args.lake, self.args.restricted)

    @cached_property
    def storage(self) -> Storage:
        return self.deps.open_storage(self.resolved, self.env)

    @cached_property
    def operator(self) -> str:
        chosen: str | None = self.args.operator
        return chosen or self.env.get("USERNAME") or self.env.get("USER") or self.env.get("LOGNAME") or "cli"

    def settings_service(self) -> SettingsService:
        return SettingsService(self.storage, self.resolved)

    def saved_settings(self) -> Settings:
        return self.settings_service().load()[0]

    def emit(self, payload: Mapping[str, Any]) -> None:
        self.deps.stdout.write(json.dumps(payload, ensure_ascii=False, default=_json_value) + "\n")
        self.deps.stdout.flush()


def _json_value(value: object) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Path | CanonicalKey):
        return str(value)
    raise TypeError(f"{type(value).__name__} is not JSON")


def _require_gateway(ctx: _Context, command: str, *resolved: ResolvedRoots) -> None:
    """On HF, the catalog-control writers run only with the gateway key, which only an HF Job holds (§29.9)."""
    on_hf = any(r.roots.lake.hf_bucket is not None for r in resolved)
    if on_hf and not (ctx.env.get(S3_ACCESS_KEY_ID_ENV) and ctx.env.get(S3_SECRET_ACCESS_KEY_ENV)):
        raise UsageError(
            f"{command} writes catalog-control objects: on HF it runs only inside an HF Job that the owner launches "
            f"with the gateway key (the Job secrets {S3_ACCESS_KEY_ID_ENV} and {S3_SECRET_ACCESS_KEY_ENV}); "
            "nothing was written"
        )


def _work_dir(run_id: str) -> Path:
    """A private work folder (mode 0700) for one run; never the current folder, which a scheduled task may not own."""
    return Path(tempfile.mkdtemp(prefix=f"lakehouse-{run_id}-"))


def _run_payload(command: str, result: RunResult) -> dict[str, Any]:
    return {
        "command": command,
        "status": result.status,
        "run_id": result.run_id,
        "counts": asdict(result.counts),
        "errors": [asdict(error) for error in result.errors],
    }


# --- the commands ----------------------------------------------------------------------------------------------------


def _init(ctx: _Context) -> int:
    args = ctx.args
    lake: str | None = args.init_lake or args.lake
    if not lake:
        raise UsageError("init needs the lake folder: lakehouse init --lake <path>")
    resolved = ctx.resolve(lake, args.init_restricted or args.restricted)
    hf = resolved.roots.lake.hf_bucket is not None
    if hf != (args.profile == "hf"):
        raise UsageError(
            "HF roots take --profile hf: the owner creates the HF buckets, and init saves their first config"
            if hf
            else "--profile hf takes HF roots (hf://buckets/<namespace>/<name>); a local lake takes laptop or staging"
        )
    key = resolve_encryption_key(resolved.roots, ctx.deps.env)  # also validates a set-but-bad key before creating
    # the install manifest of a local lake is complete before anything is written: a tool it cannot find stops init
    manifest = None if hf else _install_manifest(ctx, resolved)
    if hf:
        # The owner's EXISTING buckets: `open_storage` checks the token and the lease ledger and creates nothing. HF
        # installs resolve their roots from the environment, so no bootstrap file is written on this machine.
        storage, bootstrap = ctx.deps.open_storage(resolved, ctx.env), None
    else:
        storage, bootstrap = ctx.deps.init_lake(resolved, bootstrap_file=ctx.bootstrap_file), ctx.bootstrap_file
    service = SettingsService(storage, resolved)
    try:
        version, config = service.load()[1], "kept"
    except FileNotFoundError:
        defaults = load_defaults(args.profile)
        version, config = service.save(defaults, expected_version=0, operator=ctx.operator), "saved"
    record = roots_record(resolved.roots)
    result: dict[str, Any] = {
        "command": "init",
        "status": "ok",
        "lake": record["lake"],
        "restricted": record["restricted"],
        "bootstrap_file": bootstrap,
        "profile": args.profile,
        "config": config,
        "config_version": version,
        "encrypted": key is not None,
    }
    if manifest is not None:
        path = manifest_path(ctx.env)
        write_manifest(path, manifest)
        result["manifest"] = str(path)
        result["tools"] = dict(manifest.tools)  # the uv and the git that the tasks will run (owner decision O13)
    if resolved.roots.lake.local_path is not None and key is None:
        result["warning"] = {
            "kind": "local_lake_unencrypted",
            "message": (
                f"this local lake is NOT encrypted at rest; set {ENCRYPTION_KEY_ENV} and re-create the lake to "
                "encrypt it"
            ),
        }
    ctx.emit(result)
    return 0


def _pairs(values: Sequence[str], option: str) -> dict[str, str]:
    """`NAME=VALUE` options, split at the first `=`."""
    pairs: dict[str, str] = {}
    for item in values:
        name, sep, value = item.partition("=")
        if not sep or not name:
            raise UsageError(f"{option} takes NAME=VALUE, not {item!r}")
        pairs[name] = value
    return pairs


def _install_manifest(ctx: _Context, resolved: ResolvedRoots) -> InstallManifest:
    """The manifest that `init` writes (local-install spec §9). A value given on the command line wins; else the
    value of the install's existing manifest; else the default (the install folder is the lake folder's parent, the
    environment is the shell's non-secret install variables, the tools are found on this process's PATH)."""
    args, env = ctx.args, ctx.env
    record = roots_record(resolved.roots)
    existing = read_manifest(manifest_path(env))
    install_root = Path(args.install_root) if args.install_root else None
    if install_root is None:
        install_root = Path(existing.install_root) if existing else Path(record["lake"]).parent
    environment = dict(existing.environment) if existing else install_environment(env)
    environment.update(_pairs(args.env, "--env"))
    tools = {**(existing.tools if existing else {}), **_pairs(args.tool, "--tool")}
    unknown = sorted(set(tools) - set(TOOLS))
    if unknown:
        raise UsageError(f"init records the tools {', '.join(TOOLS)}, not {', '.join(unknown)}")
    for name in TOOLS:
        if name not in tools:
            found = ctx.deps.which(name)
            if found is None:
                raise UsageError(
                    f"init cannot find {name} on this PATH: pass --tool {name}=<absolute path> (a scheduled task and "
                    "an SSH command have the minimal PATH, so the manifest keeps the full path)"
                )
            tools[name] = found
    for name, path in tools.items():
        # the manifest's reader accepts an absolute path of either OS (a workstation can read it); init writes for
        # the OS that it runs on, so it checks there (reviews R3-C01, A11)
        if not Path(path).is_absolute():
            raise UsageError(f"the {name} path {path!r} is not absolute: give the full path (--tool {name}=<path>)")
    named = env.get(CREDENTIALS_FILE_ENV)
    default = default_credentials_path(env)
    if named:  # the shell's variable is this field's command line
        credentials: str | None = str(Path(named).absolute())
    elif existing is not None and existing.credentials_file is not None:
        credentials = existing.credentials_file
    else:
        credentials = str(default) if default.is_file() else None
    origins = list(args.origin) or (
        existing.app_origins if existing else [o.strip() for o in env.get(_ORIGINS_ENV, "").split(",") if o.strip()]
    )
    port = args.port or (existing.app_port if existing else int(env.get(_PORT_ENV, str(_DEFAULT_PORT))))
    return InstallManifest(
        kind="local",
        install_root=str(install_root),
        lake_root=record["lake"],
        restricted_root=record["restricted"],
        mode=args.mode or (existing.mode if existing else "user"),
        run_as=args.run_as or (existing.run_as if existing else None),
        environment=environment,
        credentials_file=credentials,
        log_dir=existing.log_dir if existing and not args.install_root else str(install_root / "logs"),
        app_port=port,
        app_origins=origins,
        tools=tools,
        schedule=existing.schedule if existing else None,
        service=existing.service if existing else None,
        build=existing.build if existing else None,
        updated_at=datetime.now(UTC),
    )


@dataclass(frozen=True)
class ObservedRun:
    """What `observe_run` gives its caller to hand to the run (telemetry spec B7, B9)."""

    #: The exporter fills it with the rows of the card spans; the run drains it before each catalog publish.
    card_rows: CardRowBuffer
    #: The per-run objects (`log`, `steps`) whose last write failed, each with its cause.
    write_failures: Callable[[], Mapping[str, str]]


@contextmanager
def observe_run(storage: Any, run_id: str, env: Mapping[str, str]) -> Generator[ObservedRun, None, None]:
    """Install a run's observability for the duration of one run (plan Task 10): secret masking, the OTel export
    provider that writes finished spans to the run's observability object, and the log collector that writes its
    masked log copy. ONLY the run entrypoints call this — never the web app, so the Space has no path to write the
    object (OBS-B32). The Space installs the `off`/read path only (it never runs ingestion, §17.1).

    It gives the run's card row buffer (telemetry spec B7): the exporter fills it with the rows of the card spans,
    and the run, which gets the same buffer, drains it into the lake before each catalog publish. It also gives the
    question that the run asks before each publish: which per-run object could not be written (spec B9).

    The log collector is the holder of the run's log lines: the compute match loop holds and ticks it (spec B8).

    A run writes both per-run objects after its last catalog publish too. So at the end this tries each failed write
    once more, and it tells what still fails in one log line on stdout: no `ops_errors` row can hold it then."""
    import logging as _logging
    from importlib.metadata import version

    from lakehouse.logging import get_logger, install_secret_masking, remove_secret_masking
    from lakehouse.observability import (
        RATE_TABLE_DATE,
        ObservabilityWriter,
        collect_logs,
        platform_rate,
        retry_failed_writes,
        telemetry_write_failures,
    )
    from lakehouse.platform_info import read_processor, resolve_platform, resource_attributes
    from lakehouse.telemetry import install_providers, set_log_holder
    from lakehouse.telemetry_export import LakeSpanExporter

    install_secret_masking(env)
    # the resource names where the run executes and on what processor, once for every span (telemetry spec B12)
    where = resolve_platform(env)
    resource = resource_attributes(where, read_processor(env), service_version=version("lakehouse"))
    # the rate of the run's platform and instance type; a rate that the dated table does not hold is stored as null
    rate, _unknown = platform_rate(where.platform, where.instance_type)
    cards = CardRowBuffer(rate_usd_per_hour=rate, rate_table_date=RATE_TABLE_DATE)
    writer = ObservabilityWriter(storage, run_id)
    install_providers("export", exporter=LakeSpanExporter(writer, cards=cards), resource=resource)
    handler = collect_logs(storage, run_id)
    root = _logging.getLogger("lakehouse")
    root.addHandler(handler)
    set_log_holder(handler)
    try:
        yield ObservedRun(card_rows=cards, write_failures=lambda: telemetry_write_failures(handler, writer))
    finally:
        set_log_holder(None)
        root.removeHandler(handler)
        install_providers("off")
        # after the collector has left the logger: the line below goes to stdout only
        for name, cause in retry_failed_writes(handler, writer).items():
            get_logger(__name__).warning("telemetry failed", extra={"run_id": run_id, "object": name, "cause": cause})
        remove_secret_masking()


def _preflight(ctx: _Context) -> int:
    """`run --preflight`: every step of a run before the lease, one line each; no lease, no write (spec §10.4)."""
    report = preflight(
        ctx.env, list_pining=adapter_listing(ctx.deps.adapters, ctx.env), open_storage=ctx.deps.open_storage
    )
    for step in report.steps:
        ctx.emit({"command": "run", "preflight": step.name, "ok": step.ok, "detail": step.detail})
    failed = next((step for step in report.steps if not step.ok), None)
    if failed is None:
        ctx.emit({"command": "run", "status": "ok", "preflight": True})
        return 0
    ctx.emit({"command": "run", "status": "failed", "preflight": True, "message": f"{failed.name}: {failed.detail}"})
    return 1


def _doctor(ctx: _Context) -> int:
    """Every local check (spec §10.2), or with `--hf` the HF checks (§10.3): a readable table, or one JSON object per
    check; exit 1 when one fails."""
    if ctx.args.hf:
        results = ctx.deps.hf_doctor_checks(ctx.env, Path(ctx.args.hosts) if ctx.args.hosts else None)
    else:
        results = ctx.deps.doctor_checks(ctx.env)
    if ctx.args.json:
        for result in results:
            ctx.emit(asdict(result))
    else:
        ctx.deps.stdout.write(doctor_table(results))
        ctx.deps.stdout.flush()
    return 1 if any(result.result == "fail" for result in results) else 0


def _deploy(ctx: _Context) -> int:
    """`deploy <host>` on the workstation (spec §12): build a release on a local install, switch to it, run its
    doctor; or `--rollback`, or `--reactivate`."""
    args = ctx.args
    if args.root_setup:
        return _deploy_root_setup(ctx)
    if args.commit and (args.rollback or args.reactivate):
        raise UsageError("--commit names a build to deploy: --rollback and --reactivate take none")
    if args.host in HF_HOSTS:
        return _deploy_hf(ctx, HF_HOSTS[args.host])
    if args.confirm:
        raise UsageError("--confirm is for hf-space and hf-job: a local deploy names its host only")
    host = load_hosts(Path(args.hosts) if args.hosts else None, env=ctx.env).host(args.host)
    remote: Remote = LocalRemote() if host.ssh == LOCAL_SSH else SshRemote(host.ssh)
    mode: DeployMode = "rollback" if args.rollback else "reactivate" if args.reactivate else "deploy"
    report = deploy_to_host(host, remote=remote, repo=repo_root(Path.cwd()), rev=args.commit or "HEAD", mode=mode)
    for step in report.steps:
        ctx.emit({"command": "deploy", "host": host.name, "step": step})
    ctx.emit(
        {
            "command": "deploy",
            "status": "ok" if report.ok else "failed",
            "host": host.name,
            "release": report.release,
            "built": report.built,
            "doctor_failed": list(report.doctor_failed),
            "message": report.message,
        }
    )
    return 0 if report.ok else 1


def _deploy_root_setup(ctx: _Context) -> int:
    """`deploy <host> --root-setup [--commit <rev>]` (local-install spec §7, owner decision O19): the one-time setup
    of the root helper of a macOS system-mode install, from the workstation's git, with the host's `sudo` prompt in
    this terminal. It prints the commit first."""
    args = ctx.args
    if args.host in HF_HOSTS:
        raise UsageError("--root-setup sets up the root helper of a local macOS install: hf-space and hf-job have none")
    if args.rollback or args.reactivate or args.confirm:
        raise UsageError("--root-setup takes no --rollback, --reactivate or --confirm: it sets up the root helper only")
    host = load_hosts(Path(args.hosts) if args.hosts else None, env=ctx.env).host(args.host)
    refuse_this_machine(host)
    remote = SshRemote(host.ssh)
    plan = prepare_root_setup(
        host, remote=remote, repo=repo_root(Path.cwd()), rev=args.commit or "HEAD", terminal=ctx.deps.stdin.isatty()
    )
    ctx.emit(
        {
            "command": "deploy",
            "host": host.name,
            "step": "root-setup",
            "commit": plan.commit,
            "setup_sha256": plan.digest,
        }
    )
    code = remote.interactive(plan.argv)
    message = (
        f"the root helper of {host.name} is set up: lakehouse doctor there shows check 18 (root.helper) ok"
        if code == 0
        else f"the root setup on {host.name} ended with exit {code}: its message is above"
    )
    ctx.emit(
        {
            "command": "deploy",
            "status": "ok" if code == 0 else "failed",
            "host": host.name,
            "root_setup": code,
            "message": message,
        }
    )
    return 0 if code == 0 else 1


def _deploy_hf(ctx: _Context, kind: SpaceKind) -> int:
    """`deploy hf-space|hf-job --confirm <Space id>` (spec §12.5): an outward action, each use with the owner's yes;
    then `doctor --hf`."""
    from lakehouse.schedule.hf_jobs import HfJobsSchedule  # the jobs seam: the Hub client only when it is asked for

    args = ctx.args
    if args.reactivate:
        raise UsageError("--reactivate is for a local install: an HF Space builds again on each upload")
    if not args.confirm:
        raise UsageError(f"{args.host} needs --confirm <the Space id of the hosts file>: a deploy to HF is outward")
    hosts_file = Path(args.hosts) if args.hosts else None
    target = load_hosts(hosts_file, env=ctx.env).hf_target()

    def restore_point() -> int:
        lake_root, restricted = f"hf://buckets/{target.lake_bucket}", f"hf://buckets/{target.restricted_bucket}"
        return read_current(ctx.deps.open_storage(ctx.resolve(lake_root, restricted), ctx.env)).seq

    result = deploy_space(
        target,
        kind,
        rev=args.commit or "HEAD",
        confirm=args.confirm,
        token=deploy_token(ctx.env),
        rollback=args.rollback,
        api=space_api(),
        repo=repo_root(Path.cwd()),
        jobs=HfJobsSchedule.for_job(ctx.env, target.scheduled_job_id) if kind == "job" else None,
        restore_point=restore_point if kind == "job" else None,
    )
    for step in result.steps:
        ctx.emit({"command": "deploy", "host": args.host, "step": step})
    failed = [check.id for check in ctx.deps.hf_doctor_checks(ctx.env, hosts_file) if check.result == "fail"]
    message = result.message + (
        f"; doctor --hf failed: {', '.join(failed)}" if failed else "; doctor --hf: no check fails"
    )
    ok = result.ok and not failed
    ctx.emit(
        {
            "command": "deploy",
            "status": "ok" if ok else "failed",
            "host": args.host,
            "space": result.space,
            "release": result.release,
            "restore_point": result.restore_point,
            "stage": result.stage,
            "doctor_failed": failed,
            "message": message,
        }
    )
    return 0 if ok else 1


def _installed(ctx: _Context) -> InstallManifest:
    manifest = read_manifest(manifest_path(ctx.env))
    if manifest is None:
        raise UsageError(f"no install manifest at {manifest_path(ctx.env)}: lakehouse init --install-root <path>")
    return manifest


def _service_backend(ctx: _Context, manifest: InstallManifest) -> ServiceBackend:
    """The web service's OS manager, as every command builds it: the wrapper command, launchd's native capture (O15),
    and the install root as the working folder (O16). One builder, so no command renders another definition."""
    return ctx.deps.service_backend(
        command=service_command(manifest), native_log=True, working_dir=Path(manifest.install_root)
    )


def _schedule_backend(ctx: _Context, setup: ScheduleSetup) -> ScheduleBackend:
    """The scheduled task's OS manager, as every command builds it from the schedule's inputs: the command, launchd's
    native capture (O15) and the working folder (O16). One builder, so no command renders another definition."""
    return ctx.deps.schedule_backend(command=setup.command, native_log=setup.native_log, working_dir=setup.working_dir)


def _deploy_stamp(ctx: _Context) -> int:
    """`deploy-stamp`, the install side of a deploy (hidden): the new release's build stamp, after `uv sync`."""
    manifest = _installed(ctx)
    stamp = stamp_release(
        Path(manifest.install_root),
        ctx.args.release,
        commit=ctx.args.commit,
        root_tree=ctx.args.root_tree,
        clock=utc_now,
    )
    ctx.emit(
        {
            "command": "deploy-stamp",
            "status": "ok",
            "release": stamp.tree,
            "version": stamp.version,
            "floor": stamp.floor,
        }
    )
    return 0


def _deploy_activate(ctx: _Context) -> int:
    """`deploy-activate`, the install side of a deploy (hidden): the switch of spec §12.3 step 4, run by the new
    release's CLI: the hold, the deploy lease, `current`, then the re-execution."""
    manifest = _installed(ctx)
    release: str = ctx.args.release
    storage = ctx.deps.open_storage(ctx.resolve(manifest.lake_root, manifest.restricted_root), ctx.env)
    service = manifest.service

    def running() -> bool:
        if service is None:
            return False
        return _service_backend(ctx, manifest).status().running

    result = activate(
        Path(manifest.install_root),
        release,
        rollback=ctx.args.rollback,
        storage=storage,
        holder=own_holder_id("deploy"),
        hold=WrapperHold(hold_path(manifest), running=running, holder=f"deploy {release[:12]}"),
        manifest_file=manifest_path(ctx.env),
    )
    ctx.emit({"command": "deploy-activate", **asdict(result)})
    return 0 if result.status == "switched" else 1


def _schedule_line(ctx: _Context) -> ScheduleLine:
    """The schedule part of `status`: the saved schedule, and the next run that the OS task gives."""
    try:
        saved = ctx.saved_settings().schedule
    except FileNotFoundError:
        return ScheduleLine(False, None, None, "the lake has no saved config yet, so no schedule")
    if not saved.enabled or saved.cron is None:
        return ScheduleLine(False, None, None, "the saved schedule is off")
    if ctx.resolved.roots.lake.hf_bucket is not None:
        return ScheduleLine(True, None, "hf_jobs", f"cron {saved.cron} runs as an HF Job: lakehouse doctor --hf")
    setup = _schedule_setup(ctx, need_lake=False)
    status = _schedule_backend(ctx, setup).status()
    if not status.installed:
        note = f"cron {saved.cron}; the OS task is not installed: lakehouse schedule install"
        return ScheduleLine(True, None, status.backend, note)
    return ScheduleLine(
        True, status.next_run, status.backend, f"cron {saved.cron}; last result {last_result_text(status)}"
    )


def _status(ctx: _Context) -> int:
    """`status`: the runs, the compute completeness, the lease, the schedule and the build (spec §11). The CLI is the
    entry point, so it builds the command's one catalog reader and closes it (v2 AGENTS.md)."""
    limit: int = ctx.args.runs
    if not 1 <= limit <= TIMELINE_LIMIT:
        raise UsageError(f"--runs must be 1 to {TIMELINE_LIMIT}")
    with CatalogReads(ctx.storage, env=ctx.env) as catalog:
        report = status_report(
            ctx.storage,
            runs=RunService(ctx.storage, trigger=LocalRunTrigger(), catalog=catalog),
            workflows=WorkflowService(ctx.storage, catalog=catalog),
            limit=limit,
            clock=utc_now,
            schedule=lambda: _schedule_line(ctx),
            manifest=read_manifest(manifest_path(ctx.env)),
            env=ctx.env,
        )
    if ctx.args.json:
        ctx.emit({"command": "status", "status": "ok", **status_json(report)})
    else:
        ctx.deps.stdout.write(status_text(report))
        ctx.deps.stdout.flush()
    return 0


def _run(ctx: _Context) -> int:
    if ctx.args.preflight:
        return _preflight(ctx)
    trigger: Trigger = ctx.args.trigger
    settings = ctx.saved_settings()
    adapters = ctx.deps.adapters(settings, env=ctx.env)
    run_id = new_run_id(datetime.now(UTC))
    work = _work_dir(run_id)
    try:
        with observe_run(ctx.storage, run_id, ctx.env) as observed:
            result = ctx.deps.run(
                storage=ctx.storage,
                trigger=trigger,
                adapters=adapters,
                parsers=ctx.deps.parsers(),
                run_id=run_id,
                holder_id=own_holder_id(trigger),
                work_dir=work,
                env=ctx.env,
                settings=settings,
                compute=DEFAULT_COMPUTE_STEPS,  # a CLI run executes the calc layer (spec D9); library default stays ()
                card_rows=observed.card_rows,  # the run stores the card rows that its exporter gathers (spec B7)
                write_failures=observed.write_failures,  # and it records a per-run object that was not written (B9)
                # with `delegate.mode: hf` the run gives its stale tracking matches to jobs (delegation spec D2)
                delegation=ctx.deps.open_delegation(settings, ctx.storage, ctx.env),
            )
    finally:
        shutil.rmtree(work, ignore_errors=True)  # a scratch folder: the run has published or kept nothing in it
    ctx.emit(_run_payload("run", result))
    return exit_code(result)


def _reparse_target(text: str | None) -> ReparseTarget:
    if text is None:
        return "all"
    provider, _, native = text.partition(":")
    if provider not in _PROVIDERS or not native:
        raise UsageError(f"--match takes <provider>:<native match id>, with a provider of {sorted(_PROVIDERS)}")
    return (provider, native)  # type: ignore[return-value] - checked against the Provider literal above


def _reparse(ctx: _Context) -> int:
    target = _reparse_target(ctx.args.match)
    run_id = new_run_id(datetime.now(UTC))
    work = _work_dir(run_id)
    try:
        with observe_run(ctx.storage, run_id, ctx.env) as observed:
            result = ctx.deps.reparse(
                storage=ctx.storage,
                parsers=ctx.deps.parsers(),
                target=target,
                run_id=run_id,
                holder_id=own_holder_id("reparse"),
                work_dir=work,
                env=ctx.env,
                compute=DEFAULT_COMPUTE_STEPS,  # a CLI reparse executes the calc layer too (spec D9)
                card_rows=observed.card_rows,
                write_failures=observed.write_failures,
                # so it delegates as a run does: a new parser version can make every match stale (spec D2)
                delegation=ctx.deps.open_delegation(ctx.saved_settings(), ctx.storage, ctx.env),
            )
    finally:
        shutil.rmtree(work, ignore_errors=True)  # a scratch folder, as for a run
    ctx.emit(_run_payload("reparse", result))
    return exit_code(result)


def _verify(ctx: _Context) -> int:
    report = ctx.deps.verify(ctx.storage)
    status = "failed" if report.problems else "ok"
    ctx.emit({"command": "verify", "status": status, **asdict(report)})
    return 1 if report.problems else 0


def _restore(ctx: _Context) -> int:
    _require_gateway(ctx, "restore", ctx.resolved)
    record = ctx.deps.restore(
        ctx.storage,
        target_seq=ctx.args.to,
        operator=ctx.operator,
        settings=ctx.saved_settings(),
        env=ctx.env,
    )
    ctx.emit({"command": "restore", "status": "ok", **asdict(record)})
    return 0


def _relocate(ctx: _Context) -> int:
    args = ctx.args
    if args.lake or args.restricted:
        raise UsageError("relocate names its roots with --from and --to: leave out --lake and --restricted")
    old = ctx.resolve(args.source, args.source_restricted)
    new = ctx.resolve(args.target, args.target_restricted)
    _require_gateway(ctx, "relocate", old, new)
    storage = ctx.deps.open_storage(new, ctx.env)
    settings = SettingsService(storage, new).load()[0]
    info = ctx.deps.relocate(storage, old_roots=old.roots, new_roots=new.roots, settings=settings, env=ctx.env)
    bootstrap = "unchanged"
    try:
        stored = ctx.resolve(None, None) if not ctx.env.get(LAKE_ROOT_ENV) else None
    except MissingRootError:
        stored = None
    if stored is not None and _same(roots_record(stored.roots), roots_record(old.roots)):
        record = roots_record(new.roots)
        write_bootstrap(ctx.bootstrap_file, lake=record["lake"], restricted=record["restricted"])
        bootstrap = "updated"
    record = roots_record(new.roots)
    manifest, message = _relocate_manifest(ctx.env, old=roots_record(old.roots), new=record)
    if bootstrap != "updated" and manifest != "updated" and new.roots.lake.local_path is not None:
        # the catalog moved, nothing recorded the new roots, and a second relocate is refused (reviews A15, R6-C01)
        init = _command_line("lakehouse", "init", "--lake", record["lake"], "--restricted", record["restricted"])
        message = (
            f"neither a bootstrap file nor an install manifest in {manifest_path(ctx.env).parent} names the old roots, "
            "so no install records the new ones; if this lake belongs to an install, set LAKEHOUSE_CONFIG_DIR to its "
            f"config folder and run {init} (deploy.md: Move a lake)"
        )
    ctx.emit(
        {
            "command": "relocate",
            "status": "ok",
            "seq": info.seq,
            "lake": record["lake"],
            "restricted": record["restricted"],
            "bootstrap": bootstrap,
            "manifest": manifest,
            **({"message": message} if message else {}),
        }
    )
    return 0


def _command_line(*words: str) -> str:
    """Words as one command line that this machine's shell reads back as the same words (review R6-C02: a root with a
    space printed as two words): POSIX quoting on macOS and Linux; on Windows the command-line form, which puts a word
    with a space in double quotes."""
    return subprocess.list2cmdline(words) if sys.platform == "win32" else shlex.join(words)


def _relocate_manifest(
    env: Mapping[str, str], *, old: Mapping[str, str], new: Mapping[str, str]
) -> tuple[str, str | None]:
    """Keep the install manifest in step with a relocate (owner decision O9). Every task of a local install takes its
    roots from the manifest (local-install spec §7, §9), so a manifest that names the old roots gets the new ones, and
    the message names the commands that render the installed task files again. A manifest of other roots is not the
    record of this lake and stays as it is."""
    path = manifest_path(env)
    manifest = read_manifest(path)
    if manifest is None:
        return "absent", None
    if not _same({"lake": manifest.lake_root, "restricted": manifest.restricted_root}, old):
        return "unchanged", None
    roots = {"lake_root": new["lake"], "restricted_root": new["restricted"], "updated_at": datetime.now(UTC)}
    write_manifest(path, manifest.model_copy(update=roots))
    installed = [
        command
        for command, record in (
            ("lakehouse schedule install", manifest.schedule),
            ("lakehouse service install", manifest.service),
        )
        if record is not None
    ]
    held = (
        "; the installed task files still hold the old roots (in system mode each install applies them through the "
        "root helper on macOS, and prints its sudo commands elsewhere)"
    )
    steps = ", then ".join([*installed, "lakehouse doctor"])
    return "updated", f"the install manifest names the new roots{held if installed else ''}: run {steps}"


def _same(left: Mapping[str, str], right: Mapping[str, str]) -> bool:
    return all(normalise_root(left[root]) == normalise_root(right[root]) for root in ("lake", "restricted"))


def _read_key_list(path: Path) -> frozenset[CanonicalKey]:
    """The `--expect` list: one canonical key per line, as `sweep --dry-run --list-file` writes it."""
    lines = [line.strip() for line in path.read_bytes().decode("utf-8").splitlines()]
    keys = frozenset(CanonicalKey.parse(line) for line in lines if line)
    if not keys:
        raise UsageError(f"the --expect list {path} has no key: write it with sweep --dry-run --list-file")
    return keys


def _sweep_preview(ctx: _Context) -> int:
    """`sweep --dry-run` (T12 plan Task 5 Step 3): what `sweep --allow-large` would delete; nothing changes."""
    args = ctx.args
    if args.allow_large or args.expect is not None:
        raise UsageError("sweep --dry-run changes nothing: leave out --allow-large and --expect")
    _require_gateway(ctx, "sweep --dry-run", ctx.resolved)
    preview = ctx.deps.sweep_preview(ctx.storage, settings=ctx.saved_settings(), env=ctx.env)
    keys = [str(key) for key in preview.keys()]
    if args.list_file is not None:
        Path(args.list_file).write_bytes("".join(f"{key}\n" for key in keys).encode("utf-8"))
    ctx.emit(
        {
            "command": "sweep",
            "status": "ok",
            "dry_run": True,
            "doomed": len(preview.doomed),
            "exempted": preview.exempted,
            "counted": preview.counted,
            "objects_listed": preview.objects_listed,
            "over_guard": preview.counted > preview.max_fraction * preview.objects_listed,
            "pruned_versions": preview.pruned_versions,
            "ducklake_listed": len(preview.ducklake_listed),
            "keys": keys,
            "list_file": args.list_file,
        }
    )
    return 0


def _sweep(ctx: _Context) -> int:
    args = ctx.args
    if args.dry_run:
        return _sweep_preview(ctx)
    if args.expect is not None and not args.allow_large:
        raise UsageError("--expect goes with sweep --allow-large: it bounds what the lifted guard may delete")
    if not args.allow_large:
        raise UsageError(
            "sweep runs only with --allow-large (or --dry-run, which deletes nothing): a run's own cleanup already "
            "sweeps under the 10 % guard; check the list of the stopped sweep first"
        )
    if args.list_file is not None:
        raise UsageError("--list-file goes with sweep --dry-run; sweep --allow-large reads a list with --expect")
    expected = _read_key_list(Path(args.expect)) if args.expect is not None else None
    _require_gateway(ctx, "sweep --allow-large", ctx.resolved)
    report = ctx.deps.sweep(ctx.storage, settings=ctx.saved_settings(), env=ctx.env, expected=expected)
    ctx.emit(
        {
            "command": "sweep",
            "status": "ok",
            "swept": [str(key) for key in report.swept],
            "pruned_versions": report.pruned_versions,
            "ducklake_deleted": len(report.ducklake_deleted),
            "expired_snapshots": report.expired_snapshots,
        }
    )
    return 0


def _delegate_option(key: str) -> str:
    """The option of `delegate prove` for one key of the `delegate` block: `max_jobs` is `--max-jobs`."""
    return "--" + key.replace("_", "-")


def _proof_matches(args: argparse.Namespace) -> list[int] | str:
    """The one choice of matches of `delegate prove` (plan decision 20)."""
    given: list[list[int] | str] = []
    if args.match is not None:
        given.append(cast(list[int], args.match))
    if args.sample:
        given.append("sample")
    if args.all_matches:
        given.append("all")
    if len(given) != 1:
        raise UsageError(
            "delegate prove takes one choice of matches: --match <key> (repeatable), --sample (the match with the "
            "fewest and the match with the most player rows of each provider) or --all"
        )
    return given[0]


def _proof_config(args: argparse.Namespace, saved: DelegateConfig) -> DelegateConfig:
    """The `delegate` block of one proof: the value of an option, else the saved value. The mode is `hf`, because a
    proof always uses the jobs. Nothing is saved (spec D19)."""
    hf: dict[str, Any] = saved.hf.model_dump()
    for key in DelegateHfConfig.model_fields:
        value: str | None = getattr(args, f"hf_{key}")
        if value is not None:
            hf[key] = value
    if hf["namespace"] is None or hf["bucket"] is None:
        raise UsageError(
            "delegate prove needs the staging bucket: give --namespace and --bucket, or save delegate.hf.namespace "
            "and delegate.hf.bucket with `lakehouse config set`"
        )
    min_matches: Any = saved.min_matches if args.min_matches is None else args.min_matches
    try:
        return DelegateConfig.model_validate({"mode": "hf", "min_matches": min_matches, "hf": hf})
    except ValidationError as exc:
        raise UsageError(f"delegate prove: {refused_fields(exc, 'delegate')}") from exc


def _delegate(ctx: _Context) -> int:
    """`delegate prove` and `delegate purge` (delegation spec D19). Each line that the command gives is one JSON
    document, written as it comes: a proof can take hours."""
    args = ctx.args

    def out(line: str) -> None:
        ctx.deps.stdout.write(line + "\n")
        ctx.deps.stdout.flush()

    if args.action == "purge":
        _require_gateway(ctx, "delegate purge", ctx.resolved)

        def confirm(question: str) -> str:
            # The question goes to the error stream: each line of the output is a JSON document.
            sys.stderr.write(question)
            sys.stderr.flush()
            return ctx.deps.stdin.readline().rstrip("\r\n")  # no line (a script with no input) is no answer

        return ctx.deps.purge(
            ctx.storage, ctx.saved_settings(), blocks_only=args.blocks, confirm=confirm, env=ctx.env, out=out
        )
    matches = _proof_matches(args)
    _require_gateway(ctx, "delegate prove", ctx.resolved)
    settings = ctx.saved_settings()
    config = _proof_config(args, settings.delegate)
    work = _work_dir("prove")
    try:
        return ctx.deps.prove(ctx.storage, settings, config, matches=matches, env=ctx.env, work_dir=work, out=out)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _schedule_setup(ctx: _Context, *, need_lake: bool) -> ScheduleSetup:
    """The schedule's inputs: from the install manifest, or without one from this shell's non-secret variables and
    the lake's roots. The web composition builds them with the same function (local-install spec §3.5, §7). `status`
    and `uninstall` work without a lake."""
    try:
        record = roots_record(ctx.resolved.roots)
    except MissingRootError:
        if need_lake:
            raise
        record = {"lake": "", "restricted": ""}
    return schedule_setup(ctx.env, lake_root=record["lake"], restricted_root=record["restricted"])


def _schedule_mode(ctx: _Context, setup: ScheduleSetup) -> tuple[bool, str | None]:
    """System or user mode and the run-as account: the manifest's when the install has one (spec §7), else the flags."""
    args = ctx.args
    if setup.manifest is None:
        if args.system and not args.run_as:
            raise UsageError("--system needs --run-as <user>: a system-level task runs as the operator, never as root")
        return bool(args.system), args.run_as
    if (args.system and not setup.system) or (args.run_as and args.run_as != setup.run_as):
        raise UsageError(
            f"the install manifest sets the mode ({'system' if setup.system else 'user'}, run as {setup.run_as}): "
            "change it with lakehouse init --mode <system|user> --run-as <user>"
        )
    return setup.system, setup.run_as


def _schedule(ctx: _Context) -> int:
    action: str = ctx.args.action
    setup = _schedule_setup(ctx, need_lake=action == "install")
    system, run_as = _schedule_mode(ctx, setup)
    if action == "install":
        settings: SettingsService | None = ctx.settings_service()
    elif action == "status":
        try:
            settings = ctx.settings_service()
        except MissingRootError:  # no lake named here: the status, without the drift against the saved schedule
            settings = None
    else:
        settings = None
    service = ScheduleService(
        settings,
        _schedule_backend(ctx, setup),
        env=setup.env,
        system=system,
        run_as=run_as,
        stage_folder=setup.stage_folder,
        helper=ctx.deps.root_helper() if system else None,
    )
    result: dict[str, Any] = {"command": "schedule", "status": "ok", "action": action}
    result["mode"] = "system" if system else "user"
    recorded = True
    if action == "install":
        if service.helper_mode:  # macOS: the root helper applies it; no root step waits for the owner (O19)
            recorded = _applied(result, service.apply())
            status = service.get()
        elif system:  # no Python as root: the files go to the install folder, the owner runs the commands (spec §7)
            steps = service.stage()
            result |= {"staged": [str(path) for path in steps.files], "commands": list(steps.commands)}
            status = service.get()
        else:
            status = service.install()
        if recorded:
            _record_task(
                ctx,
                setup.manifest,
                "schedule",
                TaskRecord(backend=status.backend, label=TASK_NAME, digest=service.digest()),
            )
    elif action == "uninstall":
        if service.helper_mode:
            _applied(result, service.remove())
            status = service.get()
        elif system:
            result["commands"] = list(service.removal())
            status = service.get()
        else:
            status = service.uninstall()
    else:
        state = service.state()
        status = state.status
        if state.drift is not None:
            result |= {"drift": state.drift.state, "differing": list(state.drift.differing)}
            result["commands"] = list(state.commands)
            if state.setup is not None:
                result["setup"] = state.setup
    ctx.emit({**result, **asdict(status)})
    return 0 if result["status"] == "ok" else 1


def _applied(result: dict[str, Any], applied: SystemApply) -> bool:
    """The root helper's result in a JSON line (owner decision O19): `root` (`current`, `applied` or `stale`), the
    detail, and the setup command when the helper is not set up. A stale task fails the command. True when the OS
    task is in force."""
    result |= {"root": applied.state, "detail": applied.detail}
    if applied.setup is not None:
        result["setup"] = applied.setup
    if applied.state == "stale":
        result["status"] = "failed"
        return False
    return True


def _record_task(ctx: _Context, manifest: InstallManifest | None, field: str, record: TaskRecord) -> None:
    """Record an installed task or service in the install manifest (spec §9), when the install has one."""
    if manifest is not None:
        updated = manifest.model_copy(update={field: record, "updated_at": datetime.now(UTC)})
        write_manifest(manifest_path(ctx.env), updated)


def _restart(backend: ServiceBackend, manifest: InstallManifest) -> dict[str, Any]:
    """`service restart` without root (spec §8): hold, so the wrapper stops the web process, then release, so the
    wrapper starts again from `current`. A service that does not run has no web process to hold: say so."""
    if not backend.status().running:
        return {
            "held": False,
            "message": "no web process runs: there is nothing to hold (start it with lakehouse service install)",
        }
    hold = hold_path(manifest)
    hold_service(hold, holder="service restart", timeout_s=_HOLD_TIMEOUT_S)
    release_hold(hold)
    return {"held": True, "message": "the web process stopped; the wrapper starts it again from current"}


def _service(ctx: _Context) -> int:
    action: str = ctx.args.action
    manifest = read_manifest(manifest_path(ctx.env))
    if manifest is None:
        raise UsageError(
            "the web service runs from an install: write its manifest first (lakehouse init --lake <path>)"
        )
    system = manifest.mode == "system"
    env = service_environment(manifest)
    backend = _service_backend(ctx, manifest)
    result: dict[str, Any] = {"command": "service", "status": "ok", "action": action}
    result["mode"] = "system" if system else "user"
    if action == "install":
        recorded = True
        if system and isinstance(backend, HelperService):  # macOS: the root helper loads it (spec §7, §8, O19)
            applied = backend.apply_system(env=env, run_as=manifest.run_as, helper=ctx.deps.root_helper())
            recorded = _applied(result, applied)
        elif system:  # no Python as root: the files go to the install folder, the owner runs the commands (spec §7, §8)
            folder = Path(manifest.install_root) / STAGED_FOLDER
            steps = _staged_service(backend).stage_system(env=env, run_as=manifest.run_as, folder=folder)
            result |= {"staged": [str(path) for path in steps.files], "commands": list(steps.commands)}
        else:
            backend.install_user(env=env)
        if recorded:
            digest = rendered_digest(backend.render(system=system, env=env, run_as=manifest.run_as))
            record = TaskRecord(backend=backend.status().backend, label=SERVICE_NAME, digest=digest)
            _record_task(ctx, manifest, "service", record)
    elif action == "uninstall":
        if system and isinstance(backend, HelperService):
            _applied(result, backend.remove_system(ctx.deps.root_helper()))
        elif system:
            result["commands"] = list(_staged_service(backend).system_removal())
        else:
            backend.uninstall()
    elif action == "restart":
        result |= _restart(backend, manifest)
    else:
        drift = backend.drift(system=system, env=env, run_as=manifest.run_as)
        result |= {"drift": drift.state, "differing": list(drift.differing)}
    ctx.emit({**result, **asdict(backend.status())})
    return 0 if result["status"] == "ok" else 1


def _staged_service(backend: ServiceBackend) -> StagedService:
    if not isinstance(backend, StagedService):
        raise ValueError("this OS manager has no printed root steps for a system-mode service")
    return backend


def _set_value(settings: Settings, key: str, text: str) -> Settings:
    """`config set <key> <value>`: a dotted key (`modules.<module id>.<field>` for a module), a JSON value or text."""
    data = settings.model_dump(mode="json")
    parts = key.split(".")
    node: dict[str, Any] = data
    if parts[0] == "modules":
        if len(parts) != 3:
            raise UsageError("a module setting is modules.<module id>.<field>, for example modules.idsse_public.active")
        found: dict[str, Any] | None = next((m for m in data["modules"] if m["module_id"] == parts[1]), None)
        if found is None:
            raise UsageError(f"no module {parts[1]!r}")
        node, parts = found, parts[2:]
    for part in parts[:-1]:
        child = node.get(part)
        if not isinstance(child, dict):
            raise UsageError(f"no setting {key!r}")
        node = cast(dict[str, Any], child)
    if parts[-1] not in node:
        raise UsageError(f"no setting {key!r}")
    try:
        value: Any = json.loads(text)
    except json.JSONDecodeError:
        value = text  # plain text, for example a cron expression
    node[parts[-1]] = value
    return Settings.model_validate(data)


def _config(ctx: _Context) -> int:
    args = ctx.args
    service = ctx.settings_service()
    if args.action == "prune":  # a change of the lake's config: the owner's go on each lake (spec §13.3)
        block: str | None = args.block
        if block is not None:  # a step of a rollback order: the config without one block (delegation spec D18)
            removed = [block] if service.holds_block(block) else []
            version = service.prune_block(block, operator=ctx.operator)
        else:
            removed = service.retired_keys()
            version = service.prune(operator=ctx.operator)
        ctx.emit({"command": "config", "status": "ok", "action": "prune", "version": version, "removed": removed})
        return 0
    settings, version = service.load()
    if args.action == "show":
        ctx.emit(
            {"command": "config", "status": "ok", "version": version, "settings": settings.model_dump(mode="json")}
        )
        return 0
    defaults: InstallKind | None = args.defaults
    if defaults is not None:
        if args.key is not None:
            raise UsageError("config set takes --defaults <kind> or <key> <value>, not both")
        draft = load_defaults(defaults)
    elif args.key is None or args.value is None:
        raise UsageError("config set takes <key> <value>, or --defaults <kind>")
    else:
        draft = _set_value(settings, args.key, args.value)
    saved = service.save(draft, expected_version=version, operator=ctx.operator)
    ctx.emit({"command": "config", "status": "ok", "version": saved})
    return 0


def _decisions(ctx: _Context) -> int:
    path = Path(ctx.args.file)
    # the command builds the reader of its service, so it closes it; the reader gets the environment of the command
    with CatalogReads(ctx.storage, env=ctx.env) as catalog:
        review = ReviewService(ctx.storage, catalog=catalog)
        if ctx.args.action == "export":
            ctx.emit({"command": "decisions", "status": "ok", "exported": review.export(path), "file": ctx.args.file})
        else:
            ctx.emit({"command": "decisions", "status": "ok", "imported": review.import_(path), "file": ctx.args.file})
    return 0


def _account(ctx: _Context) -> int:
    args = ctx.args
    if ctx.resolved.roots.lake.hf_bucket is not None:
        raise UsageError("the HF Space signs in with Hugging Face: a local operator account is for a local install")
    password = ctx.deps.stdin.readline().rstrip("\r\n") if args.password_stdin else ctx.deps.read_password()
    try:
        AccountService(ctx.storage).create(args.username, password, replace=args.replace)
    except ConflictError as exc:
        raise UsageError(str(exc)) from exc
    ctx.emit({"command": "account", "status": "ok", "username": args.username})
    return 0


# --- the parser and the entry ----------------------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    """The CLI's argument parser. Public, so a printed fix can be checked against what the CLI accepts (doctor)."""
    parser = argparse.ArgumentParser(prog="lakehouse", description="The v2 lakehouse: ingestion, catalog and schedule.")
    parser.add_argument("--lake", help="the lake root: a folder, or hf://buckets/<ns>/<name>")
    parser.add_argument("--restricted", help="the restricted root (default: the folder beside the lake root)")
    parser.add_argument("--operator", help="the name recorded for a save or a restore (default: the login name)")
    commands = parser.add_subparsers(dest="command", required=True, metavar="<command>")

    init = commands.add_parser(
        "init", help="create the local roots and the bootstrap file (or open existing HF buckets), save the defaults"
    )
    init.add_argument("--lake", dest="init_lake", help="the lake folder to create")
    init.add_argument("--restricted", dest="init_restricted", help="the restricted folder to create")
    init.add_argument("--profile", choices=_INIT_PROFILES, default="laptop", help="the install defaults to save")
    init.add_argument(
        "--install-root", help="the install folder of current, releases, logs and run (default: the lake's parent)"
    )
    init.add_argument("--mode", choices=("system", "user"), help="how the schedule and the service run (default: user)")
    init.add_argument("--run-as", help="the operator account of a system-mode install (user or user:group)")
    init.add_argument("--env", action="append", default=[], metavar="NAME=VALUE", help="a non-secret task variable")
    init.add_argument("--tool", action="append", default=[], metavar="NAME=PATH", help="the absolute path of uv or git")
    init.add_argument("--port", type=int, help=f"the web app's port (default: {_PORT_ENV}, else {_DEFAULT_PORT})")
    init.add_argument(
        "--origin", action="append", default=[], help=f"a LAN origin of the web app (default: {_ORIGINS_ENV})"
    )
    init.set_defaults(handler=_init)

    run = commands.add_parser("run", help="run the ingestion once")
    run.add_argument("--trigger", choices=get_args(Trigger), default="cli")
    run.add_argument(
        "--preflight", action="store_true", help="check every step before the lease; take no lease, write nothing"
    )
    run.set_defaults(handler=_run)

    status = commands.add_parser("status", help="the last runs, the compute completeness, the lease, the schedule")
    status.add_argument("--json", action="store_true", help="one JSON object")
    status.add_argument("--runs", type=int, default=DEFAULT_RUNS, help=f"how many runs (default {DEFAULT_RUNS})")
    status.set_defaults(handler=_status)

    deploy = commands.add_parser("deploy", help="deploy a release to a local install, then run its doctor there")
    deploy.add_argument("host", help="a [local.<name>] of the hosts file, or hf-space or hf-job")
    deploy.add_argument("--confirm", help="hf-space and hf-job: the Space id of the hosts file, again")
    deploy.add_argument("--commit", help="the commit or tree to deploy (default HEAD)")
    deploy.add_argument("--hosts", help="the hosts file (default: lakehouse/hosts.toml in the user config folder)")
    switching = deploy.add_mutually_exclusive_group()
    switching.add_argument("--rollback", action="store_true", help="switch back to the build that the current replaced")
    switching.add_argument("--reactivate", action="store_true", help="run the switch again for the current release")
    deploy.add_argument(
        "--root-setup",
        action="store_true",
        help="macOS system mode, once: set up the root helper that loads the LaunchDaemons (asks for a password)",
    )
    deploy.set_defaults(handler=_deploy)

    # the install side of a deploy: run by the new release's interpreter, never by hand, so not in the help
    stamp = commands.add_parser("deploy-stamp")
    stamp.add_argument("--release", required=True)
    stamp.add_argument("--commit")
    stamp.add_argument("--root-tree")
    stamp.set_defaults(handler=_deploy_stamp)
    switch = commands.add_parser("deploy-activate")
    switch.add_argument("--release", required=True)
    switch.add_argument("--rollback", action="store_true")
    switch.set_defaults(handler=_deploy_activate)

    doctor = commands.add_parser("doctor", help="check this install: what each check proves, and the fix")
    doctor.add_argument("--json", action="store_true", help="one JSON object per check")
    doctor.add_argument("--hf", action="store_true", help="the HF install, read-only from this workstation")
    doctor.add_argument("--hosts", help="the hosts file of --hf (default: lakehouse/hosts.toml)")
    doctor.set_defaults(handler=_doctor)

    restore = commands.add_parser("restore", help="point CURRENT at a copy of a kept catalog version")
    restore.add_argument("--to", type=int, required=True, help="the catalog version to restore")
    restore.set_defaults(handler=_restore)

    commands.add_parser("verify", help="check every kept catalog version in full").set_defaults(handler=_verify)

    relocate = commands.add_parser("relocate", help="rewrite the catalog's file paths after the lake moved")
    relocate.add_argument("--from", dest="source", required=True, help="the old lake root")
    relocate.add_argument("--from-restricted", dest="source_restricted", help="the old restricted root")
    relocate.add_argument("--to", dest="target", required=True, help="the new lake root")
    relocate.add_argument("--to-restricted", dest="target_restricted", help="the new restricted root")
    relocate.set_defaults(handler=_relocate)

    reparse = commands.add_parser("reparse", help="parse again from the raw archive, offline")
    which = reparse.add_mutually_exclusive_group(required=True)
    which.add_argument("--match", help="one match: <provider>:<native match id>")
    which.add_argument("--all", action="store_true", help="every match whose parser version changed")
    reparse.set_defaults(handler=_reparse)

    sweep = commands.add_parser("sweep", help="sweep orphans with the large-sweep guard lifted")
    sweep.add_argument("--allow-large", action="store_true", help="lift the guard after checking the list")
    sweep.add_argument("--dry-run", action="store_true", help="list what the sweep would delete; delete nothing")
    sweep.add_argument("--list-file", help="with --dry-run: write the keys to delete to this file, one per line")
    sweep.add_argument("--expect", help="with --allow-large: stop before any delete on a key not in this list file")
    sweep.set_defaults(handler=_sweep)

    delegate = commands.add_parser("delegate", help="prove the compute delegation on matches, or empty its bucket")
    delegate_actions = delegate.add_subparsers(dest="action", required=True, metavar="<action>")
    prove = delegate_actions.add_parser("prove", help="compute matches in HF jobs and compare the rows with the lake")
    prove.add_argument("--match", type=int, action="append", metavar="<key>", help="a canonical match key (repeatable)")
    prove.add_argument(
        "--sample",
        action="store_true",
        help="the match with the fewest and the match with the most player rows of each provider",
    )
    prove.add_argument("--all", dest="all_matches", action="store_true", help="every match of a delegated step")
    prove.add_argument("--min-matches", metavar="N", help="delegate.min_matches of this proof (default: saved)")
    for key in DelegateHfConfig.model_fields:
        prove.add_argument(
            _delegate_option(key),
            dest=f"hf_{key}",
            metavar="VALUE",
            help=f"delegate.hf.{key} of this proof (default: the saved value); nothing is saved",
        )
    purge = delegate_actions.add_parser("purge", help="delete the staged objects of the lake, after a typed name")
    purge.add_argument("--blocks", action="store_true", help="delete only the blocks of the steps")
    delegate.set_defaults(handler=_delegate)

    schedule = commands.add_parser("schedule", help="install, uninstall or show the native OS task")
    schedule.add_argument("action", choices=("install", "uninstall", "status"))
    schedule.add_argument("--system", action="store_true", help="a system-level task (an always-on machine)")
    schedule.add_argument("--run-as", help="the operator account a system-level task runs as (user or user:group)")
    schedule.set_defaults(handler=_schedule)

    service = commands.add_parser("service", help="install, uninstall, show or restart the web app's service")
    service.add_argument("action", choices=("install", "uninstall", "status", "restart"))
    service.set_defaults(handler=_service)

    config = commands.add_parser("config", help="show or change the saved config")
    config_actions = config.add_subparsers(dest="action", required=True, metavar="<action>")
    config_actions.add_parser("show", help="the saved config and its version")
    config_prune = config_actions.add_parser("prune", help="save the config without its retired keys (the owner's go)")
    config_prune.add_argument(
        "--block",
        choices=tuple(PRUNABLE_BLOCKS),
        help="save the config without this block and change nothing else: a step of a rollback to an older release",
    )
    config_set = config_actions.add_parser("set", help="change one value, or save the defaults of an install kind")
    config_set.add_argument("key", nargs="?", help="a dotted key, for example schedule.cron")
    config_set.add_argument("value", nargs="?", help="a JSON value, or plain text")
    config_set.add_argument("--defaults", choices=get_args(InstallKind), help="save these install defaults")
    config.set_defaults(handler=_config)

    decisions = commands.add_parser("decisions", help="export or import the review decisions")
    decisions_actions = decisions.add_subparsers(dest="action", required=True, metavar="<action>")
    decisions_actions.add_parser("export", help="write the decisions to a JSON file").add_argument("file")
    decisions_actions.add_parser("import", help="add the decisions of an exported file").add_argument("file")
    decisions.set_defaults(handler=_decisions)

    account = commands.add_parser("account", help="the local operator account")
    account_actions = account.add_subparsers(dest="action", required=True, metavar="<action>")
    create = account_actions.add_parser("create", help="create (or with --replace, replace) the operator account")
    create.add_argument("username")
    create.add_argument("--password-stdin", action="store_true", help="read the password from the first stdin line")
    create.add_argument("--replace", action="store_true", help="replace an existing account")
    account.set_defaults(handler=_account)
    return parser


def main(argv: Sequence[str] | None = None, *, deps: Deps | None = None) -> int:
    limit = raise_open_file_limit()  # first, at every entry point (T12 spec D1)
    chosen = deps if deps is not None else Deps(env=os.environ, stdout=sys.stdout, stdin=sys.stdin)
    try:
        args = build_parser().parse_args(list(sys.argv[1:] if argv is None else argv))
    except SystemExit as exc:  # argparse wrote the usage and the error to stderr
        return 0 if exc.code in (0, None) else 2
    ctx = _Context(chosen, args)
    handler: Callable[[_Context], int] = args.handler
    try:
        if deps is None:  # a real process: the credentials file and masking first (local-install spec §4.4)
            limit = start_process(os.environ).limit
        if args.command in _CATALOG_COMMANDS:
            require_open_file_minimum(limit)
        return handler(ctx)
    except ConflictError as exc:  # a run holds the lease
        return _failure(ctx, "skipped", exc, 3)
    except (ValueError, ConfigError, MissingRootError, RootMismatchError, FileNotFoundError, PermissionError) as exc:
        return _failure(ctx, "error", exc, 2)
    except (LakehouseError, httpx2.HTTPError) as exc:
        # a guard stop, an integrity error, a lost lease, a stale save or catalog, or a failed request to the Hub
        return _failure(ctx, "failed", exc, 1)


def _failure(ctx: _Context, status: str, exc: BaseException, code: int) -> int:
    message = error_text(exc) if isinstance(exc, httpx2.HTTPError) else str(exc)
    if no_clear_answer(exc):
        message += ". Hugging Face gave no clear answer, so a change of this command can have happened: look first"
    ctx.emit({"command": ctx.args.command, "status": status, "message": message})
    return code


if __name__ == "__main__":
    sys.exit(main())
