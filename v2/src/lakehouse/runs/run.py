"""One ingestion run (spec §9, §10.3, §12.3, §17, §29.13, §29.14; plan Task 21).

The steps, in order: take the lease (or write a skip record and return `skipped`); open the working catalog from
`CURRENT`; fold skip records into run history; delete the leftovers of public-to-private moves and prune the
settled raw records; read the saved config once; list every pining module that holds ingested matches in full, for
visibility, and move each match whose flag changed (no download); for each active module, list, filter, classify each
match against lineage (new, changed, unchanged, visibility changed, excluded), fetch, archive, parse, choose the kept
copy (§9), write the bronze files to the root of the match's visibility, register them and commit per match; then the
resolution of every entity type (§15.3, Task 22), dbt (Task 23), cleanup (§10.3 steps 6 and 7), the
run-history row, the run-end commit
and the lease release. A match that fails is recorded and the run goes on (§12.3); a lost lease, a catalog
conflict or a guard stop ends the run.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import threading
import time
import uuid
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import Any, Final, Literal, Protocol, cast

from lakehouse.bronze.listings import listing_key
from lakehouse.bronze.writers import select_listing_writer
from lakehouse.card_rows import CardRowBuffer
from lakehouse.cards import card_limits
from lakehouse.catalog.cleanup import run_cleanup
from lakehouse.catalog.interrupted import INTERRUPTED_OPEN_KIND
from lakehouse.catalog.maintenance import MaintenanceReport, maintain_tables
from lakehouse.catalog.manifest import read_manifest
from lakehouse.catalog.moves import delete_moved_leftovers, prune_settled_raw_records, read_moves
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.clock import utc_now
from lakehouse.compute.backend import backend_report, numba_active
from lakehouse.compute.base import (
    COMPUTE_L1_SELECT,
    COMPUTE_MART_SELECT,
    ComputeStep,
    ComputeStepGroup,
    Delegation,
    run_compute,
)
from lakehouse.compute.control import ComputeControl
from lakehouse.compute.input_key import kept_hashes
from lakehouse.config.model import ModuleId, ResourceCaps, Settings
from lakehouse.config.store import ConfigStore
from lakehouse.entries import ArtifactRef, SourceEntry
from lakehouse.errors import ConfigError, GuardStopError, UnmappedFieldError
from lakehouse.ids.keys import match_key
from lakehouse.ids.native import Channel, Provider
from lakehouse.lineage.model import LineageRow, public_contents, read_lineage
from lakehouse.logging import active_masker, get_logger
from lakehouse.parsers.base import ListingParser, ProviderParser
from lakehouse.parsers.pining import PiningListingParser
from lakehouse.platform_info import execution_context_of, resolve_platform
from lakehouse.raw.archive import Delivery, RawArchive
from lakehouse.resolve.links import run_resolution
from lakehouse.runs._common import (
    FATAL as _FATAL,
)
from lakehouse.runs._common import (
    FullListing,
)
from lakehouse.runs._common import (
    ModuleContext as _ModuleContext,
)
from lakehouse.runs._common import (
    Tally as _Tally,
)
from lakehouse.runs.budget import JOB_LIMIT_ENV, fit_budget
from lakehouse.runs.checkpoint import CheckpointPolicy
from lakehouse.runs.dbt import DbtResult, record_model_spans, run_dbt
from lakehouse.runs.failures import (
    MAX_ERROR_CHARS,
    RUN_FAILED_KIND,
    FailureRecord,
    fold_failure_records,
    write_failure_record,
)
from lakehouse.runs.history import (
    ErrorRow,
    MatchStep,
    ModuleRun,
    Outcome,
    RunRow,
    create_card_tables,
    error_message,
    read_table,
    replace_listing,
    write_errors,
    write_module_run,
    write_run,
    write_steps,
)
from lakehouse.runs.limits import breach_message, check_limits
from lakehouse.runs.match_files import MatchFiles
from lakehouse.runs.match_writer import MatchWriter
from lakehouse.runs.memory import peak_footprint_mb, peak_rss_mb
from lakehouse.runs.progress import Progress, write_progress
from lakehouse.runs.visibility import VisibilityMover
from lakehouse.sources.base import (
    ChannelAdapter,
    ListingSource,
    PreviewResult,
    selected_match_ids,
    tournament_selected,
)
from lakehouse.storage.base import Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV, resolve_encryption_key
from lakehouse.storage.keys import CanonicalKey
from lakehouse.storage.lease import Lease, SkipRecord, fold_skip_records
from lakehouse.telemetry import (
    AttributeName,
    AttributeValue,
    Step,
    last_ok_step,
    step_span,
    tick,
    write_held_log_lines,
)

__all__ = [
    "DBT_REPEAT_WAIT",
    "EXIT_CODES",
    "RunCounts",
    "RunError",
    "RunResult",
    "Trigger",
    "exit_code",
    "new_run_id",
    "run_ingestion",
]

Trigger = Literal["schedule", "button", "cli"]
Status = Literal["ok", "failed", "skipped"]
#: The exit code of `lakehouse run` for each status of a run. A command that cannot run gives 2 (`cli.main`). The
#: Settings page reads it to give the result of a scheduled start in words (`services/schedule.last_result_text`).
EXIT_CODES: Final[dict[Status, int]] = {"ok": 0, "failed": 1, "skipped": 3}
#: The seconds between a dbt build that only interrupted file opens failed and its one repeat (local-install spec
#: §6.5). It is the second wait of the compute repeats (`lakehouse.catalog.interrupted.INTERRUPTED_WAITS`).
DBT_REPEAT_WAIT: Final = 5.0
#: The message of the log line of a dbt build that met an interrupted open. It is a fixed text: the Logs table of the
#: Runs page shows the message of each line, and dbt's text holds a file path of the lake. The text is in a field.
_DBT_INTERRUPTED_LINE: Final = "a file open of a dbt build was interrupted by the operating system"
_log = get_logger(__name__)


@dataclass(frozen=True)
class RunCounts:
    added: int = 0
    changed: int = 0
    unchanged: int = 0
    failed: int = 0
    skipped: int = 0
    excluded: int = 0
    quarantined: int = 0


@dataclass(frozen=True)
class RunError:
    module_id: str | None
    native_match_id: str | None
    kind: str
    message: str


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: Status
    counts: RunCounts
    errors: list[RunError]


class DbtStep(Protocol):
    """The dbt step of a run: `run_dbt` (plan Task 23). `None` in its place skips dbt; only tests of other steps do."""

    def __call__(
        self, cat: WorkingCatalog, *, run_id: str, caps: ResourceCaps, select: str | None = None
    ) -> DbtResult: ...


def exit_code(result: RunResult) -> int:
    """0 for `ok`, 1 for `failed`, 3 for `skipped`."""
    return EXIT_CODES[result.status]


def new_run_id(now: datetime) -> str:
    """A run id: the UTC start time and a random suffix (`20261027T120000Z-1a2b3c4d`)."""
    return f"{now.astimezone(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"


def _run_attrs(rid: str, trigger: str, env: Mapping[str, str] | None) -> dict[AttributeName, AttributeValue]:
    """The `lakehouse.run` span's attributes, including the spend context of the run environment (spec §7.3;
    telemetry spec B12): `execution_context` and the instance type as `flavour`, from the one platform resolver, and
    `platform_source`, which says whether the platform was detected, came from a key, or is the default. The
    exporter prices the run from the first two."""
    where = resolve_platform(env or {})
    attrs: dict[AttributeName, AttributeValue] = {
        "lakehouse.run_id": rid,
        "lakehouse.trigger": trigger,
        "lakehouse.execution_context": execution_context_of(where.platform),
        "lakehouse.platform_source": where.source,
    }
    if where.instance_type is not None:
        attrs["lakehouse.flavour"] = where.instance_type
    return attrs


class _Stop(Exception):  # noqa: N818 - an internal control signal: the run was asked to stop
    pass


def _signal_unchanged(ref: ArtifactRef, row: LineageRow) -> bool:
    """Whether the listed signal says the stored copy is current (§17.3): pining compares `artifact_meta.sha256`
    with the delivery hash, the other channels compare the change signal."""
    if ref.expected_sha256 is not None:
        return ref.expected_sha256 == row.delivery_sha256
    return ref.change_signal is not None and ref.change_signal == row.change_signal


class _Run:
    def __init__(
        self,
        *,
        storage: Storage,
        trigger: Trigger,
        adapters: Mapping[ModuleId, ChannelAdapter],
        parsers: Mapping[Provider, ProviderParser],
        now: Callable[[], datetime],
        run_id: str,
        lease: Lease,
        settings: Settings,
        cat: WorkingCatalog,
        work_dir: Path,
        stop: Callable[[], bool],
        card_rows: CardRowBuffer | None = None,
        write_failures: Callable[[], Mapping[str, str]] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        delegation: Delegation | None = None,
    ) -> None:
        self.storage, self.trigger, self.adapters, self.parsers = storage, trigger, adapters, parsers
        self.now, self.run_id, self.lease, self.settings, self.cat = now, run_id, lease, settings, cat
        self.work_dir, self.stop, self.sleep = work_dir, stop, sleep
        self.delegation = delegation  # what opens the fan-out of a compute step (delegation spec D2); None: no job
        self.archive = RawArchive(storage, enabled=settings.raw_archive, key=self.cat.encryption_key)
        self.checkpoints = CheckpointPolicy(
            self.cat,
            settings.checkpoint,
            retention=settings.retention,
            run_id=run_id,
            now=now,
            errors=self._error,
            storage=storage,
        )  # every in-run publish goes through the policy (T3 spec D1)
        self._files = MatchFiles(
            self.cat, self.storage, self.archive, self.run_id, self.now, checkpoints=self.checkpoints
        )
        self._visibility = VisibilityMover(
            self.cat, self.settings, self.adapters, self._files, self._error, confirm_lease=self.lease.confirm
        )
        self._writer = MatchWriter(
            self.cat,
            self.storage,
            self.work_dir,
            self.run_id,
            self.now,
            self._files,
            self._error,
            checkpoints=self.checkpoints,
        )
        # Before each publish (an in-run checkpoint and the run end), after the writer's own flush: the held lines of
        # the log object are written (telemetry spec B8), then the card rows of the finished spans go into the catalog
        # (spec B7). So a published version holds the telemetry of the matches that it holds, and the log object
        # holds their lines.
        self._card_rows = card_rows
        self._write_failures = write_failures
        self._compute_config = settings.compute  # the budget in force; `fit_compute_budget` may make it smaller
        self._told_objects: set[str] = set()  # the per-run objects whose failed write this run has recorded
        self.checkpoints.on_publish(write_held_log_lines)
        self.checkpoints.on_publish(self._store_card_rows)
        self.errors: list[RunError] = []
        self.failed_run = False
        self.maintenance: MaintenanceReport | None = None
        self.terminated = False
        # set once the run-end commit published the run's `ops_runs` row: a later error needs no failure record
        self.history_published = False
        self.started_at = now()
        self.progress = Progress(
            run_id=run_id,
            trigger=trigger,
            status="running",
            step="start",
            module_id=None,
            done=0,
            total=None,
            started_at=self.started_at,
            updated_at=self.started_at,
            message=None,
        )
        self.matches_done = 0
        self.totals = _Tally()
        self.force_parse = False  # the offline re-parse parses whatever the signals say (§13.2)
        write_progress(storage, self.progress)

    # --- bookkeeping -------------------------------------------------------------------------------------------

    def _step(self, step: str, module_id: str | None = None) -> None:
        self.progress = self.progress.advance(at=self.now(), step=step, module_id=module_id, done=self.matches_done)
        write_progress(self.storage, self.progress)

    def _store_card_rows(self) -> None:
        """Drain the card rows of the spans that have finished into the three card tables (telemetry spec B7). A run
        with no buffer (a library call, a test) stores none.

        Telemetry never fails a run and is never silent (spec B9). A drain that fails is recorded and the run goes
        on; the rows that it did not store stay in the buffer for the next drain. A card span that the buffer could
        not turn into rows is recorded here too, one warning for the spans since the last drain. The same call
        records each per-run object (the log object, the steps object) whose last write failed: once for an object
        and a run, and on this thread, which is the run's own. So no other thread writes to the catalog."""
        if self._card_rows is not None:
            try:
                self._card_rows.drain(self.cat.conn, run_id=self.run_id)
            except _FATAL:
                raise
            except Exception as exc:  # noqa: BLE001 - telemetry never fails a run; the warning tells it (spec B9)
                cause = f"{type(exc).__name__}: {exc}"
                self._telemetry_failed("card rows", "the card rows of the run were not stored", cause)
            refused = self._card_rows.take_refusals()
            if refused:
                spans = "a card span" if len(refused) == 1 else f"{len(refused)} card spans"
                first = "" if len(refused) == 1 else "; the first"
                self._telemetry_failed("card rows", f"{spans} of the run gave no card row{first}", refused[0])
        if self._write_failures is not None:
            for name, cause in self._write_failures().items():
                if name not in self._told_objects:
                    self._told_objects.add(name)
                    self._telemetry_failed(name, f"the {name} object of the run was not written", cause)

    def fit_compute_budget(self, env: Mapping[str, str] | None) -> None:
        """Fit the compute budget to the job's own time limit at the start of the run (telemetry spec R4). A job
        that passes its limit is killed, so a budget that does not fit is made smaller: the run then stops at its own
        deadline. A budget that was made smaller, and a limit that the run cannot read, are one `compute_budget`
        warning each. A run with no limit (a `local` run) checks nothing and records nothing."""
        given = (env or {}).get(JOB_LIMIT_ENV)
        if given is None:
            return
        configured = self.settings.compute
        fit = fit_budget(configured, given)
        self._compute_config = fit.config
        _log.info(
            "compute budget",
            extra={
                "run_id": self.run_id,
                "limit_seconds": fit.limit_seconds,
                "configured_budget_seconds": configured.budget_seconds,
                "budget_seconds": fit.config.budget_seconds,
                "problem": fit.problem,
            },
        )
        if fit.problem == "reduced":
            message = (
                f"the compute budget of {configured.budget_seconds} s with the startup allowance of "
                f"{configured.startup_allowance_seconds} s does not fit the job's limit of {fit.limit_seconds} s: "
                f"the run uses a budget of {fit.config.budget_seconds} s"
            )
            self._error(kind="compute_budget", message=message, severity="warning")
        elif fit.problem == "unreadable":
            message = (
                f"the job's limit {JOB_LIMIT_ENV}={given!r} is not a whole number of seconds: the run keeps its "
                f"compute budget of {configured.budget_seconds} s and does not know whether it fits"
            )
            self._error(kind="compute_budget", message=message, severity="warning")

    def _check_limits(self) -> None:
        """Compare the run of each compute card with the limits that the card declares (telemetry spec B13). A breach
        is one `quality_limit` warning and one log line; it never fails the run. The check is telemetry: when it
        does not finish, the run records that and goes on (spec B9)."""
        limits = card_limits()
        if not limits:
            return
        try:
            report = check_limits(self.cat.conn, run_id=self.run_id, limits=limits)
        except _FATAL:
            raise
        except Exception as exc:  # noqa: BLE001 - telemetry never fails a run; the warning tells it (spec B9)
            cause = f"{type(exc).__name__}: {exc}"
            self._telemetry_failed("limit check", "the limit check of the run did not finish", cause)
            return
        for breach in report.breaches:
            told = {"card": breach.card, "measure": breach.measure, "value": breach.value, "limit": breach.limit}
            _log.warning("quality limit", extra={"run_id": self.run_id, **told})
            self._error(kind="quality_limit", message=breach_message(breach), severity="warning")
        _log.info(
            "limit check",
            extra={
                "run_id": self.run_id,
                "cards": len(limits),
                "breaches": len(report.breaches),
                "not_checked": len(report.notes),
            },
        )

    def _telemetry_failed(self, name: str, what: str, cause: str) -> None:
        """One log line and one `ops_errors` warning for a failure of the run's telemetry. A warning does not fail the
        run, and its results are not withheld (telemetry spec B9)."""
        _log.warning("telemetry failed", extra={"run_id": self.run_id, "object": name, "cause": cause})
        self._error(kind="telemetry_failed", message=f"{what}: {cause}", severity="warning")

    def _error(
        self,
        *,
        kind: str,
        message: str,
        severity: Literal["error", "warning"],
        module_run_id: str | None = None,
        module_id: str | None = None,
        native: str | None = None,
    ) -> None:
        """Record one error or warning of the run. The message is masked first (local-install spec §6.4): the text of
        a dbt node, of DuckDB or of an adapter can hold a value that the process got from its credentials, and
        `lakehouse status`, `lakehouse doctor` and the result of the run show the message."""
        message = _unsecret(message)
        write_errors(
            self.cat.conn,
            self.run_id,
            [ErrorRow(module_run_id, module_id, native, kind, severity, message, self.now())],
        )
        if severity == "error":
            self.errors.append(RunError(module_id, native, kind, message))
            self.failed_run = True

    def _check_stop(self) -> None:
        if self.stop():
            raise _Stop
        # every write step passes here: a writer that lost its lease stops before it writes (T3 spec D5)
        self.lease.confirm()

    # --- start of the run ---------------------------------------------------------------------------------------

    def fold_skips(self) -> None:
        def record(skip: SkipRecord) -> None:
            write_run(
                self.cat.conn,
                RunRow(skip.run_id, None, "skipped", skip.reason, skip.at, skip.at, 0, 0, 0, 0, 0, 0),
            )
            self.checkpoints.now("fold_skips")  # a barrier: the history row is durable before its skip record goes

        fold_skip_records(self.storage, record=record)

    def fold_failures(self) -> None:
        """Fold the failure records of earlier runs into history (local-install spec §6.2): an `ops_runs` row with
        status `failed` and the reason, and an `ops_errors` row of kind `run_failed`, durable before the record goes."""

        def record(failure: FailureRecord) -> None:
            reason = failure.reason
            write_run(
                self.cat.conn,
                RunRow(
                    failure.run_id,
                    failure.trigger,
                    "failed",
                    reason,
                    failure.started_at,
                    failure.ended_at,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                ),
            )
            error = ErrorRow(None, None, None, RUN_FAILED_KIND, "error", reason, failure.ended_at)
            write_errors(self.cat.conn, failure.run_id, [error])
            self.checkpoints.now("fold_failures")  # a barrier: the history rows are durable before the record goes

        fold_failure_records(self.storage, record=record)

    def settle_moves(self) -> None:
        current = self.cat.current
        manifest: frozenset[CanonicalKey] = (
            frozenset(read_manifest(self.storage, current.seq).canonical_keys) if current is not None else frozenset()
        )
        public = public_contents(read_lineage(self.cat.conn))
        delete_moved_leftovers(
            self.storage, read_moves(self.cat.conn), current_manifest=manifest, public_contents=public
        )
        prune_settled_raw_records(self.cat.conn, self.storage, public_contents=public)

    # --- visibility (§9, §29.14) ----------------------------------------------------------------------------------

    def visibility_pass(self) -> dict[ModuleId, list[SourceEntry]]:
        """Run the visibility pass and OR its failure flag into the run's (plan Task 3; `VisibilityMover`)."""
        listings, failed = self._visibility.run()
        self.failed_run = self.failed_run or failed
        return listings

    # --- modules ------------------------------------------------------------------------------------------------

    def modules(self, listings: Mapping[ModuleId, list[SourceEntry]]) -> None:
        for module in self.settings.modules:
            if not module.active:
                continue
            self._check_stop()
            module_run_id = f"{self.run_id}.{module.module_id}"
            started = self.now()
            adapter = self.adapters.get(module.module_id)
            if not module.filter:
                self._error(
                    kind="empty_filter",
                    message=f"{module.module_id} is active with an empty filter: nothing is downloaded",
                    severity="warning",
                    module_run_id=module_run_id,
                    module_id=module.module_id,
                )
                write_module_run(
                    self.cat.conn,
                    ModuleRun(module_run_id, self.run_id, module.module_id, "ok", started, self.now(), 0, 0, 0, 0, 0),
                )
                continue
            if adapter is None or adapter.provider not in self.parsers:
                self._error(
                    kind="module_unavailable",
                    message=f"no adapter or parser for {module.module_id}",
                    severity="error",
                    module_run_id=module_run_id,
                    module_id=module.module_id,
                )
                continue
            context = _ModuleContext(module, adapter, self.parsers[adapter.provider], module_run_id)
            status: str = "ok"
            try:
                self._module(context, listings.get(module.module_id))
            except _Stop:
                status = "failed"
                raise
            finally:
                self._record_module(context, started, status)

    def _record_module(self, context: _ModuleContext, started: datetime, status: str) -> None:
        """The module run's steps and history row, and its counts added to the run's."""
        tally = context.tally
        write_steps(self.cat.conn, context.steps)
        write_module_run(
            self.cat.conn,
            ModuleRun(
                context.module_run_id,
                self.run_id,
                context.module.module_id,
                "failed" if tally.failed else status,
                started,
                self.now(),
                tally.added,
                tally.changed,
                tally.unchanged,
                tally.failed,
                tally.excluded,
            ),
        )
        for name in ("added", "changed", "unchanged", "failed", "excluded", "quarantined"):
            setattr(self.totals, name, getattr(self.totals, name) + getattr(tally, name))

    # --- the offline re-parse (§13.2) ----------------------------------------------------------------------------

    def reparse(self, targets: Sequence[_Target]) -> None:
        """Re-parse each target from the raw archive through the normal write path (moves, precedence, lineage)."""
        by_module: dict[ModuleId, list[_Target]] = {}
        for target in targets:
            by_module.setdefault(target.entry.module_id, []).append(target)
        modules = {m.module_id: m for m in self.settings.modules}
        for module_id, items in sorted(by_module.items()):
            self._check_stop()
            first = items[0]
            context = _ModuleContext(
                modules[module_id], first.adapter, self.parsers[first.adapter.provider], f"{self.run_id}.{module_id}"
            )
            started = self.now()
            status = "ok"
            try:
                self._match_steps(context, [t.entry for t in items])
            except _Stop:
                status = "failed"
                raise
            finally:
                self._record_module(context, started, status)

    def _listed(self, context: _ModuleContext, full: list[SourceEntry] | None) -> list[SourceEntry]:
        module = context.module
        with step_span(
            "lakehouse.run.list",
            {"lakehouse.module_id": module.module_id, "lakehouse.layer": "bronze"},
            log=_log,
        ) as step:
            if full is None and context.adapter.channel == "pining":
                full = cast("FullListing", context.adapter).list_all_entries()
            if full is not None:  # a pining module: the run applies the clauses to the one full listing
                wanted = selected_match_ids(module)
                entries = [
                    e
                    for e in full
                    if tournament_selected(module, e.competition_id or "", e.season_id or "")
                    and (wanted is None or e.native_match_id in wanted)
                ]
            else:
                entries = list(context.adapter.list_entries())
            step.set("lakehouse.rows", len(entries))
        private = context.adapter.channel == "pining"
        for warning in getattr(context.adapter, "warnings", []):
            self._error(
                kind="adapter_warning",
                # a warning on a pining channel can quote private content: only its presence is stored (§9, audit T5)
                message=f"{module.module_id}: a warning on a private channel (text withheld)"
                if private
                else str(warning),
                severity="warning",
                module_run_id=context.module_run_id,
                module_id=module.module_id,
            )
        if module.statsbomb_360_only:
            entries = [e for e in entries if e.has_360 is True]  # §29.13: no fetch for a match without 360 data
        return entries

    def _module(self, context: _ModuleContext, full: list[SourceEntry] | None) -> None:
        try:
            entries = self._listed(context, full)
        except _FATAL:
            raise
        except Exception as exc:  # noqa: BLE001 - a module whose listing fails is recorded and the other modules run (§12.3)
            # a pining error can quote private content: store its class only, like the per-match handlers (§9, audit T5)
            visibility: Literal["public", "private"] = "private" if context.adapter.channel == "pining" else "public"
            self._error(
                kind="list_failed",
                message=f"{context.module.module_id}: {error_message(exc, visibility=visibility)}",
                severity="error",
                module_run_id=context.module_run_id,
                module_id=context.module.module_id,
            )
            context.tally.failed += 1
            return
        self._step("list", context.module.module_id)
        listed_keys = {match_key(context.adapter.provider, e.native_match_id) for e in entries}
        self._count_excluded(context, listed_keys)
        self._match_steps(context, entries)
        if isinstance(context.adapter, ListingSource):
            self._listings(context, context.adapter)

    def _match_steps(self, context: _ModuleContext, entries: Sequence[SourceEntry]) -> None:
        for listed in entries:
            self._check_stop()
            outcome = self._match_guarded(context, listed)
            context.tally.add(outcome)
            context.steps.append(
                MatchStep(
                    step_id=f"{context.module_run_id}.{listed.native_match_id}",
                    run_id=self.run_id,
                    module_run_id=context.module_run_id,
                    module_id=context.module.module_id,
                    match_key=match_key(context.adapter.provider, listed.native_match_id),
                    native_match_id=listed.native_match_id,
                    outcome=outcome,
                    visibility=listed.visibility,
                    recorded_at=self.now(),
                )
            )
            self.matches_done += 1
            self._step("match", context.module.module_id)

    # --- source-level listings (§10.5) ----------------------------------------------------------------------------

    def _listing_parser(self, context: _ModuleContext) -> ListingParser | None:
        if context.adapter.channel == "pining":
            return PiningListingParser(context.adapter.provider)
        return context.parser if isinstance(context.parser, ListingParser) else None

    def _listings(self, context: _ModuleContext, source: ListingSource) -> None:
        parser = self._listing_parser(context)
        if parser is None:
            return
        known = {row["listing_key"]: row for row in read_table(self.cat.conn, "ops_listings")}
        module_id = context.module.module_id
        writer = select_listing_writer(self.cat, self.storage)
        for kind in source.listing_kinds():
            self._check_stop()
            key = listing_key(context.module.module_id, kind)
            try:
                with step_span(
                    "lakehouse.run.list", {"lakehouse.module_id": module_id, "lakehouse.layer": "bronze"}, log=_log
                ) as step:
                    delivery = source.fetch_listing(kind)
                    step.set("lakehouse.bytes", len(delivery.raw))
                self.archive.store(delivery)
                if key in known and known[key]["content_sha256"] == delivery.content_sha256:
                    continue  # the same listing: nothing to write (§17.3)
                table = parser.listing_table(kind)
                records = parser.listing(
                    kind, delivery.decoded, run_id=self.run_id, source_hash=delivery.content_sha256
                )
                with step_span(
                    "lakehouse.run.write", {"lakehouse.module_id": module_id, "lakehouse.layer": "bronze"}, log=_log
                ) as step:
                    step.set(
                        "lakehouse.rows",
                        writer.write(
                            table,
                            records,
                            key=key,
                            visibility_column=parser.listing_visibility(kind),
                            source_visibility=delivery.visibility,
                            content_version=delivery.content_sha256[:16],
                            out_dir=self.work_dir / "files" / "listings",
                        ),
                    )
                row = {
                    "listing_key": key,
                    "module_id": context.module.module_id,
                    "kind": kind,
                    "bronze_table": table,
                    "content_sha256": delivery.content_sha256,
                    "run_id": self.run_id,
                    "updated_at": self.now(),
                }
                with step_span(
                    "lakehouse.run.commit", {"lakehouse.module_id": module_id, "lakehouse.layer": "bronze"}, log=_log
                ) as step:
                    writer.swap(table, key, also=lambda row=row: replace_listing(self.cat.conn, row))
                    # deferrable; the policy runs the integrity guard before the publish (S1-IMPL-14, T3 spec D1)
                    record = self.checkpoints.maybe("listing")
                    if record is not None:
                        step.set("lakehouse.catalog_seq", record.seq)
            except _FATAL:
                raise
            except Exception as exc:  # noqa: BLE001 - a failed listing is recorded and the run goes on (§12.3)
                private = context.adapter.channel == "pining"
                self._error(
                    kind="listing_failed",
                    message=f"{kind}: {error_message(exc, visibility='private' if private else 'public')}",
                    severity="error",
                    module_run_id=context.module_run_id,
                    module_id=context.module.module_id,
                )

    def _count_excluded(self, context: _ModuleContext, listed_keys: set[int]) -> None:
        """A match this channel ingested that the filter now excludes is `excluded`: kept, not updated, counted
        (§8.1, §29.13); a selected match that the source no longer lists is left as it is (§9)."""
        ops = self._files.ops_matches()
        channel, provider = context.adapter.channel, context.adapter.provider
        ours = {r.match_key for r in read_lineage(self.cat.conn) if r.channel == channel and r.provider == provider}
        for key in sorted(ours - listed_keys):
            row = ops.get(key)
            if row is None:
                continue
            if not tournament_selected(context.module, row["competition_id"] or "", row["season_id"] or ""):
                context.tally.excluded += 1

    def _match_guarded(self, context: _ModuleContext, listed: SourceEntry) -> Outcome:
        try:
            return self._match(context, listed)
        except _FATAL:
            raise
        except Exception as exc:  # noqa: BLE001 - a match failure is recorded (ops_errors) and the run goes on (§12.3)
            if isinstance(exc, json.JSONDecodeError) and context.adapter.channel == "public":
                # A public source file that is not valid JSON is corrupt UPSTREAM (StatsBomb open-data ships
                # NUL-corrupted 360 files, e.g. match 3845506). We cannot parse it, but one bad public file must
                # not fail the whole ingest: record it loudly (ops_errors, warning) and quarantine the match, so
                # the run completes. Pining/owner-tier data is held to the strict bar and takes the fatal path.
                self._error(
                    kind="source_corrupt",
                    message=error_message(exc, visibility=listed.visibility),
                    severity="warning",
                    module_run_id=context.module_run_id,
                    module_id=context.module.module_id,
                    native=listed.native_match_id,
                )
                _log.warning(
                    "match quarantined: corrupt public source",
                    extra={"module_id": context.module.module_id, "native_match_id": listed.native_match_id},
                )
                return "quarantined"
            kind = "unmapped_field" if isinstance(exc, UnmappedFieldError) else type(exc).__name__
            self._error(
                kind=kind,
                message=error_message(exc, visibility=listed.visibility),
                severity="error",
                module_run_id=context.module_run_id,
                module_id=context.module.module_id,
                native=listed.native_match_id,
            )
            _log.warning(
                "match failed",
                extra={"module_id": context.module.module_id, "native_match_id": listed.native_match_id, "kind": kind},
            )
            return "failed"

    # --- one match ----------------------------------------------------------------------------------------------

    def _match(self, context: _ModuleContext, listed: SourceEntry) -> Outcome:
        adapter, provider, channel = context.adapter, context.adapter.provider, context.adapter.channel
        key = match_key(provider, listed.native_match_id)
        lineage = [r for r in read_lineage(self.cat.conn) if r.match_key == key]
        ours = [r for r in lineage if r.channel == channel]
        newest: dict[str, LineageRow] = {}
        for row in sorted(ours, key=lambda r: (r.first_seen, r.last_listed)):
            newest[row.artifact] = row
        previous = self._files.ops_matches().get(key)
        same_signals = (
            bool(newest)
            and set(newest) == set(listed.artifacts)
            and all(_signal_unchanged(ref, newest[artifact]) for artifact, ref in listed.artifacts.items())
        )
        if same_signals and not self.force_parse:
            self._writer.listed_again(key, context, listed)
            return self._visibility_only(key, previous, channel, listed)
        where: dict[AttributeName, AttributeValue] = {
            "lakehouse.match_key": key,
            "lakehouse.layer": "bronze",
            "lakehouse.module_id": context.module.module_id,
            "lakehouse.provider": adapter.provider,
            "lakehouse.channel": adapter.channel,
        }
        with step_span("lakehouse.run.fetch", where, log=_log) as step:
            deliveries = {artifact: adapter.fetch(listed, artifact) for artifact in sorted(listed.artifacts)}
            step.set("lakehouse.bytes", sum(len(d.raw) for d in deliveries.values()))
        with step_span("lakehouse.run.archive", where, log=_log) as step:
            for delivery in deliveries.values():
                self.archive.store(delivery)
            step.set("lakehouse.bytes", sum(len(d.raw) for d in deliveries.values()))
        same_content = (
            bool(newest)
            and set(newest) == set(deliveries)
            and all(newest[a].content_sha256 == d.content_sha256 for a, d in deliveries.items())
        )
        if same_content and not self.force_parse:  # a new signal for the same bytes: no re-parse (§17.3)
            self._writer.refresh_signals(key, channel, deliveries)
            self._writer.listed_again(key, context, listed)
            return self._visibility_only(key, previous, channel, listed)
        with step_span("lakehouse.run.parse", where, log=_log) as step:
            parsed = context.parser.parse(listed, deliveries, run_id=self.run_id)
            step.set("lakehouse.rows", sum(table.num_rows for table in parsed.tables.values()))
        choice = self._writer.choose(key, channel, listed, parsed, lineage)
        if choice.kept != channel:
            self._writer.record_not_kept(key, context, listed, deliveries, parsed, choice)
            return "unchanged"
        outcome: Outcome = "changed" if previous is not None else "added"
        self._writer.write(key, context, listed, deliveries, parsed, choice, previous)
        return outcome

    def _visibility_only(
        self, key: int, previous: Mapping[str, Any] | None, channel: Channel, listed: SourceEntry
    ) -> Outcome:
        if previous is not None and previous["kept_channel"] == channel and previous["visibility"] != listed.visibility:
            self._files.move(key, listed.visibility, previous)
            return "moved"
        return "unchanged"

    # --- end of the run -----------------------------------------------------------------------------------------

    def finish(self, *, dbt: DbtStep | None, compute: Sequence[ComputeStep | ComputeStepGroup] = ()) -> Status:
        self._writer.flush_unchanged()  # resolution, dbt and the run end read the refreshed rows (T3 spec O-5)
        if not self.terminated:
            self.lease.confirm()  # resolution writes (T3 spec D5)
            with step_span("lakehouse.run.resolve", {"lakehouse.layer": "resolution"}, log=_log) as step:
                resolution = run_resolution(
                    self.cat.conn, storage=self.storage, settings=self.settings, run_id=self.run_id, now=self.now
                )
                step.set("lakehouse.rows", sum(resolution.links_written.values()))
            # A stop request (local SIGTERM, 60 s grace) is honoured between every phase from here on: `stopped()` is
            # called and every later phase — dbt, compute, maintenance AND cleanup — is skipped, so the run goes
            # straight to its run row and run-end commit (perf spec §7.5; the cleanup skip is today's terminated path).
            if dbt is not None and not self._halt_if_stopped():
                # The card tables exist before the first build, so the views over them always find their tables, also
                # in a lake that no calc run has written to (telemetry spec B7).
                create_card_tables(self.cat.conn)
                # First build: the full graph (no selector), so dimensions and every non-compute model build; on a
                # calc run the mart + layer-1 staging views build here too, empty until the compute writes (spec D2).
                self._dbt_build(dbt, select=None)
                if compute and not self._halt_if_stopped():
                    # Layer-driven alternation (spec D9): layer-1 compute -> +fct_actions build -> layer-2 compute ->
                    # +fct_tracking_metrics build. The middle build materialises fct_actions off the layer-1 bronze, so
                    # line_breaking (layer 2) reads a populated view, never another compute's bronze directly. Each
                    # layer runs under its own deadline control (perf spec §7.5).
                    _log.info(
                        "compute backend",
                        extra={"run_id": self.run_id, "numba": numba_active(), "backends": backend_report()},
                    )
                    # The frame module loads pandas and the silly-kicks tracking parsers. Only a run that has compute
                    # steps needs it, so the services and the deploy switch, which import this module, do not load it.
                    from lakehouse.compute.frames import FRAME_INPUT_READS

                    # One hash pass (delegation spec D16): the content hash of a frame read of a match is kept from
                    # the first layer to the end of the second. Nothing between them writes a table that a frame
                    # read uses: not a compute step, and not the middle build.
                    with kept_hashes(FRAME_INPUT_READS):
                        self._compute_layer(compute, layer=1)
                        if not self._halt_if_stopped():
                            # Middle build: `+fct_actions` materialises the one layer-1 output view layer 2 reads.
                            self._dbt_build(dbt, select=COMPUTE_L1_SELECT)
                        if not self._halt_if_stopped():
                            self._compute_layer(compute, layer=2)
                    if not self._halt_if_stopped():
                        # Final build: `+fct_tracking_metrics` rebuilds the pitch/shape/line_breaking staging views +
                        # the mart, now the bronze exists, so they pick up the compute's rows (spec D2/D9).
                        self._dbt_build(dbt, select=COMPUTE_MART_SELECT)
            if not self._halt_if_stopped():
                self.lease.confirm()  # the card rows and the maintenance write (T12 spec D3)
                # The second drain point (telemetry plan decision 14): after the last build and before the
                # maintenance, which then merges the files of the card tables with the others. A stopped run skips it
                # with its other phases; its rows are stored at the run-end publish.
                self._store_card_rows()
                # the limit check reads the card rows of the whole run, so it comes after their drain (spec B13)
                self._check_limits()
                with step_span("lakehouse.run.merge", {"lakehouse.layer": "maintenance"}, log=_log) as step:
                    try:
                        self.maintenance = maintain_tables(
                            self.cat, budget_s=float(self.settings.maintenance.merge_budget_seconds)
                        )
                        step.set("lakehouse.rows", sum(t.files_before - t.files_after for t in self.maintenance.tables))
                    except GuardStopError as exc:
                        # a guard stop leaves every file as it was; the run still cleans up and publishes its data,
                        # and ends failed (Reviewer B T12-PLAN-04)
                        self.problem("maintenance_guard", str(exc))
            if not self._halt_if_stopped():
                with step_span("lakehouse.run.cleanup", log=_log):
                    run_cleanup(
                        self.cat,
                        self.storage,
                        settings=self.settings,
                        lease=self.lease,
                        allow_large_sweep=False,
                        now=self.now(),
                    )
        status: Status = "failed" if self.failed_run or self.terminated else "ok"
        totals = self.totals
        write_run(
            self.cat.conn,
            RunRow(
                self.run_id,
                self.trigger,
                status,
                "terminated" if self.terminated else None,
                self.started_at,
                self.now(),
                totals.added,
                totals.changed,
                totals.unchanged,
                totals.failed,
                0,
                totals.excluded,
            ),
        )
        with step_span("lakehouse.run.commit", log=_log) as step:
            # the guard, the run-end commit, then the §10.8 pruning with the grace, under the lease (T3 spec D1, D4)
            step.set("lakehouse.catalog_seq", self.checkpoints.run_end().seq)
        self.history_published = True
        totals = self.checkpoints.totals()
        _log.info(
            "catalog totals",
            extra={
                "run_id": self.run_id,
                "publishes": totals.publishes,
                "bytes_published": totals.bytes_published,
                "max_retained": totals.max_retained,
                "guard_ms": totals.guard_ms,
                "compaction_ms": totals.compaction_ms,
                "merged_files": sum(t.files_before - t.files_after for t in self.maintenance.tables)
                if self.maintenance is not None
                else 0,
                "merge_ms": self.maintenance.ms if self.maintenance is not None else 0,
            },
        )
        self.progress = self.progress.advance(at=self.now(), step="done", status=status, done=self.matches_done)
        write_progress(self.storage, self.progress)
        # §26 item 9: the run's own memory, read from `hf jobs logs`; the footprint is the true macOS peak (audit T11)
        _log.info(
            "run memory",
            extra={"run_id": self.run_id, "peak_rss_mb": peak_rss_mb(), "peak_footprint_mb": peak_footprint_mb()},
        )
        return status

    def _dbt_build(self, dbt: DbtStep, *, select: str | None) -> None:
        """One dbt build of `finish` (`select=None` builds the full graph). A failed build records `dbt_failed`, with
        the text that names the cause first (local-install spec §6.4).

        A build that only interrupted file opens failed runs once more, `DBT_REPEAT_WAIT` seconds later (spec §6.5):
        at most two builds. A stop request or a lost lease during the wait must count, so the run asks for a stop and
        then confirms its lease after the wait. Only the last build gives model spans: with the spans of both builds a
        model that the second build made would have a failed unit in this run. A first build that only interrupted
        file opens failed leaves one `interrupted_open` warning, with the number of tries, and one log line: also
        when a stop request left it the only build. A lost lease ends the run before both."""
        self.lease.confirm()  # dbt writes (T3 spec D5)
        tries = 1
        with step_span("lakehouse.run.dbt", {"lakehouse.layer": "dbt"}, log=_log) as step:
            built = dbt(self.cat, run_id=self.run_id, caps=self.settings.caps, select=select)
            interrupted = built.interrupted()
            if interrupted is not None:
                self.sleep(DBT_REPEAT_WAIT)
                if not self._halt_if_stopped():
                    self.lease.confirm()
                    built = dbt(self.cat, run_id=self.run_id, caps=self.settings.caps, select=select)
                    tries = 2
            step.set("lakehouse.rows", len(built.results))
            record_model_spans(built.results, log=_log)  # one span for each model that dbt timed (telemetry spec B2)
        if interrupted is not None:
            self._error(
                kind=INTERRUPTED_OPEN_KIND, message=f"dbt build: {tries} tries: {interrupted}", severity="warning"
            )
            _log.warning(_DBT_INTERRUPTED_LINE, extra={"run_id": self.run_id, "tries": tries, "error": interrupted})
        if built.success:
            return
        failed = ", ".join(node.unique_id for node in built.failed())
        places = [f"failed: {failed}"] if failed else []
        if built.run_results_key is not None:  # a build that wrote no results names no key (spec §6.4)
            places.append(f"see {built.run_results_key}")
        where = f" ({'; '.join(places)})" if places else ""
        self._error(
            kind="dbt_failed",
            message=f"dbt build failed: {built.cause() or 'no node result'}{where}",
            severity="error",
        )

    def _compute_layer(self, steps: Sequence[ComputeStep | ComputeStepGroup], *, layer: int) -> None:
        """One compute layer of `finish`, under that layer's deadline control (spec D9, perf spec §7.5)."""
        self.lease.confirm()  # the compute phase writes bronze (spec D2/D9)
        with step_span("lakehouse.run.compute", {"lakehouse.layer": "compute"}, log=_log) as step:
            result = run_compute(
                self.cat,
                run_id=self.run_id,
                caps=self.settings.caps,
                now=self.now,
                steps=steps,
                layer=layer,
                error=self._error,
                control_for=self._compute_control,
                sleep=self.sleep,
                delegation=self.delegation,
                record_now=self._record_now,
            )
            step.set("lakehouse.rows", sum(outcome.rows for outcome in result.outcomes))

    def _record_now(self) -> None:
        """Store the card rows of the finished spans and publish them at once (delegation spec D17). A fan-out calls
        it after its launches, so the `launched` row of a job is in the published lake also when the run is killed
        in its first wait. It is a barrier site: it publishes whether or not a match was written."""
        self.checkpoints.now("delegate_launch")

    def _halt_if_stopped(self) -> bool:
        """True when the run must skip its remaining phases: it was already terminated, or a stop was requested now
        (then `stopped()` records it). Polled between the `finish` phases (perf spec §7.5)."""
        if self.terminated:
            return True
        if self.stop():
            self.stopped()
            return True
        return False

    def _compute_control(self, layer: int) -> ComputeControl:
        """One compute layer's deadline control: deadlines from the run's start and `settings.compute`, the run's stop
        flag, and durable progress — each written match is a deferrable checkpoint unit (perf spec §7.5)."""

        def on_written() -> None:
            self.checkpoints.maybe("compute")

        def stop() -> bool:
            # The in-match tick of the log object: a scorer asks this between its waves and chunks, and the loop
            # before each match. So no module on the scoring path changes for the ticks (telemetry spec B8).
            tick()
            return self.stop()

        return ComputeControl.for_layer(
            self._compute_config,
            started_at=self.started_at,
            layer=layer,
            now=self.now,
            stop=stop,
            on_written=on_written,
        )

    def problem(self, kind: str, message: str) -> None:
        """An error of the run itself (not of one match): recorded, and the run ends `failed`."""
        self._error(kind=kind, message=message, severity="error")

    def stopped(self) -> None:
        """The run was asked to stop: it ends `failed` with reason `terminated` after the matches it committed."""
        self.terminated = True
        self._error(kind="terminated", message="the run was asked to stop (SIGTERM)", severity="error")

    def counts(self) -> RunCounts:
        t = self.totals
        return RunCounts(
            added=t.added,
            changed=t.changed,
            unchanged=t.unchanged,
            failed=t.failed,
            excluded=t.excluded,
            quarantined=t.quarantined,
        )


ReparseTarget = Literal["all"] | tuple[Provider, str]


@dataclass(frozen=True)
class _Target:
    entry: SourceEntry
    adapter: ChannelAdapter


class _ArchiveAdapter:
    """A channel adapter that serves the kept deliveries of one module's matches from the raw archive (§13.2): the
    re-parse calls no source."""

    def __init__(
        self,
        module_id: ModuleId,
        provider: Provider,
        channel: Channel,
        rows: Mapping[str, Mapping[str, LineageRow]],
        archive: RawArchive,
        now: Callable[[], datetime],
    ) -> None:
        self._module_id: ModuleId = module_id
        self._provider: Provider = provider
        self._channel: Channel = channel
        self._rows, self._archive, self._now = rows, archive, now

    @property
    def module_id(self) -> ModuleId:
        return self._module_id

    @property
    def provider(self) -> Provider:
        return self._provider

    @property
    def channel(self) -> Channel:
        return self._channel

    def list_entries(self) -> Iterator[SourceEntry]:
        raise RuntimeError("the re-parse lists no source")

    def preview(self) -> PreviewResult:
        raise RuntimeError("the re-parse previews no source")

    def fetch(self, entry: SourceEntry, artifact: str) -> Delivery:
        row = self._rows[entry.native_match_id][artifact]
        if self._archive.locate(row.content_sha256) is None:
            raise FileNotFoundError(
                f"no raw copy of {artifact} in the archive: the raw archive was off when it arrived (§13.2)"
            )
        return Delivery.from_archive(
            provider=self._provider,
            channel=self._channel,
            native_match_id=entry.native_match_id,
            artifact=artifact,
            decoded=self._archive.read(row.content_sha256),
            wrapper=row.wrapper,
            delivery_sha256=row.delivery_sha256,
            content_sha256=row.content_sha256,
            visibility=row.visibility,
            change_signal=row.change_signal,
            fetched_at=self._now(),
        )


def _reparse_targets(run: _Run, target: ReparseTarget, archive: RawArchive) -> tuple[list[_Target], int, list[str]]:
    """The matches to re-parse: every match of an older parser version (`"all"`), or the one named; the count of
    matches already at the current version; and the problems that make a target impossible."""
    conn = run.cat.conn
    lineage = read_lineage(conn)
    sources = read_table(conn, "ops_match_sources")
    kept: dict[int, dict[str, dict[str, LineageRow]]] = {}
    for row in sorted(lineage, key=lambda r: (r.first_seen, r.last_listed)):
        if row.kept:
            kept.setdefault(row.match_key, {}).setdefault(row.channel, {})[row.artifact] = row
    targets: list[_Target] = []
    problems: list[str] = []
    current = 0
    adapters: dict[tuple[ModuleId, Channel], _ArchiveAdapter] = {}
    rows_by_module: dict[tuple[ModuleId, Channel], dict[str, dict[str, LineageRow]]] = {}
    found = False
    for match in sorted(read_table(conn, "ops_matches"), key=lambda m: (m["provider"], m["native_match_id"])):
        provider, native = match["provider"], match["native_match_id"]
        parser = run.parsers.get(provider)
        if target == "all":
            if parser is None:
                continue
            if match["parser_version"] == parser.version:
                current += 1
                continue
        elif (provider, native) != target:
            continue
        found = True
        if parser is None:
            problems.append(f"no parser for {provider}")
            continue
        channel = match["kept_channel"]
        rows = kept.get(match["match_key"], {}).get(channel)
        module_id = next(
            (s["module_id"] for s in sources if s["match_key"] == match["match_key"] and s["channel"] == channel), None
        )
        if not rows or module_id is None:
            problems.append(f"{provider} match {native}: no kept delivery is recorded")
            continue
        place = (module_id, channel)
        rows_by_module.setdefault(place, {})[native] = rows
        if place not in adapters:
            adapters[place] = _ArchiveAdapter(module_id, provider, channel, rows_by_module[place], archive, run.now)
        channel_id = next(iter(rows.values())).channel_id
        entry = SourceEntry(
            module_id=module_id,
            native_match_id=native,
            competition_id=match["competition_id"],
            competition_name=match["competition_name"],
            season_id=match["season_id"],
            season_name=match["season_name"],
            visibility=match["visibility"],
            artifacts={
                artifact: ArtifactRef(key=artifact, change_signal=row.change_signal, expected_sha256=None, size=None)
                for artifact, row in sorted(rows.items())
            },
            listed_at=run.now(),
            channel_match_id=channel_id if channel_id != native else None,
        )
        targets.append(_Target(entry, adapters[place]))
    if target != "all" and not found:
        problems.append(f"no ingested {target[0]} match {target[1]}")
    return targets, current, problems


def reparse_matches(
    *,
    storage: Storage,
    parsers: Mapping[Provider, ProviderParser],
    target: ReparseTarget,
    now: Callable[[], datetime] = utc_now,
    run_id: str | None = None,
    holder_id: str = "local",
    work_dir: Path | None = None,
    env: Mapping[str, str] | None = None,
    dbt: DbtStep | None = run_dbt,
    compute: Sequence[ComputeStep | ComputeStepGroup] = (),
    stop: Callable[[], bool] | None = None,
    card_rows: CardRowBuffer | None = None,
    write_failures: Callable[[], Mapping[str, str]] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    delegation: Delegation | None = None,
) -> RunResult:
    """The offline re-parse (§13.2): one run that re-parses, from the raw archive, every match whose parser version
    is older than its parser's (`"all"`), or the one match named, and then resolves, builds dbt and cleans up like
    any run. No source is called. A match whose raw copy is missing fails visibly. `card_rows`, `write_failures` and
    `delegation` are as in `run_ingestion`: a reparse runs the compute layers too, so it delegates as a run does."""

    def work(run: _Run) -> None:
        run.force_parse = True
        targets, current, problems = _reparse_targets(run, target, run.archive)
        run.totals.unchanged += current
        for problem in problems:
            run.problem("reparse_target", problem)
        run.reparse(targets)

    return _one_run(
        work=work,
        storage=storage,
        trigger="cli",
        adapters={},
        parsers=parsers,
        now=now,
        run_id=run_id,
        holder_id=holder_id,
        work_dir=work_dir,
        env=env,
        dbt=dbt,
        compute=compute,
        stop=stop,
        settings=None,
        card_rows=card_rows,
        write_failures=write_failures,
        sleep=sleep,
        delegation=delegation,
    )


def _check_dbt_key(storage: Storage, env: Mapping[str, str] | None, dbt: DbtStep | None) -> None:
    """Audit T10: the dbt step reads the encryption key from the process environment (an `env_var` reference in its
    rendered profile), not from the run's `env`. A run whose `env` resolves another key would ingest everything and
    then fail at dbt ("Wrong encryption key"), so it stops before it takes the lease. The error names the variable,
    never a value. The CLI passes the process environment, so a CLI run always passes."""
    if dbt is None or env is None:
        return
    if resolve_encryption_key(storage.roots, env) != resolve_encryption_key(storage.roots, os.environ):
        raise ConfigError(
            f"{ENCRYPTION_KEY_ENV} differs between the run's environment and the process environment, and the dbt "
            "step reads the process environment: set the same key in both"
        )


@contextmanager
def _terminate_flag() -> Generator[threading.Event, None, None]:
    """SIGTERM sets the flag; the run stops at its next safe point. The old handler comes back afterwards."""
    flag = threading.Event()
    if threading.current_thread() is not threading.main_thread():
        yield flag
        return

    def handle(signum: int, frame: FrameType | None) -> None:
        flag.set()

    old = signal.signal(signal.SIGTERM, handle)
    try:
        yield flag
    finally:
        signal.signal(signal.SIGTERM, old)


def run_ingestion(
    *,
    storage: Storage,
    trigger: Trigger,
    adapters: Mapping[ModuleId, ChannelAdapter],
    parsers: Mapping[Provider, ProviderParser],
    now: Callable[[], datetime] = utc_now,
    run_id: str | None = None,
    holder_id: str = "local",
    work_dir: Path | None = None,
    env: Mapping[str, str] | None = None,
    dbt: DbtStep | None = run_dbt,
    compute: Sequence[ComputeStep | ComputeStepGroup] = (),
    stop: Callable[[], bool] | None = None,
    settings: Settings | None = None,
    card_rows: CardRowBuffer | None = None,
    write_failures: Callable[[], Mapping[str, str]] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    delegation: Delegation | None = None,
) -> RunResult:
    """One run (see the module docstring). A held lease gives `skipped` (exit code 3) after a skip record. `settings`
    is the saved config the caller already read (the CLI builds the adapters from it), so the run reads it once.
    `card_rows` is the buffer that the run's span exporter fills (telemetry spec B7): the run drains it into the
    card tables before each catalog publish. With None the run stores no card row. `write_failures` gives the
    per-run objects whose last write failed, each with its cause (spec B9): the run records one warning for each.
    With None the run asks for none. `delegation` opens the fan-out of each compute step (delegation spec D2). With
    None the run computes each match itself."""

    def work(run: _Run) -> None:
        listings = run.visibility_pass()
        run.modules(listings)

    return _one_run(
        work=work,
        storage=storage,
        trigger=trigger,
        adapters=adapters,
        parsers=parsers,
        now=now,
        run_id=run_id,
        holder_id=holder_id,
        work_dir=work_dir,
        env=env,
        dbt=dbt,
        compute=compute,
        stop=stop,
        settings=settings,
        card_rows=card_rows,
        write_failures=write_failures,
        sleep=sleep,
        delegation=delegation,
    )


def _one_run(
    *,
    work: Callable[[_Run], None],
    storage: Storage,
    trigger: Trigger,
    adapters: Mapping[ModuleId, ChannelAdapter],
    parsers: Mapping[Provider, ProviderParser],
    now: Callable[[], datetime],
    run_id: str | None,
    holder_id: str,
    work_dir: Path | None,
    env: Mapping[str, str] | None,
    dbt: DbtStep | None,
    compute: Sequence[ComputeStep | ComputeStepGroup],
    stop: Callable[[], bool] | None,
    settings: Settings | None,
    card_rows: CardRowBuffer | None,
    write_failures: Callable[[], Mapping[str, str]] | None,
    sleep: Callable[[float], None],
    delegation: Delegation | None,
) -> RunResult:
    """What every run does around its own work (telemetry spec O13): the key check, the lease with its heartbeat,
    the run span, the config, the working catalog, the run object with its card rows, its delegation object and its
    compute budget, the folded skip records and the settled moves; then `work`; then the finish (resolve, dbt,
    compute, cleanup), and the release of the lease. `run_ingestion` and `reparse_matches` give their `work` and
    nothing else, so a change of the shared part is made one time.

    A held lease gives `skipped`. `work` can stop at a safe point (`_Stop`): the run then finishes what it has.
    `settings` is the config that the caller read already; with None the run reads it, once.

    An exception that ends the run is on the run span, its log line and its task row (local-install spec §6.1). When
    it comes before the run-end commit published the run's history row, the run also leaves its failure record, which
    the next run folds into history (§6.2)."""
    rid = run_id or new_run_id(now())
    started = now()
    run: _Run | None = None
    with last_ok_step() as stage:
        try:
            _check_dbt_key(storage, env, dbt)
            with step_span("lakehouse.run.lease", {"lakehouse.run_id": rid}, log=_log) as step:
                lease = Lease.acquire(storage, holder_id=holder_id, run_id=rid, clock=now)
                if lease is not None:
                    step.set("lakehouse.lease_generation", lease.generation)
            if lease is None:
                return RunResult(rid, "skipped", RunCounts(skipped=1), [])
            lease.start_heartbeat()
            folder = work_dir if work_dir is not None else Path.cwd() / ".lakehouse-work" / rid
            try:
                with (
                    _terminate_flag() as flag,
                    step_span("lakehouse.run", _run_attrs(rid, trigger, env), log=_log) as run_span,
                    _error_on(run_span),
                ):
                    with step_span("lakehouse.run.config", log=_log):
                        # read once: a later save is not seen by this run
                        loaded = settings if settings is not None else ConfigStore(storage).load()[0]
                    cat = WorkingCatalog.open(storage, loaded, lease, work_dir=folder / "catalog", env=env, clock=now)
                    try:
                        run = _Run(
                            storage=storage,
                            trigger=trigger,
                            adapters=adapters,
                            parsers=parsers,
                            now=now,
                            run_id=rid,
                            lease=lease,
                            settings=loaded,
                            cat=cat,
                            work_dir=folder,
                            stop=lambda: flag.is_set() or (stop is not None and stop()),
                            card_rows=card_rows,
                            write_failures=write_failures,
                            sleep=sleep,
                            delegation=delegation,
                        )
                        run.fit_compute_budget(env)
                        run.fold_skips()
                        run.fold_failures()
                        run.settle_moves()
                        try:
                            work(run)
                        except _Stop:
                            run.stopped()
                        status = run.finish(dbt=dbt, compute=compute)
                        return RunResult(rid, status, run.counts(), run.errors)
                    finally:
                        cat.close()
            finally:
                lease.release()
                shutil.rmtree(folder / "files", ignore_errors=True)
        except Exception as exc:  # re-raised: the failure record keeps the reason (spec §6.2)
            if run is None or not run.history_published:
                _keep_failure(
                    storage, rid=rid, trigger=trigger, started_at=started, ended_at=now(), stage=stage(), error=exc
                )
            raise


def _unsecret(text: str) -> str:
    """`text` with every secret value masked by the process's masker. Without a masker the text is as it was."""
    masker = active_masker()
    return masker.mask_text(text) if masker is not None else text


def _masked(text: str) -> str:
    """`text` with every secret value masked by the process's masker, cut to the record's limit (spec §6.1)."""
    return _unsecret(text)[:MAX_ERROR_CHARS]


@contextmanager
def _error_on(step: Step) -> Generator[None, None, None]:
    """Put the type and the masked message of an exception that ends the run on the run span (local-install spec
    §6.1), which carries them to its log line and its task row. The exception goes on."""
    try:
        yield
    except Exception as exc:  # re-raised at once
        step.set("lakehouse.error_type", type(exc).__name__)
        step.set("lakehouse.error", _masked(str(exc)))
        raise


def _keep_failure(
    storage: Storage,
    *,
    rid: str,
    trigger: str,
    started_at: datetime,
    ended_at: datetime,
    stage: str | None,
    error: Exception,
) -> None:
    """Write the failure record of a run that ends with `error` before its history row (local-install spec §6.2). A
    record that cannot be written gives an error log line; the run's own exception goes on either way."""
    try:
        record = FailureRecord(
            run_id=rid,
            trigger=trigger,
            started_at=started_at,
            ended_at=ended_at,
            stage=stage,
            error_type=type(error).__name__,
            error=_masked(str(error)),
        )
        write_failure_record(storage, record)
    except Exception as problem:  # noqa: BLE001 - logged; the run's own exception propagates (ADR-002)
        _log.error(
            "failure record not written",
            extra={"run_id": rid, "error_type": type(problem).__name__, "error": _masked(str(problem))},
        )
