"""`lakehouse status` (local-install spec §11): the last runs with their reasons and the count of each kind of run,
how far each compute step got with each provider's matches, the lease, the schedule's next run and the deployed build.

It reads the lake read-only, through the catalog reader that the entry point builds (v2 AGENTS.md: one catalog
reader): the CLI builds the run and workflow services with that reader and hands them in.

A reason is a text of the lake: the message of an error, with a match key and a file path. The command shows it as it
is stored, for the operator of the machine that holds the lake (spec §6.4). It masks the secret values of its
environment in each reason, as `doctor` does: a run masks its messages, but a row of an older release is not masked.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Final

from lakehouse.install.manifest import BuildRef, InstallManifest
from lakehouse.mask import Masker, secret_values
from lakehouse.services.runs import HistoryTotals, RunService, RunSummary
from lakehouse.services.workflows import StepCompleteness, WorkflowService
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import LeaseHolder, lease_holder

__all__ = [
    "DEFAULT_RUNS",
    "RunLine",
    "ScheduleLine",
    "StatusReport",
    "status_json",
    "status_report",
    "status_text",
]

DEFAULT_RUNS: Final = 20
_NO_MANIFEST: Final = "no install manifest: lakehouse init --lake <path> writes it"
_NO_DEPLOY: Final = "no deploy recorded yet: lakehouse deploy <host>"


@dataclass(frozen=True)
class RunLine:
    run_id: str
    trigger: str
    status: str
    started_at: datetime
    duration_seconds: float | None  # None while the run has no end
    reason: str | None  # why the run failed or was skipped, with the secret values of the environment masked


@dataclass(frozen=True)
class ScheduleLine:
    enabled: bool  # the saved schedule is on
    next_run: datetime | None  # None when the OS manager gives none
    backend: str | None  # the OS manager, or the HF Jobs schedule
    note: str  # the state in words: off, not installed, the cron and the last result


@dataclass(frozen=True)
class StatusReport:
    runs: tuple[RunLine, ...]
    totals: HistoryTotals
    completeness: tuple[StepCompleteness, ...]
    lease: LeaseHolder | None
    schedule: ScheduleLine
    build: BuildRef | None
    build_note: str  # the build in words, or why there is none


def _line(run: RunSummary, masker: Masker) -> RunLine:
    seconds = None if run.ended_at is None else (run.ended_at - run.started_at).total_seconds()
    reason = None if run.reason is None else masker.mask_text(run.reason)
    return RunLine(run.run_id, run.trigger, run.status, run.started_at, seconds, reason)


def _build_note(manifest: InstallManifest | None) -> str:
    if manifest is None:
        return _NO_MANIFEST
    build = manifest.build
    if build is None:
        return _NO_DEPLOY
    commit = f"commit {build.commit[:12]}" if build.commit else "no commit has this v2 tree"
    return f"{build.version}, v2 tree {build.tree[:12]}, {commit}"


def status_report(
    storage: Storage,
    *,
    runs: RunService,
    workflows: WorkflowService,
    limit: int,
    clock: Callable[[], datetime],
    schedule: Callable[[], ScheduleLine],
    manifest: InstallManifest | None,
    env: Mapping[str, str],
) -> StatusReport:
    """The status of the lake and the install. `limit` caps the run list; the totals count every run. `env` gives
    the secret values that each reason is masked for."""
    summaries, totals = runs.history_with_totals(limit)
    masker = Masker(secret_values(env))
    return StatusReport(
        runs=tuple(_line(run, masker) for run in summaries),
        totals=totals,
        completeness=tuple(workflows.completeness()),
        lease=lease_holder(storage, clock=clock),
        schedule=schedule(),
        build=None if manifest is None else manifest.build,
        build_note=_build_note(manifest),
    )


def _duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    minutes, rest = divmod(round(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m {rest:02d}s" if hours else f"{minutes}m {rest:02d}s"


def _table(header: Sequence[str], rows: Sequence[Sequence[str]], *, numbers: int = 0) -> list[str]:
    """Aligned columns, indented; the last `numbers` columns align right."""
    widths = [max(len(cell) for cell in column) for column in zip(header, *rows, strict=True)]
    first_number = len(header) - numbers

    def cells(row: Sequence[str]) -> str:
        parts = [
            cell.rjust(width) if index >= first_number else cell.ljust(width)
            for index, (cell, width) in enumerate(zip(row, widths, strict=True))
        ]
        return "  " + "  ".join(parts).rstrip()

    return [cells(header), *(cells(row) for row in rows)]


def _lease_text(lease: LeaseHolder | None) -> str:
    if lease is None or not lease.live:
        return "no live lease: no run and no deploy holds the lake"
    since = lease.since.isoformat()
    if lease.kind == "deploy":
        return f"a deploy ({lease.holder_id}) holds the lease since {since}; it is not a run"
    return f"run {lease.run_id} ({lease.holder_id}) holds the lease since {since}"


def _schedule_text(schedule: ScheduleLine) -> str:
    if not schedule.enabled:
        return schedule.note
    when = f"next run {schedule.next_run.isoformat()}" if schedule.next_run is not None else "no next run is known"
    return f"{when} ({schedule.backend or 'no scheduler'}); {schedule.note}"


def status_text(report: StatusReport) -> str:
    """The readable form: each part with a heading that says what its figures mean."""
    totals = report.totals
    every = totals.history + totals.failure_records + totals.skip_records + totals.unended
    lines = [
        f"Runs: the newest {len(report.runs)} of {every} ({totals.history} in the history, {totals.failure_records} "
        f"failed before their history row, {totals.skip_records} skipped and not folded yet, {totals.unended} with no "
        "end)",
    ]
    if report.runs:
        rows = [
            (run.run_id, run.trigger, run.status, _duration(run.duration_seconds), run.reason or "")
            for run in report.runs
        ]
        lines += _table(("run id", "trigger", "status", "duration", "reason"), rows)
    lines.append(f"Lease: {_lease_text(report.lease)}")
    lines.append(f"Schedule: {_schedule_text(report.schedule)}")
    lines.append(f"Build: {report.build_note}")
    lines += [
        "Completeness: each match counts by its newest visit of the step; not computed = never visited "
        "(not reached in time, or new since the step's newest run)",
        "  outdated = the newest visit left a good result, but from other code or other library versions than the "
        "step's newest run, so the next run computes the match again",
        "  the outdated count has two limits: a deploy shows its recompute after the first finished run of the new "
        "release, and new or changed input data shows when a run finds it",
    ]
    if report.completeness:
        rows = [
            (
                row.name,
                row.provider,
                str(row.total),
                str(row.done),
                str(row.outdated),
                str(row.failed),
                str(row.deferred),
                str(row.not_computed),
            )
            for row in report.completeness
        ]
        header = ("step", "provider", "matches", "done", "outdated", "failed", "deferred", "not computed")
        lines += _table(header, rows, numbers=6)
    else:
        lines.append("  no compute step has visited a match yet")
    return "\n".join(lines) + "\n"


def status_json(report: StatusReport) -> dict[str, Any]:
    """The JSON form: the same parts, with the times as ISO text (the CLI writes them)."""
    build = report.build.model_dump() if report.build is not None else {"commit": None, "tree": None, "version": None}
    return {
        "runs": [asdict(run) for run in report.runs],
        "totals": asdict(report.totals),
        "completeness": [asdict(row) for row in report.completeness],
        "lease": None if report.lease is None else asdict(report.lease),
        "schedule": asdict(report.schedule),
        "build": {**build, "note": report.build_note},
    }
