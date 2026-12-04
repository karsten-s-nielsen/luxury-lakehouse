"""`lakehouse status` (local-install spec §11; plan Task 11).

The breaks these catch: a run list that drops a kind of run (a failure before the history row, a skip, an unended
run) or that counts only the page; a deploy that shows as a run; a completeness view that counts a match by an old
visit instead of its newest one, or that hides the matches a step never reached; and a status that writes to the lake.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

from clikit import Cli, backend_factory
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings
from workflowkit import T0, seed, visit

from lakehouse.cards import SLICE_CARDS
from lakehouse.ops.status import ScheduleLine, StatusReport, status_report, status_text
from lakehouse.runs.failures import FailureRecord, write_failure_record
from lakehouse.runs.history import MatchRow, replace_match
from lakehouse.runs.progress import Progress, write_progress
from lakehouse.runs.run import new_run_id, run_ingestion
from lakehouse.services.runs import HistoryTotals, LocalRunTrigger, RunService
from lakehouse.services.workflows import StepCompleteness, WorkflowService
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import DEPLOY_RUN_ID_PREFIX, Lease, write_skip_record
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV, ResolvedRoots

FAILED_ID = "20261027T130000Z-0000aaaa"
SKIPPED_ID = "20261027T140000Z-0000bbbb"
UNENDED_ID = "20261027T150000Z-0000cccc"
_OFF = ScheduleLine(enabled=False, next_run=None, backend=None, note="the saved schedule is off")


def _one_run(kit: LakeKit) -> None:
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


def _report(kit: LakeKit, *, limit: int = 20) -> StatusReport:
    return status_report(
        kit.storage,
        runs=RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads),
        workflows=WorkflowService(kit.storage, catalog=kit.reads),
        limit=limit,
        clock=lambda: NOW + timedelta(hours=4),
        schedule=lambda: _OFF,
        manifest=None,
    )


def _match(key: int, provider: str) -> MatchRow:
    return MatchRow(
        match_key=key,
        provider=provider,
        native_match_id=f"m{key}",
        visibility="public",
        kept_channel=f"{provider}_public",
        kept_reason="the only channel",
        competition_id=None,
        competition_name=None,
        season_id=None,
        season_name=None,
        has_360_frames=None,
        run_id="seed",
        updated_at=T0,
    )


def _seed_cards(kit: LakeKit) -> None:
    """Six matches of three providers; SPADL for IDSSE computed all three; pitch control computed some, failed one in
    its newer run, was stopped in another (abandoned), and never reached two."""
    cat = kit.catalog(run_id="seed-cards")
    try:
        providers = ((1, "idsse"), (2, "idsse"), (3, "idsse"), (4, "skillcorner"), (5, "skillcorner"), (6, "statsbomb"))
        for key, provider in providers:
            replace_match(cat.conn, _match(key, provider), [], [])
        visits = [
            visit("r1", "spadl_actions:idsse", 1, "done"),
            visit("r1", "spadl_actions:idsse", 2, "empty"),
            visit("r1", "spadl_actions:idsse", 3, "written"),
            visit("r1", "pitch_control", 1, "written"),
            visit("r1", "pitch_control", 2, "written"),
            visit("r1", "pitch_control", 4, "written"),
            visit("r2", "pitch_control", 2, "failed", at=600.0),  # the newest visit decides
            visit("r2", "pitch_control", 4, "abandoned", at=600.0),
        ]
        seed(cat.conn, visits=visits)
        kit.commit(cat)
    finally:
        cat.close()


def _files(*folders: Path) -> dict[str, str]:
    return {
        str(path): hashlib.sha256(path.read_bytes()).hexdigest()
        for folder in folders
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }


def _opening(storage: Storage) -> Callable[[ResolvedRoots, Mapping[str, str]], Storage]:
    def open_storage(resolved: ResolvedRoots, env: Mapping[str, str]) -> Storage:
        return storage

    return open_storage


class _NoSchedule:
    def status(self) -> Any:
        raise AssertionError("the saved schedule is off: status asks no OS manager")


def test_status_merges_history_failures_skips_and_unended_with_totals(kit: LakeKit) -> None:
    _one_run(kit)
    failure = FailureRecord(
        run_id=FAILED_ID,
        trigger="button",
        started_at=NOW + timedelta(hours=1),
        ended_at=NOW + timedelta(hours=1, minutes=1),
        stage=None,
        error_type="ConfigError",
        error="this lake is encrypted: set LAKEHOUSE_ENCRYPTION_KEY to open it",
    )
    write_failure_record(kit.storage, failure)
    write_skip_record(
        kit.storage,
        run_id=SKIPPED_ID,
        reason="skipped: another run held the lease",
        blocking_run_id=None,
        clock=lambda: NOW + timedelta(hours=2),
    )
    started = NOW + timedelta(hours=3)
    write_progress(
        kit.storage,
        Progress(
            run_id=UNENDED_ID,
            trigger="schedule",
            status="running",
            step="ingest",
            module_id=None,
            done=0,
            total=None,
            started_at=started,
            updated_at=started,
            message=None,
        ),
    )
    report = _report(kit)
    assert [(run.run_id, run.status) for run in report.runs[:3]] == [
        (UNENDED_ID, "interrupted"),
        (SKIPPED_ID, "skipped"),
        (FAILED_ID, "failed"),
    ]
    assert report.runs[3].status == "ok" and len(report.runs) == 4
    failed = report.runs[2]
    assert failed.trigger == "button" and failed.duration_seconds == 60.0
    assert failed.reason is not None and "LAKEHOUSE_ENCRYPTION_KEY" in failed.reason
    assert report.runs[0].duration_seconds is None  # an unended run has no end
    assert report.totals == HistoryTotals(history=1, failure_records=1, skip_records=1, unended=1)
    assert len(_report(kit, limit=2).runs) == 2 and _report(kit, limit=2).totals == report.totals  # totals: all


def test_status_shows_a_deploy_on_the_lease_line_and_not_as_a_run(kit: LakeKit) -> None:
    _one_run(kit)
    deploy_id = DEPLOY_RUN_ID_PREFIX + new_run_id(NOW + timedelta(hours=4))
    lease = Lease.acquire(
        kit.storage, holder_id="deploy@mac", run_id=deploy_id, clock=lambda: NOW + timedelta(hours=4), record_skip=False
    )
    assert lease is not None
    try:
        report = _report(kit)
    finally:
        lease.release()
    assert report.lease is not None and (report.lease.kind, report.lease.live) == ("deploy", True)
    assert deploy_id not in [run.run_id for run in report.runs]
    assert "a deploy (deploy@mac) holds the lease" in status_text(report)


def test_status_gives_completeness_per_step_and_provider(kit: LakeKit) -> None:
    _seed_cards(kit)
    names = {card.id: card.name for card in SLICE_CARDS}
    rows = WorkflowService(kit.storage, catalog=kit.reads).completeness()
    assert rows == [
        StepCompleteness("spadl_actions:idsse", names["spadl_actions:idsse"], "idsse", 3, 3, 0, 0, 0),
        StepCompleteness("pitch_control", names["pitch_control"], "idsse", 3, 1, 1, 0, 1),
        StepCompleteness("pitch_control", names["pitch_control"], "skillcorner", 2, 0, 0, 1, 1),
    ]
    text = status_text(_report(kit))
    assert "not computed" in text and names["pitch_control"] in text


def test_status_reads_the_lake_read_only(kit: LakeKit) -> None:
    _one_run(kit)
    _seed_cards(kit)
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    assert lake is not None and restricted is not None
    env = {
        LAKE_ROOT_ENV: str(lake),
        RESTRICTED_ROOT_ENV: str(restricted),
        "LAKEHOUSE_CONFIG_DIR": str(kit.base / "cfg"),
    }
    before = _files(lake, restricted)
    cli = Cli(env, open_storage=_opening(kit.storage), schedule_backend=backend_factory(_NoSchedule()))
    code, [document] = cli("status", "--json", "--runs", "5")
    assert code == 0 and _files(lake, restricted) == before
    assert set(document) == {"command", "status", "runs", "totals", "completeness", "lease", "schedule", "build"}
    assert document["totals"] == {"history": 1, "failure_records": 0, "skip_records": 0, "unended": 0}
    assert len(document["completeness"]) == 3 and document["schedule"]["note"] == "the saved schedule is off"


def test_status_text_explains_each_part(kit: LakeKit) -> None:
    _one_run(kit)
    text = status_text(_report(kit))
    for part in ("Runs:", "Lease:", "Schedule:", "Build:", "Completeness"):
        assert part in text, part
    assert "1 in the history" in text and "the saved schedule is off" in text and "no install manifest" in text
