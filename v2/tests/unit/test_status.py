"""`lakehouse status` (local-install spec §11; plan Task 11).

The breaks these catch: a run list that drops a kind of run (a failure before the history row, a skip, an unended
run) or that counts only the page; a deploy that shows as a run; a completeness view that counts a match by an old
visit instead of its newest one, or that hides the matches a step never reached; and a status that writes to the lake.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal

import pytest
from clikit import Cli, backend_factory
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings
from workflowkit import T0, seed, unit, visit

from lakehouse.cards import SLICE_CARDS
from lakehouse.ops.status import ScheduleLine, StatusReport, status_json, status_report, status_text
from lakehouse.runs.dbt import DbtNodeResult, DbtResult
from lakehouse.runs.failures import FailureRecord, write_failure_record
from lakehouse.runs.history import ErrorRow, MatchRow, RunRow, replace_match, write_errors, write_run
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


def _report(kit: LakeKit, *, limit: int = 20, env: Mapping[str, str] | None = None) -> StatusReport:
    return status_report(
        kit.storage,
        runs=RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads),
        workflows=WorkflowService(kit.storage, catalog=kit.reads),
        limit=limit,
        clock=lambda: NOW + timedelta(hours=4),
        schedule=lambda: _OFF,
        manifest=None,
        env=env if env is not None else {},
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
        StepCompleteness("spadl_actions:idsse", names["spadl_actions:idsse"], "idsse", 3, 3, 0, 0, 0, 0),
        StepCompleteness("pitch_control", names["pitch_control"], "idsse", 3, 1, 0, 1, 0, 1),
        StepCompleteness("pitch_control", names["pitch_control"], "skillcorner", 2, 0, 0, 0, 1, 1),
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


# --- the reason of a run that ended `failed` (local-install spec §6.4, O20) ------------------------------------------

_Error = tuple[str, Literal["error", "warning"], str]  # kind, severity, message
#: The form of the error row of the nightly of 2026-12-22: `doctor` said "no reason kept" for that run. The match
#: key and the file name are not the real ones.
_MATCH_ERROR = (
    "line_breaking: match_key=1111111111111111111 failed: IOException: IO Error: Cannot open file "
    '"/Volumes/Development/lakehouse/lake/data/main/gradientsports_matches/'
    'ducklake-00000000-0000-7000-8000-000000000001.parquet": Interrupted system call'
)
_DEFERRED: _Error = ("compute_deferred", "warning", "pitch_control: 133 matches not reached this run")
_RUN_ID = "20261222T080011Z-0000aaaa"


def _ended_run(
    kit: LakeKit, run_id: str, *errors: _Error, reason: str | None = None, same_time: bool = False, hours: float = 1.0
) -> None:
    """One history row of a failed run and its error rows, in the order of `errors`. Each row is one second after the
    row before it, or all rows have one time (`same_time`: the rows of one write)."""
    started = NOW + timedelta(hours=hours)
    cat = kit.catalog(run_id=f"seed-{run_id}")
    try:
        ended = started + timedelta(minutes=5)
        write_run(cat.conn, RunRow(run_id, "schedule", "failed", reason, started, ended, 0, 0, 0, 0, 0, 0))
        rows = [
            ErrorRow(None, None, None, kind, severity, message, started + timedelta(seconds=0 if same_time else index))
            for index, (kind, severity, message) in enumerate(errors)
        ]
        write_errors(cat.conn, run_id, rows)
        kit.commit(cat)
    finally:
        cat.close()


def _reason(kit: LakeKit, run_id: str = _RUN_ID, **kwargs: Any) -> str | None:
    [line] = [run for run in _report(kit, **kwargs).runs if run.run_id == run_id]
    return line.reason


@pytest.mark.parametrize(
    ("errors", "own", "reason"),
    [
        ([_DEFERRED, ("compute_failed", "error", _MATCH_ERROR), _DEFERRED], None, f"compute_failed: {_MATCH_ERROR}"),
        ([], None, None),  # a failed run with no error row: `doctor` says "no reason kept"
        ([_DEFERRED], None, None),  # a warning is not a reason
        (
            [
                ("compute_failed", "error", "first"),
                _DEFERRED,
                ("dbt_failed", "error", "second"),
                ("x", "error", "third"),
            ],
            None,
            "compute_failed: first (and 2 more)",
        ),
        ([("compute_failed", "error", "first")], "terminated", "terminated"),  # the row's own reason stays
    ],
    ids=["one_error", "no_error", "a_warning_only", "three_errors", "the_rows_own_reason"],
)
def test_a_failed_run_shows_its_first_error_as_its_reason(
    kit: LakeKit, errors: list[_Error], own: str | None, reason: str | None
) -> None:
    """A run that records an error and goes on ends `failed` with a history row that holds no reason. `ops_errors`
    held the error all the time."""
    _one_run(kit)
    _ended_run(kit, _RUN_ID, *errors, reason=own)
    assert _reason(kit) == reason
    if reason is not None:
        assert reason in status_text(_report(kit))


def test_the_first_error_has_the_lowest_number_and_not_the_lowest_id_as_text(kit: LakeKit) -> None:
    """An error id is `<run id>.e<n>` and sorts as text, so `e10` comes before `e2`."""
    errors: list[_Error] = [_DEFERRED, ("compute_failed", "error", "the second row")]
    errors += [_DEFERRED] * 7
    errors.append(("compute_failed", "error", "the tenth row"))
    _ended_run(kit, _RUN_ID, *errors, same_time=True)
    assert _reason(kit) == "compute_failed: the second row (and 1 more)"


def test_a_reason_is_one_line(kit: LakeKit) -> None:
    """dbt writes a file error on two lines, and the table of `status` has one line for each run."""
    text = 'dbt build failed: Runtime Error in model m (models/m.sql)\n  IO Error: Cannot open file "/x":\tInterrupted'
    _ended_run(kit, _RUN_ID, ("dbt_failed", "error", text))
    assert _reason(kit) == (
        'dbt_failed: dbt build failed: Runtime Error in model m (models/m.sql) IO Error: Cannot open file "/x": '
        "Interrupted"
    )


def test_a_long_message_is_cut_and_the_count_of_the_other_errors_stays(kit: LakeKit) -> None:
    _ended_run(kit, _RUN_ID, ("compute_failed", "error", "x" * 1_500), ("compute_failed", "error", "another"))
    assert _reason(kit) == f"compute_failed: {'x' * 1_000} (and 1 more)"


def test_status_masks_a_reason_that_an_older_release_stored(kit: LakeKit) -> None:
    """A run masks each error message before it stores it. The rows that are in the lake already are not masked, so
    `status` masks its output, as `doctor` does."""
    secret = "fake-value-0123456789abcdef"  # noqa: S105 - an invented value
    _ended_run(kit, _RUN_ID, ("dbt_failed", "error", f"dbt build failed: HTTP 401 for the token {secret}"))
    report = _report(kit, env={"HF_TOKEN": secret})
    assert secret not in status_text(report) and "HTTP 401 for the token ***" in status_text(report)
    assert secret not in json.dumps(status_json(report), default=str)
    assert secret in (_reason(kit) or "")  # with no secret in the environment the text shows as it is stored


def test_a_dbt_build_that_an_interrupted_open_failed_shows_its_cause(kit: LakeKit) -> None:
    """A file error names its cause last, after the path. With three failed nodes and paths of 250 characters the
    cause must still be in the reason."""
    path = "/Volumes/Development/lakehouse/lake/data/main/" + "d" * 204  # 250 characters
    assert len(path) == 250
    nodes = [
        DbtNodeResult(
            f"model.lakehouse.{model}",
            "error",
            f'Runtime Error in model {model} (models/gold/{model}.sql)\n  IO Error: Cannot open file "{path}": '
            "Interrupted system call",
        )
        for model in ("dim_matches", "dim_players", "fct_actions")
    ]

    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        return DbtResult(False, nodes, f"runs/dbt/{run_id}/run_results.json")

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
        dbt=dbt,
        sleep=lambda seconds: None,
    )
    assert result.status == "failed"
    reason = _reason(kit, result.run_id)
    assert reason is not None and reason.startswith("dbt_failed: dbt build failed: Runtime Error in model dim_matches")
    assert "Interrupted system call" in reason and "fct_actions" in reason
    assert "Interrupted system call" in status_text(_report(kit))


# --- the outdated matches (local-install spec §11, O20) ---------------------------------------------------------------


def test_status_shows_the_outdated_matches_and_says_what_the_word_means(kit: LakeKit) -> None:
    cat = kit.catalog(run_id="seed-outdated")
    try:
        for key in (1, 2, 3):
            replace_match(cat.conn, _match(key, "idsse"), [], [])
        seed(
            cat.conn,
            visits=[
                *(visit("r1", "pitch_control", key, "written") for key in (1, 2, 3)),
                visit("r2", "pitch_control", 1, "written", at=1_000.0),
            ],
            units=[unit("r1", "pitch_control"), unit("r2", "pitch_control", at=900.0, code_digest="digest-2")],
        )
        kit.commit(cat)
    finally:
        cat.close()
    report = _report(kit)
    text = status_text(report)
    [header] = [line for line in text.splitlines() if line.split()[:2] == ["step", "provider"]]
    assert header.split() == [
        "step",
        "provider",
        "matches",
        "done",
        "outdated",
        "failed",
        "deferred",
        "not",
        "computed",
    ]
    [row] = [line for line in text.splitlines() if line.split()[-6:] == ["3", "1", "2", "0", "0", "0"]]
    assert "idsse" in row
    # the heading says what the word means, and the two limits of the count
    assert "outdated = " in text and "the next run computes" in text
    assert "after the first finished run of the new release" in text and "when a run finds it" in text
    [document] = status_json(report)["completeness"]
    assert (document["done"], document["outdated"], document["not_computed"]) == (1, 2, 0)
