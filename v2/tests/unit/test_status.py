"""`lakehouse status` (local-install spec §11; plan Task 11).

The breaks these catch: a run list that drops a kind of run (a failure before the history row, a skip, an unended
run) or that counts only the page; a deploy that shows as a run; a completeness view that counts a match by an old
visit instead of its newest one, or that hides the matches a step never reached; and a status that writes to the lake.

The part "Delegation" (delegation spec D19; plan Task 12): a status that hides a fan-out, a count, an error kind or a
block of the newest run; a job spend that looks final while a job has no recorded end; a spend that the run of a
later night gets in place of the run that launched the job; and a status that fails on a lake of the release before.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal, get_args

import duckdb
import pytest
from clikit import Cli, backend_factory
from diskkit import file_hashes
from lakekit import LakeKit, opening
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_delegate, save_settings
from workflowkit import T0, fanout, job, seed, seed_delegation, unit, visit

from lakehouse.cards import SLICE_CARDS
from lakehouse.config.model import DelegateConfig, DelegateHfConfig
from lakehouse.delegate import kinds
from lakehouse.delegate.report import NOT_RECORDED, FanoutReport, delegation_report, run_job_spend
from lakehouse.formats import usd_text
from lakehouse.observability import RATES_USD_PER_HOUR, JobSpend
from lakehouse.ops.status import (
    DelegationStatus,
    ScheduleLine,
    StatusReport,
    status_json,
    status_report,
    status_text,
)
from lakehouse.platform_info import HF_JOBS
from lakehouse.runs.dbt import DbtNodeResult, DbtResult
from lakehouse.runs.failures import FailureRecord, write_failure_record
from lakehouse.runs.history import (
    DELEGATE_TABLES,
    ErrorRow,
    MatchRow,
    RunRow,
    create_card_tables,
    replace_match,
    write_errors,
    write_run,
)
from lakehouse.runs.progress import Progress, write_progress
from lakehouse.runs.run import new_run_id, run_ingestion
from lakehouse.services.runs import HistoryTotals, LocalRunTrigger, RunService
from lakehouse.services.workflows import StepCompleteness, WorkflowService
from lakehouse.storage.lease import DEPLOY_RUN_ID_PREFIX, Lease, write_skip_record
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV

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
    before = file_hashes(lake, restricted)
    cli = Cli(env, open_storage=opening(kit.storage), schedule_backend=backend_factory(_NoSchedule()))
    code, [document] = cli("status", "--json", "--runs", "5")
    assert code == 0 and file_hashes(lake, restricted) == before
    assert set(document) == {
        "command",
        "status",
        "runs",
        "totals",
        "completeness",
        "lease",
        "schedule",
        "build",
        "delegation",
    }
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
    secret = "fake-value-0123456789abcdef"  # noqa: S105 - an invented value  # pragma: allowlist secret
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


# --- the part "Delegation" (delegation spec D19, D17; plan Task 12) ---------------------------------------------------

FRAMES = "pitch_control+shape_graphs"
LINES = "line_breaking"
_JOB_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "delegate" / "job_records"


def _delegating(kit: LakeKit) -> None:
    """Save a config with `delegate.mode: hf`."""
    save_settings(kit.storage, [active("idsse_public")])
    hf = DelegateHfConfig(namespace="owner", bucket="lake-staging")
    save_delegate(kit.storage, DelegateConfig(mode="hf", hf=hf))


def _seed_delegation(kit: LakeKit, **rows: Any) -> None:
    with kit.opened("seed-delegation") as cat:
        seed_delegation(cat.conn, **rows)
        kit.commit(cat)


def _memory_lake() -> duckdb.DuckDBPyConnection:
    """A lake in memory with the card tables and the four delegate tables, and no row."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS lake")
    create_card_tables(conn)
    return conn


def _delegation_text(report: StatusReport) -> str:
    """The lines of the part "Delegation": from its heading to the heading of the next part."""
    lines = status_text(report).splitlines()
    first = next(index for index, line in enumerate(lines) if line.startswith("Delegation:"))
    rest = lines[first + 1 :]
    last = next((index for index, line in enumerate(rest) if not line.startswith("  ")), len(rest))
    return "\n".join([lines[first], *rest[:last]])


def _status_of(fanouts: tuple[FanoutReport, ...], mode: str = "hf") -> StatusReport:
    """A status with nothing but the part "Delegation" of the run `r1`."""
    return StatusReport(
        runs=(),
        totals=HistoryTotals(0, 0, 0, 0),
        completeness=(),
        lease=None,
        schedule=_OFF,
        build=None,
        build_note="no build",
        delegation=DelegationStatus(mode=mode, run_id="r1", fanouts=fanouts),
    )


def test_status_shows_delegation(kit: LakeKit) -> None:
    """Spec D19, T21: the part "Delegation" has the mode, and for the newest run each fan-out with its counts, its
    end state, its job spend and each error kind with its count. The JSON form has the same facts."""
    _delegating(kit)
    _ended_run(
        kit,
        _RUN_ID,
        (kinds.STAGE_LIMIT, "warning", f"{FRAMES}: the staging time ended: 2 of 12 matches were not staged"),
        (kinds.UNIT_LOST, "warning", f"{FRAMES}: a unit of match 4 has no valid result"),
        (kinds.UNIT_LOST, "warning", f"{FRAMES}: a unit of match 5 has no valid result"),
        ("compute_deferred", "warning", f"{FRAMES}: 3 matches not reached this run"),  # no kind of the delegation
    )
    _ended_run(kit, "20261221T080011Z-0000bbbb", hours=-23.0)  # an older run: its fan-out is not shown
    _seed_delegation(
        kit,
        fanouts=[
            fanout(_RUN_ID, FRAMES, counts=(12, 10, 20, 2, 9, 1, 2, 0)),
            fanout(_RUN_ID, LINES, "below_min", at=60.0, counts=(3, 3, 0, 0, 0, 0, 3, 0)),
            fanout("20261221T080011Z-0000bbbb", LINES, "wait_limit", counts=(7, 7, 7, 1, 0, 0, 7, 0)),
        ],
        jobs=[
            job(_RUN_ID, "job-1", step=FRAMES),
            job(_RUN_ID, "job-1", "ended", step=FRAMES, started=0.0, ended=600.0, end_class="completed"),
            job(_RUN_ID, "job-2", step=FRAMES),
            job(_RUN_ID, "job-2", "ended", step=FRAMES, started=0.0, ended=1200.0, end_class="completed"),
        ],
    )
    report = _report(kit)
    spend = JobSpend(usd=0.015, final=True, jobs=2)
    frames_counts = {
        "stale_matches": 12,
        "job_matches": 10,
        "units": 20,
        "jobs": 2,
        "served_matches": 9,
        "compared_matches": 1,
        "local_matches": 2,
        "no_plan_matches": 0,
    }
    lines_counts = frames_counts | {"stale_matches": 3, "job_matches": 3, "units": 0, "jobs": 0, "served_matches": 0}
    lines_counts |= {"compared_matches": 0, "local_matches": 3}
    frame_kinds = {kinds.STAGE_LIMIT: 1, kinds.UNIT_LOST: 2}
    assert report.delegation == DelegationStatus(
        mode="hf",
        run_id=_RUN_ID,
        fanouts=(
            FanoutReport(FRAMES, "complete", frames_counts, spend, frame_kinds),
            FanoutReport(LINES, "below_min", lines_counts, None, {}),
        ),
    )
    text = _delegation_text(report)
    assert text.startswith("Delegation: hf") and _RUN_ID in text and "0000bbbb" not in text
    [frames_row] = [line for line in text.splitlines() if line.split()[:2] == [FRAMES, "complete"]]
    assert frames_row.split()[2:] == ["12", "10", "20", "2", "9", "1", "2", "0", *usd_text(0.015).split()]
    [lines_row] = [line for line in text.splitlines() if line.split()[:2] == [LINES, "below_min"]]
    assert lines_row.split()[2:] == ["3", "3", "0", "0", "0", "0", "3", "0", "no", "job"]
    assert f"{kinds.STAGE_LIMIT} 1" in text and f"{kinds.UNIT_LOST} 2" in text and "compute_deferred" not in text
    assert "at most" not in "\n".join((frames_row, lines_row))
    assert status_json(report)["delegation"] == {
        "mode": "hf",
        "run_id": _RUN_ID,
        "fanouts": [
            {
                "step": FRAMES,
                "end_state": "complete",
                "counts": frames_counts,
                "spend": {"usd": 0.015, "final": True, "jobs": 2},
                "spend_known": True,
                "kinds": frame_kinds,
            },
            {
                "step": LINES,
                "end_state": "below_min",
                "counts": lines_counts,
                "spend": None,
                "spend_known": True,
                "kinds": {},
            },
        ],
    }
    json.dumps(status_json(report), default=str)  # the JSON form is plain data


def test_status_text_says_what_each_figure_of_the_delegation_means(kit: LakeKit) -> None:
    """A reader who does not know the design can read each column: the headings say what a count and a spend are."""
    _delegating(kit)
    _ended_run(kit, _RUN_ID)
    _seed_delegation(kit, fanouts=[fanout(_RUN_ID, LINES, counts=(3, 3, 3, 1, 2, 1, 0, 0))])
    text = _delegation_text(_report(kit))
    [header] = [line for line in text.splitlines() if line.split()[:1] == ["step"]]
    assert header.split() == [
        "step",
        "end",
        "state",
        "stale",
        "to",
        "jobs",
        "units",
        "jobs",
        "served",
        "compared",
        "local",
        "no",
        "plan",
        "job",
        "spend",
    ]
    for word in ("stale = ", "to jobs = ", "served = ", "compared = ", "local = ", "no plan = ", "at most = "):
        assert word in text, word


def test_status_with_mode_off_and_no_table(kit: LakeKit) -> None:
    """Plan decision 30: a lake that the release before wrote has no table of the delegation. The status gives
    "Delegation: off" there, and no error. A lake with no saved config and no run gives the same. The line says what
    the mode means, and names no run: with the mode off, "no run yet" and "no fan-out" say nothing."""
    off = "Delegation: off (delegate.mode of the saved config): each match is computed on this machine"
    assert _delegation_text(_report(kit)) == off  # no saved config, no run, no catalog
    assert _report(kit).delegation == DelegationStatus(mode="off", run_id=None, fanouts=())
    _one_run(kit)
    cat = kit.catalog(run_id="seed-older-release")
    try:
        for table in DELEGATE_TABLES:
            cat.conn.execute(f"DROP TABLE IF EXISTS lake.main.{table}")
        kit.commit(cat)
    finally:
        cat.close()
    report = _report(kit)
    [newest] = [run.run_id for run in report.runs]
    assert report.delegation == DelegationStatus(mode="off", run_id=newest, fanouts=())
    assert _delegation_text(report) == off
    assert status_json(report)["delegation"] == {"mode": "off", "run_id": newest, "fanouts": []}


def test_status_with_mode_hf_says_when_the_newest_run_has_no_fanout(kit: LakeKit) -> None:
    """A run that opened no fan-out (a skipped run, a run that failed before its compute layer) is named, so the
    empty part does not read as "the delegation did nothing wrong"."""
    _delegating(kit)
    _ended_run(kit, _RUN_ID)
    text = _delegation_text(_report(kit))
    assert text.startswith("Delegation: hf") and f"{_RUN_ID}" in text and "no fan-out" in text


def test_reads_on_a_lake_without_the_tables() -> None:
    """Plan decision 30: on a lake with no table of the delegation, the two reads give "nothing" and no error."""
    conn = duckdb.connect()
    try:
        conn.execute("ATTACH ':memory:' AS lake")
        assert run_job_spend(conn, "r1") is None
        assert delegation_report(conn, "r1") == ()
    finally:
        conn.close()


def test_status_shows_a_block(kit: LakeKit) -> None:
    """Spec D19, plan decision 9: a blocked step is shown as a block, with what ends it."""
    _delegating(kit)
    blocked = f"{FRAMES}: the step is blocked for the code id 0123456789ab after an earlier error: no job starts"
    _ended_run(kit, _RUN_ID, (kinds.BLOCKED, "warning", blocked))
    _seed_delegation(kit, fanouts=[fanout(_RUN_ID, FRAMES, "blocked"), fanout(_RUN_ID, LINES, "below_min", at=5.0)])
    text = _delegation_text(_report(kit))
    [line] = [line for line in text.splitlines() if "blocked for this release" in line]
    assert FRAMES in line and "lakehouse delegate purge" in line
    assert f"{kinds.BLOCKED} 1" in text
    assert text.count("blocked for this release") == 1  # the step that is not blocked has no such line


def _cancelled_record() -> tuple[float | None, float | None]:
    """The start and the end of the real record of a cancelled job (`tests/fixtures/delegate/job_records`): none."""
    record = json.loads((_JOB_FIXTURES / "canceled.json").read_text(encoding="utf-8"))
    assert (record["stage"], record["started_at"], record["finished_at"]) == ("CANCELED", None, None)
    return record["started_at"], record["finished_at"]


@pytest.mark.parametrize(
    ("ended", "usd", "final"),
    [
        (None, 0.06, False),
        ({"end_class": "unknown"}, 0.06, False),
        ({"end_class": "timed_out", "started": 30.0}, 0.06, False),
        ({"end_class": "completed", "started": 30.0, "ended": 630.0}, 0.005, True),
        ({"end_class": "cancelled"}, 0.0, True),
    ],
    ids=["no ended row", "the class unknown", "a start and no end", "it ran 600 s", "cancelled with no time"],
)
def test_spend_at_most(ended: dict[str, Any] | None, usd: float, final: bool) -> None:
    """Spec D17, D19, T48: a job with no known run time costs "at most" its rate for its timeout. A job that ran has
    its real cost, and a job that never ran costs nothing: both are final."""
    assert RATES_USD_PER_HOUR[(HF_JOBS, "cpu-upgrade")] == 0.03  # the rate of the rows of this test
    if ended == {"end_class": "cancelled"}:
        assert _cancelled_record() == (None, None)
    conn = _memory_lake()
    try:
        rows = [job("r1", "job-1", timeout=7200, rate=0.03)]
        if ended is not None:
            rows.append(job("r1", "job-1", "ended", timeout=7200, rate=0.03, **ended))
        seed_delegation(conn, fanouts=[fanout("r1", LINES, counts=(5, 5, 5, 1, 0, 0, 5, 0))], jobs=rows)
        assert run_job_spend(conn, "r1") == JobSpend(usd=usd, final=final, jobs=1)
        [report] = delegation_report(conn, "r1")
    finally:
        conn.close()
    assert report.spend == JobSpend(usd=usd, final=final, jobs=1)
    [row] = [line for line in _delegation_text(_status_of((report,))).splitlines() if line.split()[:1] == [LINES]]
    assert usd_text(usd) in row
    assert ("at most" in row) is (not final)


def test_the_spend_of_a_job_counts_for_the_run_that_launched_it() -> None:
    """Spec D17: a job that outlives its run gets its end from the next opening. Its spend is still that of the run
    that launched it, and it is final from then on."""
    conn = _memory_lake()
    try:
        seed_delegation(
            conn,
            fanouts=[fanout("r1", LINES), fanout("r2", LINES, at=86_400.0)],
            jobs=[
                job("r1", "job-1"),
                job("r2", "job-1", "ended", launched_by="r1", started=0.0, ended=1800.0, end_class="timed_out"),
            ],
        )
        assert run_job_spend(conn, "r1") == JobSpend(usd=0.015, final=True, jobs=1)
        assert run_job_spend(conn, "r2") is None
        assert [report.spend for report in delegation_report(conn, "r2")] == [None]
    finally:
        conn.close()


def test_a_run_with_jobs_and_no_fanout_row_shows_their_spend() -> None:
    """A run that ended hard after a launch has `launched` rows and no fan-out row. Its jobs can still cost money, so
    the step is shown, with the spend and with the words that say that the run kept no fan-out record."""
    conn = _memory_lake()
    try:
        seed_delegation(conn, jobs=[job("r1", "job-1", step=FRAMES), job("r1", "job-2", step=FRAMES)])
        found = delegation_report(conn, "r1")
    finally:
        conn.close()
    assert found == (FanoutReport(FRAMES, NOT_RECORDED, {}, JobSpend(usd=0.12, final=False, jobs=2), {}),)
    [row] = [line for line in _delegation_text(_status_of(found)).splitlines() if line.split()[:1] == [FRAMES]]
    assert NOT_RECORDED in row and f"at most {usd_text(0.12)}" in row


def test_an_error_kind_of_a_step_with_no_fanout_row_is_shown() -> None:
    """`delegate_failed` can be recorded for an opening that raised before it had a fan-out record."""
    conn = _memory_lake()
    try:
        failed = ErrorRow(None, None, None, "delegate_failed", "error", f"{LINES}: open: TypeError: x", T0)
        write_errors(conn, "r1", [failed])
        found = delegation_report(conn, "r1")
    finally:
        conn.close()
    assert found == (FanoutReport(LINES, NOT_RECORDED, {}, None, {"delegate_failed": 1}),)


def test_two_ended_rows_of_one_job_count_one_time() -> None:
    """One job has one spend. With two `ended` rows, the row with both times is the record of the job."""
    conn = _memory_lake()
    try:
        seed_delegation(
            conn,
            fanouts=[fanout("r1", LINES)],
            jobs=[
                job("r1", "job-1"),
                job("r2", "job-1", "ended", launched_by="r1", end_class="unknown"),
                job("r1", "job-1", "ended", started=0.0, ended=600.0, end_class="completed"),
            ],
        )
        assert run_job_spend(conn, "r1") == JobSpend(usd=0.005, final=True, jobs=1)
    finally:
        conn.close()


def test_a_job_with_no_rate_has_no_known_spend_and_not_a_cost_of_zero() -> None:
    """A rate that is not known is never a silent 0, and never left out of a sum (observability spec section 7.3). The
    setting takes only a flavour that the rate table holds (`test_each_flavor_of_the_setting_has_a_rate`), so such a
    row is a fault of the data. The status names it for its step, and each other fact of the lake stays readable. The
    break: one such row takes the whole `lakehouse status` down."""
    conn = _memory_lake()
    try:
        jobs = [job("r1", "job-1", rate=None), job("r1", "job-2"), job("r1", "job-3", step=FRAMES)]
        seed_delegation(conn, fanouts=[fanout("r1", LINES), fanout("r1", FRAMES, at=5.0)], jobs=jobs)
        with pytest.raises(ValueError, match="job-1"):
            run_job_spend(conn, "r1")
        reports = delegation_report(conn, "r1")
    finally:
        conn.close()
    lines, frames = reports
    assert (lines.step, lines.spend, lines.spend_known) == (LINES, None, False)
    assert (frames.step, frames.spend_known) == (FRAMES, True) and frames.spend is not None
    text = _delegation_text(_status_of(reports))
    [row] = [line for line in text.splitlines() if line.split()[:1] == [LINES]]
    assert row.endswith("not known") and "no job" not in row
    assert "not known = " in text
    first, second = status_json(_status_of(reports))["delegation"]["fanouts"]
    assert (first["spend"], first["spend_known"]) == (None, False)
    assert second["spend_known"] is True and second["spend"]["jobs"] == 1


def test_each_flavor_of_the_setting_has_a_rate() -> None:
    """The spend of a job needs the rate of its flavour. A flavour that the setting takes and the rate table does not
    hold would give job rows with no rate."""
    flavors = get_args(DelegateHfConfig.model_fields["flavor"].annotation)
    assert set(flavors) == {"cpu-basic", "cpu-upgrade"}
    assert [flavor for flavor in flavors if (HF_JOBS, flavor) not in RATES_USD_PER_HOUR] == []


def test_each_error_kind_of_the_delegation_is_counted() -> None:
    """Spec D19: "each kind of D10 with its count". The report takes its list of kinds from `kinds.SEVERITIES`, so a
    kind that is added there shows with no change of the report."""
    assert len(kinds.SEVERITIES) == 12
    conn = _memory_lake()
    try:
        rows = [
            ErrorRow(None, None, None, kind, severity, f"{LINES}: a text", T0 + timedelta(seconds=index))
            for index, (kind, severity) in enumerate(kinds.SEVERITIES.items())
        ]
        rows.append(ErrorRow(None, None, None, "compute_failed", "error", f"{LINES}: no kind of the delegation", T0))
        write_errors(conn, "r1", rows)
        seed_delegation(conn, fanouts=[fanout("r1", LINES)])
        [report] = delegation_report(conn, "r1")
    finally:
        conn.close()
    assert report.kinds == dict.fromkeys(kinds.SEVERITIES, 1)
