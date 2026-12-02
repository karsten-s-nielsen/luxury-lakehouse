"""The failure record and the run's error fields (local-install spec §6.1, §6.2; plan Task 6).

The breaks these catch: a run that fails before its history row leaves no reason anywhere (the Mac's nightly runs
today); a record that the next run never folds into history, or folds without its message; a reason that holds a
secret; the run's own log line and task row without the error; a listing that reads every record of a long failure
streak; and the observability objects of older runs, written before the task row had its error fields.
"""

from __future__ import annotations

import json
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings

from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.cli import observe_run
from lakehouse.errors import ConfigError
from lakehouse.observability import observability_key, read_logs, read_task_rows
from lakehouse.runs.failures import (
    FailureRecord,
    list_failure_records,
    newest_failure_records,
    write_failure_record,
)
from lakehouse.runs.history import read_table
from lakehouse.runs.run import RunResult, run_ingestion
from lakehouse.services.runs import LocalRunTrigger, RunService
from lakehouse.ui.pages import runs as runs_page

FAILED = "20261201T010000Z-0000aaaa"
MESSAGE = "the catalog cannot open: a test break"
_ENV = {"LAKEHOUSE_EXECUTION_CONTEXT": "local"}


def _broken(*args: Any, **kwargs: Any) -> Any:
    raise ConfigError(MESSAGE)


def _adapter(kit: LakeKit) -> FakeAdapter:
    save_settings(kit.storage, [active("idsse_public")])
    return FakeAdapter(
        "idsse_public", "idsse", "public", [entry("idsse_public", "J03WPY")], {("J03WPY", "events"): b"a"}
    )


def _run(kit: LakeKit, adapter: FakeAdapter, **kwargs: Any) -> RunResult:
    kwargs.setdefault("dbt", None)
    return run_ingestion(
        storage=kit.storage,
        trigger="schedule",
        adapters={adapter.module_id: adapter},  # type: ignore[dict-item]
        parsers={adapter.provider: FakeParser(adapter.provider)},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        **kwargs,
    )


def _rows(kit: LakeKit, table: str) -> list[dict[str, Any]]:
    with CatalogReader(kit.storage).session() as conn:
        return read_table(conn, table)


def _record(run_id: str, *, error: str = MESSAGE) -> FailureRecord:
    return FailureRecord(
        run_id=run_id,
        trigger="schedule",
        started_at=NOW,
        ended_at=NOW + timedelta(seconds=3),
        stage="lakehouse.run.config",
        error_type="ConfigError",
        error=error,
    )


def test_a_run_that_fails_before_its_catalog_leaves_a_failure_record(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = _adapter(kit)
    assert _run(kit, adapter).status == "ok"  # a published catalog to look in afterwards
    monkeypatch.setattr(WorkingCatalog, "open", _broken)
    with pytest.raises(ConfigError):
        _run(kit, adapter, run_id=FAILED)
    [record] = list_failure_records(kit.storage)
    assert (record.run_id, record.trigger, record.stage) == (FAILED, "schedule", "lakehouse.run.config")
    assert (record.error_type, record.error) == ("ConfigError", MESSAGE)
    assert FAILED not in {row["run_id"] for row in _rows(kit, "ops_runs")}


def test_the_next_run_folds_the_record_into_history(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = _adapter(kit)
    assert _run(kit, adapter).status == "ok"
    with monkeypatch.context() as patch:
        patch.setattr(WorkingCatalog, "open", _broken)
        with pytest.raises(ConfigError):
            _run(kit, adapter, run_id=FAILED)
    assert _run(kit, adapter).status == "ok"
    [row] = [row for row in _rows(kit, "ops_runs") if row["run_id"] == FAILED]
    assert (row["status"], row["trigger"]) == ("failed", "schedule")
    assert row["reason"] == f"ConfigError after lakehouse.run.config: {MESSAGE}"
    [error] = [error for error in _rows(kit, "ops_errors") if error["run_id"] == FAILED]
    assert (error["kind"], error["severity"]) == ("run_failed", "error") and MESSAGE in error["message"]
    assert list_failure_records(kit.storage) == []


def test_the_run_line_and_the_task_row_carry_the_error(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = _adapter(kit)
    monkeypatch.setattr(WorkingCatalog, "open", _broken)
    with pytest.raises(ConfigError), observe_run(kit.storage, FAILED, _ENV):
        _run(kit, adapter, run_id=FAILED, env=_ENV)
    line = next(record for record in read_logs(kit.storage, FAILED, limit=5000) if record.msg == "lakehouse.run")
    assert (line.extra["error_type"], line.extra["error"]) == ("ConfigError", MESSAGE)
    row = next(row for row in read_task_rows(kit.storage, FAILED) if row.task == "lakehouse.run")
    assert (row.state, row.error_type, row.error) == ("failed", "ConfigError", MESSAGE)


def test_the_error_message_is_masked(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    planted = "fake-secret-0123456789abcdef"
    env = {**_ENV, "HF_TOKEN": planted}

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise ConfigError(f"refused with {planted}")

    monkeypatch.setattr(WorkingCatalog, "open", broken)
    with pytest.raises(ConfigError), observe_run(kit.storage, FAILED, env):
        _run(kit, _adapter(kit), run_id=FAILED, env=env)
    [record] = list_failure_records(kit.storage)
    assert record.error == "refused with ***"
    row = next(row for row in read_task_rows(kit.storage, FAILED) if row.task == "lakehouse.run")
    assert row.error == "refused with ***"
    assert planted not in kit.storage.get("lake", observability_key(FAILED)).decode("utf-8")


def test_the_runs_page_lists_unfolded_records_with_their_reasons(kit: LakeKit) -> None:
    assert _run(kit, _adapter(kit)).status == "ok"
    write_failure_record(kit.storage, _record(FAILED))
    service = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    [failed] = [summary for summary in service.history() if summary.run_id == FAILED]
    assert (failed.status, failed.reason) == ("failed", f"ConfigError after lakehouse.run.config: {MESSAGE}")
    assert service.unfolded_failures() == 1
    state = SimpleNamespace(runs_selected="", runs_log_level="", runs_log_text="")
    services: Any = SimpleNamespace(runs=service)  # the page reads only the runs service
    runs_page.refresh(state, services)
    reasons = state.runs_rows["Reason"]
    assert f"ConfigError after lakehouse.run.config: {MESSAGE}" in reasons
    assert "1 run failed before it wrote its history row" in state.runs_failed_note


def test_the_listing_is_bounded_and_gives_the_total(kit: LakeKit) -> None:
    run_ids = [f"20261201T01000{n}Z-0000000{n}" for n in range(7)]
    for run_id in run_ids:
        write_failure_record(kit.storage, _record(run_id))
    records, total = newest_failure_records(kit.storage, limit=5)
    assert total == 7
    assert [record.run_id for record in records] == list(reversed(run_ids))[:5]  # the newest first


def test_older_task_rows_without_the_error_fields_still_read(kit: LakeKit) -> None:
    older = {
        "run_id": FAILED,
        "task": "lakehouse.run",
        "parent_task": None,
        "layer": None,
        "started_at": "2026-11-01T00:00:00+00:00",
        "duration_seconds": 1.0,
        "row_count": None,
        "state": "ok",
        "visibility": None,
        "execution_context": "local",
        "flavour": None,
        "cost_usd": 0.0,
        "cost_error": None,
    }
    kit.storage.put("lake", observability_key(FAILED), json.dumps([older]).encode("utf-8"))
    [row] = read_task_rows(kit.storage, FAILED)
    assert (row.task, row.error_type, row.error) == ("lakehouse.run", None, None)
