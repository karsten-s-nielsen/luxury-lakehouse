"""M1 guard (plan Task 0): the run logs and spans the move/write/commit steps under the fixed logger name
`lakehouse.runs.run`. This pins the observable the Logs page shows, so the M1 extraction (which moves `_move`
to `MatchFiles` and `_write` to `MatchWriter`) cannot silently change the logger name or drop the spans. It is
green on today's `run.py`; after extraction a collaborator using `get_logger(__name__)` turns it red (plan
Task 4 Step 6).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from importlib.metadata import version
from typing import Any

import pytest
from lakekit import FlakyStore, LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings, with_entry

from lakehouse import telemetry
from lakehouse.catalog.publish import listed_sequences
from lakehouse.cli import observe_run
from lakehouse.config.model import CheckpointConfig
from lakehouse.observability import LogRecord, read_logs, read_task_rows
from lakehouse.runs.run import _run_attrs, new_run_id, run_ingestion  # pyright: ignore[reportPrivateUsage]

RUN_LOGGER = "lakehouse.runs.run"
_LOG = logging.getLogger("lakehouse.test")
_ENV = {"LAKEHOUSE_EXECUTION_CONTEXT": "local"}


def _statsbomb_adapter() -> FakeAdapter:
    listed = entry("statsbomb_public", "9100001", signals={"events": "s1"}, visibility="public")
    return FakeAdapter("statsbomb_public", "statsbomb", "public", [listed], {("9100001", "events"): b"one\ntwo\n"})


def _loggers_for(records: Sequence[LogRecord], span: str) -> set[str]:
    return {r.logger for r in records if r.msg == span}


def test_logger_and_spans_on_move_and_write(kit: LakeKit) -> None:
    adapter = _statsbomb_adapter()
    parsers = {"statsbomb": FakeParser("statsbomb")}
    # M = 1: the match write publishes at once, so its commit span carries a catalog_seq (T3 spec D1)
    save_settings(kit.storage, [active("statsbomb_public")], checkpoint=CheckpointConfig(matches=1))

    # Run 1: a new public match — the write and commit spans come from the write path (MatchWriter after M1).
    run1 = new_run_id(NOW)
    with observe_run(kit.storage, run1, _ENV):
        r1 = run_ingestion(
            storage=kit.storage,
            trigger="cli",
            adapters={"statsbomb_public": adapter},  # type: ignore[dict-item]
            parsers=parsers,  # type: ignore[arg-type]
            now=lambda: NOW,
            run_id=run1,
            work_dir=kit.base / "work1",
            env=_ENV,
        )
    assert r1.status == "ok", r1.errors
    logs1 = read_logs(kit.storage, run1, limit=5000)
    tasks1 = {row.task for row in read_task_rows(kit.storage, run1)}
    assert {"lakehouse.run.write", "lakehouse.run.commit"} <= tasks1
    assert _loggers_for(logs1, "lakehouse.run.write") == {RUN_LOGGER}
    assert _loggers_for(logs1, "lakehouse.run.commit") == {RUN_LOGGER}
    # span attributes preserved (spec §7.2): the write span's layer, and the per-match commit span's catalog_seq
    write_rec = next(r for r in logs1 if r.msg == "lakehouse.run.write")
    assert write_rec.extra.get("layer") == "bronze"
    commit_rec = next(r for r in logs1 if r.msg == "lakehouse.run.commit" and "module_id" in r.extra)
    assert "catalog_seq" in commit_rec.extra

    # Run 2: the same match now listed private, same signal — a visibility-only move (the move span comes from
    # the move path, MatchFiles after M1). No re-fetch, no re-parse.
    with_entry(adapter, "9100001", visibility="private")
    run2 = new_run_id(NOW)
    with observe_run(kit.storage, run2, _ENV):
        r2 = run_ingestion(
            storage=kit.storage,
            trigger="cli",
            adapters={"statsbomb_public": adapter},  # type: ignore[dict-item]
            parsers=parsers,  # type: ignore[arg-type]
            now=lambda: NOW,
            run_id=run2,
            work_dir=kit.base / "work2",
            env=_ENV,
        )
    assert r2.status == "ok", r2.errors
    logs2 = read_logs(kit.storage, run2, limit=5000)
    tasks2 = {row.task for row in read_task_rows(kit.storage, run2)}
    assert "lakehouse.run.move" in tasks2, "run 2 did not move the match (visibility flip not exercised)"
    assert _loggers_for(logs2, "lakehouse.run.move") == {RUN_LOGGER}
    move_rec = next(r for r in logs2 if r.msg == "lakehouse.run.move")
    assert "match_key" in move_rec.extra  # the move span keeps its match_key attribute


# --- the run span names its platform from the run environment (telemetry spec B12) ------------------------------------


def test_an_hf_job_run_span_says_hf_job_and_its_flavour_with_no_key() -> None:
    attrs = _run_attrs("r1", "schedule", {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic"})
    assert attrs["lakehouse.execution_context"] == "hf_job"
    assert attrs["lakehouse.flavour"] == "cpu-basic"
    assert attrs["lakehouse.platform_source"] == "detected"


def test_a_run_with_no_marker_and_no_key_is_local_and_says_default() -> None:
    attrs = _run_attrs("r1", "cli", {})
    assert attrs["lakehouse.execution_context"] == "local"
    assert attrs["lakehouse.platform_source"] == "default"
    assert "lakehouse.flavour" not in attrs


def test_the_keys_still_name_the_run_when_there_is_no_marker() -> None:
    attrs = _run_attrs("r1", "cli", {"LAKEHOUSE_EXECUTION_CONTEXT": "hf_job", "LAKEHOUSE_HF_FLAVOUR": "cpu-upgrade"})
    assert (attrs["lakehouse.execution_context"], attrs["lakehouse.flavour"]) == ("hf_job", "cpu-upgrade")
    assert attrs["lakehouse.platform_source"] == "key"


def test_observe_run_gives_the_tracer_provider_its_resource(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    # Every span of the run names where it ran and on what processor, once, on the resource (telemetry spec B12).
    seen: list[tuple[str, dict[str, Any]]] = []
    real = telemetry.install_providers

    def recording(mode: Any, **kwargs: Any) -> Any:
        seen.append((mode, kwargs))
        return real(mode, **kwargs)

    monkeypatch.setattr(telemetry, "install_providers", recording)
    with observe_run(kit.storage, "run-resource", {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic", "CPU_CORES": "2"}):
        pass
    mode, kwargs = seen[0]
    assert mode == "export"
    resource = kwargs["resource"]
    assert (resource["lakehouse.platform"], resource["lakehouse.instance_type"]) == ("hf_jobs", "cpu-basic")
    assert (resource["lakehouse.platform_source"], resource["lakehouse.cpu_count"]) == ("detected", 2)
    assert (resource["service.name"], resource["service.version"]) == ("lakehouse", version("lakehouse"))
    assert seen[-1][0] == "off"  # the run's providers go when the run ends


def test_observe_run_gives_the_buffer_that_its_exporter_fills_with_the_rate_of_the_platform(kit: LakeKit) -> None:
    # One buffer for the exporter and for the run (spec B7); its rate is the row of the run's platform and instance
    # type in the dated rate table (spec B12).
    env = {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic", "CPU_CORES": "2"}
    with observe_run(kit.storage, "run-buffer", env) as observed:
        cards = observed.card_rows
        with telemetry.step_span(
            "lakehouse.compute.step", {"lakehouse.step": "a", "lakehouse.layer": 1}, log=_LOG
        ) as step:
            step.event(
                "lakehouse.compute.summary",
                {
                    "lakehouse.card": "a",
                    "lakehouse.matches": 0,
                    "lakehouse.rows": 0,
                    "lakehouse.empty_matches": 0,
                    "lakehouse.failed_matches": 0,
                    "lakehouse.deferred_matches": 0,
                    "lakehouse.code_digest": "d",
                },
            )
        assert cards.pending() == 1
        cat = kit.catalog("run-buffer")
        try:
            cards.drain(cat.conn, run_id="run-buffer")
            stored = cat.conn.execute(
                "SELECT platform, instance_type, cpu_count, rate_usd_per_hour, rate_table_date "
                "FROM lake.main.ops_card_runs"
            ).fetchall()
        finally:
            cat.close()
    assert stored == [("hf_jobs", "cpu-basic", 2, 0.01, "2026-10-26")]
    assert not [row for row in read_task_rows(kit.storage, "run-buffer") if row.task == "lakehouse.compute.step"]


# --- the log hold and the failure rule at the run entrypoint (telemetry spec B8, B9) ---------------------------------


class _Kept(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def _messages(kit: LakeKit, run_id: str) -> list[str]:
    return [record.msg for record in reversed(read_logs(kit.storage, run_id, limit=100))]


def test_observe_run_names_its_log_collector_as_the_holder_for_the_run_only(kit: LakeKit) -> None:
    log = logging.getLogger(RUN_LOGGER)
    with observe_run(kit.storage, "run-holder", _ENV):
        with telemetry.held_log_lines():
            log.info("compute match")
            assert _messages(kit, "run-holder") == []  # held: no tick, no publish and no end of the loop yet
        assert _messages(kit, "run-holder") == ["compute match"]
    assert telemetry._log_holder is None  # pyright: ignore[reportPrivateUsage] - cleared: the next run names its own


def test_a_write_that_fails_after_the_last_publish_gives_the_log_line_only(kit: LakeKit) -> None:
    # After its last catalog publish a run still writes both per-run objects (the line "lease released", the row of
    # `lakehouse.run`). The run writes nothing to the catalog then, so such a failure has no `ops_errors` row: the
    # entrypoint tries the write once more and tells what still fails in one log line.
    store, kept = FlakyStore(kit.storage), _Kept()
    published = listed_sequences(kit.storage)
    lakehouse_logger = logging.getLogger("lakehouse")
    lakehouse_logger.addHandler(kept)
    try:
        with observe_run(store, "run-late", _ENV) as observed:
            store.failing = True
            logging.getLogger(RUN_LOGGER).info("lease released")
            assert set(observed.write_failures()) == {"log"}
    finally:
        lakehouse_logger.removeHandler(kept)
    told = [record for record in kept.records if record.getMessage() == "telemetry failed"]
    assert [(record.levelname, record.__dict__["object"]) for record in told] == [("WARNING", "log")]
    assert told[0].__dict__["cause"] == "OSError: the bucket did not answer"
    assert _messages(kit, "run-late") == []  # and the line is on stdout only: the log object never got it
    assert listed_sequences(kit.storage) == published  # no catalog publish follows it


def test_the_run_end_writes_a_failed_per_run_object_once_more(kit: LakeKit) -> None:
    store, kept = FlakyStore(kit.storage), _Kept()
    lakehouse_logger = logging.getLogger("lakehouse")
    lakehouse_logger.addHandler(kept)
    try:
        with observe_run(store, "run-heals", _ENV):
            store.failing = True
            logging.getLogger(RUN_LOGGER).info("lease released")
            store.failing = False  # the bucket answers again before the entrypoint ends
    finally:
        lakehouse_logger.removeHandler(kept)
    assert _messages(kit, "run-heals") == ["lease released"]
    assert not [record for record in kept.records if record.getMessage() == "telemetry failed"]
