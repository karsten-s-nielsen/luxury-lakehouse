"""The hf_job writer: one ingestion run plus paced catalog commits on the throwaway HF test lake (spec §26 items 3,
15; plan Task 33 step 3). It pairs with the hf_space reader through the barrier.

Order: wait for the reader to be ready; run the ingestion (builds the dbt dimensions, a run-history row and a
registered tracking file — the by-value reads the reader checks); then make N paced commits into `ops_barrier`, so
the reader is guaranteed to sample at least two consistent CURRENT sequences (overlap is not left to timing); then
publish `writer-done` carrying `<final_seq>:<N>` so the reader asserts against the writer's real numbers. The
published version attaches read-only from hf:// with the same snapshot count as the working copy. The `test_lake`
fixture refuses to run unless the roots are a throwaway `*-test` pair, so the production lake is never written.

After it, a run that fails before its catalog opens leaves its failure record in the lake bucket (local-install spec
§6.2, §16; plan Task 19).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import NoReturn

import pytest
from hfkit import (
    BARRIER_ARMED,
    BARRIER_READER_READY,
    BARRIER_WRITER_DONE,
    WRITER_WAIT_S,
    clear_marker,
    reset_lease,
    wait_for_marker,
)
from hfrunkit import assert_run_built, paced_commits, run_scenario
from secretseal import HF_JOB_SECRETS

from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import load_defaults
from lakehouse.errors import ConfigError
from lakehouse.runs.failures import FAILED_PREFIX, FailureRecord, list_failure_records
from lakehouse.runs.run import run_ingestion
from lakehouse.storage.hf import HfStorage

pytestmark = [pytest.mark.hf, pytest.mark.hf_job, HF_JOB_SECRETS]

PACED_COMMITS = 5


def test_run_populates_the_test_lake_for_the_reader(test_lake: HfStorage, tmp_path: Path) -> None:
    storage = test_lake
    reset_lease(storage)  # the shared test lake may hold a lease from an earlier hf_job test; start free
    clear_marker(storage, BARRIER_WRITER_DONE)
    clear_marker(storage, BARRIER_ARMED)  # paced_commits sets this after it publishes an empty ops_barrier
    wait_for_marker(storage, BARRIER_READER_READY, timeout_s=WRITER_WAIT_S)
    nonce = storage.get("lake", BARRIER_READER_READY).decode()  # the reader's campaign nonce; echo it in both markers
    payload = f"{nonce}:error".encode()  # always release the reader, even on failure, so it never waits the full budget
    try:
        result = run_scenario(storage, work_dir=tmp_path / "work")
        tracking = assert_run_built(storage, result)
        uri = storage.read_uri(tracking["root"], tracking["path"])
        assert uri.startswith("hf://buckets/"), f"the tracking file must register under its hf:// URI, got {uri!r}"
        final_seq, count, working = paced_commits(
            storage, count=PACED_COMMITS, sleep_s=3.0, work_dir=tmp_path / "paced", armed_value=nonce.encode()
        )
        payload = f"{nonce}:{final_seq}:{count}".encode()
        reader = CatalogReader(storage)
        try:
            with reader.session() as conn:
                snaps = conn.execute("SELECT count(*) FROM __ducklake_metadata_lake.ducklake_snapshot").fetchone()
        finally:
            reader.close()
        assert snaps is not None and snaps[0] == working, (
            f"the hf:// published version lists {snaps} snapshots, not the working copy's {working}"
        )
    finally:
        storage.put("lake", BARRIER_WRITER_DONE, payload)


FAILURE = "the catalog cannot open (a failure that the test makes)"


def test_a_run_that_fails_before_its_catalog_leaves_a_failure_record(
    test_lake: HfStorage, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Local-install spec §6.2: the rule holds on HF too. A job that fails before its catalog opens leaves
    `runs/failed/<run id>.json` in the lake bucket, with its reason. The failure is made in this process (the catalog
    open raises; the run gets its settings, so it reads no saved config): the hf_space reader reads the same test lake
    at the same time, and a broken saved config failed its page test (2026-12-02). Plan Task 19 named a wrong
    encryption setting, but the key applies to a local lake only. The test removes its record."""
    storage = test_lake
    reset_lease(storage)
    before = {record.run_id for record in list_failure_records(storage)}

    def broken(*args: object, **kwargs: object) -> NoReturn:
        raise ConfigError(FAILURE)

    monkeypatch.setattr(WorkingCatalog, "open", broken)
    made: list[FailureRecord] = []
    try:
        with pytest.raises(ConfigError, match=re.escape(FAILURE)):
            run_ingestion(
                storage=storage,
                trigger="schedule",
                adapters={},
                parsers={},
                work_dir=tmp_path / "work",
                dbt=None,
                settings=load_defaults("hf"),
            )
        made = [record for record in list_failure_records(storage) if record.run_id not in before]
        assert len(made) == 1, made
        [record] = made
        assert (record.trigger, record.error_type, record.error) == ("schedule", "ConfigError", FAILURE)
    finally:
        for record in made:
            storage.delete("lake", f"{FAILED_PREFIX}{record.run_id}.json", missing_ok=True)
