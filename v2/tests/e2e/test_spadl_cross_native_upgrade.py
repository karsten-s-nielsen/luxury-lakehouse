"""`stg__spadl_actions` reads `cross_native` only when the bronze table has it (telemetry spec A4).

silly-kicks 4.144.0 added the provider's own "crossed" label to the SPADL output, and v2 stores it. A lake that an
earlier release wrote has a `spadl_actions` table without that column, and the first dbt build of a run comes before
the first new SPADL write. So the staging view must build on such a table, and it must read the column after the
write adds it.

One run ingests the Wyscout fixture (events only) with the default compute. Each test works on a working copy that is
never published, so each test starts from the same lake.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, Final

import pytest
from computekit import lake_with_one_run
from lakekit import LakeKit
from runkit import NOW

from lakehouse.catalog.working import WorkingCatalog
from lakehouse.compute.base import COMPUTE_L1_SELECT
from lakehouse.compute.spadl_actions import SPADL_ACTIONS_WYSCOUT
from lakehouse.config.model import ResourceCaps
from lakehouse.runs.dbt import run_dbt

_MODULE: Final = "wyscout_public"
_RUN = "run-cross-native"
CAPS = ResourceCaps(threads=1, memory_limit="1GB", arrow_cpus=1)


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> LakeKit:
    return lake_with_one_run(tmp_path_factory, (_MODULE,))


def _columns(cat: WorkingCatalog, table: str) -> set[str]:
    rows = cat.conn.execute(f"DESCRIBE lake.main.{table}").fetchall()
    return {str(row[0]) for row in rows}


def _build_actions(cat: WorkingCatalog) -> None:
    """The build that the run does around the layer-1 compute: `fct_actions` and what it reads."""
    built = run_dbt(cat, run_id=_RUN, caps=CAPS, select=COMPUTE_L1_SELECT)
    failed = [r.unique_id for r in built.results if r.status in ("error", "fail", "runtime error")]
    assert built.success, failed


@pytest.fixture
def earlier_release(lake: LakeKit) -> Iterator[WorkingCatalog]:
    """A working copy whose `spadl_actions` table is as an earlier release left it: its rows, with an input key of
    that release, and no `cross_native` column."""
    cat = lake.catalog(run_id=_RUN)
    try:
        conn = cat.conn
        assert "cross_native" in _columns(cat, "spadl_actions"), "the new release must write the column first"
        assert conn.execute("SELECT count(*) FROM lake.main.spadl_actions").fetchone() != (0,)
        conn.execute("ALTER TABLE lake.main.spadl_actions DROP COLUMN cross_native")
        conn.execute("UPDATE lake.main.spadl_actions SET _source_hash = 'an-earlier-release'")
        yield cat
    finally:
        cat.close()


def test_the_view_builds_on_a_table_without_the_column(earlier_release: WorkingCatalog) -> None:
    _build_actions(earlier_release)
    rows = earlier_release.conn.execute("SELECT count(*), count(cross_native) FROM lake.main.fct_actions").fetchone()
    assert rows is not None
    actions, labelled = rows
    assert actions > 0  # the rows of the earlier release stay visible
    assert labelled == 0  # and the label is null: v2 derives no value


def test_the_view_reads_the_column_after_the_next_spadl_write(earlier_release: WorkingCatalog) -> None:
    _build_actions(earlier_release)  # the first build of the run: the view has no column to read
    errors: list[dict[str, Any]] = []

    def error(**kw: Any) -> None:
        errors.append(kw)

    outcome = SPADL_ACTIONS_WYSCOUT(earlier_release, run_id=_RUN, caps=CAPS, now=lambda: NOW, error=error)
    assert errors == []
    assert outcome.matches >= 1 and outcome.rows > 0  # the old input key is stale, so the step wrote the match again
    assert "cross_native" in _columns(earlier_release, "spadl_actions")  # the write added the column

    # A value that only the bronze column can give: if the view still made its own null, the count below would be 0.
    earlier_release.conn.execute("UPDATE lake.main.spadl_actions SET cross_native = true")
    _build_actions(earlier_release)  # the build detaches and attaches the working copy: take the connection again
    rows = earlier_release.conn.execute(
        "SELECT count(*), count(*) FILTER (WHERE cross_native) FROM lake.main.fct_actions"
    ).fetchone()
    assert rows is not None
    actions, crossed = rows
    assert actions > 0 and crossed == actions
