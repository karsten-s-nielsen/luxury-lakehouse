"""The script of the measurement of telemetry spec O15 (`scripts/page_render_times.py`): the lines that it prints,
and the run that is not a measurement.

The script is loaded by path (it lives in `scripts/`, not in the `lakehouse` package). It measures the code of its
tree and has no option that changes what a service does, so the tests give it a lake and read its lines.
"""

from __future__ import annotations

import io
import json
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import pytest
from lakekit import LakeKit
from runkit import FakeAdapter, FakeParser, active, entry, save_settings
from sourcekit import load_script
from workflowkit import seed_card_history

from lakehouse.cards import SLICE_CARDS
from lakehouse.catalog.publish import read_current
from lakehouse.runs.run import run_ingestion
from lakehouse.services.catalog import CatalogReads
from lakehouse.ui import shell

NOW = datetime(2026, 10, 27, 12, tzinfo=UTC)
_KEYS = {"page", "first_s", "warm_s", "same_version", "attach_count", "peak_rss_mb"}
_COMPUTE = sorted(card.id for card in SLICE_CARDS if card.type == "compute")
_RUNS = 2
_MATCHES = 3


def _seeded(kit: LakeKit) -> dict[str, str]:
    """A lake with one run and a small card history, and the environment that names the lake."""
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public", "idsse", "public", [entry("idsse_public", "J03WPY")], {("J03WPY", "events"): b"a\nb"}
    )
    run = run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={"idsse_public": adapter},  # type: ignore[dict-item]
        parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    assert run.status == "ok"
    seed_card_history(kit, runs=_RUNS, matches=dict.fromkeys(_COMPUTE, _MATCHES), now=NOW)
    return {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
    }


def _lines(out: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in out.getvalue().splitlines()]


def test_the_script_prints_a_line_for_each_lake_page_and_for_the_detail(kit: LakeKit) -> None:
    script = load_script("page_render_times")
    env = {**_seeded(kit), script.CODE_TREE_ENV: "0123abcd"}
    out = io.StringIO()
    assert script.main(["--renders", "2"], env=env, out=out) == 0
    first, *pages, last = _lines(out)
    seq = read_current(kit.storage).seq
    assert first == {"current_seq": seq, "tree": "0123abcd", "renders": 2}
    lake_pages = [
        route for route in shell.page_routes() if route in {"monitoring", "runs", "review", "modules", "workflows"}
    ]
    assert len(lake_pages) == 5
    assert [line["page"] for line in pages] == [*lake_pages, script.DETAIL]
    for line in pages:
        assert set(line) == _KEYS, line
        assert line["first_s"] > 0 and len(line["warm_s"]) == 2 and all(elapsed > 0 for elapsed in line["warm_s"])
        assert line["same_version"] == [True, True]  # no version changed during the measure
        assert line["attach_count"] == 1  # one reader for the page services: one attachment for all the renders
        assert (line["peak_rss_mb"] is None) == (sys.platform == "win32")
    assert last == {
        "current_seq": seq,
        "lake": {
            "runs": _RUNS,
            "visit_rows": _RUNS * _MATCHES * len(_COMPUTE),
            "visits_of_the_newest_run": dict.fromkeys(_COMPUTE, _MATCHES),
        },
        "status": script.DONE,
    }


def test_the_environment_with_no_tree_gives_no_tree_and_a_route_gives_that_page(kit: LakeKit) -> None:
    script = load_script("page_render_times")
    out = io.StringIO()
    assert script.main(["--renders", "1", "--route", "runs"], env=_seeded(kit), out=out) == 0
    first, page, last = _lines(out)
    assert first["tree"] is None
    assert page["page"] == "runs" and page["same_version"] == [True]
    assert last["status"] == script.DONE


def test_the_reader_of_the_pages_reads_the_environment_that_the_script_was_given(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One composition has one source of the environment (the author's finding of plan Task 40, the sibling of
    CALT-AM1-IMPL-A-C4): the script builds the page services as the web entry point builds them, so the one reader
    gets the environment that the script was given, with the encryption key that it holds."""
    script = load_script("page_render_times")
    given: list[Mapping[str, str] | None] = []
    build = CatalogReads.__init__

    def recorded(self: CatalogReads, storage: Any, *, env: Mapping[str, str] | None = None) -> None:
        given.append(env)
        build(self, storage, env=env)

    monkeypatch.setattr(CatalogReads, "__init__", recorded)
    env = _seeded(kit)
    assert script.main(["--renders", "1", "--route", "runs"], env=env, out=io.StringIO()) == 0
    assert given == [env]


def test_a_run_that_cannot_get_its_warm_renders_is_not_a_measurement(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run publishes a version before each render. So no render is on the version of the render before it, and
    the page gets no warm render. The script says so and ends with a non-zero exit code: a job in HF with that
    output is not a measurement (spec O15)."""
    script = load_script("page_render_times")
    env = _seeded(kit)
    render = shell.render_for
    published: list[int] = []

    def publish_then_render(route: str, services: shell.Services, scope: Any) -> str:
        cat = kit.catalog(run_id=f"busy-{len(published)}")
        try:
            cat.conn.execute("CREATE TABLE IF NOT EXISTS lake.main.busy (i INTEGER)")
            cat.conn.execute("INSERT INTO lake.main.busy VALUES (?)", [len(published)])
            kit.commit(cat)
        finally:
            cat.close()
        published.append(1)
        return render(route, services, scope)

    monkeypatch.setattr(shell, "render_for", publish_then_render)
    out = io.StringIO()
    assert script.main(["--renders", "2", "--route", "monitoring"], env=env, out=out) == 1
    first, last = _lines(out)
    assert first["renders"] == 2
    assert last["status"] == script.INVALID and last["page"] == "monitoring"
    assert last["same_version"] == [False] * 8 and last["warm_s"] == []  # four times the renders, and none is warm
    assert len(published) == 9  # the first render, and eight more


def test_the_warm_renders_are_of_one_version() -> None:
    """A version that changes in the middle of the measure starts the count again: the warm renders of the version
    of before are not of the version that the page ended on."""
    script = load_script("page_render_times")
    calls = 0
    attached = 1

    def render() -> None:
        nonlocal calls, attached
        calls += 1
        if calls == 3:
            attached += 1  # a run published: this render attaches the new version

    first, warm, same = script._measure(render, lambda: attached, 2)
    assert first >= 0
    assert same == [True, False, True, True] and len(warm) == 2 and calls == 5
