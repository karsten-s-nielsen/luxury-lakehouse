"""Measure the render times of the lake pages (telemetry spec O15, "the measurement").

Usage (run from `v2/`, with the lake roots in the environment as for the web app):

    uv run python scripts/page_render_times.py --renders 5 [--route monitoring ...]

The script is READ-ONLY. It builds the page services as the web entry point builds them, with one catalog reader, and
it renders each lake page and the detail of a compute card. It has no option that changes what a service does: it
measures the code of its tree.

- A render is `render_for(route, services, "operator")`, the path of the live Space test.
- The detail (`workflows_detail`) is `workflows.on_pick_card(state, services, card_id)` for the first active compute
  card, after one `workflows.refresh(state, services)`: the path of the latency test.
- A warm render is a render on the version of the render before it: the count of the catalog attachments did not
  change in it.

Each page renders one time (the first render), and then until it has `--renders` warm renders of one version, at
most four times that many. The output is one JSON object in a line:

1. the first line: `current_seq`, and `tree`, the tree of the code when the environment names it
   (`LAKEHOUSE_CODE_TREE`);
2. one line for each page: `page`, `first_s`, `warm_s` (the times of its warm renders), `same_version` (for each
   render after the first: the count of attachments did not change), `attach_count` and `peak_rss_mb` (null on
   Windows);
3. the last line: `current_seq` again, the size of the lake (`lake`), and `status`, which is `RENDER_DONE`.

A page that does not get its warm renders of one version (a run publishes all the time) gives a line with the
status `RENDER_INVALID`, and the script ends with exit code 1: that run is not a measurement.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Final, TextIO

from lakehouse.catalog.publish import read_current
from lakehouse.catalog.tables import table_exists
from lakehouse.services.catalog import CatalogReads
from lakehouse.ui import shell
from lakehouse.ui.pages import workflows
from lakehouse.wiring import build_services, open_lake

if TYPE_CHECKING:
    import duckdb

__all__ = ["CODE_TREE_ENV", "DETAIL", "DONE", "INVALID", "main"]

#: The pages that read the lake only. `tests/unit/test_pages.py` holds this set equal to that of the two latency
#: tests, where each of these pages has the budget of 500 ms for a repeat.
_LAKE_PAGES = frozenset({"monitoring", "runs", "review", "modules", "workflows"})
DETAIL: Final = "workflows_detail"
CODE_TREE_ENV: Final = "LAKEHOUSE_CODE_TREE"
DONE: Final = "RENDER_DONE"
INVALID: Final = "RENDER_INVALID"

_RUNS_SQL: Final = "SELECT count(DISTINCT run_id), count(*) FROM lake.main.ops_card_matches"
# The visits of each card in the newest run that has a visit.
_VISITS_SQL: Final = """
SELECT card, count(*) FROM lake.main.ops_card_matches
WHERE run_id = (
    SELECT run_id FROM lake.main.ops_card_matches GROUP BY run_id ORDER BY max(started_at) DESC, run_id DESC LIMIT 1
)
GROUP BY card ORDER BY card
"""


def _seconds(act: Callable[[], object]) -> float:
    start = time.perf_counter()
    act()
    return time.perf_counter() - start


def _peak_rss_mb() -> float | None:
    """The peak resident memory of the process in MB; None on Windows, which has no `resource` module."""
    if sys.platform == "win32":
        return None
    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS gives bytes, Linux gives kilobytes
    return round(peak / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)


def _measure(
    render: Callable[[], object], attach_count: Callable[[], int], renders: int
) -> tuple[float, list[float], list[bool]]:
    """The time of the first render; the times of the warm renders of the version that the page ended on (at most
    `renders`); and, for each render after the first, whether the count of attachments stayed the same in it."""
    first = _seconds(render)
    warm: list[float] = []
    same: list[bool] = []
    while len(warm) < renders and len(same) < 4 * renders:
        before = attach_count()
        elapsed = _seconds(render)
        unchanged = attach_count() == before
        same.append(unchanged)
        if unchanged:
            warm.append(elapsed)
        else:
            warm.clear()  # a new version: the warm renders of the version of before are not of this one
    return first, warm, same


def _lake_size(conn: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """The size of the card history, which the Workflows page reads: the runs that have a match visit, the visit
    rows, and the visits of each card in the newest of those runs."""
    if not table_exists(conn, "ops_card_matches"):
        return {"runs": 0, "visit_rows": 0, "visits_of_the_newest_run": {}}
    runs = conn.execute(_RUNS_SQL).fetchone()
    visits = conn.execute(_VISITS_SQL).fetchall()
    return {
        "runs": int(runs[0]) if runs else 0,
        "visit_rows": int(runs[1]) if runs else 0,
        "visits_of_the_newest_run": {str(card): int(count) for card, count in visits},
    }


def _page_render(services: shell.Services, route: str) -> Callable[[], object]:
    return lambda: shell.render_for(route, services, "operator")


def _detail_render(services: shell.Services) -> Callable[[], object]:
    """The pick of the first active compute card on the Workflows page, after one refresh of the page."""
    state = SimpleNamespace()
    workflows.refresh(state, services)
    card_id = next(
        record.card.id
        for record in state.workflows_records_cache
        if record.card.type == "compute" and record.card.status == "active"
    )
    return lambda: workflows.on_pick_card(state, services, card_id)


def main(argv: Sequence[str] | None = None, *, env: Mapping[str, str] | None = None, out: TextIO | None = None) -> int:
    chosen = dict(os.environ if env is None else env)
    stream = sys.stdout if out is None else out
    pages = [route for route in shell.page_routes() if route in _LAKE_PAGES]
    parser = argparse.ArgumentParser(description="Measure the render times of the lake pages (read-only).")
    parser.add_argument("--renders", type=int, required=True, help="the count of warm renders of each page")
    parser.add_argument("--route", action="append", choices=[*pages, DETAIL], help="a page to measure (default: all)")
    args = parser.parse_args(argv)
    if args.renders < 1:
        parser.error("--renders must be 1 or more")
    wanted: list[str] = args.route or [*pages, DETAIL]

    def say(line: Mapping[str, Any]) -> None:
        stream.write(json.dumps(line) + "\n")
        stream.flush()

    storage, resolved = open_lake(chosen)
    say({"current_seq": read_current(storage).seq, "tree": chosen.get(CODE_TREE_ENV), "renders": args.renders})
    # the one reader of the page services, as the web entry point builds it: with the environment of the services
    with CatalogReads(storage, env=chosen) as catalog:
        services = build_services(storage, resolved, env=chosen, catalog=catalog)
        for page in wanted:
            render = _detail_render(services) if page == DETAIL else _page_render(services, page)
            first, warm, same = _measure(render, lambda: catalog.attach_count, args.renders)
            line: dict[str, Any] = {
                "page": page,
                "first_s": round(first, 4),
                "warm_s": [round(elapsed, 4) for elapsed in warm],
                "same_version": same,
                "attach_count": catalog.attach_count,
                "peak_rss_mb": _peak_rss_mb(),
            }
            if len(warm) < args.renders:
                say({**line, "status": INVALID})
                return 1
            say(line)
        say(
            {
                "current_seq": read_current(storage).seq,
                "lake": catalog.read(_lake_size, empty={}),
                "status": DONE,
            }
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
