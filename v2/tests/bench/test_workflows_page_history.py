"""The AI/ML Workflows page on a card history of one year (telemetry spec O15, "the growth of the history"). Mac Mini.

`ops_card_matches` gets about M + 3T rows a night, and no row is pruned (ADR-019). Each catalog session of the page
computes the runs view over all rows of the history. The page budgets are checked at 30 runs (the latency test), so
that test cannot show what a year of nightly runs does. This bench seeds 365 runs with the visit counts of the HF lake
and holds the page to its two budgets: 3 s for the first render and 500 ms for each warm render, for the page and for
the detail of a compute card. Each page read is one catalog session on the kept attachment, and the service keeps no
result of a read, so the first render and each warm render compute the runs view: both grow with the history.

If this bench fails, the owner gets the numbers (spec O15, "the growth of the history"): a bound of the history, or
an aggregate at write time, is a design point of the card model.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Final

import pytest
from lakekit import LakeKit
from pagekit import real_services
from runkit import FakeAdapter, FakeParser, active, entry, save_settings
from workflowkit import seed_card_history

from lakehouse.cards import SLICE_CARDS
from lakehouse.runs.run import run_ingestion
from lakehouse.ui import shell
from lakehouse.ui.pages import workflows

pytestmark = pytest.mark.bench

NOW = datetime(2026, 11, 28, 12, tzinfo=UTC)
#: One run a night for one year.
RUNS: Final = 365
#: The match visits of each compute card in the newest full run of the HF lake on 2026-11-28 (`current_seq` 139):
#: 64, 7 and 20 for the SPADL cards of Gradient Sports, IDSSE and SkillCorner, none for those of StatsBomb and
#: Wyscout (the run visited no match of them), and 91 for each of the three tracking cards. That is 364 rows a
#: night, about 133 000 rows in a year. The number is of that lake: more matches give more rows a night.
VISITS: Final = {
    "spadl_actions:gradientsports": 64,
    "spadl_actions:idsse": 7,
    "spadl_actions:skillcorner": 20,
    "spadl_actions:statsbomb": 0,
    "spadl_actions:wyscout": 0,
    "pitch_control": 91,
    "shape_graphs": 91,
    "line_breaking": 91,
}
#: The card of the detail: a tracking card, which has the most visits.
DETAIL_CARD: Final = "pitch_control"
WARM_RENDERS: Final = 5
_FIRST_LOAD_BUDGET: Final = 3.0  # ingestion design §19.5
_CACHED_BUDGET: Final = 0.5  # ingestion design §19.5


def _seconds(act: Callable[[], object]) -> float:
    start = time.perf_counter()
    act()
    return time.perf_counter() - start


def test_the_workflows_page_at_one_year(kit: LakeKit) -> None:
    assert set(VISITS) == {card.id for card in SLICE_CARDS if card.type == "compute"}
    assert sum(VISITS.values()) == 364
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
    seed_card_history(kit, runs=RUNS, matches=VISITS, now=NOW)
    services = real_services(kit, now=NOW)  # the cards of the code, with their limits

    def page() -> object:
        return shell.render_for(workflows.ROUTE, services, "operator")

    page_first = _seconds(page)
    page_warm = [_seconds(page) for _ in range(WARM_RENDERS)]

    state = SimpleNamespace()
    workflows.refresh(state, services)

    def detail() -> None:
        workflows.on_pick_card(state, services, DETAIL_CARD)

    detail_first = _seconds(detail)
    detail_warm = [_seconds(detail) for _ in range(WARM_RENDERS)]
    assert len(state.workflows_detail_visits["Match"]) == VISITS[DETAIL_CARD]  # the detail is of the seeded history

    print(
        json.dumps(
            {
                "runs": RUNS,
                "visit_rows": RUNS * sum(VISITS.values()),
                "page_first_s": round(page_first, 3),
                "page_warm_s": [round(elapsed, 3) for elapsed in page_warm],
                "detail_first_s": round(detail_first, 3),
                "detail_warm_s": [round(elapsed, 3) for elapsed in detail_warm],
                "attach_count": kit.reads.attach_count,
            }
        )
    )
    assert page_first <= _FIRST_LOAD_BUDGET, f"the first render of the page took {page_first:.3f} s"
    assert max(page_warm) <= _CACHED_BUDGET, f"a warm render of the page took {max(page_warm):.3f} s: {page_warm}"
    assert detail_first <= _FIRST_LOAD_BUDGET, f"the first pick of the card took {detail_first:.3f} s"
    assert max(detail_warm) <= _CACHED_BUDGET, f"a warm pick of the card took {max(detail_warm):.3f} s: {detail_warm}"
