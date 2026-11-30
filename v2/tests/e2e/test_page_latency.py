"""Page latency on a fixture lake (spec §19.5; plan Task 28): the warm (second) server-side render of every Ops page
is under the §29.18 cached-interaction budget — the five pure lake pages ≤ 500 ms, `review` ≤ 1.0 s (local carve-out,
§29.19), the two external pages ≤ 3 s. The COLD first-load bound (§19.5, ≤ 3 s) and the client render are measured on
HF (tests/hf/test_space_hf_live.py, Task 33), where the object cache warms a re-render. The external source preview is
faked, because this test runs offline.

The AI/ML Workflows page reads the card telemetry, which grows with each run. So the lake of this test holds thirty
runs of the calculation layer over 500 matches (telemetry plan Task 21), and that page is held to both budgets here:
3 s for its first load and 500 ms for a repeat, for the page and for the detail of a compute card. Each compute card
has every limit set, so the limit checks of the page are in the measure.

The page services of the test share one catalog reader, as those of the web process do (telemetry spec O15). So all
the renders and picks of the test make one attachment, and they leave nothing behind in the instance: no table, no
view, and no changed setting."""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Final

import duckdb
from lakekit import LakeKit
from pagekit import real_services
from runkit import FakeAdapter, FakeParser, active, entry, save_settings
from workflowkit import seed_card_history

from lakehouse.cards import SLICE_CARDS, CardLimits
from lakehouse.runs.run import run_ingestion
from lakehouse.ui import shell
from lakehouse.ui.pages import workflows

NOW = datetime(2026, 10, 27, 12, tzinfo=UTC)
# §19.5: ≤ 500 ms cached. `workflows` reads the card telemetry of every run; the seeded lake below gives it the size
# that the budget is for.
_LAKE_PAGES = frozenset({"monitoring", "runs", "review", "modules", "workflows"})
#: The size of the seeded card telemetry (telemetry plan Task 21): the runs, and the matches of each compute card.
RUNS: Final = 30
MATCHES: Final = 500
_FIRST_LOAD_BUDGET: Final = 3.0  # §19.5
_CACHED_BUDGET: Final = 0.5  # §19.5
#: Every limit on every compute card: the page then does each limit check (a rejected share and the two timing
#: measures, with their baselines) for each of the eight cards. The cards of the code get their limits from
#: measurements; the page must hold its budget with all of them set.
_LIMITS: Final = CardLimits(
    rejected_share={"unlinked_action": 0.02}, done_check_factor=3.0, written_process_factor=3.0, freshness_hours=36.0
)
_CARDS: Final = tuple(
    card.model_copy(update={"monitoring": _LIMITS}) if card.type == "compute" else card for card in SLICE_CARDS
)
# Data sources loads its what-to-download editor on demand (audit D1), so navigate is a lake read. Settings carries
# the schedule section, which reads the schedule backend / HF-jobs API (audit F8), so it keeps the §19.5 (≤ 3 s) bound.
_EXTERNAL_PAGES = frozenset({"settings"})  # network / HF-jobs API; §19.5 page-load bound: ≤ 3 s

# Local carve-out (owner decision, ingestion §29.19): the local budget of the Review page is 1.0 s. The §19.5
# cached-interaction budget is 500 ms for EVERY lake page, and tests/hf/test_space_hf_live.py holds it in HF. When
# the owner decided the carve-out, `render_for` attached the DuckLake catalog on every call, and the Review page —
# which reads the queue, every entity record, and a link table per entity kind in ONE catalog session (review
# V2UI-IMPL-18) — rendered in ~0.7 s locally. The page services keep one reader now (telemetry spec O15), so a
# repeat render attaches no more. The budget is the owner's, and that spec does not change it ("a page above a
# budget"): the owner gets the new time of the page from the measurement (ADR-001).
_LOCAL_BUDGETS: dict[str, float] = {"review": 1.0}  # route -> local-only budget; all other lake pages use 0.5 s


def _seconds(act: Callable[[], object]) -> float:
    start = time.perf_counter()
    act()
    return time.perf_counter() - start


def _instance(conn: duckdb.DuckDBPyConnection) -> tuple[set[tuple[str, str, str]], dict[str, str]]:
    """What a session finds in the instance outside the lake: its tables and views, and each setting with its value."""
    relations = conn.execute(
        "SELECT database_name, schema_name, table_name FROM duckdb_tables() WHERE database_name <> 'lake' "
        "UNION ALL SELECT database_name, schema_name, view_name FROM duckdb_views() "
        "WHERE database_name <> 'lake' AND NOT internal"
    ).fetchall()
    settings = conn.execute("SELECT name, value FROM duckdb_settings()").fetchall()
    return (
        {(str(database), str(schema), str(name)) for database, schema, name in relations},
        {str(name): str(value) for name, value in settings},
    )


_NOTHING: Final[tuple[set[tuple[str, str, str]], dict[str, str]]] = (set(), {})


def test_page_render_within_budget(kit: LakeKit, attaches: list[int]) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public",
        "idsse",
        "public",
        [entry("idsse_public", "J03WPY"), entry("idsse_public", "J03WMX")],
        {("J03WPY", "events"): b"a\nb", ("J03WMX", "events"): b"c"},
    )
    run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={"idsse_public": adapter},  # type: ignore[dict-item]
        parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    # Thirty runs, one for each of the thirty days before NOW; each compute card visits each of the 500 matches.
    compute = [card.id for card in SLICE_CARDS if card.type == "compute"]
    seed_card_history(kit, runs=RUNS, matches=dict.fromkeys(compute, MATCHES), now=NOW)
    services = real_services(kit, now=NOW, cards=_CARDS)  # the thirty seeded runs are in the window of its clock
    attaches.clear()  # the run and the seeding of the set-up attached the catalog too
    had, set_to = kit.reads.read(_instance, empty=_NOTHING)  # the first read of the process: it attaches
    assert set_to, "the instance gave no setting"

    # The §29.18 budgets, measured PER PAGE on the warm (second) render — the same shape as the HF page test
    # (test_space_hf_live), not a summed-cold total (owner decision, ingestion §29.19, impl round-3 review). Five
    # lake-read pages meet the §19.5 cached-interaction budget (≤ 500 ms, second render); `review` uses the local
    # carve-out above (1.0 s offline; the 500 ms budget holds on HF, verified by test_space_hf_live). The two
    # external pages (`filters`, `schedule`) meet the §19.5 page-load bound (≤ 3 s). This times the server-side
    # render path (render_for → refresh); the client render is measured on HF (Task 33).
    for route in shell.page_routes():
        assert route in _LAKE_PAGES or route in _EXTERNAL_PAGES, f"unclassified page {route}"
        # the first render warms the object cache for this route
        first = _seconds(lambda route=route: shell.render_for(route, services, "operator"))
        elapsed = _seconds(lambda route=route: shell.render_for(route, services, "operator"))
        budget = _LOCAL_BUDGETS.get(route, _CACHED_BUDGET if route in _LAKE_PAGES else _FIRST_LOAD_BUDGET)
        assert elapsed <= budget, f"the {route} second render took {elapsed:.3f}s (budget {budget:.1f}s)"
        if route == workflows.ROUTE:  # the page whose reads grow with the runs: its first load has a budget here too
            assert first <= _FIRST_LOAD_BUDGET, f"the {route} first render took {first:.3f}s"

    # The detail of a compute card is the page's largest read: thirty runs, and the 500 visits of the last run with
    # their match names. The first pick has the first-load budget, a repeat the cached budget.
    state = SimpleNamespace()
    workflows.refresh(state, services)
    names: list[str] = state.workflows_cards_rows["Name"]
    entities: list[str] = state.workflows_cards_rows["Entities"]
    # the page shows the seeded lake
    assert entities[names.index("Pitch control")] == f"{MATCHES // 5} written, {MATCHES - MATCHES // 5} done"
    # each card was checked, and no limit was breached
    assert (state.workflows_stat_breaches, state.workflows_stat_breaches_detail) == ("none", "in the last run")
    picked = _seconds(lambda: workflows.on_pick_card(state, services, "pitch_control"))
    again = _seconds(lambda: workflows.on_pick_card(state, services, "pitch_control"))
    assert len(state.workflows_detail_runs["Started"]) == RUNS
    visits: list[str] = state.workflows_detail_visits["Match"]
    assert len(visits) == MATCHES and visits[0] == "Team 1 v Team 8, 2024-06-14"
    # the limit checks of the card ran against a baseline: each timing measure has its value, and no check is left out
    checked: str = state.workflows_detail_measures
    assert "Median process time of a written match: " in checked and "Median check time of a current match: " in checked
    assert "no value" not in checked and "no baseline" not in checked
    assert (state.workflows_detail_limit_notes, state.workflows_detail_breaches) == ("- none", "- none")
    assert picked <= _FIRST_LOAD_BUDGET, f"the first pick of a compute card took {picked:.3f}s"
    assert again <= _CACHED_BUDGET, f"a repeated pick of a compute card took {again:.3f}s (budget {_CACHED_BUDGET}s)"
    # The whole page with that card selected: one read of the service.
    whole = _seconds(lambda: workflows.refresh(state, services))
    assert state.workflows_selected == "pitch_control"
    assert whole <= _CACHED_BUDGET, f"a refresh with a compute card selected took {whole:.3f}s"

    # One reader for all the page services: every render and pick of this test read through one attachment.
    assert len(attaches) == 1, f"the pages attached the catalog {len(attaches)} times: {attaches}"
    # A read leaves nothing behind. A new session finds no table and no view outside the lake that the instance
    # did not have after the attach, and each setting of then has its value of then. (A query can load an extension
    # of DuckDB, and that adds settings: a new setting is not a changed one.)
    has, is_set_to = kit.reads.read(_instance, empty=_NOTHING)
    assert has - had == set(), f"a read left a table or a view behind: {sorted(has - had)}"
    changed = {name: (value, is_set_to.get(name)) for name, value in set_to.items() if is_set_to.get(name) != value}
    assert changed == {}, f"a read changed a setting of the instance: {changed}"
