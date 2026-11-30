"""The class of a marked table cell (telemetry spec §20.3, C9.4): a page names the kind of a column, and the template
gives the class from the word of the cell. The words have one home, the typed sets of the services layer; these
tests tie each word that a page can write to its class, so a new word with no class fails here."""

from __future__ import annotations

from typing import get_args, get_type_hints

import pytest

from lakehouse.cards.model import CardType
from lakehouse.services.runs import RunSummary
from lakehouse.services.workflows import CardRunState, Freshness
from lakehouse.ui import shell
from lakehouse.ui.cells import ALL_CLASSES, cell_class
from lakehouse.ui.template import CELL_CALLBACKS, Expandable, NavSection, PageConfig, StatCard, Text


@pytest.mark.parametrize(
    ("kind", "text", "expected"),
    [
        ("type", "source", "ll-cell-type-source"),
        ("type", "compute", "ll-cell-type-compute"),
        ("type", "view", "ll-cell-type-view"),
        ("type", "mart", "ll-cell-type-mart"),
        ("type", "sink", "ll-cell-type-sink"),
        ("state", "ok", "ll-cell-status-ok"),
        ("state", "partial", "ll-cell-status-partial"),
        ("state", "running", "ll-cell-status-running"),
        ("state", "failed", "ll-cell-status-failed"),
        ("state", "interrupted", "ll-cell-status-interrupted"),
        ("state", "skipped", "ll-cell-status-skipped"),
        ("state", "not run", "ll-cell-status-none"),
        ("state", "planned", "ll-cell-status-none"),
        ("state", "no telemetry for this run", "ll-cell-status-none"),
        ("freshness", "fresh (3 h old, limit 36 h)", "ll-cell-fresh-fresh"),
        ("freshness", "stale (40 h old, limit 36 h)", "ll-cell-fresh-stale"),
        ("freshness", "never run", "ll-cell-fresh-never"),
        ("freshness", "never run without a failure", "ll-cell-fresh-never"),
        ("freshness", "3 h old, no limit set", "ll-cell-fresh-none"),
    ],
)
def test_a_cell_gets_the_class_of_its_word(kind: str, text: str, expected: str) -> None:
    assert cell_class(kind, text) == expected  # type: ignore[arg-type] - the kinds of the table of spec C9.4


def test_a_type_that_is_no_card_type_gets_no_class() -> None:
    assert cell_class("type", "planned") == ""
    assert cell_class("type", "") == ""


def test_each_card_type_has_its_class() -> None:
    for card_type in get_args(CardType):
        assert cell_class("type", card_type) == f"ll-cell-type-{card_type}"


def test_each_state_that_a_service_can_give_has_a_mark_of_its_own() -> None:
    """The state of a card run and the status of a run. A word that is added to one of the two types and has no class
    would get the class of no mark, and this test fails for it."""
    run_states = get_args(get_type_hints(RunSummary)["status"])
    words = {*get_args(CardRunState), *run_states}
    assert words == {"ok", "partial", "failed", "running", "interrupted", "skipped"}
    for word in words:
        assert cell_class("state", word) == f"ll-cell-status-{word}"
        assert cell_class("state", word) != "ll-cell-status-none"


def test_each_freshness_that_the_service_can_give_has_its_class() -> None:
    """`no limit` is the one word that the table of the spec gives the class of no mark."""
    expected = {
        "fresh": "ll-cell-fresh-fresh",
        "stale": "ll-cell-fresh-stale",
        "never run": "ll-cell-fresh-never",
        "no limit": "ll-cell-fresh-none",
    }
    assert set(get_args(Freshness)) == set(expected)
    for word, name in expected.items():
        assert cell_class("freshness", word) == name


def test_the_list_of_classes_holds_each_class_that_a_cell_can_get() -> None:
    assert len(ALL_CLASSES) == len(set(ALL_CLASSES)) == 16
    for name in ALL_CLASSES:
        assert name.startswith(("ll-cell-type-", "ll-cell-status-", "ll-cell-fresh-"))
    seen = {
        cell_class(kind, text)  # type: ignore[arg-type]
        for kind, text in [
            *(("type", word) for word in get_args(CardType)),
            *(("state", word) for word in ("ok", "partial", "running", "failed", "interrupted", "skipped", "other")),
            *(("freshness", text) for text in ("fresh", "stale", "never run", "no limit set")),
        ]
    }
    assert seen == set(ALL_CLASSES)


# --- the shell: the callbacks that the template names, and the text of a page for the scope proof --------------------


def test_the_shell_has_each_callback_that_the_template_names() -> None:
    for kind, name in CELL_CALLBACKS.items():
        assert callable(getattr(shell, name, None)), f"the shell has no callback {name!r} for the kind {kind!r}"


def test_each_cell_callback_gives_the_class_of_the_cell() -> None:
    """Taipy calls a cell callback as (state, value, index, row, column name) and puts the name that it returns on
    the cell as a class."""
    assert shell.ll_cell_type(None, "compute", 0, 0, "Type") == "ll-cell-type-compute"
    assert shell.ll_cell_state(None, "failed", 3, 3, "Status") == "ll-cell-status-failed"
    assert shell.ll_cell_freshness(None, "stale (40 h old, limit 36 h)", 1, 1, "Freshness") == "ll-cell-fresh-stale"
    assert shell.ll_cell_state(None, None, 0, 0, "Status") == "ll-cell-status-none"  # a cell with no value


def test_the_resolved_text_of_a_page_has_its_stats_and_the_items_of_a_panel() -> None:
    """`render_for` gives the text that a reader sees, for the scope proof and the latency test. A stat value and a
    text inside a panel are such text."""
    cfg = PageConfig(
        title="Workflows",
        icon="account_tree",
        nav_section=NavSection("Operations"),
        stats=(StatCard("Cards", "stat_cards", "The number of cards.", detail_var="stat_cards_detail"),),
        body=(Expandable("What the columns show", (Text("columns_help"),)),),
    )
    state = shell._RecordingState(  # pyright: ignore[reportPrivateUsage]
        {"stat_cards": "18", "stat_cards_detail": "8 compute", "columns_help": "Type: the type of the card."}
    )
    resolved = shell._resolved_text(cfg, state)  # pyright: ignore[reportPrivateUsage]
    for part in ("Cards", "18", "8 compute", "What the columns show", "Type: the type of the card."):
        assert part in resolved, part
