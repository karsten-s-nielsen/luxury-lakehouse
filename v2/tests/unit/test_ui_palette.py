"""The colour of a state has one home, the palette (telemetry spec §20.4, O10). The graph, the charts and the cell
marks take it from there, and it reaches a stylesheet rule as a variable of the page."""

from __future__ import annotations

from typing import get_args

from colourkit import TEXT_MINIMUM, contrast

from lakehouse.cards.model import CardType
from lakehouse.ui.palette import (
    BAD_ON_PAPER,
    GOOD_ON_PAPER,
    MUTED_ON_PAPER,
    PALETTE,
    TYPE_FILL,
    WATCH_ON_PAPER,
    css_root_block,
    palette_stylekit,
    state_colour,
)

_STATE_COLOURS = {"good": GOOD_ON_PAPER, "watch": WATCH_ON_PAPER, "bad": BAD_ON_PAPER, "muted": MUTED_ON_PAPER}


def test_each_state_has_the_colour_of_its_meaning() -> None:
    for word in ("ok", "fresh"):
        assert state_colour(word) == GOOD_ON_PAPER
    for word in ("partial", "running", "stale"):
        assert state_colour(word) == WATCH_ON_PAPER
    for word in ("failed", "interrupted"):
        assert state_colour(word) == BAD_ON_PAPER
    for word in ("skipped", "not run", "never run", "planned", "no limit", ""):
        assert state_colour(word) == MUTED_ON_PAPER


def test_the_four_state_colours_differ() -> None:
    assert len(set(_STATE_COLOURS.values())) == 4


def test_each_state_colour_can_be_read_on_the_two_papers() -> None:
    for name, colour in _STATE_COLOURS.items():
        for paper in ("color_background", "color_paper"):
            ratio = contrast(colour, PALETTE[paper])
            assert ratio >= TEXT_MINIMUM, f"{name} on {paper}: {ratio:.2f}"


def test_the_state_colours_reach_a_page_as_variables() -> None:
    """Taipy writes each key of the stylekit as a CSS variable of the page, and the public page gets the same
    variables from `css_root_block`. So a rule of the stylesheet names the variable and holds no colour."""
    stylekit, root = palette_stylekit(), css_root_block()
    for name, colour in _STATE_COLOURS.items():
        assert stylekit[f"color_state_{name}"] == colour
        assert f"--color-state-{name}:{colour};" in root


def test_each_card_type_has_a_fill_and_it_reaches_a_page_as_a_variable() -> None:
    """The fill of a card in the graph is the colour of the mark of a type cell (spec C9.4), so it has one home too."""
    assert set(TYPE_FILL) == set(get_args(CardType))
    assert len(set(TYPE_FILL.values())) == len(TYPE_FILL)  # one type, one fill
    stylekit, root = palette_stylekit(), css_root_block()
    for card_type, fill in TYPE_FILL.items():
        assert stylekit[f"color_type_{card_type}"] == fill
        assert f"--color-type-{card_type}:{fill};" in root
        # a mark of this fill on the dark paper is seen (a contrast of 3 or more, as for a line)
        for paper in ("color_background", "color_paper"):
            assert contrast(fill, PALETTE[paper]) >= 3
