"""The single source of the Ops colour palette (spec S06 / A-SPEC-03).

Taipy-free by design: both the Taipy stylekit (passed to `gui.run(stylekit=…)` from `shell`) and the anonymous public
page (`web/public.py`, which must import no Taipy) derive their `--color-*` tokens from the one `PALETTE` here, so the
operator pages and the public page cannot drift when the brand colour changes. This module imports no Taipy and no
lake package.
"""

from __future__ import annotations

from typing import Final

__all__ = [
    "BAD_ON_PAPER",
    "GOOD_ON_PAPER",
    "MUTED_ON_PAPER",
    "PALETTE",
    "TEXT_ON_PAPER",
    "TYPE_FILL",
    "WATCH_ON_PAPER",
    "css_root_block",
    "palette_stylekit",
    "state_colour",
]

# The colours of what a page draws ITSELF on the dark paper: the words and the lines of an SVG chart or graph, which
# the stylekit does not style, and the mark of a state. Each has a contrast ratio of 4.5 or more against
# `color_background` and `color_paper` (WCAG 2.1 AA for small text); `tests/unit/test_ui_palette.py` and the tests of
# the charts and of the graph hold that.
TEXT_ON_PAPER: Final = "#e5e7eb"
#: A second-rank word, an axis value, an outline; the mark of a state that is neither good nor bad (skipped, none).
MUTED_ON_PAPER: Final = "#94a3b8"
#: A state that is good (ok, fresh).
GOOD_ON_PAPER: Final = "#86efac"
#: A state that is bad (failed, interrupted). The word itself says the state; the colour makes it easier to find.
BAD_ON_PAPER: Final = "#fca5a5"
#: A state to watch (partial, running, stale).
WATCH_ON_PAPER: Final = "#fcd34d"
#: The fill of a card in the graph, by the type of the card. A word inside a card is dark on this light fill. The
#: mark of a type cell in a table has the same colour, so a type has one colour on a page (telemetry spec C9.4).
TYPE_FILL: Final[dict[str, str]] = {
    "source": "#dbeafe",
    "compute": "#bfdbfe",
    "view": "#dcfce7",
    "mart": "#fde68a",
    "sink": "#e5e7eb",
}

# The amber-on-dark-paper lakehouse palette (ported from the v1 app). The keys are the Taipy stylekit names; the public
# page maps them to `--color-*` CSS variables through `css_root_block`. The four `color_state_*` keys are the colours
# of a state: Taipy writes EVERY key of the stylekit into the page as a CSS variable (`Gui.__get_css_vars`), so a rule
# of `ui/styles.css` names `var(--color-state-good)` and holds no colour of its own (telemetry spec O10). They are
# keys of this app, not Taipy's `color_success`, `color_warning` and `color_error`, which colour Taipy's own controls.
# The five `color_type_*` keys are the type fills, for the mark of a type cell.
PALETTE: Final[dict[str, str]] = {
    "color_primary": "#f59e0b",
    "color_secondary": "#d97706",
    "color_paper": "#1a1a2e",
    "color_background": "#0e1117",
    "color_background_dark": "#0a0d12",
    "color_background_light": "#1a1d23",
    "color_state_good": GOOD_ON_PAPER,
    "color_state_watch": WATCH_ON_PAPER,
    "color_state_bad": BAD_ON_PAPER,
    "color_state_muted": MUTED_ON_PAPER,
    **{f"color_type_{card_type}": fill for card_type, fill in TYPE_FILL.items()},
    "font_family": "Source Sans Pro, -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif",
}

# The stylekit color keys that map to `--color-*` CSS variables (the font family is set separately by the stylekit).
_COLOR_KEYS: Final[tuple[str, ...]] = (
    "color_primary",
    "color_secondary",
    "color_paper",
    "color_background",
    "color_background_dark",
    "color_background_light",
    "color_state_good",
    "color_state_watch",
    "color_state_bad",
    "color_state_muted",
    *(f"color_type_{card_type}" for card_type in TYPE_FILL),
)

_GOOD_STATES: Final = frozenset({"ok", "fresh"})
_WATCH_STATES: Final = frozenset({"partial", "running", "stale"})
_BAD_STATES: Final = frozenset({"failed", "interrupted"})


def state_colour(state: str) -> str:
    """The colour of a state on the dark paper: good, watch, bad, or muted for each other word (`skipped`, `not run`,
    `never run`, a card with no limit). The graph, the charts and the cell marks take the colour of a state from
    here, so one state has one colour on a page (telemetry spec O10)."""
    if state in _GOOD_STATES:
        return GOOD_ON_PAPER
    if state in _WATCH_STATES:
        return WATCH_ON_PAPER
    if state in _BAD_STATES:
        return BAD_ON_PAPER
    return MUTED_ON_PAPER


def palette_stylekit() -> dict[str, str]:
    """The Taipy stylekit dict for `gui.run(stylekit=…)` (a copy, so a caller cannot mutate the source)."""
    return dict(PALETTE)


def css_root_block() -> str:
    """The `:root { --color-*: … }` CSS block for the public page, derived from `PALETTE` so it cannot drift from the
    operator stylekit. One CSS custom property per color key (`color_primary` -> `--color-primary`)."""
    body = "".join(f"--{key.replace('_', '-')}:{PALETTE[key]};" for key in _COLOR_KEYS)
    return f":root{{{body}}}"
