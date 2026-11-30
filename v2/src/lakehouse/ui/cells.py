"""The class of a marked table cell (telemetry spec §20.3, C9.4).

A page names the kind of a column (`Table.cell_kinds`): `type`, `state` or `freshness`. The template names one
callback for each kind, and the callback gives the class of a cell from its word, with this module. Each class has a
rule in `ui/styles.css` that puts a mark before the word, so the colour is not the only cue (WCAG 1.4.1). The prefixes
are those of v1 (`ll-cell-type-`, `ll-cell-status-`, `ll-cell-fresh-`); the suffixes are the words of v2.

The words have one home: the typed sets of the services layer and of the card model. This module reads them, and
`tests/unit/test_ui_cells.py` ties each word that a service can give to its class.
"""

from __future__ import annotations

from typing import Final, get_args, get_type_hints

from lakehouse.cards.model import CardType
from lakehouse.services.runs import RunSummary
from lakehouse.services.workflows import CardRunState
from lakehouse.ui.template import CellKind

__all__ = ["ALL_CLASSES", "cell_class"]

_TYPES: Final[frozenset[str]] = frozenset(get_args(CardType))
#: The state of a card run and the status of a run: each of these words has a mark of its own.
_STATES: Final[frozenset[str]] = frozenset({*get_args(CardRunState), *get_args(get_type_hints(RunSummary)["status"])})
#: The class of a freshness cell, by the word that the cell starts with. A cell with no limit starts with its age.
_FRESHNESS: Final[tuple[tuple[str, str], ...]] = (("fresh", "fresh"), ("stale", "stale"), ("never run", "never"))
_NO_STATE: Final = "ll-cell-status-none"
_NO_FRESHNESS: Final = "ll-cell-fresh-none"

#: Every class that `cell_class` can give. Each has a rule in `ui/styles.css` (a test holds that).
ALL_CLASSES: Final[tuple[str, ...]] = (
    *(f"ll-cell-type-{word}" for word in sorted(_TYPES)),
    *(f"ll-cell-status-{word}" for word in sorted(_STATES)),
    _NO_STATE,
    *(f"ll-cell-fresh-{suffix}" for _, suffix in _FRESHNESS),
    _NO_FRESHNESS,
)


def cell_class(kind: CellKind, text: str) -> str:
    """The class of a cell of a marked column. A type cell that holds no card type gets no class. A state cell that
    holds another word (`not run`, `planned`, a reason) and a freshness cell with no limit get the class of no
    state, which has the muted mark."""
    word = text.strip()
    if kind == "type":
        return f"ll-cell-type-{word}" if word in _TYPES else ""
    if kind == "state":
        return f"ll-cell-status-{word}" if word in _STATES else _NO_STATE
    for start, suffix in _FRESHNESS:
        if word.startswith(start):
            return f"ll-cell-fresh-{suffix}"
    return _NO_FRESHNESS
