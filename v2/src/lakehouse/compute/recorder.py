"""The visit recorder: the time split and the item counts of one match visit (telemetry spec B3, B4, B5).

The compute driver (`compute/base.py`) makes one `Visit` for each match that a step or a step group visits, and gives
it to the step. A step calls two methods only: `phase` (a timing context) and `count` (an item count). The driver
reads the times and the counts back for the log lines and the telemetry.

This module is infra (`input_key.INFRA_MODULES`): it times and counts a visit, and it never shapes an output value.
So a change here re-keys no match. It imports the standard library only.
"""

from __future__ import annotations

import time
import warnings
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final, Literal, get_args

__all__ = ["NO_VISIT", "PHASES", "ItemCount", "ItemKind", "PhaseName", "Visit"]

#: The four parts of a card's process time for one match (spec B3): the skip-key check, the input build, the scorer
#: and the bronze write.
PhaseName = Literal["check", "build", "score", "write"]
#: What an item count means (spec B4): what the card read, what the method leaves out by design, what the card could
#: not use, and library warnings by class.
ItemKind = Literal["input", "excluded", "rejected", "warning"]

PHASES: Final[tuple[PhaseName, ...]] = get_args(PhaseName)


@dataclass(frozen=True)
class ItemCount:
    """One item count of a visit. `reason` is `""` for the kind `input`."""

    card: str
    kind: ItemKind
    reason: str
    items: int


class Visit:
    """The time split and the item counts of one match visit of a step or a step group."""

    def __init__(self, cards: Sequence[str], *, clock: Callable[[], float] = time.perf_counter) -> None:
        self._cards = tuple(cards)
        self._clock = clock
        self._seconds: dict[tuple[str, PhaseName], float] = {}
        self._items: dict[tuple[str, ItemKind, str], int] = {}

    def _check(self, card: str) -> None:
        if card not in self._cards:
            raise ValueError(f"{card!r} is not a card of this visit ({', '.join(self._cards)})")

    @contextmanager
    def phase(self, name: PhaseName, *cards: str) -> Generator[None, None, None]:
        """Time the block as the phase `name`. A block that serves several cards (a shared frame build) names them
        all, and its time is split equally among them, so the four times of a card add up to that card's own process
        time. The time counts also when the block raises.

        The library warnings that the block raises are counted by class name, for each card of the block (kind
        `warning`, telemetry spec B4), and are not shown. Inside the block the warning filter is `always`: Python's
        default filter shows a warning once for each code location, and a count needs every one. A warning that the
        block's own code filters out is not counted. The filters are those of before when the block ends.
        `warnings.catch_warnings` changes the filters of the whole process, so a warning of another thread that
        comes during the block is counted here too."""
        for card in cards:
            self._check(card)
        started = self._clock()
        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            try:
                yield
            finally:
                if cards:
                    share = (self._clock() - started) / len(cards)
                    for card in cards:
                        self._seconds[(card, name)] = self._seconds.get((card, name), 0.0) + share
                        for warning in raised:
                            self.count(card, "warning", warning.category.__name__, 1)

    def add(self, name: PhaseName, seconds: float, *cards: str) -> None:
        """Add `seconds` to the phase `name`, for a time that the caller measured outside a `phase` block. The time
        is split equally among the cards, as `phase` splits the time of a block."""
        for card in cards:
            self._check(card)
        if cards:
            share = seconds / len(cards)
            for card in cards:
                self._seconds[(card, name)] = self._seconds.get((card, name), 0.0) + share

    def count(self, card: str, kind: ItemKind, reason: str, items: int) -> None:
        """Add `items` to the card's count of this kind and reason."""
        self._check(card)
        key = (card, kind, reason)
        self._items[key] = self._items.get(key, 0) + items

    def milliseconds(self, card: str) -> dict[PhaseName, int]:
        """The card's four times in whole milliseconds; a phase that did not run is 0."""
        self._check(card)
        return {name: round(self._seconds.get((card, name), 0.0) * 1000) for name in PHASES}

    def counts(self) -> tuple[ItemCount, ...]:
        """The counts, sorted by card, kind and reason. A zero sum is kept for the kind `input` only."""
        return tuple(
            ItemCount(card, kind, reason, items)
            for (card, kind, reason), items in sorted(self._items.items())
            if items or kind == "input"
        )


class _NoVisit(Visit):
    """A visit that accepts every card name and keeps nothing: for a call outside the driver (a test of a scorer)."""

    def __init__(self) -> None:
        super().__init__(())

    @contextmanager
    def phase(self, name: PhaseName, *cards: str) -> Generator[None, None, None]:
        yield

    def add(self, name: PhaseName, seconds: float, *cards: str) -> None:
        return None

    def count(self, card: str, kind: ItemKind, reason: str, items: int) -> None:
        return None

    def milliseconds(self, card: str) -> dict[PhaseName, int]:
        return dict.fromkeys(PHASES, 0)


#: For a call outside the driver: it accepts every card name and keeps nothing.
NO_VISIT: Final[Visit] = _NoVisit()
