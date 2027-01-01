"""The cleaning of the staging store and the block of a step (delegation spec D13).

Each opening of a fan-out lists the bucket once and deletes what no run can use any more. `to_delete` holds the
rules: it gets the listing and the plan of the step, and it reads no port. A path that no rule names stays, so an
object of a form that the layout does not have is never deleted, and neither is a proof.

A block stops the fan-outs of one step under one code id. `block` writes the block object first and deletes the
results of the step after it: a block that is not written deletes nothing.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Final

from lakehouse.delegate.layout import (
    BUNDLE_ROOT,
    CODE_ROOT,
    FANOUT_ROOT,
    RESULT_ROOT,
    block_path,
    card_prefix,
    result_path,
)
from lakehouse.delegate.plan import MatchPlan
from lakehouse.delegate.ports import StagingStore, StoredObject
from lakehouse.delegate.steps import StepEntry

__all__ = ["block", "blocked", "to_delete"]

#: A match key as a part of a path.
_MATCH_KEY: Final = re.compile(r"-?[0-9]+")
#: The parts of a stored part below its root that say whose it is: the match key and the address.
_BUNDLE_OWNER_PARTS: Final = 2


def blocked(listing: Sequence[StoredObject], code_id: str, step: str) -> bool:
    """Whether the listing holds the block object of the step under the code id."""
    path = block_path(code_id, step)
    return any(item.path == path for item in listing)


def block(store: StagingStore, code_id: str, step: str, cards: Sequence[str]) -> None:
    """Block the step under the code id: write the block object, then delete each result of the cards of the step
    under that code id."""
    body = {"code_id": code_id, "step": step, "cards": list(cards)}
    store.put(block_path(code_id, step), json.dumps(body, sort_keys=True).encode())
    for card in cards:
        found = [item.path for item in store.list(card_prefix(code_id, card))]
        if found:
            store.delete(found)


def _match_key(part: str) -> int | None:
    return int(part) if _MATCH_KEY.fullmatch(part) else None


def to_delete(
    listing: Sequence[StoredObject],
    *,
    code_id: str,
    entry: StepEntry,
    plans: Sequence[MatchPlan],
    no_plan: Sequence[int],
    lake_matches: Mapping[int, str] | None,
    run_id: str,
) -> list[str]:
    """The paths of the listing that the opening of a fan-out deletes, in the order of the listing.

    `plans` holds the plan of each match that the step has, and `no_plan` the matches of the lake with no plan:
    their present address and keys are not known, so their stored part and their results stay. `lake_matches` is
    the present address of the stored part of each planned match in the opening of the frame group, and None in
    the opening of another step, which leaves each stored part."""
    cards = {card.step for card in entry.cards}
    planned = {plan.match_key: plan for plan in plans}
    unknown = set(no_plan)

    def result(path: str) -> bool:
        if path[len(RESULT_ROOT) :].partition("/")[0] != code_id:
            return True  # a result of another code id is never taken
        found = result_path(path)
        if found is None or found.card not in cards:
            return False  # not the form of a result, or a card of another step
        match_key = _match_key(found.match_key)
        if match_key is None or match_key in unknown:
            return False
        plan = planned.get(match_key)
        if plan is None:
            return True  # the step no longer has the match
        # not the present key, or the lake holds it
        return found.key != plan.keys.get(found.card) or found.card not in plan.stale

    def stored_part(parts: list[str]) -> bool:
        if lake_matches is None or len(parts) <= _BUNDLE_OWNER_PARTS:
            return False
        match_key = _match_key(parts[0])
        if match_key is None or match_key in unknown:
            return False
        return lake_matches.get(match_key) != parts[1]

    def deleted(path: str) -> bool:
        if path.startswith(RESULT_ROOT):
            return result(path)
        if path.startswith(CODE_ROOT):
            parts = path[len(CODE_ROOT) :].split("/")
            return len(parts) == 1 and parts[0] != code_id
        if path.startswith(FANOUT_ROOT):
            parts = path[len(FANOUT_ROOT) :].split("/")
            return len(parts) > 1 and parts[0] != run_id
        if path.startswith(BUNDLE_ROOT):
            return stored_part(path[len(BUNDLE_ROOT) :].split("/"))
        return False

    return [item.path for item in listing if deleted(item.path)]
