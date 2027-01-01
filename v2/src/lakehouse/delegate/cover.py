"""What a fan-out knows of the results of a match, and what it gives the loop from them (delegation spec D3, D9, D15).

- `standing`: the unit results of a match that are there now, and why the others are not.
- `load`: the rows of those results, each read with the check of "done is a file".
- `serve`: the answer `Served` of a match whose results are complete.
- `refused`: a refusal object of a job in a listing, which ends the fan-out.
- `first_canaries`: the first canary of each provider and unit form.

Nothing here waits. The fan-out object (`fanout.py`) calls these functions between two polls.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from lakehouse.compute.base import MatchBronze, Served, SkipReason
from lakehouse.compute.recorder import ItemCount
from lakehouse.delegate import kinds
from lakehouse.delegate.layout import result_path
from lakehouse.delegate.results import REFUSAL_NAME, UnitResult, join, read_refusal, with_rows
from lakehouse.logging import get_logger

if TYPE_CHECKING:
    from lakehouse.compute.recorder import ItemKind
    from lakehouse.delegate.plan import Unit
    from lakehouse.delegate.ports import StoredObject
    from lakehouse.delegate.records import Reason
    from lakehouse.delegate.state import FanoutState

__all__ = ["Standing", "first_canaries", "load", "refused", "serve", "standing"]

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run

#: The reasons that a match has no result of its jobs, in the order in which one match names them: the first that
#: applies to one of its units is the reason of the match (spec D17).
_REASONS: Final[tuple[Reason, ...]] = ("unit_raised", "unit_lost", "job_failed", "not_staged", "no_job")


def first_canaries(units: Mapping[int, Sequence[Unit]], match_rows: Mapping[int, int]) -> dict[tuple[str, str], int]:
    """The first canary of each provider and unit form (spec D9): of the matches of `units`, the match with the
    fewest player rows, and of two such matches the one with the smaller key."""
    chosen: dict[tuple[str, str], int] = {}
    for match_key, of_match in units.items():
        if not of_match:
            continue
        form = (of_match[0].provider, of_match[0].form)
        best = chosen.get(form)
        if best is None or (match_rows[match_key], match_key) < (match_rows[best], best):
            chosen[form] = match_key
    return chosen


@dataclass
class Standing:
    """The unit results of one match, as the newest listing gives them."""

    results: list[UnitResult] = field(default_factory=list[UnitResult])  # each has a valid manifest; no rows are read
    cells: int = 0  # the unit results that the match needs: one for each unit and each of its cards
    active: bool = False  # a unit has no result, and the fan-out has not settled its job
    reasons: set[str] = field(default_factory=set[str])
    raised: list[str] = field(default_factory=list[str])  # the class name of each exception of a `raised` unit
    no_visit: int = 0  # the unit results with the outcome `no_visit`

    @property
    def reason(self) -> Reason | None:
        """Why the jobs give no result of the match, or None while they can still give one."""
        return next((reason for reason in _REASONS if reason in self.reasons), None)

    @property
    def there(self) -> bool:
        """Each unit result of the match is there, and each has rows or is empty."""
        return self.cells > 0 and len(self.results) == self.cells and not self.reasons


def standing(state: FanoutState, match_key: int) -> Standing:
    """The standing of a match that has a plan. It reads each manifest that the listing holds and that was not read
    before; it reads no rows."""
    found = Standing()
    units = state.units.get(match_key, ())
    if not units:
        found.reasons.add("no_job")  # a stale match with no unit: no job can compute it
    for unit in units:
        for card in unit.cards:
            found.cells += 1
            if (match_key, unit.period, card) in state.lost_cells:
                found.reasons.add("unit_lost")
                continue
            manifest = state.manifest(unit, card)
            if manifest is not None:
                found.results.append(UnitResult(unit, card, manifest, None))
                if manifest.outcome == "raised":
                    found.reasons.add("unit_raised")
                    found.raised.append(manifest.error_type or "")
                elif manifest.outcome == "no_visit":
                    found.reasons.add("unit_lost")
                    found.no_visit += 1
                continue
            failed = state.failed_units.get((match_key, unit.period))
            job = state.unit_jobs.get((match_key, unit.period))
            if failed is not None:
                found.reasons.add(failed)
            elif job is None:
                found.reasons.add("not_staged" if match_key in state.not_staged else "no_job")
            elif job.settled:
                found.reasons.add("unit_lost")  # a listing after the end of its job has no result of it
            else:
                found.active = True
    return found


def load(state: FanoutState, match_key: int, results: Sequence[UnitResult]) -> list[UnitResult] | None:
    """The results with their rows. Each rows file is read and checked against its manifest: the size, the SHA-256
    and the row count ("done is a file", spec D15).

    A file that fails the check is no result: the unit is lost, the kind `delegate_unit_lost` is recorded, and the
    answer is None. A port that cannot be used raises `PortUnavailable`."""
    if state.store is None:
        return None
    loaded: list[UnitResult] = []
    for result in results:
        try:
            loaded.append(with_rows(state.store, result))
        except (ValueError, FileNotFoundError) as exc:
            state.lost_cells.add((match_key, result.unit.period, result.card))
            state.tell(
                kinds.UNIT_LOST,
                f"match {match_key}: the rows of the unit {result.unit.name} for {result.card} are not those of "
                f"their manifest ({type(exc).__name__}). The match goes to the local loop",
            )
            return None
    return loaded


def serve(state: FanoutState, match_key: int, loaded: Sequence[UnitResult], waited: float) -> Served:
    """The served answer of a match from its loaded results (spec D3): for each stale card the joined rows of its
    units with the key of the coordinator, and `DONE` for a card that is current. The item counts of a card are the
    sums over its units (spec D17). A result with another schema raises `results.Refused`."""
    plan = state.plans[match_key]
    results: dict[str, MatchBronze | SkipReason] = {}
    counts: dict[tuple[str, ItemKind, str], int] = {}
    for card in state.entry.cards:
        name = card.step
        if name not in plan.stale:
            results[name] = SkipReason.DONE
            continue
        of_card = [result for result in loaded if result.card == name]
        joined = join(of_card, plan.keys[name], card.schema)
        if joined is None:
            raise ValueError(f"the match {match_key} has no result for {name}: it cannot be served")
        results[name] = joined
        for result in of_card:
            for count in result.manifest.counts:
                at = (name, count.kind, count.reason)
                counts[at] = counts.get(at, 0) + count.items
    told = [ItemCount(card, kind, reason, items) for (card, kind, reason), items in counts.items()]
    return Served(results, told, waited)


def refused(state: FanoutState, listing: Sequence[StoredObject]) -> bool:
    """End the fan-out when the listing holds a refusal object of a job for a key of the plan (spec D10): the kind
    `delegate_refused`, the cancels and the block. True when it did so."""
    if state.store is None or state.code_id is None:
        return False
    cards = {card.step for card in state.entry.cards}
    for item in listing:
        at = result_path(item.path)
        if at is None or at.name != REFUSAL_NAME or at.code_id != state.code_id or at.card not in cards:
            continue
        plan = next((plan for key, plan in state.plans.items() if str(key) == at.match_key), None)
        if plan is None or plan.keys.get(at.card) != at.key:
            continue  # of a match with no plan, or of a key that the plan does not have
        try:
            refusal = read_refusal(state.store, item.path)
        except (ValueError, FileNotFoundError) as exc:
            _log.warning(
                "a refusal object cannot be used",
                extra={"step": state.step, "match_key": plan.match_key, "kind": type(exc).__name__},
            )
            continue
        state.end_blocked(
            "refused",
            kinds.REFUSED,
            f"match {plan.match_key}: the job {refusal.job_id} refused the match (reason `{refusal.reason}`). "
            "The step is blocked for this code id",
        )
        return True
    return False
