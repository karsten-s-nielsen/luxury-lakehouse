"""The fan-out of a step and the delegation object of a run (delegation spec D2 to D17).

`JobDelegation` is the delegation object that a run gets with `delegate.mode: hf`. Its `open` runs the opening of a
fan-out (`opening.py`) and gives the loop the fan-out object. An opening is all or nothing: when an exception leaves
it, each launched job is cancelled, the spans are ended and the memo block is left, before the exception goes on
(plan decision 33).

The two ports are made at the first opening, and at each later opening until one call succeeds. So a run with no
launch token starts, and each of its fan-outs records `delegate_unavailable` (spec D12).

The fan-out object answers the loop for one match at a time (spec D9):

- The first canary of each provider and unit form gets "compare" at once. The fan-out keeps its local rows until the
  results of its units are there, and then makes the comparison: in a later ask, or at the close.
- Every other match waits, inside the budget, until its results are there and no comparison that can cover them is
  pending. Then it is served when a passed comparison covers each class of its results, and compared when not.
- A match whose units cannot all give a result goes to the local loop, with the reason.

A mismatch and a refusal end the fan-out, cancel its jobs and block the step. After its end a fan-out answers "not
mine" to each ask and reads no port.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, TypeVar

from lakehouse.compute.base import Compare, NotMine
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.delegate import kinds
from lakehouse.delegate.compare import CoverClass, classes_of, compare_card
from lakehouse.delegate.cover import Standing, load, serve, standing
from lakehouse.delegate.opening import begin
from lakehouse.delegate.ports import NotPrivate, PortUnavailable, private_ports
from lakehouse.delegate.records import Difference, SourceRow, UnitRow, record_match
from lakehouse.delegate.results import Refused
from lakehouse.delegate.state import FanoutState
from lakehouse.delegate.steps import entry_for
from lakehouse.delegate.waits import outage, poll

if TYPE_CHECKING:
    from lakehouse.catalog.working import WorkingCatalog
    from lakehouse.compute.base import ComputeStep, ComputeStepGroup, ErrorSink, Fanout, FanoutAnswer, LocalResult
    from lakehouse.compute.control import ComputeControl
    from lakehouse.config.model import DelegateConfig
    from lakehouse.delegate.open import Ports
    from lakehouse.delegate.ports import Executor, StagingStore
    from lakehouse.delegate.records import Reason
    from lakehouse.delegate.results import UnitResult
    from lakehouse.storage.base import Storage

__all__ = ["JobDelegation"]

_T = TypeVar("_T")


class _JobFanout:
    """The open fan-out of one step call, as the loop sees it (`compute.base.Fanout`)."""

    def __init__(self, state: FanoutState) -> None:
        self._state = state
        self._checks: dict[int, float] = {}
        if state.step_plan is not None:
            self._checks = {plan.match_key: plan.check_seconds for plan in state.step_plan.matches}
        self._covered: set[CoverClass] = set()  # the classes that a passed comparison covers
        self._compare: set[int] = set()  # the matches that got the answer "compare"
        self._kept: dict[int, dict[str, LocalResult]] = {}  # the local results of the first canaries that wait
        self._told: dict[int, tuple[str, ...]] = {}  # the cards that the loop told, of a match with no comparison yet
        self._sourced: set[int] = set()  # the matches that have their source rows
        self._units_told: set[int] = set()  # the matches with an error kind for a unit that gave no rows

    # --- what the loop asks ------------------------------------------------------------------------------------------

    def order(self, matches: Sequence[Any], match_key_of: Callable[[Any], int]) -> Sequence[Any]:
        """The first canaries, by their match key, then the other matches in the order of the step."""
        first = set(self._state.canaries.values())
        by_key = {match_key_of(match): match for match in matches}
        head = [by_key[key] for key in sorted(first) if key in by_key]
        return [*head, *(match for match in matches if match_key_of(match) not in first)]

    def check_seconds(self, match_key: int) -> float:
        return self._checks.get(match_key, 0.0)

    def ask(self, match_key: int, should_stop: Callable[[], bool]) -> FanoutAnswer:
        state = self._state
        plan = state.plans.get(match_key)
        if plan is not None and not plan.stale:
            return NotMine()  # the match has no stale card: the fan-out has nothing of it, and it records nothing
        if state.dead or plan is None:
            return self._local(match_key, None, 0.0)
        self._port_work(self._refresh)
        # The wait of this ask (spec D3) starts at its first look that gives no answer, and it is read from the clock
        # of the fan-out, as the plan and the stage times are. So it has the time of the polls, and it is right also
        # when a sleep ends early. An ask that gets its answer at its first look has waited 0.0 s.
        began: float | None = None

        def waited() -> float:
            return 0.0 if began is None else state.clock() - began

        try:
            while True:
                answer = self._port_work(lambda: self._decide(match_key, waited()))
                if answer is not None:
                    return answer
                if began is None:
                    began = state.clock()
                if state.dead:
                    return self._local(match_key, None, waited())
                left = state.left()
                if left <= 0:
                    # The budget has ended (spec D15): the fan-out waits no more. Its jobs go on to their own timeouts.
                    state.states.add("wait_limit")
                    state.wait_limited.add(match_key)
                    return self._local(match_key, "wait_limit", waited())
                if should_stop():
                    if state.control.stop():
                        state.stop()  # a stop request: the jobs are cancelled. The hard deadline cancels nothing
                    raise ComputeAbandoned(f"the wait of the fan-out for the match {match_key} was stopped")
                state.sleep(min(state.poll_seconds, left))
                poll(state)
        finally:
            state.wait_seconds += waited()  # the fan-out row has the sum of the waits of its asks (spec D17)

    def compared(self, match_key: int, local: Mapping[str, LocalResult]) -> None:
        state = self._state
        if state.dead or match_key not in self._compare or match_key not in state.plans:
            return
        self._told[match_key] = tuple(local)
        made = self._port_work(lambda: self._compare_told(match_key, local))
        if made is None and not state.dead and match_key in state.canaries.values():
            self._kept[match_key] = dict(local)  # a port gave no answer: the comparison waits for the next ask

    def finish(self, *, failed: bool, unasked: Sequence[int], no_ask: Sequence[int]) -> None:
        """Close the fan-out (spec D15, D17): the last comparisons, the cancel on a stop request, the source rows
        of the matches that have none, the kind of the budget, the `ended` rows of the jobs, the exit of the memo
        block, and the fan-out row. The row has the end state `failed` with `failed`, and when the close raises.

        The first port call that gets no answer is the last read of the close, and an outage that has ended the
        fan-out leaves no read at all (spec D15): a port that is down holds the run for one call, not for one call
        for each job."""
        state = self._state
        if not state.dead:
            state.unreachable = False  # the ports get one new try
        ended: tuple[str, ...] = ("failed",)
        try:
            try:
                if not state.dead and self._kept:
                    self._port_work(self._last_comparisons)
                if not state.dead and state.control.stop():
                    state.stop()
                self._close_rows(unasked, no_ask)
                if state.wait_limited:
                    waited = len(state.wait_limited)
                    state.tell(
                        kinds.WAIT_LIMIT,
                        f"the budget of the fan-out ended: {waited} {'match was' if waited == 1 else 'matches were'} "
                        "left to the local loop",
                    )
                state.record_ends()
            finally:
                state.memo.close()
            if not failed:
                ended = ()
        finally:
            state.span.end(state.row(also=ended))

    # --- the ports ---------------------------------------------------------------------------------------------------

    def _port_work(self, work: Callable[[], _T]) -> _T | None:
        """Run a piece of work that reads a port. A port that cannot be used counts as a poll that failed
        (`waits.outage`), and the answer is None: the work is done again after the next poll."""
        state = self._state
        try:
            done = work()
            state.answered()
            return done
        except PortUnavailable as exc:
            outage(state, exc)
        except NotPrivate as exc:
            state.end_not_private(exc)
        return None

    def _refresh(self) -> None:
        """Poll now when the newest poll is one poll interval old and a job can still change its listing. So an ask that
        follows a long local compute decides with the results that are there, before its first wait."""
        state = self._state
        if state.clock() - state.polled >= state.poll_seconds and any(not job.settled for job in state.jobs):
            poll(state)

    # --- the answers -------------------------------------------------------------------------------------------------

    def _decide(self, match_key: int, waited: float) -> FanoutAnswer | None:
        """The answer of a match with stale cards by the rule of spec D9, or None when the answer needs a wait."""
        state = self._state
        self._compare_kept()
        if state.dead:
            return self._local(match_key, None, waited)
        found = standing(state, match_key)
        if found.reason is not None:
            return self._local(match_key, found.reason, waited, found)
        if match_key in state.canaries.values() and match_key not in self._compare:
            self._compare.add(match_key)
            return Compare(waited)  # a first canary: at once, with no wait
        if found.active or self._pending(match_key):
            return None
        plan = state.plans[match_key]
        if classes_of(found.results, plan.provider) <= self._covered:
            loaded = load(state, match_key, found.results)
            if loaded is None:
                return self._local(match_key, "unit_lost", waited)
            try:
                served = serve(state, match_key, loaded, waited)
            except Refused as exc:
                state.end_blocked("refused", kinds.REFUSED, f"match {match_key}: {exc}")
                return self._local(match_key, None, waited)
            units = [UnitRow.of(result) for result in loaded]
            record_match(state.step, match_key, [SourceRow.served(card, units) for card in plan.stale], units)
            self._sourced.add(match_key)
            state.served_matches += 1
            return served
        self._compare.add(match_key)
        return Compare(waited)  # a class of its results has no cover: its comparison is made at once

    def _pending(self, match_key: int) -> bool:
        """Whether a comparison that can cover the match is pending (spec D9): a unit of the first canary of its
        provider and form has no result, and its job runs."""
        state = self._state
        units = state.units.get(match_key, ())
        if not units:
            return False
        canary = state.canaries.get((units[0].provider, units[0].form))
        if canary is None or canary == match_key:
            return False
        of_canary = standing(state, canary)
        return of_canary.active and of_canary.reason is None

    def _local(self, match_key: int, reason: Reason | None, waited: float, found: Standing | None = None) -> NotMine:
        """The answer "not mine", with the source rows of the match: `local` and the reason, for each stale card.
        A match with no plan has `no_plan` for each card of the step (plan decision 6). With no reason, the fan-out
        has ended: the reason is `ended`."""
        self._source(match_key, reason or "ended", found)
        if found is not None:
            self._tell_units(match_key, found)
        return NotMine(waited)

    def _tell_units(self, match_key: int, found: Standing) -> None:
        """Record the kind of a match with a unit in which the step raised or made no visit (spec D10), once. It is
        for each match that the loop reaches, also for one that the loop computed for a comparison: the step gave
        rows there and none in the job, so the job is not like this machine."""
        if match_key in self._units_told:
            return
        then = "It has no comparison" if match_key in self._compare else "The match goes to the local loop"
        if found.reason == "unit_raised":
            names = ", ".join(sorted(set(found.raised)))
            kind, text = kinds.UNIT_RAISED, f"the step raised {names} in {len(found.raised)}"
        elif found.reason == "unit_lost" and found.no_visit:
            kind, text = kinds.UNIT_LOST, f"the step made no visit in {found.no_visit}"
        else:
            return
        self._units_told.add(match_key)
        self._state.tell(kind, f"match {match_key}: {text} of {found.cells} unit results. {then}")

    def _source(self, match_key: int, reason: Reason, found: Standing | None = None) -> None:
        """Make the match span of a match that goes to the local loop, once."""
        state = self._state
        if match_key in self._sourced:
            return
        plan = state.plans.get(match_key)
        if plan is None:
            cards: Sequence[str] = [card.step for card in state.entry.cards]
            reason = "no_plan"
        else:
            told = self._told.pop(match_key, plan.stale)
            cards = [card for card in told if card in plan.stale]
        if not cards:
            return
        units = [] if found is None else [UnitRow.of(result) for result in found.results]
        record_match(state.step, match_key, [SourceRow(card, "local", reason) for card in cards], units)
        self._sourced.add(match_key)
        state.local_matches += 1

    # --- the comparisons ---------------------------------------------------------------------------------------------

    def _compare_told(self, match_key: int, local: Mapping[str, LocalResult]) -> bool:
        """The comparison of a match whose local results the loop told now. It is made at once when the results of
        the match are there. Else a first canary keeps its local results for a later ask, and another match keeps
        nothing. The answer is always True: the work was done."""
        state = self._state
        self._refresh()
        if state.dead:
            return True
        found = standing(state, match_key)
        if found.there and self._make(match_key, local, found):
            return True
        self._tell_units(match_key, found)
        if match_key in state.canaries.values() and found.reason is None and found.active:
            self._kept[match_key] = dict(local)
        return True

    def _compare_kept(self) -> None:
        """Make the comparison of each first canary whose results are there now. A canary whose units cannot all
        give a result any more gives its local results back: it has no comparison."""
        state = self._state
        for match_key, local in list(self._kept.items()):
            if state.dead:
                return
            found = standing(state, match_key)
            if found.reason is not None:
                self._tell_units(match_key, found)
                del self._kept[match_key]
            elif found.there:
                self._make(match_key, local, found)  # made, or a rows file failed its check: the unit is lost
                del self._kept[match_key]

    def _last_comparisons(self) -> None:
        state = self._state
        if any(not job.settled for job in state.jobs):
            poll(state, closing=True)
            if state.poll_failed:
                return
        if not state.dead:
            self._compare_kept()

    def _make(self, match_key: int, local: Mapping[str, LocalResult], found: Standing) -> bool:
        """Make the comparison of a match whose results are there (spec D9). False when a rows file failed its
        check: no comparison is made then. A passed comparison covers the classes of its units. A mismatch and a
        result with another schema end the fan-out."""
        state = self._state
        loaded = load(state, match_key, found.results)
        if loaded is None:
            return False
        plan = state.plans[match_key]
        schemas = {card.step: card.schema for card in state.entry.cards}
        compared = [card for card in local if card in plan.stale]
        failures: list[str] = []
        try:
            for card in compared:
                of_card = [result for result in loaded if result.card == card]
                units: list[UnitResult | None] = list(of_card)
                made = compare_card(local[card], units, schemas[card])
                if made.covers or not made.passed:
                    state.differences.append(Difference(match_key, card, made.largest_difference))
                if not made.passed:
                    failures.append(f"{card}: {made.reason}")
                elif made.covers:
                    self._covered |= classes_of(of_card, plan.provider)
        except Refused as exc:
            state.end_blocked("refused", kinds.REFUSED, f"match {match_key}: {exc}")
            return True
        self._told.pop(match_key, None)
        sources = [SourceRow(card, "compared") for card in compared]
        record_match(state.step, match_key, sources, [UnitRow.of(result) for result in loaded])
        self._sourced.add(match_key)
        state.compared_matches += 1
        if failures:
            text = f"match {match_key}: the rows of the jobs are not those of the local loop ({'; '.join(failures)})"
            state.end_blocked("mismatch", kinds.MISMATCH, f"{text}. The step is blocked for this code id")
        return True

    # --- the close ---------------------------------------------------------------------------------------------------

    def _close_rows(self, unasked: Sequence[int], no_ask: Sequence[int]) -> None:
        """The source rows of the matches that have none at the close (plan decision 5): a match that the loop
        visited with no answer, and a "compare" match whose local results the loop told and whose comparison was
        not made."""
        state = self._state
        for match_key in unasked:
            self._close_row(match_key, "ended")
        for match_key in no_ask:
            self._close_row(match_key, "no_ask")
        for match_key in list(self._told):
            asks = not state.dead and not state.unreachable
            found = self._port_work(lambda key=match_key: standing(state, key)) if asks else None
            if found is None:
                self._source(match_key, "ended")
            else:
                # The reason that an ask gives for the same state of the units of the match.
                self._source(match_key, found.reason or ("wait_limit" if found.active else "ended"), found)

    def _close_row(self, match_key: int, reason: Reason) -> None:
        plan = self._state.plans.get(match_key)
        if plan is not None and not plan.stale:
            return
        self._source(match_key, reason)


class JobDelegation:
    """The delegation object of a run that gives its stale matches to jobs (`compute.base.Delegation`)."""

    def __init__(
        self,
        config: DelegateConfig,
        storage: Storage,
        ports: Ports,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config, self._storage, self._ports = config, storage, ports
        self._sleep, self._clock = sleep, clock
        self._made: tuple[Executor, StagingStore] | None = None
        self._ended_jobs: set[str] = set()  # the jobs whose `ended` row a fan-out of this run has made

    def _private_ports(self) -> tuple[Executor, StagingStore]:
        """The two ports behind their private wrapper. A call that raises `PortUnavailable` makes nothing, so the
        next opening asks again."""
        if self._made is None:
            executor, store = self._ports()
            self._made = private_ports(executor, store)
        return self._made

    def open(
        self,
        step: ComputeStep | ComputeStepGroup,
        cat: WorkingCatalog,
        *,
        run_id: str,
        control: ComputeControl,
        error: ErrorSink,
        now: Callable[[], datetime],
        record_now: Callable[[], None],
    ) -> Fanout | None:
        entry = entry_for(step)
        if entry is None:
            return None
        state = FanoutState.start(
            entry,
            run_id=run_id,
            config=self._config,
            control=control,
            error=error,
            clock=self._clock,
            sleep=self._sleep,
            record_now=record_now,
            ended_jobs=self._ended_jobs,
        )
        try:
            begin(state, cat, storage=self._storage, ports=self._private_ports)
        except BaseException as exc:
            state.abandon(exc)
            raise
        return _JobFanout(state)

    def close(self, fanout: Fanout, *, failed: bool, unasked: Sequence[int], no_ask: Sequence[int]) -> None:
        if not isinstance(fanout, _JobFanout):
            raise TypeError("this delegation object closes only a fan-out that it opened")
        fanout.finish(failed=failed, unasked=unasked, no_ask=no_ask)
