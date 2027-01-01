"""The opening of a fan-out (delegation spec D4, D5, D7, D13, D14; plan Task 9 Part B).

`begin` runs the steps of an opening in one order:

1. The checks of the staging store: it is private, and its owner mark names this lake. Then the block of the step.
2. The plan of the step, inside the block of the kept hashes, and the units of each stale match.
3. The cleaning of the store, and the cancel of each active job of an earlier run of this lake.
4. The start conditions of spec D5 and the limits of spec D14.
5. The uploads: the code archive, the stored part of each match that needs a job, and the run part.
6. The time and the room of the account again, then one job file and one launch for a job, and the record of the
   launches. The uploads can take half an hour, so no launch uses a fact from before them.

A state of a port that the spec names ends the opening with its error kind: a bucket that is not private, an owner
mark of another lake, and a port that cannot be used. Any other exception leaves `begin`. The caller then cleans up
(`FanoutState.abandon`), so an opening is all or nothing (plan decision 33).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from lakehouse.compute import input_key as ik
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.delegate import kinds
from lakehouse.delegate.account import NO_PLACE, NO_STORAGE, free_jobs, free_places, storage_full, with_room
from lakehouse.delegate.archive import code_archive
from lakehouse.delegate.bundle import STORED_READS, Closure, stored_addresses, view_closure
from lakehouse.delegate.clean import blocked, to_delete
from lakehouse.delegate.cover import first_canaries, refused, standing
from lakehouse.delegate.identity import WrongLake, claim
from lakehouse.delegate.jobs import labels, of_earlier_runs
from lakehouse.delegate.limits import JOB_TIMEOUT_FLOOR_SECONDS, STAGE_TIME_SHARE
from lakehouse.delegate.plan import plan_step, plan_units
from lakehouse.delegate.ports import NotPrivate, PortUnavailable
from lakehouse.delegate.stage import Stage
from lakehouse.delegate.state import with_cards
from lakehouse.logging import get_logger

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run

if TYPE_CHECKING:
    from lakehouse.delegate.plan import Unit
    from lakehouse.delegate.ports import Executor, StagingStore, StoredObject
    from lakehouse.delegate.state import FanoutState
    from lakehouse.storage.base import Storage

__all__ = ["begin"]


def begin(
    state: FanoutState, cat: Any, *, storage: Storage, ports: Callable[[], tuple[Executor, StagingStore]]
) -> None:
    """Run the opening of the fan-out of `state` on the catalog `cat`. `ports` gives the two ports behind their
    private wrapper (`ports.private_ports`)."""
    try:
        _open(state, cat, storage, ports)
    except NotPrivate as exc:
        state.end_not_private(exc)
    except WrongLake as exc:
        state.end("wrong_lake", kinds.WRONG_LAKE, str(exc), dead=True)
    except PortUnavailable as exc:
        # Before the plan the fan-out knows no match, so it has no answer but "not mine".
        state.end_unavailable(str(exc), dead=state.step_plan is None)
    state.record_launches()
    if not state.dead and state.step_plan is not None:
        _choose_canaries(state)


def _choose_canaries(state: FanoutState) -> None:
    """The first canaries of the fan-out (spec D9), from the matches whose units can all give a result: each has a
    valid result or is in a job. A match that cannot be compared can cover no class."""
    try:
        hopeful = {
            match_key: units
            for match_key, units in state.units.items()
            if match_key in state.plans and units and standing(state, match_key).reason is None
        }
    except PortUnavailable as exc:
        _log.warning("the first canaries cannot be chosen", extra={"step": state.step, "kind": exc.cause})
        return
    state.canaries = first_canaries(hopeful, state.match_rows)


def _open(state: FanoutState, cat: Any, storage: Storage, ports: Callable[[], tuple[Executor, StagingStore]]) -> None:
    executor, store = ports()
    state.executor, state.store = executor, store
    state.lake = claim(store, storage)
    archive, code_id = code_archive()
    state.code_id = code_id
    listing: Sequence[StoredObject] = store.list("")
    state.polled = state.clock()
    if blocked(listing, code_id, state.step):
        text = (
            f"the step is blocked for the code id {code_id[:12]} after an earlier error: no job starts. A release "
            "with other code ends the block, and so does `lakehouse delegate purge`"
        )
        state.end("blocked", kinds.BLOCKED, text, dead=True)
        return
    _plan(state, cat)
    closure = view_closure(cat.conn, STORED_READS)
    listing = _clean(state, cat, closure, listing)
    state.record_earlier_ends(cat.conn)  # after the cancels of the cleaning: a cancelled job has its end now
    state.set_listing(listing)
    if refused(state, listing):
        return
    needing = _needing(state)
    state.job_matches = len(needing)
    if len(needing) < state.config.min_matches:
        state.end("below_min")  # the normal state of a quiet night: no error kind (spec D5)
        return
    if state.left() < JOB_TIMEOUT_FLOOR_SECONDS:
        state.end("no_time")
        return
    _stage_and_launch(state, cat, closure, listing, needing, archive)


def _plan(state: FanoutState, cat: Any) -> None:
    """The plan of the step and the units of its stale matches, inside the block of the kept hashes (spec D16)."""
    entry = state.entry
    state.memo.enter_context(ik.kept_hashes(entry.kept_reads))
    started = state.clock()
    found = plan_step(cat, entry, control=state.control, sleep=state.sleep)
    of_units = plan_units(cat, found, control=state.control, sleep=state.sleep)
    state.plan_seconds = state.clock() - started
    state.no_plan = {*found.no_plan, *of_units.no_plan}
    state.plans = {plan.match_key: plan for plan in found.matches if plan.match_key not in state.no_plan}
    state.units = dict(of_units.units)
    state.match_rows = dict(of_units.player_rows)
    state.step_plan = found


def _clean(state: FanoutState, cat: Any, closure: Closure, listing: Sequence[StoredObject]) -> Sequence[StoredObject]:
    """The cleaning of an opening (spec D13). It gives the listing without the deleted objects."""
    entry, store, executor, found = state.entry, state.store, state.executor, state.step_plan
    assert store is not None and executor is not None and found is not None  # noqa: S101
    assert state.code_id is not None and state.lake is not None  # noqa: S101
    # The frame group has every match with tracking rows, so only its opening can say that a stored part is of no
    # match of the lake. `line_breaking` has the matches with actions only: its opening leaves each stored part.
    frame_group = entry.discovery_sql == ik.TRACKING_DISCOVERY_SQL
    doomed = to_delete(
        listing,
        code_id=state.code_id,
        entry=entry,
        plans=found.matches,
        no_plan=found.no_plan,
        lake_matches=stored_addresses(cat.conn, found.matches, closure) if frame_group else None,
        run_id=state.run_id,
    )
    if doomed:
        store.delete(doomed)
        gone = set(doomed)
        listing = [item for item in listing if item.path not in gone]
    active = executor.active()
    earlier = of_earlier_runs(active, state.lake, state.run_id)
    for job_id in earlier:
        executor.cancel(job_id)
    state.active_jobs = len(active) - len(earlier)
    return listing


def _needing(state: FanoutState) -> dict[int, tuple[Unit, ...]]:
    """The matches that need a job, each with the units that a job must compute (spec D5): the units with a card
    that has no valid result, with those cards. A unit that has a valid result is never computed again."""
    needing: dict[int, tuple[Unit, ...]] = {}
    for match_key, units in state.units.items():
        if match_key not in state.plans:
            continue
        wanted = [with_cards(unit, cards) for unit in units if (cards := state.missing(unit))]
        if wanted:
            needing[match_key] = tuple(wanted)
    return needing


def _stage_and_launch(
    state: FanoutState,
    cat: Any,
    closure: Closure,
    listing: Sequence[StoredObject],
    needing: Mapping[int, tuple[Unit, ...]],
    archive: bytes,
) -> None:
    """The limits of spec D14, the uploads and the launches."""
    store, executor, hf = state.store, state.executor, state.config.hf
    assert store is not None and executor is not None  # noqa: S101
    assert state.code_id is not None and state.lake is not None  # noqa: S101
    # The smallest match of each provider and unit form is staged first: it is the first canary when it gets a job.
    canaries = sorted(first_canaries(needing, state.match_rows).values())
    order = [*canaries, *(match_key for match_key in needing if match_key not in canaries)]
    stage = Stage(
        cat.conn,
        store,
        listing,
        closure,
        entry=state.entry,
        code_id=state.code_id,
        archive=archive,
        plans={match_key: state.plans[match_key] for match_key in order},
        match_rows=state.match_rows,
        run_id=state.run_id,
        labels=labels(state.lake, state.run_id, state.step),
    )
    if storage_full(executor, hf, planned=stage.planned_bytes()):
        state.end_unavailable(NO_STORAGE)
        return
    if free_places(hf, state.active_jobs) < 1:
        state.end_unavailable(NO_PLACE)
        return

    state.stage = stage
    started = state.clock()
    deadline = started + hf.stage_seconds
    # The matches that are staged need the rest of this time for the run part and for their launches (spec D5, D7).
    last_start = started + STAGE_TIME_SHARE * (state.left() - JOB_TIMEOUT_FLOOR_SECONDS)

    def no_stop() -> bool:
        if state.control.should_stop():
            raise ComputeAbandoned("a stop request ended the opening of a fan-out")
        return True

    def in_time() -> bool:
        # After the last time for a launch (spec D5) an upload would only hold the local loop.
        return no_stop() and state.clock() < deadline and state.left() >= JOB_TIMEOUT_FLOOR_SECONDS

    no_stop()
    ready = stage.put_matches(order, start=lambda: state.clock() <= last_start, go_on=in_time)
    state.not_staged = set(order) - set(ready)
    if state.not_staged:
        state.tell(
            kinds.STAGE_LIMIT,
            f"the staging time ended: {len(state.not_staged)} of {len(order)} matches were not staged",
        )
    if not ready:
        state.stage_seconds = state.clock() - started
        if state.left() < JOB_TIMEOUT_FLOOR_SECONDS:
            state.end("no_time")
        return
    stage.put_run_part(ready, go_on=no_stop)
    state.stage_seconds = state.clock() - started
    units = [unit for match_key in ready for unit in needing[match_key]]
    for in_job in with_room(units, max_jobs=hf.max_jobs, room=lambda: _room(state)):
        no_stop()
        state.launch(in_job)


def _room(state: FanoutState) -> int:
    """How many jobs the opening can launch now: the free places of the account by a new count of its active jobs
    (spec D14), or 0 when the budget leaves less than the shortest `timeout` of a job (spec D5). With 0 the fan-out
    launches nothing more, and it has the end state of the cause."""
    executor = state.executor
    assert executor is not None  # noqa: S101
    if state.left() < JOB_TIMEOUT_FLOOR_SECONDS:
        state.end("no_time")
        return 0
    room = free_jobs(executor, state.config.hf)
    if room < 1:
        state.end_unavailable(NO_PLACE)
        return 0
    return room
