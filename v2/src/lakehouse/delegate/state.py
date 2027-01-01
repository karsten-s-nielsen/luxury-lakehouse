"""The state of one fan-out: what its opening found and did, and what its answers go on from (delegation spec D5,
D13 to D17).

The opening (`opening.py`) fills the state, and the fan-out object (`fanout.py`) answers the loop from it. The state
also holds the acts that both need: a launch of a job, the records of the jobs, the row of the fan-out, and the
clean-up of an opening that raises (plan decision 33).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Collection, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from lakehouse.catalog.interrupted import repeat_interrupted
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.delegate import kinds
from lakehouse.delegate.clean import block
from lakehouse.delegate.jobs import Job, ended_row, launched_with_no_end
from lakehouse.delegate.limits import CLEAN_UP_SECONDS, POLL_SECONDS
from lakehouse.delegate.plan import MatchPlan, Unit
from lakehouse.delegate.ports import NotPrivate, PortUnavailable, StoredObject
from lakehouse.delegate.records import Difference, FanoutRow, FanoutSpan, JobRow, end_state, record_jobs
from lakehouse.delegate.results import ResultManifest, by_match, found_manifest, next_attempt, read_manifest
from lakehouse.logging import get_logger

if TYPE_CHECKING:
    from lakehouse.compute.base import ErrorSink
    from lakehouse.compute.control import ComputeControl
    from lakehouse.config.model import DelegateConfig
    from lakehouse.delegate.plan import StepPlan
    from lakehouse.delegate.ports import Executor, StagingStore
    from lakehouse.delegate.stage import Stage
    from lakehouse.delegate.steps import StepEntry

__all__ = ["FanoutState", "budget_seconds"]

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run


def budget_seconds(config: DelegateConfig, control: ComputeControl) -> float:
    """The budget of a fan-out that opens now (spec D15): the time to the soft deadline of its layer multiplied by
    `layer_time_share`, at most `fanout_seconds`, and `fanout_seconds` with no soft deadline."""
    most = float(config.hf.fanout_seconds)
    if control.soft_deadline is None:
        return most
    left = (control.soft_deadline - control.now()).total_seconds()
    return max(0.0, min(most, left * config.hf.layer_time_share))


@dataclass
class FanoutState:
    """One fan-out, from its opening to its close."""

    entry: StepEntry
    run_id: str
    config: DelegateConfig
    control: ComputeControl
    error: ErrorSink
    clock: Callable[[], float]
    sleep: Callable[[float], None]
    record_now: Callable[[], None]
    opened: float  # the clock at the opening: the budget counts from here
    budget: float
    span: FanoutSpan
    #: The jobs whose `ended` row this run has made. The fan-outs of one run share the set, so a job has one row.
    ended_jobs: set[str] = field(default_factory=set[str])
    memo: ExitStack = field(default_factory=ExitStack)  # the block of the kept hashes (spec D16)
    states: set[str] = field(default_factory=set[str])  # each end state that applies (`records.END_STATES`)
    dead: bool = False  # every ask is "not mine", with no read of a port
    executor: Executor | None = None
    store: StagingStore | None = None
    lake: str | None = None
    code_id: str | None = None
    step_plan: StepPlan | None = None
    plans: dict[int, MatchPlan] = field(default_factory=dict[int, MatchPlan])  # the matches with a plan
    no_plan: set[int] = field(default_factory=set[int])
    units: dict[int, tuple[Unit, ...]] = field(default_factory=dict[int, tuple[Unit, ...]])  # of the stale matches
    match_rows: dict[int, int] = field(default_factory=dict[int, int])  # the player rows of a whole match
    not_staged: set[int] = field(default_factory=set[int])  # the staging time ended before the match
    jobs: list[Job] = field(default_factory=list[Job])
    #: The newest job of each unit, by its match key and its period.
    unit_jobs: dict[tuple[int, int | None], Job] = field(default_factory=dict[tuple[int, int | None], Job])
    #: Why a unit has no result after the end of its job: `unit_lost` or `job_failed`.
    failed_units: dict[tuple[int, int | None], str] = field(default_factory=dict[tuple[int, int | None], str])
    #: The unit results whose rows file does not have the bytes of its manifest: the match, the period, the card.
    lost_cells: set[tuple[int, int | None, str]] = field(default_factory=set[tuple[int, int | None, str]])
    #: The first canary of each provider and unit form (spec D9), by the provider and the form.
    canaries: dict[tuple[str, str], int] = field(default_factory=dict[tuple[str, str], int])
    wait_limited: set[int] = field(default_factory=set[int])  # the matches whose ask ended with the budget
    polled: float = 0.0  # the clock at the newest poll, also at one that failed
    poll_failed: bool = False  # the newest poll did not get each of its answers
    poll_seconds: float = POLL_SECONDS  # the wait between two polls: a rate-limit answer doubles it (spec D14)
    outage_since: float | None = None  # the clock at the first failed call of an outage that goes on
    unreachable: bool = False  # the newest work with a port got no answer: the close reads nothing more
    stage: Stage | None = None  # None: the opening has staged nothing
    active_jobs: int = 0  # of the account at the opening, without the cancelled jobs of earlier runs
    job_matches: int = 0
    served_matches: int = 0
    compared_matches: int = 0
    local_matches: int = 0
    plan_seconds: float = 0.0
    stage_seconds: float = 0.0
    wait_seconds: float = 0.0
    differences: list[Difference] = field(default_factory=list[Difference])
    # The listed results under the present code id, by card and match key, and each manifest that was read.
    _results: dict[tuple[str, str], list[StoredObject]] = field(
        default_factory=dict[tuple[str, str], list[StoredObject]]
    )
    _manifests: dict[str, ResultManifest | None] = field(default_factory=dict[str, ResultManifest | None])

    @classmethod
    def start(
        cls,
        entry: StepEntry,
        *,
        run_id: str,
        config: DelegateConfig,
        control: ComputeControl,
        error: ErrorSink,
        clock: Callable[[], float],
        sleep: Callable[[float], None],
        record_now: Callable[[], None],
        ended_jobs: set[str],
    ) -> FanoutState:
        """The state of a fan-out that opens now. Its span is open after the call: the caller must end it.
        `ended_jobs` is the set of its run: the fan-out adds each job whose `ended` row it makes."""
        opened = clock()
        budget = budget_seconds(config, control)
        span = FanoutSpan(entry.step)  # the last step that can fail: nothing is open when this call raises
        return cls(entry, run_id, config, control, error, clock, sleep, record_now, opened, budget, span, ended_jobs)

    # --- the time and the kinds -------------------------------------------------------------------------------------

    @property
    def step(self) -> str:
        return self.entry.step

    def left(self) -> float:
        """The seconds of the budget that are left."""
        return self.budget - (self.clock() - self.opened)

    def tell(self, kind: str, text: str) -> None:
        """Record one failure of this fan-out (spec D10)."""
        kinds.tell(self.error, self.step, kind, text)

    def end(self, state: str, kind: str | None = None, text: str = "", *, dead: bool = False) -> None:
        """Give the fan-out an end state, and record `kind` with it. A dead fan-out answers "not mine" to each ask."""
        self.states.add(state)
        self.dead = self.dead or dead
        if kind is not None:
            self.tell(kind, text)

    def end_unavailable(self, text: str, *, dead: bool = False) -> None:
        """A port cannot be used, or the account has no room for a job (spec D10, D14). The fan-out launches nothing
        more (`waits` reads the end state). One that is not dead goes on with the results and the jobs that it has."""
        self.end("unavailable", kinds.UNAVAILABLE, text, dead=dead)

    def end_not_private(self, exc: NotPrivate) -> None:
        """The bucket is not private (spec D13). It can be public now, so the jobs get no further time to write into
        it."""
        self.end("not_private", kinds.NOT_PRIVATE, str(exc), dead=True)
        self.cancel_jobs()

    def answered(self) -> None:
        """Work that can read a port had each of its answers. That ends an outage, but not after a poll that failed:
        such work can have asked no port at all."""
        if not self.poll_failed:
            self.outage_since, self.unreachable = None, False

    # --- the results in the listing ---------------------------------------------------------------------------------

    def set_listing(self, listing: Sequence[StoredObject]) -> None:
        """Take a new listing of the results."""
        self._results = {} if self.code_id is None else by_match(listing, self.code_id)

    def result_objects(self, card: str, match_key: int) -> Sequence[StoredObject]:
        """The listed objects of the results of one card of one match under the present code id."""
        return self._results.get((card, str(match_key)), ())

    def manifest(self, unit: Unit, card: str) -> ResultManifest | None:
        """The manifest of the valid result of a unit for a card, by the list part of "done" (spec D15), or None."""
        store, manifests = self.store, self._manifests
        if store is None or self.code_id is None:
            return None

        def read(path: str) -> ResultManifest | None:
            if path not in manifests:
                try:
                    manifests[path] = read_manifest(store, path)
                except (ValueError, FileNotFoundError) as exc:
                    # Bytes that are no manifest of this result, or an object that is gone: the unit has no result.
                    manifests[path] = None
                    _log.warning(
                        "a result manifest cannot be used",
                        extra={"step": self.step, "match_key": unit.match_key, "kind": type(exc).__name__},
                    )
            return manifests[path]

        return found_manifest(
            self.result_objects(card, unit.match_key),
            read,
            code_id=self.code_id,
            card=card,
            match_key=unit.match_key,
            key=self.plans[unit.match_key].keys[card],
            unit=unit.name,
        )

    def missing(self, unit: Unit) -> tuple[str, ...]:
        """The cards of a unit that have no valid result."""
        return tuple(card for card in unit.cards if self.manifest(unit, card) is None)

    # --- the jobs ---------------------------------------------------------------------------------------------------

    def launch(self, units: Sequence[Unit], *, max_workers: int | None = None) -> Job:
        """Write the job file of `units` and launch its job. Each unit gets the next attempt that its cards have in
        the listing."""
        executor, stage, code_id = self.executor, self.stage, self.code_id
        if executor is None or stage is None or code_id is None:
            raise ValueError("a launch needs the executor and the staging of the fan-out")

        def attempt(unit: Unit) -> int:
            match_key, keys = unit.match_key, self.plans[unit.match_key].keys
            return max(
                next_attempt(
                    self.result_objects(card, match_key),
                    code_id=code_id,
                    card=card,
                    match_key=match_key,
                    key=keys[card],
                    unit=unit.name,
                )
                for card in unit.cards
            )

        asked, file = stage.put_job(self.config.hf, units, attempt, max_workers=max_workers)
        job = Job(executor.launch(asked), asked, file, tuple(units))
        self.jobs.append(job)
        for unit in units:
            self.unit_jobs[unit.match_key, unit.period] = job
            self.failed_units.pop((unit.match_key, unit.period), None)
        return job

    def _launched_rows(self) -> bool:
        """Make the jobs span of the `launched` rows that no span holds yet. True when it made one."""
        new = [job for job in self.jobs if not job.launch_recorded]
        if not new:
            return False
        record_jobs(self.step, [job.launched_row(self.run_id) for job in new])
        for job in new:
            job.launch_recorded = True
        return True

    def record_launches(self) -> None:
        """Record each new launch at once (plan decision 32): the jobs span, then `record_now`, which stores it."""
        if self._launched_rows():
            self.record_now()

    def record_ends(self, *, guarded: bool = False) -> None:
        """Make the jobs span of the `ended` rows of the jobs that have ended and have no such row yet (spec D17).
        A job whose end the fan-out has not seen gets one state read first.

        A port that cannot be used is logged, and it is the last read: the other rows come from a later opening. So
        does each row that is not read in `CLEAN_UP_SECONDS`. The close of a fan-out thus has one time limit for any
        number of jobs (spec D15). With `guarded`, every other failure of a read is logged too, and the next job is
        read (plan decision 33)."""
        if self.executor is None:
            return
        started = self.clock()
        rows: list[tuple[Job, JobRow]] = []
        for job in self.jobs:
            if job.end_recorded:
                continue
            if not job.seen_end:
                if self.unreachable or self.clock() - started >= CLEAN_UP_SECONDS:
                    continue
                try:
                    job.note(self.executor.state(job.job_id))
                except PortUnavailable as exc:
                    self._failed_step("a state read", exc)
                    self.unreachable = True
                    continue
                except Exception as exc:  # a clean-up step goes on after a failed read
                    if not guarded:
                        raise
                    self._failed_step("a state read", exc)
                    continue
            row = job.ended_row(self.run_id)
            if row is not None:
                rows.append((job, row))
        record_jobs(self.step, [row for _job, row in rows])
        for job, _row in rows:
            job.end_recorded = True
            self.ended_jobs.add(job.job_id)

    def record_earlier_ends(self, conn: Any) -> None:
        """Make the `ended` row of each job that the lake knows as launched and not as ended, and whose final state
        the executor gives now (spec D17, plan Task 10): a job of an earlier run, or of an earlier fan-out of this
        run. A job that the executor does not know any more has the end class `unknown`.

        This is bookkeeping, so a port that cannot be used ends it with a log line: the next opening reads the jobs
        again. The read of the lake repeats an interrupted file open, as the reads of the plan do."""
        if self.executor is None:
            return

        def told(tries: int, text: str) -> None:
            _log.warning(
                "the read of the launched jobs was repeated", extra={"step": self.step, "tries": tries, "kind": text}
            )

        known = repeat_interrupted(lambda: launched_with_no_end(conn), told=told, sleep=self.sleep)
        own = {job.job_id for job in self.jobs}
        rows: list[JobRow] = []
        for job in known:
            if job.job_id in self.ended_jobs or job.job_id in own:
                continue
            try:
                found = self.executor.state(job.job_id)
            except PortUnavailable as exc:
                self._failed_step("a state read", exc)
                break
            row = ended_row(
                job.job_id,
                found,
                launched_run_id=job.launched_run_id,
                step=job.step,
                flavor=job.flavor,
                timeout_seconds=job.timeout_seconds,
            )
            if row is not None:
                rows.append(row)
        record_jobs(self.step, rows)
        self.ended_jobs.update(row.job_id for row in rows)

    def cancel_jobs(self) -> None:
        """One cancel for each job of the fan-out that has not ended, once. A cancel that fails is logged, and the
        next job gets its cancel. No cancel starts after `CLEAN_UP_SECONDS` (spec D15): the opening of the next run
        cancels each job that still runs."""
        if self.executor is None:
            return
        started = self.clock()
        waiting = [job for job in self.jobs if not job.seen_end and not job.cancel_sent]
        for number, job in enumerate(waiting):
            if self.clock() - started >= CLEAN_UP_SECONDS:
                _log.warning(
                    "the time for the cancels of a fan-out ended",
                    extra={"step": self.step, "jobs": len(waiting) - number},
                )
                return
            job.cancel_sent = True
            self._guarded("a cancel", lambda job_id=job.job_id: self._cancel(job_id))

    def _cancel(self, job_id: str) -> None:
        assert self.executor is not None  # noqa: S101
        try:
            self.executor.cancel(job_id)
        except PortUnavailable:
            self.unreachable = True
            raise

    def stop(self) -> None:
        """A stop request came (spec D15): the fan-out ends and cancels its jobs."""
        self.end("stopped", dead=True)
        self.cancel_jobs()

    def end_blocked(self, state: str, kind: str, text: str) -> None:
        """A mismatch or a refusal (spec D9, D10): record the kind, end the fan-out, cancel its jobs, and block the
        step for the present code id. The block object is written before the results of the step are deleted."""
        self.end(state, kind, text, dead=True)
        self.cancel_jobs()
        if self.store is None or self.code_id is None:
            return
        try:
            block(self.store, self.code_id, self.step, [card.step for card in self.entry.cards])
        except PortUnavailable as exc:
            # The step is not blocked then: the next run starts its jobs again, and it finds the same error.
            self.tell(kinds.UNAVAILABLE, str(exc))
        except NotPrivate as exc:
            self.end_not_private(exc)

    # --- the row and the clean-up -----------------------------------------------------------------------------------

    def row(self, *, also: Collection[str] = ()) -> FanoutRow:
        """The row of the fan-out as it is now. `also` names end states that apply beside those of the state."""
        in_jobs = {(unit.match_key, unit.period) for job in self.jobs for unit in job.units}
        return FanoutRow(
            code_id=self.code_id,
            budget_seconds=self.budget,
            stale_matches=sum(1 for plan in self.plans.values() if plan.stale),
            job_matches=self.job_matches,
            units=len(in_jobs),
            jobs=len(self.jobs),
            served_matches=self.served_matches,
            compared_matches=self.compared_matches,
            local_matches=self.local_matches,
            no_plan_matches=len(self.no_plan),
            plan_seconds=self.plan_seconds,
            stage_seconds=self.stage_seconds,
            wait_seconds=self.wait_seconds,
            uploaded_bytes=0 if self.stage is None else self.stage.uploaded,
            differences=tuple(self.differences),
            end_state=end_state({*self.states, *also}),
        )

    def _failed_step(self, what: str, exc: BaseException) -> None:
        _log.warning(
            "a clean-up step of a fan-out failed", extra={"step": self.step, "what": what, "kind": type(exc).__name__}
        )

    def _guarded(self, what: str, action: Callable[[], object]) -> None:
        """One clean-up step. Its failure is logged with the class name, and the next step runs."""
        try:
            action()
        except Exception as exc:  # noqa: BLE001 - a clean-up step that fails stops no other step (plan decision 33)
            self._failed_step(what, exc)

    def abandon(self, exc: BaseException) -> None:
        """The clean-up of an opening that raises (plan decision 33). After it nothing is open: each launched job
        has one cancel, the spans hold the rows of the jobs and the row of the fan-out, and the memo block is left.
        The caller then lets `exc` go on."""
        stopped = isinstance(exc, ComputeAbandoned)
        state = "stopped" if stopped else "failed"
        self._guarded("the launched rows", self._launched_rows)
        self.cancel_jobs()
        self._guarded("the ended rows", lambda: self.record_ends(guarded=True))
        self._guarded(
            "the fan-out span",
            lambda: self.span.end(self.row(also=(state,)), error_type=None if stopped else type(exc).__name__),
        )
        self._guarded("the memo block", self.memo.close)


def with_cards(unit: Unit, cards: tuple[str, ...]) -> Unit:
    """The unit with other cards: a job computes only the cards of a unit that have no valid result."""
    return dataclasses.replace(unit, cards=cards)
