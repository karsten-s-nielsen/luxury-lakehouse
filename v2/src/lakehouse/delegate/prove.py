"""`lakehouse delegate prove` (delegation spec D19; plan Task 12): compute chosen matches in jobs, and compare the
joined rows with the rows that the lake holds, by the rule of spec D9. It is the acceptance tool of spec §5.3.

It holds the run lease (`delegate.command`) and changes no table of the lake: its working catalog is never published.
Its uploads and its launches are those of an opening (`delegate.stage`, `delegate.account`). Its jobs write under the
folder of the proof (`layout.proof_prefix`), which no fan-out reads, and it takes no stored result. At its end it
cancels each of its jobs that has not ended, waits for their ends, and deletes its folder and its run parts. The stored
parts that it uploaded stay: the next fan-out uses them.

The CLI imports this module at the call of the command: a command that does not delegate loads no code of the fan-out.
"""

from __future__ import annotations

import dataclasses
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final, Literal

import pyarrow as pa

from lakehouse.catalog.working import WorkingCatalog
from lakehouse.clock import utc_now
from lakehouse.compute import input_key as ik
from lakehouse.compute.backend import CPU_MODEL_CELL_ROWS, CPU_MODEL_CELL_TOLERANCE, CPU_MODEL_TOLERANCE
from lakehouse.compute.control import UNBOUNDED
from lakehouse.compute.registry import DEFAULT_COMPUTE_STEPS
from lakehouse.delegate import kinds
from lakehouse.delegate.account import NO_PLACE, NO_STORAGE, free_jobs, storage_full, with_room
from lakehouse.delegate.archive import code_archive
from lakehouse.delegate.bundle import STORED_READS, query_table, view_closure
from lakehouse.delegate.clean import blocked
from lakehouse.delegate.command import held, line, not_ended, outage_text, telling_patience
from lakehouse.delegate.compare import compare_joined, same_order
from lakehouse.delegate.identity import WrongLake, claim
from lakehouse.delegate.jobs import LAKE_LABEL, STEP_LABEL, Job
from lakehouse.delegate.layout import RESULT_ROOT, proof_prefix, result_under, results_prefix, step_slug
from lakehouse.delegate.limits import POLL_SECONDS
from lakehouse.delegate.open import Ports, hf_ports
from lakehouse.delegate.patience import Patience, patient_ports
from lakehouse.delegate.plan import match_rows, match_units, period_facts, plan_step, unit_form
from lakehouse.delegate.ports import NotPrivate, PortUnavailable, StoredObject, private_ports
from lakehouse.delegate.results import (
    NO_RESULT,
    Refused,
    ResultManifest,
    UnitResult,
    by_match,
    found_manifest,
    joined_rows,
    read_manifest,
    read_refusal,
    refusal_path,
    with_rows,
)
from lakehouse.delegate.stage import Stage
from lakehouse.delegate.steps import entry_for

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb

    from lakehouse.compute.base import GroupMember
    from lakehouse.config.model import DelegateConfig, Settings
    from lakehouse.delegate.plan import MatchPlan, PeriodFacts, StepPlan, Unit
    from lakehouse.delegate.ports import Executor, StagingStore
    from lakehouse.delegate.steps import StepEntry
    from lakehouse.storage.base import Storage

__all__ = ["PROOF_LABEL", "ProofStore", "lake_rows", "prove"]

#: The label of a job of a proof: the id of the proof. A job of a fan-out has the label `run` in its place, so the
#: cleaning of a fan-out, which cancels the jobs of an earlier run, leaves the job of a proof.
PROOF_LABEL: Final = "proof"

#: The results of a card of a match: what a proof says for each.
_EQUAL: Final = "equal"
_DIFFERENT: Final = "different"
_REFUSED: Final = "refused"
_NOT_PROVEN: Final = "not_proven"
_NOT_CURRENT: Final = "not_current"
_RESULTS: Final = (_EQUAL, _DIFFERENT, _REFUSED, _NOT_PROVEN, _NOT_CURRENT)
#: The attempt of each unit of a proof: a proof launches a unit once.
_ATTEMPT: Final = 1


class ProofStore:
    """The results of a proof behind the paths of a fan-out: a path under `RESULT_ROOT` is the path with the same
    names under the folder of the proof. So the result functions (`delegate.results`) read a proof as they read a
    fan-out, and they can read no result of a fan-out."""

    def __init__(self, store: StagingStore, root: str) -> None:
        self._store = store
        self._root = root

    def list(self, prefix: str) -> Sequence[StoredObject]:
        found = self._store.list(result_under(self._root, prefix))
        return [StoredObject(RESULT_ROOT + item.path[len(self._root) :], item.size) for item in found]

    def read(self, path: str) -> bytes:
        return self._store.read(result_under(self._root, path))

    def manifest(self, path: str) -> ResultManifest | None:
        """The result manifest at the path, or None for bytes that are none and for an object that is gone."""
        try:
            return read_manifest(self, path)
        except (ValueError, FileNotFoundError):
            return None


class _Facts:
    """The facts of spec D6 for the matches of a proof, with one read for a match: the two steps use the same facts."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self._found: dict[tuple[int, tuple[int, ...]], tuple[PeriodFacts, ...]] = {}

    def of(self, plan: MatchPlan) -> tuple[PeriodFacts, ...]:
        place = (plan.match_key, plan.record_keys)  # what the read of the facts takes from a plan, with its provider
        if place not in self._found:
            self._found[place] = period_facts(self._conn, plan)
        return self._found[place]


@dataclass
class _Proof:
    """One proof, from its plan to its end."""

    conn: duckdb.DuckDBPyConnection
    storage: Storage
    config: DelegateConfig
    out: Callable[[str], None]
    clock: Callable[[], float]
    sleep: Callable[[float], None]
    proof_id: str
    run_id: str
    ports: Ports
    facts: _Facts
    strict: bool  # the caller named each match: a card of one that is not current fails the proof
    patience: Patience
    executor: Executor = field(init=False)  # the two ports: `_run_proof` makes them, private and with patience
    store: StagingStore = field(init=False)
    lake: str = ""
    code_id: str = ""
    archive: bytes = b""
    jobs: list[Job] = field(default_factory=list[Job])
    lost_launch: bool = False  # a launch had no answer: its job can exist, and the proof has no id for it
    run_parts: list[str] = field(default_factory=list[str])
    counts: dict[str, int] = field(default_factory=lambda: dict.fromkeys(_RESULTS, 0))
    largest: float = 0.0
    orders: list[bool] = field(default_factory=list[bool])
    stopped: str | None = None
    left: list[str] = field(default_factory=list[str])  # what the end of the proof could not cancel or delete

    @property
    def root(self) -> str:
        return proof_prefix(self.proof_id)

    def tell(self, event: str, **facts: Any) -> None:
        line(self.out, event, **facts)

    def stop(self, kind: str, message: str) -> None:
        """End the proof with an error kind of spec D10. A proof that has stopped proves nothing more."""
        if self.stopped is None:
            self.stopped = kind
            self.tell("stopped", kind=kind, message=message)

    def card(self, told: Mapping[str, Any], result: str, **facts: Any) -> None:
        """Tell and count the result of one card of a match."""
        self.tell("card", **told, result=result, **facts)
        self.counts[result] += 1

    def not_current(self, step: str, match_key: int, cards: Sequence[str], reason: str) -> None:
        """Tell and count the cards of a match that the lake holds no current rows for."""
        self.tell(_NOT_CURRENT, step=step, match_key=match_key, cards=list(cards), reason=reason)
        self.counts[_NOT_CURRENT] += len(cards)


def _entries() -> list[StepEntry]:
    """The steps that the delegation serves, in the order of the registry."""
    return [entry for step in DEFAULT_COMPUTE_STEPS if (entry := entry_for(step)) is not None]


def _sample(facts: _Facts, plans: Mapping[int, MatchPlan], current: set[int]) -> set[int]:
    """The match with the fewest and the match with the most player rows of each provider (plan decision 20), from
    the matches of the provider that have a current card. A provider with no such match gives its two matches all
    the same: the proof then names them as not current."""
    by_provider: dict[str, list[tuple[int, int]]] = {}
    for match_key, plan in sorted(plans.items()):
        by_provider.setdefault(plan.provider, []).append((match_rows(facts.of(plan)), match_key))
    chosen: set[int] = set()
    for sized in by_provider.values():
        pool = [item for item in sized if item[1] in current] or sized
        chosen.update({min(pool)[1], max(pool)[1]})
    return chosen


def _chosen(facts: _Facts, found: Sequence[StepPlan], matches: Sequence[int] | Literal["sample", "all"]) -> set[int]:
    """The match keys of the proof. A key that no step has is an error of the caller: nothing is computed."""
    plans: dict[int, MatchPlan] = {}
    known: set[int] = set()
    current: set[int] = set()
    for step in found:
        known.update(step.no_plan)
        for plan in step.matches:
            plans.setdefault(plan.match_key, plan)
            if len(plan.stale) < len(step.entry.cards):
                current.add(plan.match_key)
    known.update(plans)
    if not known:
        raise ValueError("the lake has no match of a delegated step: there is nothing to prove")
    if matches == "all":
        return known
    if matches == "sample":
        return _sample(facts, plans, current)
    unknown = sorted(set(matches) - known)
    if unknown:
        keys = ", ".join(str(key) for key in unknown)
        raise ValueError(
            f"no delegated step has the match {keys}: `lakehouse delegate prove --match` takes a canonical match key"
        )
    return set(matches)


def _facts_line(item: PeriodFacts) -> dict[str, Any]:
    return {
        "period": item.period,
        "player_rows": item.player_rows,
        "teams": len(item.team_ids - {None}),
        "rows_without_team": None in item.team_ids,
        "ball_rows": item.ball_rows,
        "repeated_ball_frames": item.repeated_ball_frames,
        "keeper_teams": len(item.keeper_teams),
        "actions": item.actions,
    }


def _units(
    proof: _Proof, entry: StepEntry, found: StepPlan, chosen: set[int]
) -> tuple[dict[int, MatchPlan], dict[int, tuple[Unit, ...]]]:
    """The units of each chosen match of a step that the lake holds current rows for. A card that is not current has
    no reference in the lake, so the proof names it and does not compute it (plan decision 20)."""
    cards = tuple(card.step for card in entry.cards)
    step = entry.step
    for match_key in sorted(chosen.intersection(found.no_plan)):
        proof.not_current(step, match_key, cards, "no_plan")
    plans: dict[int, MatchPlan] = {}
    units: dict[int, tuple[Unit, ...]] = {}
    for plan in found.matches:
        if plan.match_key not in chosen:
            continue
        if plan.stale:
            proof.not_current(step, plan.match_key, plan.stale, "stale")
        current = tuple(card for card in cards if card not in plan.stale)
        if not current:
            continue
        facts = proof.facts.of(plan)
        of_match = match_units(entry, dataclasses.replace(plan, stale=current), facts)
        proof.tell(
            "match",
            step=step,
            match_key=plan.match_key,
            provider=plan.provider,
            form=unit_form(entry, plan.provider, facts),
            units=[unit.name for unit in of_match],
            player_rows=match_rows(facts),
            periods=[_facts_line(item) for item in facts],
        )
        if not of_match:
            proof.not_current(step, plan.match_key, current, "no_unit")
            continue
        plans[plan.match_key] = plan
        units[plan.match_key] = of_match
    return plans, units


@dataclass
class _Step:
    """The proof of one step: its matches, their units and what the store holds for them."""

    entry: StepEntry
    plans: Mapping[int, MatchPlan]
    units: Mapping[int, tuple[Unit, ...]]
    jobs: list[Job] = field(default_factory=list[Job])
    unit_jobs: dict[tuple[int, int | None], Job] = field(default_factory=dict[tuple[int, int | None], Job])


def _room(proof: _Proof) -> int:
    """How many jobs the account has room for, by a new count of its active jobs (spec D14). With none the proof
    stops: a proof launches each of its units, or it proves nothing."""
    room = free_jobs(proof.executor, proof.config.hf)
    if room < 1:
        proof.stop(kinds.UNAVAILABLE, NO_PLACE)
    return max(room, 0)


def _stage_and_launch(proof: _Proof, step: _Step) -> None:
    """The limits of spec D14, the uploads and the launches of one step, as an opening makes them. A proof has no
    staging budget: it uploads the stored part of each of its matches that the bucket does not hold."""
    conn, store, executor, hf, entry = proof.conn, proof.store, proof.executor, proof.config.hf, step.entry
    started = proof.clock()
    listing = store.list("")
    if blocked(listing, proof.code_id, entry.step):
        proof.tell("blocked", step=entry.step, note="the step is blocked for this release: the proof computes it")
    stage = Stage(
        conn,
        store,
        listing,
        view_closure(conn, STORED_READS),
        entry=entry,
        code_id=proof.code_id,
        archive=proof.archive,
        plans=step.plans,
        match_rows={match_key: match_rows(proof.facts.of(plan)) for match_key, plan in step.plans.items()},
        run_id=proof.run_id,
        labels={LAKE_LABEL: proof.lake, PROOF_LABEL: proof.proof_id, STEP_LABEL: step_slug(entry.step)},
        result_root=proof.root,
    )
    if storage_full(executor, hf, planned=stage.planned_bytes()):
        proof.stop(kinds.UNAVAILABLE, NO_STORAGE)
        return
    if _room(proof) < 1:
        return

    def go_on() -> bool:
        return True

    stage.put_matches(step.plans, start=go_on, go_on=go_on)
    proof.run_parts.append(stage.run_part)
    stage.put_run_part(step.plans, go_on=go_on)
    proof.tell(
        "staged",
        step=entry.step,
        matches=len(step.plans),
        uploaded_matches=len(stage.missing),
        uploaded_bytes=stage.uploaded,
        seconds=round(proof.clock() - started, 3),
    )
    units = [unit for of_match in step.units.values() for unit in of_match]
    for in_job in with_room(units, max_jobs=hf.max_jobs, room=lambda: _room(proof)):
        asked, file = stage.put_job(hf, in_job, lambda _unit: _ATTEMPT)
        try:
            job = Job(executor.launch(asked), asked, file, tuple(in_job))
        except PortUnavailable as exc:
            proof.lost_launch = exc.lost_launch
            raise
        proof.jobs.append(job)
        step.jobs.append(job)
        for unit in in_job:
            step.unit_jobs[unit.match_key, unit.period] = job
        proof.tell(
            "launched", step=entry.step, job_id=job.job_id, units=len(in_job), timeout_seconds=asked.timeout_seconds
        )


def _wait(proof: _Proof, step: _Step) -> None:
    """Wait for the end of each job of a step, with one state read for a job at each poll. The wait ends at the end
    of the last job or after `fanout_seconds`. A port that is down for `api_outage_seconds` raises."""
    deadline = proof.clock() + proof.config.hf.fanout_seconds
    while True:
        for job in step.jobs:
            if not job.seen_end:
                job.note(proof.executor.state(job.job_id))
        if all(job.seen_end for job in step.jobs) or proof.clock() >= deadline:
            return
        proof.sleep(POLL_SECONDS)


def _job_lines(proof: _Proof, step: _Step) -> None:
    for job in step.jobs:
        final = job.final
        proof.tell(
            "job",
            step=step.entry.step,
            job_id=job.job_id,
            units=len(job.units),
            end_class=job.end_class,
            queue_seconds=None if final is None else final.queue_seconds,
            run_seconds=None if final is None else final.run_seconds,
        )


def lake_rows(conn: duckdb.DuckDBPyConnection, card: GroupMember, match_key: int) -> pa.Table:
    """The rows of one card of one match in the lake, with the columns and the types of the card, in the order of
    the read."""
    columns = ", ".join(column.name for column in card.schema)
    sql = f"SELECT {columns} FROM lake.main.{card.output_table} WHERE canonical_match_key = ?"  # noqa: S608 - names
    return query_table(conn, sql, [match_key]).cast(card.schema)


def _why_no_result(step: _Step, unit: Unit) -> str:
    job = step.unit_jobs.get((unit.match_key, unit.period))
    if job is None:
        return "no_job"
    if not job.seen_end:
        return "wait_limit"
    return "unit_lost" if job.end_class == "completed" else f"job_failed: {job.end_class}"


def _unit_results(
    proof: _Proof,
    step: _Step,
    view: ProofStore,
    listed: Sequence[StoredObject],
    told: Mapping[str, Any],
    key: str,
    units: Sequence[Unit],
) -> list[UnitResult] | tuple[str, str]:
    """The result of each unit of a match for one card. When a unit gives none, the answer is the result of the card
    and its reason: the job refused the match, or the unit has no valid result."""
    name, match_key = str(told["card"]), int(told["match_key"])
    results: list[UnitResult] = []
    for unit in units:
        refusal = refusal_path(proof.code_id, name, match_key, key, unit.name, _ATTEMPT)
        if any(item.path == refusal for item in listed):
            try:
                reason = f"{read_refusal(view, refusal).reason}: the job refused the match"
            except (ValueError, FileNotFoundError):
                reason = "the job refused the match, and its refusal cannot be read"
            return _REFUSED, reason
        manifest = found_manifest(
            listed, view.manifest, code_id=proof.code_id, card=name, match_key=match_key, key=key, unit=unit.name
        )
        if manifest is None:
            return _NOT_PROVEN, _why_no_result(step, unit)
        proof.tell(
            "unit",
            **told,
            unit=unit.name,
            outcome=manifest.outcome,
            rows=manifest.rows,
            seconds=dict(manifest.seconds),
            peak_bytes=manifest.peak_bytes,
            cpu_model=manifest.cpu_model,
            job_id=manifest.job_id,
        )
        if manifest.outcome in NO_RESULT:
            error = f": {manifest.error_type}" if manifest.error_type else ""
            return _NOT_PROVEN, f"unit_{manifest.outcome}{error}"
        try:
            results.append(with_rows(view, UnitResult(unit, name, manifest, None)))
        except (ValueError, FileNotFoundError):
            return _NOT_PROVEN, "unit_lost: the rows file does not have the bytes of its manifest"
    return results


def _card(
    proof: _Proof,
    step: _Step,
    view: ProofStore,
    listed: Mapping[tuple[str, str], Sequence[StoredObject]],
    card: GroupMember,
) -> None:
    """Compare one card of each match of a step, and tell the result of each. `listed` is `results.by_match`."""
    name = card.step
    for match_key, plan in step.plans.items():
        units = [unit for unit in step.units[match_key] if name in unit.cards]
        if not units:
            continue
        key = plan.keys[name]
        told: dict[str, Any] = {"step": step.entry.step, "match_key": match_key, "card": name}
        found = _unit_results(proof, step, view, listed.get((name, str(match_key)), ()), told, key, units)
        if isinstance(found, tuple):
            result, reason = found
            proof.card(told, result, reason=reason)
        else:
            _compare(proof, told, card, found)


def _compare(proof: _Proof, told: Mapping[str, Any], card: GroupMember, results: Sequence[UnitResult]) -> None:
    """The rule of spec D9 for one card of one match, with the rows of the lake as the local side."""
    local = lake_rows(proof.conn, card, int(told["match_key"]))
    try:
        joined = joined_rows(results, card.schema)
    except Refused as exc:
        proof.card(told, _REFUSED, reason=str(exc))
        return
    found = compare_joined(local, joined, card.schema, origin="the lake holds")
    if found.passed and not found.covers:
        proof.card(told, _NOT_PROVEN, reason="the lake and the units have no row to compare")
        return
    proof.largest = max(proof.largest, found.largest_difference)
    facts = {
        "rows": local.num_rows,
        "largest_difference": found.largest_difference,
        "cell_rows": found.cell_rows,
    }
    if not found.passed:
        proof.card(told, _DIFFERENT, **facts, reason=found.reason)
        return
    assert isinstance(joined, pa.Table)  # noqa: S101 - rows that passed are rows on both sides
    order = same_order(local, joined, card.schema)
    proof.orders.append(order)
    proof.card(told, _EQUAL, **facts, row_order_equal=order, reason="")


def _prove_step(proof: _Proof, entry: StepEntry, found: StepPlan, chosen: set[int]) -> None:
    plans, units = _units(proof, entry, found, chosen)
    if not plans:
        return
    step = _Step(entry, plans, units)
    _stage_and_launch(proof, step)
    if proof.stopped is not None or not step.jobs:
        return
    _wait(proof, step)
    view = ProofStore(proof.store, proof.root)
    # The listing comes after the state reads, so it is newer than each end that they saw.
    listed = by_match(view.list(results_prefix(proof.code_id)), proof.code_id)
    _job_lines(proof, step)
    for card in entry.cards:
        _card(proof, step, view, listed, card)


def _lost_jobs(proof: _Proof) -> list[str]:
    """The active jobs of the proof that it has no id for: the job of a launch with no answer. When none is there, or
    when the port gives no list, the proof tells that such a job can still start."""
    known = {job.job_id for job in proof.jobs}
    why = "no job of it is active now"
    try:
        found = [
            state.job_id
            for state in proof.executor.active()
            if state.labels.get(PROOF_LABEL) == proof.proof_id and state.job_id not in known
        ]
    except PortUnavailable as exc:
        found, why = list[str](), str(exc)
    if not found:
        proof.left.append(f"a launch had no answer ({why}): its job can still start and write into {proof.root}")
    return found


def _clean_up(proof: _Proof) -> None:
    """The end of a proof: cancel each job that has not ended, wait for their ends, then delete the folder of the
    proof and its run parts. What stays is told, and it fails the proof: the folder holds rows of the lake. A job
    whose end was not seen is told too, because it can still write into the folder. The job of a launch with no
    answer is one of them. A proof that launched no job has no folder, and one that staged nothing reads no path of
    the bucket here."""
    left = proof.left
    cancelled: list[str] = []
    down: PortUnavailable | None = None  # a cancel failed with the patience spent: the port is down for each job
    running = [job.job_id for job in proof.jobs if not job.seen_end]
    for job_id in (*running, *(_lost_jobs(proof) if proof.lost_launch else ())):
        failure = down
        if failure is None:
            try:
                proof.executor.cancel(job_id)
                cancelled.append(job_id)
                continue
            except PortUnavailable as exc:
                failure = exc
                down = exc if proof.patience.spent else None
        left.append(f"the job {job_id} is not cancelled ({failure})")
    if cancelled:  # a proof whose ports cannot be made has no executor, and no job
        left += not_ended(proof.executor, cancelled, patience=proof.patience, clock=proof.clock, sleep=proof.sleep)
    for prefix in (*((proof.root,) if proof.jobs or proof.lost_launch else ()), *proof.run_parts):
        try:
            paths = [item.path for item in proof.store.list(prefix)]
            if paths:
                proof.store.delete(paths)
                stay = len(proof.store.list(prefix))
                if stay:
                    left.append(f"the folder {prefix} still has {stay} object{'' if stay == 1 else 's'}")
        except PortUnavailable as exc:
            left.append(f"the folder {prefix} is not deleted ({exc})")
    if left:
        proof.tell("left", what=left)


def _run_proof(proof: _Proof, entries: Sequence[StepEntry], found: Sequence[StepPlan], chosen: set[int]) -> None:
    """The proof of each step, after the checks of the bucket that an opening makes (spec D13)."""
    proof.executor, proof.store = patient_ports(*private_ports(*proof.ports()), proof.patience)
    proof.lake = claim(proof.store, proof.storage)
    proof.archive, proof.code_id = code_archive()
    proof.tell("opened", lake=proof.lake, code_id=proof.code_id)
    for entry, step_plan in zip(entries, found, strict=True):
        if proof.stopped is not None:
            return
        _prove_step(proof, entry, step_plan, chosen)


def _result(counts: Mapping[str, int], *, stopped: bool, strict: bool) -> str:
    """The result of a proof from the number of cards with each result. `stopped`: the proof ended with an error
    kind, so it did not see each card. A difference and a refusal come before a card with no result. A proof with no
    equal card proved nothing. With `strict` (the caller named each match) a card that is not current fails the
    proof; a proof of the sample or of all matches takes the lake as it is, and names the card."""
    if stopped:
        return "stopped"
    if counts[_DIFFERENT] or counts[_REFUSED]:
        return _DIFFERENT
    if counts[_NOT_PROVEN] or not counts[_EQUAL] or (strict and counts[_NOT_CURRENT]):
        return "incomplete"
    return _EQUAL


def _summary(proof: _Proof, started: float) -> int:
    counts = proof.counts
    result = _result(counts, stopped=proof.stopped is not None, strict=proof.strict)
    proof.tell(
        "summary",
        proof=proof.proof_id,
        result=result,
        cards=dict(counts),
        largest_difference=proof.largest,
        row_order_equal=all(proof.orders) if proof.orders else None,
        jobs=len(proof.jobs),
        left=len(proof.left),
        seconds=round(proof.clock() - started, 3),
    )
    return 0 if result == _EQUAL and not proof.left else 1


def prove(
    storage: Storage,
    settings: Settings,
    config: DelegateConfig,
    *,
    matches: Sequence[int] | Literal["sample", "all"],
    env: Mapping[str, str],
    work_dir: Path,
    out: Callable[[str], None],
    ports: Ports | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """`lakehouse delegate prove`: 0 when each card of each chosen match has rows in the lake and the rows of the jobs
    equal them by the rule of spec D9, and the end of the proof left nothing in the bucket; else 1. `config` is the
    `delegate` block of the proof: the command saves no setting. `ports` makes the executor and the staging store;
    with None they are the HF forms. A run that holds the lease is a `ConflictError`, before any call of a port. A
    match key that no step has is a `ValueError`, before any call of a port too."""
    with held(storage, "prove") as (lease, run_id):
        cat = WorkingCatalog.open(storage, settings, lease, work_dir=work_dir, env=env, clock=utc_now)
        try:
            started = clock()
            entries = _entries()
            # The plan of a large lake takes minutes, and the next line comes after it.
            line(out, "planning", message="the inputs of every match of the lake are hashed: this can take minutes")
            # A fan-out keeps the hashes of its step, and a proof those of each step, until its end (spec D16). It holds
            # the lease and writes no table, so no table of a kept read changes in that time.
            with ik.kept_hashes([read for entry in entries for read in entry.kept_reads]):
                found = [plan_step(cat, entry, control=UNBOUNDED, sleep=sleep) for entry in entries]
                facts = _Facts(cat.conn)
                chosen = _chosen(facts, found, matches)
                proof = _Proof(
                    conn=cat.conn,
                    storage=storage,
                    config=config,
                    out=out,
                    clock=clock,
                    sleep=sleep,
                    proof_id=run_id.removeprefix("prove-"),
                    run_id=run_id,
                    ports=ports if ports is not None else hf_ports(config.hf, env),
                    facts=facts,
                    strict=not isinstance(matches, str),
                    patience=telling_patience(out, config.hf.api_outage_seconds, clock=clock, sleep=sleep),
                )
                proof.tell(
                    "proof",
                    proof=proof.proof_id,
                    bucket=config.hf.bucket_id,
                    matches=sorted(chosen),
                    tolerance=CPU_MODEL_TOLERANCE,
                    cell_tolerance=CPU_MODEL_CELL_TOLERANCE,
                    cell_rows=CPU_MODEL_CELL_ROWS,
                )
                try:
                    _run_proof(proof, entries, found, chosen)
                except NotPrivate as exc:
                    proof.stop(kinds.NOT_PRIVATE, str(exc))
                except WrongLake as exc:
                    proof.stop(kinds.WRONG_LAKE, str(exc))
                except PortUnavailable as exc:
                    proof.stop(kinds.UNAVAILABLE, outage_text(exc, proof.patience))
                finally:
                    _clean_up(proof)
                return _summary(proof, started)
        finally:
            cat.close()
