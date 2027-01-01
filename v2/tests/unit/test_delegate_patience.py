"""The patience of a proof with its ports (delegation spec D14, D19; implementation review round 1, DEL-IMPL-04).

The breaks these catch: one answer 429 that stops a proof of hours and deletes the results of its jobs; a launch with
no clear answer that is made again, so two jobs compute the same units; and a proof that waits ten minutes for each
call of an API that is down.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from delegatekit import FakeTime, FolderStore, ScriptedExecutor

from lakehouse.delegate.patience import Patience, patient_ports
from lakehouse.delegate.ports import (
    ACCOUNT_CAP,
    NO_ANSWER,
    RATE_LIMIT,
    STORAGE_LIMIT,
    TOKEN,
    JobRequest,
    PortUnavailable,
)

LIMIT = 600
REQUEST = JobRequest(
    job_file="in/fanouts/run-1/line_breaking/jobs/1.json",
    code_id="c" * 64,
    flavor="cpu-upgrade",
    timeout_seconds=1200,
    scheduling_timeout_seconds=600,
    labels={},
)


def _patience(time: FakeTime) -> tuple[Patience, list[tuple[str, float]]]:
    told: list[tuple[str, float]] = []
    patience = Patience(LIMIT, clock=time.clock, sleep=time.sleep, told=lambda exc, wait: told.append((str(exc), wait)))
    return patience, told


def _failing(*errors: PortUnavailable) -> Callable[[], str]:
    """A call that raises each of `errors` in turn, and then gives its answer."""
    left = list(errors)

    def call() -> str:
        if left:
            raise left.pop(0)
        return "the answer"

    return call


@pytest.mark.parametrize(
    ("cause", "phase", "passing"),
    [
        (RATE_LIMIT, "list", True),
        (RATE_LIMIT, "launch", True),  # a clear refusal: the Hub made no job
        (NO_ANSWER, "read", True),
        (NO_ANSWER, "launch", False),  # the job can still come
        (TOKEN, "list", False),
        (STORAGE_LIMIT, "put", False),
        (ACCOUNT_CAP, "launch", False),
    ],
)
def test_which_failures_pass(cause: str, phase: str, passing: bool) -> None:
    assert PortUnavailable(cause, phase).passing is passing
    assert PortUnavailable(cause, phase).lost_launch is ((cause, phase) == (NO_ANSWER, "launch"))


def test_a_call_is_made_again_after_a_wait() -> None:
    """The wait is that of the polls of a fan-out: 30 s, and twice as long after each answer 429."""
    time = FakeTime()
    patience, told = _patience(time)
    call = _failing(
        PortUnavailable(NO_ANSWER, "list"), PortUnavailable(RATE_LIMIT, "list"), PortUnavailable(NO_ANSWER, "list")
    )
    assert patience.ask(call) == "the answer"
    assert time.sleeps == [30, 60, 60]
    assert [wait for _text, wait in told] == [30, 60, 60]
    assert not patience.spent


def test_a_failure_that_does_not_pass_is_raised_at_once() -> None:
    time = FakeTime()
    patience, told = _patience(time)
    with pytest.raises(PortUnavailable, match=TOKEN):
        patience.ask(_failing(PortUnavailable(TOKEN, "list")))
    assert (time.sleeps, told, patience.spent) == ([], [], False)


def test_an_outage_ends_the_patience_for_each_later_call() -> None:
    time = FakeTime()
    patience, _told = _patience(time)

    def down() -> None:
        raise PortUnavailable(NO_ANSWER, "list")

    with pytest.raises(PortUnavailable):
        patience.ask(down)
    assert sum(time.sleeps) == LIMIT and patience.spent
    with pytest.raises(PortUnavailable):
        patience.ask(down)
    assert sum(time.sleeps) == LIMIT


@pytest.mark.parametrize("name", ["private", "put", "put_all", "list", "read", "delete"])
def test_each_call_of_the_store_is_patient(tmp_path: Path, name: str) -> None:
    time = FakeTime()
    store = FolderStore(tmp_path)
    store.put("in/one", b"x")
    store.calls.clear()
    called = name.removesuffix("_all")  # the folder form writes each file of a batch with `put`
    failures = [PortUnavailable(RATE_LIMIT, name)]
    store.raises[called] = lambda _path: failures.pop() if failures else None
    _executor, patient = patient_ports(ScriptedExecutor(store), store, _patience(time)[0])
    calls: dict[str, Callable[[], Any]] = {
        "private": lambda: patient.private(),
        "put": lambda: patient.put("in/two", b"y"),
        "put_all": lambda: patient.put_all([("in/two", b"y")]),
        "list": lambda: [item.path for item in patient.list("in/")],
        "read": lambda: patient.read("in/one"),
        "delete": lambda: patient.delete(["in/one"]),
    }
    assert calls[name]() == {"private": True, "list": ["in/one"], "read": b"x"}.get(name)
    assert [call for call, _path in store.calls] == [called, called]
    assert time.sleeps == [60]


@pytest.mark.parametrize("name", ["launch", "state", "cancel", "active", "storage_used_bytes"])
def test_each_call_of_the_executor_is_patient(tmp_path: Path, name: str) -> None:
    time = FakeTime()
    store = FolderStore(tmp_path)
    executor = ScriptedExecutor(store)
    failures = [PortUnavailable(RATE_LIMIT, name)]
    executor.raises[name] = lambda _argument: failures.pop() if failures else None
    patient, _store = patient_ports(executor, store, _patience(time)[0])
    calls: dict[str, Callable[[], Any]] = {
        "launch": lambda: patient.launch(REQUEST),
        "state": lambda: patient.state("job-9"),
        "cancel": lambda: patient.cancel("job-9"),
        "active": lambda: list(patient.active()),
        "storage_used_bytes": lambda: patient.storage_used_bytes(),
    }
    answers: dict[str, object] = {"launch": "job-1", "active": [], "storage_used_bytes": 0}
    assert calls[name]() == answers.get(name)
    assert (failures, time.sleeps) == ([], [60])
