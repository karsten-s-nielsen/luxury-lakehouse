"""Real Ops services over a test lake: a helper module, not a test.

A test that fills the pages as the app does (the page latency test, the text guard of the Ops UI) reads the lake
through the real services. Two things are outside the lake and are faked here: the source preview of a channel
adapter, and the schedule backend.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, cast

from flask import Flask
from lakekit import LakeKit

from lakehouse.cards import SLICE_CARDS, WorkflowCard
from lakehouse.config.model import ModuleConfig
from lakehouse.observability import JobSpend, TaskRow
from lakehouse.schedule.base import ScheduleStatus
from lakehouse.services.catalog import CatalogReads
from lakehouse.services.filters import FilterService
from lakehouse.services.modules import ModuleService
from lakehouse.services.review import ReviewService
from lakehouse.services.runs import LocalRunTrigger, RunService
from lakehouse.services.schedule import ScheduleService
from lakehouse.services.settings import SettingsService
from lakehouse.services.workflows import WorkflowService
from lakehouse.sources.base import PreviewResult
from lakehouse.storage.roots import ResolvedRoots
from lakehouse.ui import shell

__all__ = ["built_app", "real_services"]


def fake_services(**overrides: Any) -> shell.Services:
    """The services of a page test. A service that the test does not give is an object that answers nothing."""
    names = ("settings", "modules", "filters", "runs", "review", "schedule", "workflows")
    return shell.Services(**{**{name: cast("Any", object()) for name in names}, **overrides})


def run_row(**over: Any) -> TaskRow:
    """The telemetry row of a whole run on Hugging Face, with the values that a test changes."""
    base: dict[str, Any] = {
        "run_id": "r1",
        "task": "lakehouse.run",
        "parent_task": None,
        "layer": None,
        "started_at": "2026-10-28T09:00:00+00:00",
        "duration_seconds": 12.5,
        "row_count": None,
        "state": "ok",
        "visibility": None,
        "execution_context": "hf_job",
        "flavour": "cpu-basic",
        "cost_usd": 0.02,
        "cost_error": None,
    }
    return TaskRow(**{**base, **over})


def built_app(kit: LakeKit, env: Mapping[str, str]) -> tuple[Flask, Any]:
    """The Flask app and the Gui of `serve(env, run=False)` on the lake of `kit`: no server runs. A caller that
    does not run the server closes the reader of the app; the kit does that at the end of the test."""
    from lakehouse.web import main

    app, gui = main.serve(env, run=False)
    kit.close_later(cast("CatalogReads", app.config["LAKEHOUSE_CATALOG_READS"]))
    return app, gui


class SpendReads:
    """The job spend that a fake run service gives for each run. `spend_asked` holds the runs that a page asked for."""

    def __init__(self, jobs: JobSpend | None = None) -> None:
        self._jobs = jobs
        self.spend_asked: list[str] = []

    def job_spend(self, run_id: str) -> JobSpend | None:
        self.spend_asked.append(run_id)
        return self._jobs


class _FakeAdapter:
    """A channel adapter whose source preview is faked: the test is offline."""

    def __init__(self, now: datetime) -> None:
        self._now = now

    def preview(self) -> PreviewResult:
        return PreviewResult(tournaments=[], fetched_at=self._now)


class _FakeSchedule:
    def status(self) -> ScheduleStatus:
        return ScheduleStatus("windows", False, False, None, None, None)


def real_services(kit: LakeKit, *, now: datetime, cards: Sequence[WorkflowCard] = SLICE_CARDS) -> shell.Services:
    """The services of the app on the lake of `kit`. `now` is the clock of the Workflows service (its 30-day window)
    and the fetch time of the faked source preview; `cards` are the cards of that service."""
    resolved = ResolvedRoots(roots=kit.roots, source="bootstrap")
    settings = SettingsService(kit.storage, resolved)

    def factory(module: ModuleConfig) -> Any:
        return _FakeAdapter(now)

    return shell.Services(
        settings=settings,
        modules=ModuleService(kit.storage, env={}, catalog=kit.reads),
        filters=FilterService(kit.storage, factory, catalog=kit.reads),
        runs=RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads),
        review=ReviewService(kit.storage, catalog=kit.reads),
        schedule=ScheduleService(settings, cast("Any", _FakeSchedule()), env={}),
        workflows=WorkflowService(kit.storage, cards=cards, clock=lambda: now, catalog=kit.reads),
    )
