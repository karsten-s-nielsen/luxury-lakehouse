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


def built_app(kit: LakeKit, env: Mapping[str, str]) -> tuple[Flask, Any]:
    """The Flask app and the Gui of `serve(env, run=False)` on the lake of `kit`: no server runs. A caller that
    does not run the server closes the reader of the app; the kit does that at the end of the test."""
    from lakehouse.web import main

    app, gui = main.serve(env, run=False)
    kit.close_later(cast("CatalogReads", app.config["LAKEHOUSE_CATALOG_READS"]))
    return app, gui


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
