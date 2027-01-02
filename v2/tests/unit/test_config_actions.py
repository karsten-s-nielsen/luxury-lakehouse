"""The interactive Ops actions (spec §6.2, §8; tests 6, 7, 8 + schedule/review/no-bypass; plan Task 8): every page
action routes through the guarded dispatch and the services; a toggle persists; Preview reads and never writes; no
page action bypasses dispatch. Actions are gated on the caller's permission (`WRITE`, or `VIEW_PRIVATE` for Preview)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import httpx2
import pytest
from flask import Flask, request
from hubwire import hub_wire
from lakekit import LakeKit
from pagekit import fake_services

from lakehouse.config.model import CompetitionClause, ScheduleConfig
from lakehouse.schedule.hf_jobs import HfJobsSchedule
from lakehouse.services.authz import Principal, Role, Unauthorized
from lakehouse.services.filters import FilterDiff
from lakehouse.services.runs import HfRunTrigger, RunService, TriggerResult
from lakehouse.services.schedule import ScheduleService
from lakehouse.services.settings import SettingsService
from lakehouse.storage.roots import ResolvedRoots
from lakehouse.ui.actions import ACTION_NAMES, ACTION_OUTCOMES, READ_ONLY_ACTIONS, build_action_registry
from lakehouse.ui.pages import modules, review, runs, settings
from lakehouse.web.live_actions import install_live_actions
from lakehouse.web.sessions import ConnectionRegistry

_OP = Principal("op", frozenset({Role.OPERATOR}))
_ANON = Principal(None, frozenset({Role.ANONYMOUS}))
#: The notice of an action that ended with no clear answer of the Hub (Hub client limits spec D7).
NOT_KNOWN = (
    "Hugging Face gave no clear answer, so it is not known whether the action applied. Load the page again and look "
    "before you repeat it."
)


def test_module_toggle_persists(kit: LakeKit) -> None:
    settings = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="cli"))
    settings.save(kit.settings, expected_version=0, operator="setup")  # seed the install defaults (first save)
    registry = build_action_registry(fake_services(settings=settings))
    before = {m.module_id: m.active for m in settings.load()[0].modules}
    target = "statsbomb_public"

    registry.dispatch("on_module_active", _OP, module_id=target, active=not before[target])

    after = {m.module_id: m.active for m in settings.load()[0].modules}
    assert after[target] is (not before[target])  # the toggle persisted through the config lock
    assert {k: v for k, v in after.items() if k != target} == {k: v for k, v in before.items() if k != target}


class _FakeFilters:
    def __init__(self) -> None:
        self.diffs: list[tuple[str, list[Any], bool | None]] = []
        self.writes = 0

    def diff(self, module_id: str, draft: list[Any], *, statsbomb_360_only: bool | None = None) -> FilterDiff:
        self.diffs.append((module_id, draft, statsbomb_360_only))
        return FilterDiff(added=3, stop_updating=1, resume_updating=0)


def test_preview_diffs_the_draft_no_write_private_operator_only() -> None:
    """Preview shows what saving the DRAFT would add or stop (spec §19.5) — the diff of the draft clauses and the
    360 option against the saved filter — not a re-listing of the tournaments. It is an operator-only (VIEW_PRIVATE)
    read: it writes nothing, and an anonymous caller is refused."""
    fake = _FakeFilters()
    registry = build_action_registry(fake_services(filters=fake))
    clause = CompetitionClause(competition_id="43", seasons=["281"])

    result = registry.dispatch(
        "on_preview_filter", _OP, module_id="statsbomb_public", clauses=[clause], statsbomb_360_only=True
    )
    assert result == FilterDiff(added=3, stop_updating=1, resume_updating=0)
    assert fake.diffs == [("statsbomb_public", [clause], True)] and fake.writes == 0  # the draft, no bronze written
    with pytest.raises(Unauthorized):
        registry.dispatch("on_preview_filter", _ANON, module_id="statsbomb_public", clauses=[])


def test_every_action_has_a_plain_words_outcome() -> None:
    """Every action has an outcome message, so the notice never shows a raw action name (the former notice read
    "Done: on_save_filter."). The Preview outcome also places the diff beside its button."""
    assert set(ACTION_OUTCOMES) == ACTION_NAMES
    state: Any = type("S", (), {})()
    for name, outcome in ACTION_OUTCOMES.items():
        message = outcome(state, FilterDiff(added=0, stop_updating=0, resume_updating=0))
        assert message and "on_" not in message, name
    assert state.filter_diff == "**If you save this filter:** no change"
    assert READ_ONLY_ACTIONS == {"on_preview_filter"}  # a read: no post-action refresh wipes the previewed draft


class _FakeRuns:
    def __init__(self) -> None:
        self.n = 0

    def trigger(self) -> TriggerResult:
        self.n += 1
        return TriggerResult(True, None, "started")


def test_run_now_nonblocking() -> None:
    fake = _FakeRuns()
    registry = build_action_registry(fake_services(runs=fake))

    assert registry.dispatch("on_run_now", _OP).started  # returns at once, never blocks
    assert fake.n == 1
    with pytest.raises(Unauthorized):  # a write needs WRITE; an anonymous caller is refused
        registry.dispatch("on_run_now", _ANON)


class _HfSettingsPage:
    """The Settings page of a lake on Hugging Face: the real services, dispatcher and Hub client over `hubwire`. The
    saved schedule is on, with the cron of the scheduled job (`@daily`)."""

    def __init__(self, kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
        self.wire = hub_wire(monkeypatch)
        self.settings = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="env"))
        on = kit.settings.model_copy(update={"schedule": ScheduleConfig(enabled=True, cron="@daily")})
        self.settings.save(on, expected_version=0, operator="setup")
        job = HfJobsSchedule.for_job({"HF_TOKEN": "x"}, "s1")
        services = fake_services(
            settings=self.settings,
            schedule=ScheduleService(self.settings, job, env={}),
            runs=RunService(kit.storage, trigger=HfRunTrigger(job), catalog=kit.reads),
        )
        connections = ConnectionRegistry()
        connections.bind("login", "sid", _OP)
        self.state: Any = SimpleNamespace(current_page="settings")
        settings.refresh(self.state, services)
        self._gui: Any = SimpleNamespace()
        install_live_actions(
            self._gui,
            registry=build_action_registry(services),
            connections=connections,
            refreshers={"settings": lambda state: settings.refresh(state, services)},
            outcomes=ACTION_OUTCOMES,
        )

    def press(self, action: str) -> str:
        """Press a button of the page; the notice that the operator reads."""
        with Flask(__name__).test_request_context():
            request.sid = "sid"  # type: ignore[attr-defined]
            self._gui.on_action(self.state, "button", {"action": action})
        return str(self.state.ll_action_notice)

    @property
    def saved(self) -> ScheduleConfig:
        return self.settings.load()[0].schedule


@pytest.mark.parametrize("action", ["on_save_schedule", "on_pause_schedule", "on_resume_schedule"])
@pytest.mark.parametrize("failure", ["no answer", "refused"])
def test_a_schedule_that_the_hub_did_not_confirm_is_told_as_saved(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch, action: str, failure: str
) -> None:
    """T10 (Hub client limits spec D7, F8). The setting is saved before the job changes. The break: "That action did not
    apply" for a setting that is saved, or "the schedule is paused" for a job that runs tonight."""
    page = _HfSettingsPage(kit, monkeypatch)
    if failure == "refused":
        page.wire.statuses = [403]
    else:
        page.wire.errors = [httpx2.ReadTimeout]
    notice = page.press(action)
    assert notice.startswith("Done: the setting is saved, but Hugging Face did not confirm it (")
    assert ("HTTP 403" if failure == "refused" else "ReadTimeout") in notice
    assert "press the same button again" in notice
    assert "paused" not in notice and "resumed" not in notice
    assert page.saved == ScheduleConfig(enabled=action != "on_pause_schedule", cron="@daily")


@pytest.mark.parametrize("status_read", [True, False])
def test_pause_pressed_again_after_no_answer_sends_the_same(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch, status_read: bool
) -> None:
    """T10. The notice sends the operator to the same button. The break: a draft with no cron after an unreadable
    status, so the second press saves a schedule with no cron."""
    page = _HfSettingsPage(kit, monkeypatch)
    page.wire.errors = [httpx2.ReadTimeout] * (1 if status_read else 2)  # the pause, and then the read of the status
    page.press("on_pause_schedule")
    assert bool(page.state.schedule_status_note) is not status_read
    assert page.press("on_pause_schedule") == "Done: the schedule is paused."
    assert page.saved == ScheduleConfig(enabled=False, cron="@daily")
    assert page.wire.routes().count(("POST", "/api/scheduled-jobs/me/s1/suspend")) == 2


def test_a_confirmed_pause_is_told_as_confirmed(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    """The page reads the status after the action. The break: a lost answer of that read makes "not confirmed" of a
    pause that the Hub confirmed."""
    page = _HfSettingsPage(kit, monkeypatch)
    page.wire.errors = [None, httpx2.ReadTimeout]
    assert page.press("on_pause_schedule") == "Done: the schedule is paused."


def test_run_now_says_what_the_hub_answered(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    """T10 (spec F10). The former notice was a fixed text: it said "a run started" for a start that the Hub refused.
    After a missing answer nobody knows, and a second start would be a second run."""
    page = _HfSettingsPage(kit, monkeypatch)
    page.wire.statuses = [409]
    assert page.press("on_run_now") == "That action did not apply: not started: a run is already active"
    page.wire.errors = [httpx2.ReadTimeout]
    assert page.press("on_run_now") == NOT_KNOWN
    assert page.press("on_run_now") == "Done: a run started; follow it on the Runs page."


def test_a_write_with_no_answer_is_not_told_as_refused(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    """T10. The lake is on the Hub too, so the save of a filter can end with no answer and still have landed."""
    page = _HfSettingsPage(kit, monkeypatch)

    def no_answer(*_args: object, **_kwargs: object) -> int:
        raise httpx2.ReadTimeout("the read timed out")

    monkeypatch.setattr(SettingsService, "set_module_filter", no_answer)
    page.state.filter_module = "statsbomb_public"
    assert page.press("on_save_filter") == NOT_KNOWN


class _FakeSchedule:
    def __init__(self) -> None:
        self.calls: list[tuple[bool, str | None, int, str]] = []

    def set(self, cfg: Any, *, expected_version: int, operator: str) -> str:
        self.calls.append((cfg.enabled, cfg.cron, expected_version, operator))
        return "status"


def test_schedule_save_through_dispatch() -> None:
    fake = _FakeSchedule()
    registry = build_action_registry(fake_services(schedule=fake))

    registry.dispatch("on_save_schedule", _OP, cron="@daily", enabled=True, expected_version=3)
    registry.dispatch("on_pause_schedule", _OP, cron="@daily", expected_version=4)
    registry.dispatch("on_resume_schedule", _OP, cron="@daily", expected_version=5)

    assert fake.calls == [
        (True, "@daily", 3, "op"),
        (False, "@daily", 4, "op"),
        (True, "@daily", 5, "op"),
    ]


class _FakeReview:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []

    def accept_recommended(self, entity: Any, batch_filter: str | None, *, operator: str) -> str:
        self.calls.append(("accept", entity, batch_filter, operator))
        return "r1"

    def undo_batch(self, batch_id: str, *, operator: str) -> str:
        self.calls.append(("undo", batch_id, operator))
        return "r2"

    def decide(self, item_id: str, action: str, *, operator: str, reason: str) -> None:
        self.calls.append(("decide", item_id, action, operator, reason))


def test_review_decisions_through_dispatch() -> None:
    fake = _FakeReview()
    registry = build_action_registry(fake_services(review=fake))

    registry.dispatch("on_accept_recommended", _OP, entity=None, batch_filter=None)
    registry.dispatch("on_undo_batch", _OP, batch_id="b1")
    registry.dispatch("on_decide", _OP, item_id="i1", action="confirm", reason="same player")

    assert fake.calls == [
        ("accept", None, None, "op"),
        ("undo", "b1", "op"),
        ("decide", "i1", "confirm", "op", "same player"),
    ]


def test_no_page_action_bypasses_dispatch() -> None:
    from lakehouse.ui.template import action_names

    registry = build_action_registry(fake_services())
    used: set[str] = set()
    for page in (modules, runs, review, settings):  # filters folded into modules (F7); schedule into settings (F8)
        tokens = set(action_names(page.CONFIG))  # the actions the page declares (its Buttons), not markup grep
        assert tokens, f"{page.__name__} declares no action"
        for token in tokens:
            assert token in registry, f"{page.__name__} action {token!r} is not registered — it bypasses dispatch"
        used |= tokens
    assert used == ACTION_NAMES  # every registered action is used by a page, and every page action is registered
