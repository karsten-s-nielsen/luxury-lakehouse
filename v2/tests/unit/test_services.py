"""The services layer that the Ops pages call (spec §8, §15.5, §15.6, §18, §19.5, §20; plan Task 25).

The services read the published catalog through `CatalogReader` and write only config-side objects; they never
return a raw id or a token value, and every list has a limit.
"""

from __future__ import annotations

import ast
import dataclasses
import re
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest
from lakekit import LakeKit, lake_roots
from piningkit import FakePining
from piningkit import adapter as pining_adapter
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings
from sourcekit import docstring_nodes

import lakehouse
from lakehouse.catalog.reader import CatalogReader
from lakehouse.config.model import ModuleConfig, ScheduleConfig
from lakehouse.config.store import ConfigStore
from lakehouse.errors import HttpStatusError, StaleCatalogError
from lakehouse.resolve.decisions import CannotLink, DecisionStore, MustLink
from lakehouse.resolve.links import resolve_all
from lakehouse.resolve.model import ENTITIES
from lakehouse.runs.progress import Progress as RunProgress
from lakehouse.runs.progress import write_progress
from lakehouse.runs.run import run_ingestion
from lakehouse.schedule.base import Drift, PrivilegedSteps, ScheduleStatus
from lakehouse.services.account import AccountService
from lakehouse.services.catalog import CatalogReads
from lakehouse.services.filters import FilterDiff, FilterService
from lakehouse.services.modules import ModuleService
from lakehouse.services.review import ReviewService
from lakehouse.services.runs import HfRunTrigger, LocalRunTrigger, RunService
from lakehouse.services.schedule import ScheduleService, last_result_text
from lakehouse.services.settings import SettingsService
from lakehouse.sources.pining import PUBLIC_MARKER, PiningToken
from lakehouse.storage.keys import Root
from lakehouse.storage.lease import Lease
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake

OWNER_SECRET = "owner-token-value-never-shown"  # noqa: S105 - a fake test value
NATIVE_IDS = ("J03WPY", "J03WMX", "7525", "7526", "7527", "10", "20", "30", "31")


def _strings(value: object) -> Iterator[str]:
    """Every string inside a service result (dataclasses, lists, dicts)."""
    if isinstance(value, str):
        yield value
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        for field in dataclasses.fields(value):
            yield from _strings(getattr(value, field.name))
    elif isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            yield from _strings(key)
            yield from _strings(item)
    elif isinstance(value, list | tuple | set | frozenset):
        for item in cast("Iterable[object]", value):
            yield from _strings(item)


def _no_raw_ids(*results: object) -> None:
    for text in (s for result in results for s in _strings(result)):
        for native in NATIVE_IDS:
            assert native not in text.split(), f"a raw id {native!r} reached the page: {text!r}"
        assert "DFL-" not in text, text


def _idsse(kit: LakeKit) -> FakeAdapter:
    save_settings(kit.storage, [active("idsse_public")])
    return FakeAdapter(
        "idsse_public",
        "idsse",
        "public",
        [entry("idsse_public", "J03WPY"), entry("idsse_public", "J03WMX")],
        {("J03WPY", "events"): b"a\nb", ("J03WMX", "events"): b"c"},
    )


def _run(kit: LakeKit, *adapters: FakeAdapter, trigger: str = "cli") -> Any:
    return run_ingestion(
        storage=kit.storage,
        trigger=trigger,  # type: ignore[arg-type]
        adapters={a.module_id: a for a in adapters},  # type: ignore[misc]
        parsers={a.provider: FakeParser(a.provider) for a in adapters},  # type: ignore[misc]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )


def _factory(adapters: Mapping[str, FakeAdapter]) -> Any:
    def build(module: ModuleConfig) -> FakeAdapter:
        return adapters[module.module_id]

    return build


# --- settings --------------------------------------------------------------------------------------------------------


def test_settings_load_save_history(kit: LakeKit) -> None:
    roots = ResolvedRoots(roots=kit.roots, source="env")
    service = SettingsService(kit.storage, roots)
    save_settings(kit.storage, [active("idsse_public")])
    settings, version = service.load()
    changed = settings.model_copy(update={"raw_archive": True})
    assert service.save(changed, expected_version=version, operator="ops") == version + 1
    assert [h.saved_by for h in service.history()][:1] == ["ops"]
    assert service.load()[0].raw_archive is True


def test_set_module_rejects_unknown_id(kit: LakeKit) -> None:
    """A config write for an unknown module id fails loudly, never a silent no-op reported as success (review
    V2UI-IMPL-24). Seen to fail: drop `_require_known` and the comprehension leaves every module unchanged, `save`
    bumps the version, and the action shows "Done"."""
    from typing import cast

    from lakehouse.config.model import ModuleId

    service = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="env"))
    save_settings(kit.storage, [active("idsse_public")])
    with pytest.raises(ValueError, match="unknown module"):
        service.set_module_active(cast("ModuleId", "does_not_exist_public"), active=True, operator="ops")
    with pytest.raises(ValueError, match="unknown module"):
        service.set_module_filter(cast("ModuleId", "does_not_exist_public"), clauses=[], operator="ops")


def test_display_names_cover_every_module() -> None:
    """Every MODULE_IDS has a DISPLAY_NAMES label, so the Source selector never falls back to a raw module id
    (review A T28-IMPL-06). Seen to fail: add a ModuleId without a DISPLAY_NAMES entry."""
    from lakehouse.config.model import MODULE_IDS
    from lakehouse.services.modules import DISPLAY_NAMES

    missing = set(MODULE_IDS) - set(DISPLAY_NAMES)
    assert not missing, f"MODULE_IDS without a DISPLAY_NAMES label: {missing}"


def test_storage_roots_shown_with_source(kit: LakeKit) -> None:
    roots = ResolvedRoots(roots=kit.roots, source="bootstrap")
    shown = SettingsService(kit.storage, roots).storage_roots()
    assert shown.source == "bootstrap" and shown.roots == kit.roots


# --- modules ---------------------------------------------------------------------------------------------------------


def test_list_modules(kit: LakeKit) -> None:
    adapter = _idsse(kit)
    _run(kit, adapter)
    statuses = {m.module_id: m for m in ModuleService(kit.storage, env={}, catalog=kit.reads).list_modules()}
    idsse = statuses["idsse_public"]
    assert (idsse.display_name, idsse.active, idsse.match_count) == ("IDSSE", True, 2)
    assert idsse.last_run is not None and idsse.last_run.status == "ok"
    assert idsse.token_status is None and idsse.warning is None
    pining = statuses["idsse_pining"]
    assert (pining.display_name, pining.active, pining.token_status) == ("IDSSE (pining)", False, "public-only")
    assert pining.warning == PUBLIC_MARKER  # §7.2: the visible marker while only the public token exists
    assert statuses["statsbomb_public"].filter_summary  # a plain-words summary of the clauses
    _no_raw_ids(list(statuses.values()))


def test_token_value_never_returned(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    for env in ({"PINING_FOR_THE_DATA_TOKEN": OWNER_SECRET}, {"PINING_LIST_TOKEN": OWNER_SECRET}):
        statuses = ModuleService(kit.storage, env=env, catalog=kit.reads).list_modules()
        assert {m.token_status for m in statuses if m.module_id.endswith("_pining")} == {"present"}
        assert all(OWNER_SECRET not in text for text in _strings(statuses))


def test_empty_filter_is_a_warning(kit: LakeKit) -> None:
    save_settings(kit.storage, [ModuleConfig(module_id="idsse_public", active=True, filter=[])])
    [idsse] = [
        m for m in ModuleService(kit.storage, env={}, catalog=kit.reads).list_modules() if m.module_id == "idsse_public"
    ]
    assert idsse.warning == "no tournament selected: the next run downloads nothing for this module"


# --- filters ---------------------------------------------------------------------------------------------------------


def _objects(kit: LakeKit) -> list[tuple[Root, str]]:
    return sorted((root, info.key) for root in ("lake", "restricted") for info in kit.storage.list(root, ""))


def test_preview_never_ingests(kit: LakeKit) -> None:
    adapter = _idsse(kit)
    before = _objects(kit)
    result = FilterService(kit.storage, _factory({"idsse_public": adapter}), catalog=kit.reads).preview("idsse_public")
    assert result.fetched_at == NOW
    assert _objects(kit) == before  # no storage write
    assert adapter.fetched == [] and adapter.listed == 0


def test_pining_preview_public_only_marker(kit: LakeKit) -> None:
    """§7.2 interim: without the list-only token, the pining preview says that private tournaments are missing."""
    save_settings(kit.storage, [active("idsse_pining")])
    http = FakePining("idsse", [], {})
    public = pining_adapter(http, token=PiningToken.of("test-token-pining-for-the-data", "public"))
    result = FilterService(kit.storage, lambda module: public, catalog=kit.reads).preview("idsse_pining")  # type: ignore[arg-type, return-value]
    assert PUBLIC_MARKER in result.notes


def _statsbomb(kit: LakeKit, *, only_360: bool) -> FakeAdapter:
    save_settings(kit.storage, [active("statsbomb_public", statsbomb_360_only=only_360)])
    entries = [
        entry("statsbomb_public", "7525", has_360=True),
        entry("statsbomb_public", "7526", has_360=False),
        entry("statsbomb_public", "7527", has_360=False),
    ]
    files = {(n, "events"): f"line {n}".encode() for n in ("7525", "7526", "7527")}
    adapter = FakeAdapter("statsbomb_public", "statsbomb", "public", entries[:2], files)
    adapter.later = entries[2]  # type: ignore[attr-defined]  # listed only after the first run
    return adapter


def test_diff_with_360_option(kit: LakeKit) -> None:
    """Turning `statsbomb_360_only` on stops updating the ingested matches without 360 data; nothing is added."""
    adapter = _statsbomb(kit, only_360=False)
    _run(kit, adapter)
    service = FilterService(kit.storage, _factory({"statsbomb_public": adapter}), catalog=kit.reads)
    settings, _ = ConfigStore(kit.storage).load()
    [module] = [m for m in settings.modules if m.module_id == "statsbomb_public"]
    diff = service.diff("statsbomb_public", module.filter, statsbomb_360_only=True)
    assert diff == FilterDiff(added=0, stop_updating=1, resume_updating=0)


def test_diff_widened_resumes(kit: LakeKit) -> None:
    """Turning the option off again resumes the kept matches without 360 data; `added` counts only matches that
    were never ingested."""
    adapter = _statsbomb(kit, only_360=False)
    _run(kit, adapter)  # 7525 and 7526 ingested
    save_settings(kit.storage, [active("statsbomb_public", statsbomb_360_only=True)])
    adapter.entries.append(adapter.later)  # type: ignore[attr-defined]  # a new match without 360 data appears
    _run(kit, adapter)  # 7526 is excluded now, 7527 is never fetched
    service = FilterService(kit.storage, _factory({"statsbomb_public": adapter}), catalog=kit.reads)
    settings, _ = ConfigStore(kit.storage).load()
    [module] = [m for m in settings.modules if m.module_id == "statsbomb_public"]
    diff = service.diff("statsbomb_public", module.filter, statsbomb_360_only=False)
    assert diff == FilterDiff(added=1, stop_updating=0, resume_updating=1)
    _no_raw_ids(diff)


# --- runs ------------------------------------------------------------------------------------------------------------


def test_history_and_progress(kit: LakeKit) -> None:
    adapter = _idsse(kit)
    first = _run(kit, adapter, trigger="button")
    started = datetime(2026, 10, 27, 13, tzinfo=UTC)
    running = RunProgress(
        run_id="run-live",
        trigger="schedule",
        status="running",
        step="fetch",
        module_id="idsse_public",
        done=1,
        total=4,
        started_at=started,
        updated_at=started,
        message=None,
    )
    write_progress(kit.storage, running)
    assert Lease.acquire(kit.storage, holder_id="host", run_id="run-live") is not None  # a live run holds the lease
    service = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    history = service.history()
    assert [(r.run_id, r.status) for r in history][:2] == [("run-live", "running"), (first.run_id, "ok")]
    assert history[1].trigger == "button" and history[1].counts.added == 2 and history[1].error_count == 0
    progress = service.progress("run-live")
    assert (progress.step, progress.module_id, progress.done, progress.total) == ("fetch", "idsse_public", 1, 4)
    assert progress.match_name is None
    _no_raw_ids(history, progress)


def _running(run_id: str, started: datetime) -> RunProgress:
    return RunProgress(
        run_id=run_id,
        trigger="schedule",
        status="running",
        step="compute",
        module_id=None,
        done=0,
        total=None,
        started_at=started,
        updated_at=started,
        message=None,
    )


def _statuses(kit: LakeKit) -> list[tuple[str, str]]:
    service = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    return [(run.run_id, run.status) for run in service.history()]


def test_a_run_with_no_history_row_is_running_only_while_its_lease_is_live(kit: LakeKit) -> None:
    # A killed job leaves its progress object at `running` for ever. The lease tells what the progress cannot: the
    # run is `running` under a live lease, and `interrupted` once that lease is released or expired (spec B10).
    write_progress(kit.storage, _running("r1", datetime.now(UTC)))
    lease = Lease.acquire(kit.storage, holder_id="host", run_id="r1")
    assert lease is not None
    assert _statuses(kit) == [("r1", "running")]
    lease.release()
    assert _statuses(kit) == [("r1", "interrupted")]


def test_a_run_that_no_lease_generation_names_is_interrupted(kit: LakeKit) -> None:
    # The generation of an old run is pruned, or the job died before it wrote one: `unknown` is not `live`.
    write_progress(kit.storage, _running("r-old", datetime.now(UTC)))
    assert _statuses(kit) == [("r-old", "interrupted")]


def test_trigger_local_and_refused_on_hf(kit: LakeKit) -> None:
    started: list[Sequence[str]] = []

    def popen(args: Sequence[str], **kwargs: object) -> None:
        del kwargs
        started.append(args)

    local = RunService(kit.storage, trigger=LocalRunTrigger(popen=popen), catalog=kit.reads)
    result = local.trigger()
    assert result.started and started and list(started[0])[-2:] == ["--trigger", "button"]

    class Refusing:
        def trigger(self) -> str:
            raise HttpStatusError(409, "https://huggingface.co/api/scheduled-jobs/sched-1/trigger")

    refused = RunService(kit.storage, trigger=HfRunTrigger(Refusing()), catalog=kit.reads).trigger()  # type: ignore[arg-type]
    assert (refused.started, refused.run_id, refused.message) == (False, None, "not started: a run is already active")

    class Accepting:
        def trigger(self) -> str:
            return "job-77"

    accepted = RunService(kit.storage, trigger=HfRunTrigger(Accepting()), catalog=kit.reads).trigger()  # type: ignore[arg-type]
    assert accepted.started and accepted.message.startswith("started")


def test_trigger_refused_shown(kit: LakeKit) -> None:
    """§19.5: a "Run now" that HF refuses is shown, never lost silently."""

    class Busy:
        def trigger(self) -> str:
            raise HttpStatusError(409, "https://huggingface.co/api/scheduled-jobs/sched-1/trigger")

    result = RunService(kit.storage, trigger=HfRunTrigger(Busy()), catalog=kit.reads).trigger()  # type: ignore[arg-type]
    assert result.started is False and result.message == "not started: a run is already active"


def test_limits_applied(kit: LakeKit) -> None:
    adapter = _idsse(kit)
    for _ in range(3):
        _run(kit, adapter)
    service = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    assert len(service.history(limit=2)) == 2
    with pytest.raises(ValueError, match="2000"):
        service.history(limit=2001)  # a timeline: at most 2000
    review = ReviewService(kit.storage, catalog=kit.reads)
    with pytest.raises(ValueError, match="500"):
        review.queue(limit=501)  # a ranking: at most 500


# --- review ----------------------------------------------------------------------------------------------------------


def _queued(kit: LakeKit) -> None:
    """Teams of two providers resolved into the review queue (no measured bands) and published."""
    cat = kit.catalog(run_id="run-resolve")
    conn = cat.conn
    conn.execute("CREATE TABLE lake.main.statsbomb_lineup_teams (team_id BIGINT, team_name VARCHAR, match_key BIGINT)")
    conn.execute("INSERT INTO lake.main.statsbomb_lineup_teams VALUES (1, 'Germany', 1), (3, 'Barcelona', 1)")
    conn.execute("CREATE TABLE lake.main.wyscout_teams (team_id BIGINT, name VARCHAR, area_name VARCHAR)")
    conn.execute("INSERT INTO lake.main.wyscout_teams VALUES (10, 'Germany', 'Germany'), (30, 'Barcelona A', 'Spain')")
    settings, _ = ConfigStore(kit.storage).load()
    decisions = DecisionStore(kit.storage).load()
    resolve_all(conn, decisions=decisions, bands=dict.fromkeys(ENTITIES), settings=settings, run_id="run-resolve")
    cat.commit("run_end")
    cat.close()


def test_review_queue_decide_and_requests(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    _queued(kit)
    review = ReviewService(kit.storage, catalog=kit.reads)
    queue = review.queue()
    assert {(i.left.name, i.right.name) for i in queue} == {("Germany", "Germany"), ("Barcelona", "Barcelona A")}
    germany = next(i for i in queue if i.left.name == "Germany")
    assert germany.entity == "team" and 0 < germany.score <= 100 and germany.score_meaning
    assert not germany.recommended and not germany.held
    _no_raw_ids(queue)
    review.decide(germany.item_id, "confirm", operator="karsten", reason="same national team")
    barcelona = next(i for i in queue if i.left.name == "Barcelona")
    review.decide(barcelona.item_id, "reject", operator="karsten", reason="B team")
    review.decide(barcelona.item_id, "later", operator="karsten", reason="")
    stored = DecisionStore(kit.storage).load()
    assert [type(d) for d in [*stored.must_links, *stored.cannot_links]] == [MustLink, CannotLink]
    assert stored.must_links[0].decided_by == "karsten" and stored.must_links[0].reason == "same national team"
    accept = review.accept_recommended("team", None, operator="karsten")
    undo = review.undo_batch("run-resolve.auto", operator="karsten")
    assert set(review.pending_requests()) == {accept, undo}  # no run has applied them yet
    batch_ids = [batch_id for batch_id, _label in review.recent_batches()]
    assert accept in batch_ids  # recent_batches surfaces the accept batch for the undo selector (audit F4)
    # the label of a batch has the one form of a time (spec O9): it had "2026-10-28 09:00", with no zone
    [label] = [label for batch_id, label in review.recent_batches() if batch_id == accept]
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2} UTC · team · all", label), label
    assert review.unreviewed_count() == 0
    with pytest.raises(KeyError):
        review.decide("team-0000000000000000", "confirm", operator="karsten", reason="x")


def test_decisions_export_and_import(kit: LakeKit, tmp_path: Path) -> None:
    """`lakehouse decisions export|import` (spec §15.6): the decisions go to a file and into another lake; the requests
    stay behind, and a second import adds nothing."""
    save_settings(kit.storage, [active("idsse_public")])
    _queued(kit)
    review = ReviewService(kit.storage, catalog=kit.reads)
    queue = review.queue()
    germany = next(i for i in queue if i.left.name == "Germany")
    barcelona = next(i for i in queue if i.left.name == "Barcelona")
    review.decide(germany.item_id, "confirm", operator="karsten", reason="same national team")
    review.decide(barcelona.item_id, "reject", operator="karsten", reason="B team")
    review.accept_recommended("team", None, operator="karsten")
    file = tmp_path / "decisions.json"
    assert review.export(file) == 2
    roots = lake_roots(tmp_path / "other")
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=tmp_path / "other-boot.json")
    with CatalogReads(LocalStorage(roots)) as reads_of_the_other_lake:
        other = ReviewService(LocalStorage(roots), catalog=reads_of_the_other_lake)
        assert other.import_(file) == 2
        assert other.import_(file) == 0
    copied = DecisionStore(LocalStorage(roots)).load()
    assert [(d.decided_by, d.reason) for d in copied.must_links] == [("karsten", "same national team")]
    assert [d.reason for d in copied.cannot_links] == ["B team"]
    assert copied.accept_requests == [] and copied.undo_requests == []


# --- schedule --------------------------------------------------------------------------------------------------------


class FakeBackend:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        self.calls.append(("install", (cron, system, dict(env))))

    def uninstall(self) -> None:
        self.calls.append(("uninstall", None))

    def status(self) -> ScheduleStatus:
        return ScheduleStatus("systemd", True, True, "0 6 * * *", None, None)

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        return {"task": cron.encode()}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        return Drift("current")

    def stage_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        self.calls.append(("stage", cron))
        return PrivilegedSteps((), ())

    def system_removal(self) -> tuple[str, ...]:
        return ()


class FakeHf:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def reschedule(self, cron: str) -> None:
        self.calls.append(("reschedule", cron))

    def suspend(self) -> None:
        self.calls.append(("suspend", None))

    def resume(self) -> None:
        self.calls.append(("resume", None))

    def status(self) -> ScheduleStatus:
        return ScheduleStatus("hf_jobs", True, False, "@daily", None, None)


def test_schedule_set_saves_then_installs(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    settings_service = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="env"))
    backend = FakeBackend()
    service = ScheduleService(settings_service, backend, env={"LAKEHOUSE_LAKE_ROOT": "D:/Lake"})
    _, version = settings_service.load()
    service.set(ScheduleConfig(enabled=True, cron="0 6 * * *"), expected_version=version, operator="ops")
    assert settings_service.load()[0].schedule == ScheduleConfig(enabled=True, cron="0 6 * * *")
    assert backend.calls == [("install", ("0 6 * * *", False, {"LAKEHOUSE_LAKE_ROOT": "D:/Lake"}))]
    _, version = settings_service.load()
    service.set(ScheduleConfig(enabled=False, cron="0 6 * * *"), expected_version=version, operator="ops")
    assert backend.calls[-1] == ("uninstall", None)
    hf = FakeHf()
    hf_service = ScheduleService(settings_service, hf, env={})
    _, version = settings_service.load()
    hf_service.set(ScheduleConfig(enabled=True, cron="@daily"), expected_version=version, operator="ops")
    _, version = settings_service.load()
    hf_service.set(ScheduleConfig(enabled=False, cron="@daily"), expected_version=version, operator="ops")
    assert hf.calls == [("reschedule", "@daily"), ("resume", None), ("suspend", None)]
    assert hf_service.get().backend == "hf_jobs"


# --- restricted access, stale readers ---------------------------------------------------------------------------------


class NoRestricted:
    """A storage whose restricted root cannot be read, like the Space's token (§18, §20)."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._inner, name)
        if not callable(attribute):
            return attribute

        def guarded(*args: Any, **kwargs: Any) -> Any:
            if (args and args[0] == "restricted") or kwargs.get("root") == "restricted":
                raise PermissionError("the Space cannot read the restricted root")
            return attribute(*args, **kwargs)

        return guarded


def test_schedule_install_and_uninstall_the_saved_schedule(kit: LakeKit) -> None:
    """`lakehouse schedule install|uninstall` (spec §18): install applies the saved schedule without a new config
    version; an off schedule is refused before the backend is called; the HF job is never installed from here."""
    save_settings(kit.storage, [active("idsse_public")])
    settings = SettingsService(kit.storage, ResolvedRoots(roots=kit.roots, source="cli"))
    backend = FakeBackend()
    service = ScheduleService(settings, backend, env={"LAKEHOUSE_X": "1"})
    with pytest.raises(ValueError, match="off"):
        service.install()
    assert backend.calls == []
    saved, version = settings.load()
    on = saved.model_copy(update={"schedule": ScheduleConfig(enabled=True, cron="0 6 * * *")})
    settings.save(on, expected_version=version, operator="ops")
    assert service.install().installed
    service.uninstall()
    assert backend.calls == [("install", ("0 6 * * *", False, {"LAKEHOUSE_X": "1"})), ("uninstall", None)]
    # system mode never installs or removes from Python (local-install spec §7): it stages and prints commands
    system = ScheduleService(settings, backend, env={"LAKEHOUSE_X": "1"}, system=True, run_as="ops")
    with pytest.raises(ValueError, match="sudo"):
        system.install()
    with pytest.raises(ValueError, match="sudo"):
        system.uninstall()
    assert settings.load()[1] == version + 1  # install saved nothing
    with pytest.raises(ValueError, match="HF"):
        ScheduleService(settings, FakeHf(), env={}).install()
    lakeless = ScheduleService(None, backend, env={})  # status and uninstall need no lake; install and set do
    assert lakeless.get().installed and lakeless.uninstall().installed
    with pytest.raises(ValueError, match="lives in the lake"):
        lakeless.install()
    with pytest.raises(ValueError, match="lives in the lake"):
        lakeless.set(ScheduleConfig(), expected_version=1, operator="ops")


def test_account_service(kit: LakeKit) -> None:
    """The local operator account through the services layer (the CLI and the web sign-in never use the store)."""
    accounts = AccountService(kit.storage)
    assert not accounts.exists() and accounts.username() is None
    accounts.create("ops", "correct horse battery staple")
    assert accounts.exists() and accounts.username() == "ops"
    assert accounts.verify("ops", "correct horse battery staple") and not accounts.verify("ops", "wrong password!")


def test_services_without_restricted_access(kit: LakeKit) -> None:
    """§23.6 "Space without restricted access", local half: every service works without the restricted root."""
    save_settings(kit.storage, [active("gradientsports_pining")])
    entries = [entry("gradientsports_pining", "3812", visibility="private", competition=("38", "2022"))]
    private = FakeAdapter("gradientsports_pining", "gradientsports", "pining", entries, {("3812", "events"): b"x"})
    assert _run(kit, private).status == "ok"
    _queued(kit)
    storage = NoRestricted(kit.storage)
    roots = ResolvedRoots(roots=kit.roots, source="env")
    # the reader is on the storage with no restricted root too: no catalog read needs that root
    with CatalogReads(storage) as limited:  # type: ignore[arg-type]
        ModuleService(storage, env={}, catalog=limited).list_modules()  # type: ignore[arg-type]
        runs = RunService(storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=limited)  # type: ignore[arg-type]
        runs.history()
        review = ReviewService(storage, catalog=limited)  # type: ignore[arg-type]
        review.queue()
        review.pending_requests()
        review.unreviewed_count()
    SettingsService(storage, roots).load()  # type: ignore[arg-type]
    with pytest.raises(PermissionError):
        storage.get("restricted", "data/x")  # the guard itself works


def test_stale_reader_after_move_shows_error(kit: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    """§9: a read that fails with `IO Error: Cannot open file` after a move is an error to show, never missing data;
    the next call reads the new `CURRENT`."""
    adapter = _idsse(kit)
    _run(kit, adapter)
    service = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    original = CatalogReader.session

    class Broken:
        def execute(self, *args: Any, **kwargs: Any) -> Any:
            raise duckdb.IOException('IO Error: Cannot open file "data/bronze/x.parquet": No such file')

    from contextlib import contextmanager

    @contextmanager
    def stale(self: CatalogReader) -> Generator[Any, None, None]:
        yield Broken()

    monkeypatch.setattr(CatalogReader, "session", stale)
    with pytest.raises(StaleCatalogError, match="changed while"):
        service.history()
    monkeypatch.setattr(CatalogReader, "session", original)
    assert service.history()  # the kept reader, on the current version


def test_no_raw_ids_in_outputs(kit: LakeKit) -> None:
    """§19.5: no service output that a page shows carries a native id (the ids of this test's matches and teams)."""
    adapter = _idsse(kit)
    first = _run(kit, adapter)
    _queued(kit)
    runs = RunService(kit.storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=kit.reads)
    review = ReviewService(kit.storage, catalog=kit.reads)
    outputs: list[object] = [
        ModuleService(kit.storage, env={}, catalog=kit.reads).list_modules(),
        runs.history(),
        runs.progress(first.run_id),
        review.queue(),
        review.unreviewed_count(),
        FilterService(kit.storage, _factory({"idsse_public": adapter}), catalog=kit.reads).diff("idsse_public", []),
    ]
    _no_raw_ids(*outputs)
    assert any("Germany" in text for text in _strings(outputs))  # names, not ids, reach the page


def test_the_state_of_an_unended_run_comes_from_one_function() -> None:
    """Spec O2: the run service and the page service ask the one function of the lease module for the state of a run
    with no end. Neither reads a lease status, and neither writes the rule itself (`running` under a live lease,
    `interrupted` under each other)."""
    import inspect

    from lakehouse.services import runs as runs_service
    from lakehouse.services import workflows as workflows_service

    for module in (runs_service, workflows_service):
        source = inspect.getsource(module)
        assert "unended_run_states(" in source, module.__name__
        assert "run_lease_statuses" not in source, module.__name__
        assert '"live"' not in source, module.__name__


# --- one reader for the page services (telemetry spec O15, rule 1) ----------------------------------------------------


def test_build_services_gives_each_page_service_the_one_reader(
    kit: LakeKit, attaches: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The composition root gives the one reader of the process to each page service, and no page service builds a
    reader. So the reads of all five page services make one attachment. Before, each read made one."""
    from lakehouse import wiring

    adapter = _idsse(kit)
    assert _run(kit, adapter).status == "ok"

    # the source listing of the filter diff is faked: the test is offline. Its catalog read is the real one.
    def adapters_of_the_test(settings: object, *, env: object) -> dict[str, FakeAdapter]:
        return {"idsse_public": adapter}

    monkeypatch.setattr(wiring, "build_adapters", adapters_of_the_test)
    attaches.clear()  # the run of the set-up attached the catalog too
    resolved = ResolvedRoots(roots=kit.roots, source="bootstrap")
    services = wiring.build_services(kit.storage, resolved, env={}, catalog=kit.reads)
    assert services.modules.list_modules()
    assert isinstance(services.filters.diff("idsse_public", []), FilterDiff)
    assert services.runs.history()
    services.review.queue()
    services.review.unreviewed_count()
    assert services.workflows.records()
    services.workflows.timeline()
    assert len(attaches) == 1, attaches
    assert kit.reads.attach_count == 1


def _builders(sources: Iterable[tuple[str, str]]) -> dict[str, list[str]]:
    """For each of the two reader classes: the files that build one."""
    built: dict[str, list[str]] = {"CatalogReader": [], "CatalogReads": []}
    for name, source in sources:
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call):
                continue
            called = node.func
            made = (
                called.id if isinstance(called, ast.Name) else called.attr if isinstance(called, ast.Attribute) else ""
            )
            if made in built and name not in built[made]:
                built[made].append(name)
    return built


def test_only_the_seam_and_the_builders_name_a_reader() -> None:
    """Rule 1: the seam of `services/catalog.py` is the only user of a `CatalogReader` in the services layer (the
    restore has its own, for a run of the CLI), and only an entry point builds the seam: the web entry point and
    the CLI. A page service takes its reader; it never builds one."""
    src = Path(lakehouse.__file__).resolve().parent
    sources = (
        (path.relative_to(src).as_posix(), path.read_text(encoding="utf-8")) for path in sorted(src.rglob("*.py"))
    )
    assert _builders(sources) == {
        "CatalogReader": ["catalog/restore.py", "services/catalog.py"],
        "CatalogReads": ["cli.py", "web/main.py"],
    }
    # the scan on sources that are made for this test: a service that builds a reader of each kind, and one that
    # takes its reader
    builds_a_reader = "class Service:\n    def read(self):\n        return CatalogReader(self._storage).session()\n"
    builds_the_seam = (
        "class Service:\n    def __init__(self, storage):\n        self._reads = catalog.CatalogReads(storage)\n"
    )
    takes_its_reader = (
        "class Service:\n    def __init__(self, storage, *, catalog: CatalogReads):\n        self._reads = catalog\n"
    )
    scratch = [("a.py", builds_a_reader), ("b.py", builds_the_seam), ("c.py", takes_its_reader)]
    assert _builders(scratch) == {"CatalogReader": ["a.py"], "CatalogReads": ["b.py"]}


def _markdown_in_texts(source: str) -> list[str]:
    """Each text of a source (not a docstring) that holds a backtick, the code mark of Markdown."""
    tree = ast.parse(source)
    skipped = docstring_nodes(tree)
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skipped
        if "`" in node.value
    ]


def test_no_text_of_the_services_layer_holds_markdown() -> None:
    """A service gives a page plain words, and a page puts each one through `plain` (spec O11), which escapes
    Markdown. So a backtick in a service text reaches the reader as a backtick: the cost note "no charge on the
    platform `local`" showed both of its backticks in the cards table and in the cost section of a card (seen in the
    screenshots of telemetry plan Task 37)."""
    src = Path(lakehouse.__file__).resolve().parent
    found = {
        path.name: texts
        for path in sorted((src / "services").glob("*.py"))
        if (texts := _markdown_in_texts(path.read_text(encoding="utf-8")))
    }
    assert found == {}
    # the scan on a source that is made for this test: a text with a code mark, a docstring with one, a plain text
    scratch = 'def note():\n    """The note of `local`."""\n    return "no charge on `local`", "no charge"\n'
    assert _markdown_in_texts(scratch) == ["no charge on `local`"]


@pytest.mark.parametrize(
    ("backend", "raw", "words"),
    [
        ("launchd", "0", "ok"),
        ("launchd", "1", "failed (exit 1)"),
        ("launchd", "2", "failed (exit 2)"),
        ("launchd", "3", "skipped (exit 3)"),  # `lakehouse run` gives 3 when another run held the lease
        ("launchd", "(never", "no run yet"),  # `launchctl print` says `last exit code = (never exited)`
        ("launchd", None, "no run yet"),
        ("windows", "0", "ok"),
        ("windows", "267011", "no run yet"),  # SCHED_S_TASK_HAS_NOT_RUN
        ("windows", "267009", "running"),  # SCHED_S_TASK_RUNNING
        ("windows", "2147942402", "failed (exit 2147942402)"),
        ("windows", "-2147024894", "failed (exit -2147024894)"),
        ("systemd", "success", "ok"),
        ("systemd", "exit-code", "failed (exit-code)"),
        ("hf_jobs", "COMPLETED", "COMPLETED"),
        ("hf_jobs", None, "no run yet"),
        ("cron", None, "not kept by cron"),
    ],
)
def test_the_last_result_of_the_schedule_is_in_words(backend: Any, raw: str | None, words: str) -> None:
    """The owner's decision after the A/B review (CALT-AM1-IMPL-A-03): the Settings schedule showed the raw exit code
    of the last start (`2`), which needs outside knowledge. A backend keeps its raw result; the service gives the page
    words: ok, failed with the exit code (systemd gives a word of its own), the stage of the last HF job, no run yet."""
    assert last_result_text(ScheduleStatus(backend, True, True, "0 3 * * *", None, raw)) == words
