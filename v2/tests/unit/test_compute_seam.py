"""The run's compute phase: layered build/compute alternation + `run_compute` orchestration (spec D2/D8/D9; Task 1).

A calc run does a full dbt build, then **layer-1** compute steps (spadl_actions, pitch_control, shape_graphs) writing
bronze, then a `+fct_actions` build, then the **layer-2** step (line_breaking) that reads `fct_actions`, then a
`+fct_tracking_metrics` build that repopulates the staging + mart views. A run with no compute steps is today's single
build, unchanged. `run_compute(layer=N)` runs only the steps of that layer; a failing step (or a step's failing match)
is recorded via the run's ErrorSink and the rest still run.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
from driverkit import points as _points
from driverkit import run_group as _run_group
from driverkit import run_group_with_reader as _run_group_with_reader
from lakekit import LakeKit
from opentelemetry.trace import StatusCode
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings

import lakehouse.runs.run as run_module
from lakehouse.compute import input_key as ik
from lakehouse.compute.backend import pitch_control_backend
from lakehouse.compute.base import COMPUTE_L1_SELECT, COMPUTE_MART_SELECT, ComputeOutcome, run_compute
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.config.model import ResourceCaps
from lakehouse.runs.dbt import DbtResult
from lakehouse.runs.run import RunResult, run_ingestion
from lakehouse.telemetry import install_providers

if TYPE_CHECKING:
    from lakehouse.catalog.working import WorkingCatalog

MODULE = "idsse_public"
CAPS = ResourceCaps()
SRC = Path(__file__).resolve().parents[2] / "src"


def _drop_error(**kwargs: Any) -> None:
    """A typed no-op ErrorSink for tests that do not assert on recorded errors (a bare lambda is untyped)."""
    return None


def _adapter() -> FakeAdapter:
    natives = ("J03WPY", "J03WMX")
    files = {(native, "events"): f"{native}-a\n{native}-b".encode() for native in natives}
    return FakeAdapter(MODULE, "idsse", "public", [entry(MODULE, native) for native in natives], files)


def _run(kit: LakeKit, **kwargs: Any) -> RunResult:
    save_settings(kit.storage, [active(MODULE)])
    return run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={MODULE: _adapter()},
        parsers={"idsse": FakeParser("idsse")},
        now=lambda: NOW,
        work_dir=kit.base / "work",
        **kwargs,
    )


def _dbt_recorder(order: list[Any]) -> Any:
    def dbt(cat: Any, *, run_id: str, caps: Any, select: str | None = None) -> DbtResult:
        order.append(("dbt", select))
        return DbtResult(success=True, results=[], run_results_key=f"runs/dbt/{run_id}/run_results.json")

    return dbt


def _wrap(order: list[Any], label: str, real: Any) -> Any:
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        order.append(label)
        return real(*args, **kwargs)

    return wrapped


class _OneCard:
    """What every fake single step needs for the step protocol: the code modules of its one card (the summary event
    of the step names their digest)."""

    name: str

    @property
    def code_modules(self) -> dict[str, tuple[str, ...]]:
        return {self.name: ("lakehouse.compute.control",)}


class _RecordingStep(_OneCard):
    """A fake compute step that records `("compute", layer)` when it runs (spec D9 layers)."""

    output_table = "recording_values"
    input_select = "+fct_tracking_frames"

    def __init__(self, order: list[Any], *, layer: int) -> None:
        self._order = order
        self.layer = layer
        self.name = f"recording_l{layer}"

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: Any = None
    ) -> ComputeOutcome:
        self._order.append(("compute", self.layer))
        return ComputeOutcome(step=self.name, matches=0, rows=0, empty_matches=0, failed_matches=0)


def test_finish_runs_layered_build_compute_alternation(kit: LakeKit, monkeypatch: Any) -> None:
    # spec D9: full build -> layer-1 compute -> +fct_actions -> layer-2 compute -> +fct_tracking_metrics
    order: list[Any] = []
    monkeypatch.setattr(run_module, "run_resolution", _wrap(order, "resolve", run_module.run_resolution))
    monkeypatch.setattr(run_module, "maintain_tables", _wrap(order, "maintain", run_module.maintain_tables))
    monkeypatch.setattr(run_module, "run_cleanup", _wrap(order, "cleanup", run_module.run_cleanup))
    result = _run(
        kit, dbt=_dbt_recorder(order), compute=[_RecordingStep(order, layer=1), _RecordingStep(order, layer=2)]
    )
    assert result.status == "ok"
    assert order == [
        "resolve",
        ("dbt", None),
        ("compute", 1),
        ("dbt", COMPUTE_L1_SELECT),
        ("compute", 2),
        ("dbt", COMPUTE_MART_SELECT),
        "maintain",
        "cleanup",
    ]


def test_layer2_build_runs_after_layer1_compute(kit: LakeKit) -> None:
    # fct_actions (the +fct_actions middle build) is built only after the layer-1 compute wrote spadl_actions bronze
    order: list[Any] = []
    _run(kit, dbt=_dbt_recorder(order), compute=[_RecordingStep(order, layer=1), _RecordingStep(order, layer=2)])
    assert order.index(("compute", 1)) < order.index(("dbt", COMPUTE_L1_SELECT)) < order.index(("compute", 2))


def test_empty_compute_is_a_single_unselected_build(kit: LakeKit) -> None:
    order: list[Any] = []
    result = _run(kit, dbt=_dbt_recorder(order), compute=[])
    assert result.status == "ok"
    assert order == [("dbt", None)]


def test_run_compute_runs_only_the_requested_layer() -> None:
    seen: list[str] = []

    def mk(step_name: str, step_layer: int) -> Any:
        class Step(_OneCard):
            name, output_table, input_select, layer = step_name, "t", "", step_layer

            def __call__(
                self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: Any = None
            ) -> ComputeOutcome:
                seen.append(step_name)
                return ComputeOutcome(step=step_name, matches=0, rows=0, empty_matches=0, failed_matches=0)

        return Step()

    steps = [mk("a1", 1), mk("b2", 2), mk("c1", 1)]
    run_compute(
        cast("WorkingCatalog", None),
        run_id="r",
        caps=CAPS,
        now=lambda: NOW,
        steps=steps,
        layer=1,
        error=_drop_error,
    )
    assert seen == ["a1", "c1"]  # only the layer-1 steps ran


def test_run_compute_records_a_failing_step_and_runs_the_rest() -> None:
    recorded: list[dict[str, Any]] = []

    def error(**kwargs: Any) -> None:
        recorded.append(kwargs)

    class Boom(_OneCard):
        name, output_table, input_select, layer = "boom", "x", "", 1

        def __call__(
            self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: Any = None
        ) -> ComputeOutcome:
            raise RuntimeError("kaboom")

    class Fine(_OneCard):
        name, output_table, input_select, layer = "fine", "y", "", 1

        def __call__(
            self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: Any = None
        ) -> ComputeOutcome:
            return ComputeOutcome(step="fine", matches=1, rows=1, empty_matches=0, failed_matches=0)

    result = run_compute(
        cast("WorkingCatalog", None),
        run_id="r",
        caps=CAPS,
        now=lambda: NOW,
        steps=[Boom(), Fine()],
        layer=1,
        error=error,
    )
    assert [o.step for o in result.outcomes] == ["fine"]
    assert len(recorded) == 1
    assert recorded[0]["kind"] == "compute_failed"
    assert recorded[0]["severity"] == "error"
    assert "boom" in recorded[0]["message"]


def _silly_kicks_names(node: ast.AST) -> list[str]:
    """The dotted silly-kicks names that an import statement binds: the module path and each imported name."""
    if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("silly_kicks"):
        return [f"{node.module}.{alias.name}" for alias in node.names]
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names if alias.name.split(".")[0] == "silly_kicks"]
    return []


def test_the_calc_layer_imports_no_private_silly_kicks_name() -> None:
    # The calc layer uses the public silly-kicks API only (telemetry spec A1): a name with a leading underscore in
    # any part of the path has no stability promise.
    offenders: list[str] = []
    for path in sorted((SRC / "lakehouse" / "compute").glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            for name in _silly_kicks_names(node):
                if any(part.startswith("_") for part in name.split(".")):
                    offenders.append(f"{path.name}:{getattr(node, 'lineno', 0)} {name}")
    assert offenders == []


# --- the driver's spans and events (telemetry spec B2, B3, B4; telemetry plan Task 14) -------------------------------


def _attributes(carrier: Any) -> dict[str, Any]:
    return dict(carrier.attributes or {})


def _events(spans: Any, name: str) -> list[Any]:
    return [event for span in spans for event in span.events if event.name == name]


def test_each_visit_has_one_span_with_one_result_event_for_each_card() -> None:
    spans, _lines = _run_group(matches=[11, 12, 13], results={"a": "written", "b": "done"})
    visits = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert [_attributes(s)["lakehouse.match_key"] for s in visits] == [11, 12, 13]
    for span in visits:
        assert _attributes(span)["lakehouse.step"] == "a+b"
        results = [e for e in span.events if e.name == "lakehouse.compute.result"]
        assert {_attributes(e)["lakehouse.card"]: _attributes(e)["lakehouse.outcome"] for e in results} == {
            "a": "written",
            "b": "done",
        }
        assert all(
            {"lakehouse.check_ms", "lakehouse.build_ms", "lakehouse.score_ms", "lakehouse.write_ms", "lakehouse.rows"}
            <= set(_attributes(e))
            for e in results
        )


@pytest.mark.parametrize(("private", "visibility"), [(False, "public"), (True, "private")])
def test_a_visit_span_says_the_visibility_of_its_match(private: bool, visibility: str) -> None:
    spans, _ = _run_group(matches=[11], results={"a": "done"}, private=private)
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert _attributes(visit)["lakehouse.visibility"] == visibility


def test_the_step_span_names_the_step_the_layer_the_backend_and_the_libraries() -> None:
    spans, _ = _run_group(matches=[11], results={"a": "written", "b": "done"})
    (step,) = [s for s in spans if s.name == "lakehouse.compute.step"]
    assert _attributes(step) == {
        "lakehouse.step": "a+b",
        "lakehouse.layer": 1,
        "lakehouse.backend": pitch_control_backend(),
        "lakehouse.library_versions": ik.library_versions(ik.TRACKING_LIBRARIES),
        "lakehouse.state": "ok",
    }
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert visit.parent is not None and step.context is not None
    assert visit.parent.span_id == step.context.span_id  # a visit is a child of its step


def test_the_events_hold_what_the_log_lines_hold() -> None:  # spec §8 item 12
    spans, lines = _run_group(matches=[11, 12], results={"a": "written", "b": "empty"})
    from_events = sorted(
        (
            _attributes(e)["lakehouse.card"],
            _attributes(s)["lakehouse.match_key"],
            _attributes(e)["lakehouse.outcome"],
            _attributes(e)["lakehouse.rows"],
        )
        for s in spans
        for e in s.events
        if e.name == "lakehouse.compute.result"
    )
    from_lines = sorted(
        (getattr(r, "step"), getattr(r, "match_key"), getattr(r, "outcome"), getattr(r, "rows"))  # noqa: B009
        for r in lines
        if r.msg == "compute match"
    )
    assert from_events == from_lines
    assert len(from_events) == 4
    for event, line in (
        ("lakehouse.check_ms", "check_ms"),
        ("lakehouse.build_ms", "build_ms"),
        ("lakehouse.score_ms", "score_ms"),
        ("lakehouse.write_ms", "write_ms"),
    ):
        in_events = sorted(_attributes(e)[event] for e in _events(spans, "lakehouse.compute.result"))
        assert in_events == sorted(getattr(r, line) for r in lines if r.msg == "compute match")
    summaries = {_attributes(e)["lakehouse.card"]: _attributes(e) for e in _events(spans, "lakehouse.compute.summary")}
    steps = [r for r in lines if r.msg == "compute step"]
    assert len(steps) == 2
    for record in steps:
        summary = summaries[getattr(record, "step")]  # noqa: B009
        for event, line in (
            ("lakehouse.matches", "matches"),
            ("lakehouse.rows", "rows"),
            ("lakehouse.empty_matches", "empty_matches"),
            ("lakehouse.failed_matches", "failed_matches"),
            ("lakehouse.deferred_matches", "deferred_matches"),
        ):
            assert summary[event] == getattr(record, line), (event, summary)


def test_a_compute_match_line_holds_the_span_of_its_visit() -> None:
    # The line is written before the visit span ends, so a log reader can join a line to its span (spec B11).
    spans, lines = _run_group(matches=[11], results={"a": "written"})
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    (line,) = [r for r in lines if r.msg == "compute match"]
    assert visit.context is not None
    assert getattr(line, "span_id", None) == format(visit.context.span_id, "016x")


def test_a_failed_member_marks_the_visit_and_names_the_error_type() -> None:
    errors: list[dict[str, Any]] = []
    spans, _ = _run_group(matches=[11], results={"a": ValueError("bad frame"), "b": "written"}, errors=errors)
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert visit.status.status_code is StatusCode.ERROR
    assert _attributes(visit)["lakehouse.state"] == "failed"
    results = {_attributes(e)["lakehouse.card"]: _attributes(e) for e in visit.events}
    assert results["a"]["lakehouse.outcome"] == "failed"
    assert results["a"]["lakehouse.error_type"] == "ValueError"
    assert "lakehouse.error_type" not in results["b"] and results["b"]["lakehouse.outcome"] == "written"
    assert "bad frame" not in str([_attributes(e) for e in visit.events]) + str(_attributes(visit))
    assert [e["message"] for e in errors] == ["a: match_key=11 failed: ValueError: bad frame"]  # it stays in ops_errors


def test_a_failure_before_any_scorer_fails_the_visit_for_every_member() -> None:
    spans, _ = _run_group(matches=[11], results=RuntimeError("no frame"), members=("a", "b"))
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert visit.status.status_code is StatusCode.ERROR
    results = [_attributes(e) for e in visit.events if e.name == "lakehouse.compute.result"]
    assert [(r["lakehouse.card"], r["lakehouse.outcome"], r["lakehouse.error_type"]) for r in results] == [
        ("a", "failed", "RuntimeError"),
        ("b", "failed", "RuntimeError"),
    ]


def test_a_match_that_is_not_reached_has_no_span_and_is_in_the_summary() -> None:
    spans, _ = _run_group(matches=[11, 12, 13], results={"a": "written"}, may_start=[True, False])
    assert len([s for s in spans if s.name == "lakehouse.compute.match"]) == 1
    (summary,) = _events(spans, "lakehouse.compute.summary")
    assert _attributes(summary)["lakehouse.deferred_matches"] == 2


def test_an_abandoned_visit_reports_abandoned_for_every_member() -> None:
    spans, _ = _run_group(
        matches=[11], results=ComputeAbandoned("stop"), members=("a", "b"), counts=[("a", "input", "", 9)]
    )
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert {_attributes(e)["lakehouse.outcome"] for e in visit.events} == {"abandoned"}
    assert [e.name for e in visit.events] == ["lakehouse.compute.result"] * 2  # the counts of a part are not sent
    assert visit.status.status_code is not StatusCode.ERROR  # a deferred match is not a failure


def test_a_step_that_visits_no_match_still_reports_its_summary() -> None:  # Review Focus 1
    spans, _ = _run_group(matches=[], results={"a": "written"})
    (summary,) = _events(spans, "lakehouse.compute.summary")
    assert _attributes(summary)["lakehouse.matches"] == 0 and _attributes(summary)["lakehouse.card"] == "a"


def test_the_summary_names_the_code_digest_of_the_cards_key() -> None:
    spans, _ = _run_group(matches=[11], results={"a": "written"}, code_modules={"a": ("lakehouse.compute.control",)})
    (summary,) = _events(spans, "lakehouse.compute.summary")
    assert _attributes(summary)["lakehouse.code_digest"] == ik.code_digest(("lakehouse.compute.control",))


def test_count_events_and_the_counter_hold_the_same_sums() -> None:
    spans, reader = _run_group_with_reader(matches=[11, 12], counts=[("a", "rejected", "unrecognized_event", 2)])
    counts = _events(spans, "lakehouse.compute.count")
    assert [_attributes(e) for e in counts] == [
        {
            "lakehouse.card": "a",
            "lakehouse.kind": "rejected",
            "lakehouse.reason": "unrecognized_event",
            "lakehouse.items": 2,
        }
    ] * 2
    events = sum(_attributes(e)["lakehouse.items"] for e in counts)
    assert events == 4 == _points(reader, "lakehouse.compute.items")[0].value


def test_a_step_that_raises_as_a_whole_reports_a_zero_summary_for_each_card_and_ends_failed() -> None:
    # Telemetry plan decision 3: the page then shows the card with a failed run, not with no run.
    class _Broken:
        names = ("a", "b")
        output_tables = ("a_values", "b_values")
        layer = 1
        input_select = "+x"

        @property
        def code_modules(self) -> dict[str, tuple[str, ...]]:
            return dict.fromkeys(self.names, ("lakehouse.compute.control",))

        def __call__(self, cat: Any, **_: Any) -> Any:
            raise RuntimeError("discovery failed")

    providers = install_providers("memory")
    errors: list[dict[str, Any]] = []

    def error(**kw: Any) -> None:
        errors.append(kw)

    try:
        run_compute(
            cast("Any", None),
            run_id="r",
            caps=CAPS,
            now=lambda: NOW,
            steps=[cast("Any", _Broken())],
            layer=1,
            error=cast("Any", error),
        )
        assert providers.span_exporter is not None
        (step,) = [s for s in providers.span_exporter.get_finished_spans() if s.name == "lakehouse.compute.step"]
    finally:
        install_providers("off")
    assert step.status.status_code is StatusCode.ERROR
    assert (_attributes(step)["lakehouse.state"], _attributes(step)["lakehouse.error_type"]) == (
        "failed",
        "RuntimeError",
    )
    summaries = [_attributes(e) for e in step.events if e.name == "lakehouse.compute.summary"]
    assert [s["lakehouse.card"] for s in summaries] == ["a", "b"]
    for summary in summaries:
        counts = {name: summary[name] for name in summary if name.endswith("matches") or name.endswith("rows")}
        assert set(counts.values()) == {0} and len(counts) == 5
    assert [e["kind"] for e in errors] == ["compute_failed", "compute_failed"]


def test_a_step_whose_code_digest_cannot_be_made_is_a_failed_step_and_the_run_goes_on() -> None:
    # Review finding SKTI-B-04. A step failure is a `compute_failed` row, and the run goes on (§12.3). That holds
    # also when the failure is the digest of the step's code: the driver makes it inside the step's failure handling.
    class _Step:
        output_tables = ("x_values",)
        layer = 1
        input_select = "+x"

        def __init__(self, name: str, module: str) -> None:
            self.names = (name,)
            self.code_modules = {name: (module,)}
            self.ran = False

        def __call__(self, cat: Any, **_: Any) -> Any:
            self.ran = True
            return (ComputeOutcome(self.names[0], 1, 2, 0, 0),)

    no_code = _Step("a", "lakehouse.compute.a_module_that_is_gone")
    good = _Step("b", "lakehouse.compute.control")
    providers = install_providers("memory")
    errors: list[dict[str, Any]] = []

    def error(**kw: Any) -> None:
        errors.append(kw)

    try:
        result = run_compute(
            cast("Any", None),
            run_id="r",
            caps=CAPS,
            now=lambda: NOW,
            steps=[cast("Any", no_code), cast("Any", good)],
            layer=1,
            error=cast("Any", error),
        )
        assert providers.span_exporter is not None
        steps = [s for s in providers.span_exporter.get_finished_spans() if s.name == "lakehouse.compute.step"]
    finally:
        install_providers("off")
    assert (no_code.ran, good.ran) == (False, True)  # a step with no digest has no skip key: it does not run
    assert [outcome.step for outcome in result.outcomes] == ["b"]
    assert [(e["kind"], e["severity"]) for e in errors] == [("compute_failed", "error")]
    assert errors[0]["message"].startswith("a: ModuleNotFoundError: ")
    failed, ended = steps
    assert (_attributes(failed)["lakehouse.state"], _attributes(failed)["lakehouse.error_type"]) == (
        "failed",
        "ModuleNotFoundError",
    )
    (summary,) = [_attributes(e) for e in failed.events if e.name == "lakehouse.compute.summary"]
    assert summary["lakehouse.card"] == "a" and "lakehouse.code_digest" not in summary  # no digest: none is told
    (told,) = [_attributes(e) for e in ended.events if e.name == "lakehouse.compute.summary"]
    assert told["lakehouse.code_digest"] == ik.code_digest(("lakehouse.compute.control",))


def test_the_library_warnings_of_a_step_are_one_log_line_for_each_card_and_class() -> None:
    spans, lines = _run_group(
        matches=[11, 12], results={"a": "written", "b": "done"}, warns=[RuntimeWarning, RuntimeWarning, UserWarning]
    )
    told = sorted(
        (getattr(r, "step"), getattr(r, "card"), getattr(r, "warning"), getattr(r, "count"))  # noqa: B009
        for r in lines
        if r.msg == "compute warnings"
    )
    assert told == [
        ("a+b", "a", "RuntimeWarning", 4),
        ("a+b", "a", "UserWarning", 2),
        ("a+b", "b", "RuntimeWarning", 4),
        ("a+b", "b", "UserWarning", 2),
    ]
    in_events = sorted(
        (_attributes(e)["lakehouse.card"], _attributes(e)["lakehouse.reason"], _attributes(e)["lakehouse.items"])
        for e in _events(spans, "lakehouse.compute.count")
        if _attributes(e)["lakehouse.kind"] == "warning"
    )
    one_visit = [
        ("a", "RuntimeWarning", 2),
        ("a", "UserWarning", 1),
        ("b", "RuntimeWarning", 2),
        ("b", "UserWarning", 1),
    ]
    assert in_events == sorted(one_visit * 2)  # two matches
    assert "a library warning" not in str([_attributes(e) for s in spans for e in s.events])  # never the message


def test_with_telemetry_off_the_log_lines_are_the_same() -> None:
    install_providers("off")
    _, lines = _run_group(matches=[11], results={"a": "written"}, install=False)
    assert [r.msg for r in lines if str(r.msg).startswith("compute ")] == ["compute match", "compute step"]
    assert [r.msg for r in lines][-1] == "lakehouse.compute.step"  # the one new line, from the step span
