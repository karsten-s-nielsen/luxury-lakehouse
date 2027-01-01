"""The OpenTelemetry SDK provider factory, the cycle-2 span attributes (spec §7.1; plan Task 1) and the calc-layer
seam functions: unit spans, span events, finished spans with given times, the item counter and the resource
(telemetry spec B6, B12)."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta

import pytest
from driverkit import points
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
from opentelemetry.trace import StatusCode

from lakehouse import telemetry
from lakehouse.telemetry import (
    ATTRIBUTE_NAMES,
    EVENT_NAMES,
    METRIC_NAMES,
    RESOURCE_ATTRIBUTE_NAMES,
    SPAN_NAMES,
    Step,
    count_items,
    install_providers,
    record_skipped,
    record_span,
    step_span,
    unit_span,
)

_LOG = logging.getLogger("lakehouse.test")


@pytest.fixture(autouse=True)
def _providers_off_after_each_test() -> Iterator[None]:
    yield
    install_providers("off")


def test_new_attribute_names_registered() -> None:
    assert {
        "lakehouse.layer",
        "lakehouse.state",
        "lakehouse.execution_context",
        "lakehouse.flavour",
    } <= ATTRIBUTE_NAMES


def test_providers_off_is_noop() -> None:
    providers = install_providers("off")
    try:
        assert providers.span_exporter is None
        with step_span("lakehouse.run.write", {"lakehouse.layer": "bronze"}, log=_LOG):
            pass  # no SDK: records nothing, does not raise
    finally:
        install_providers("off")


def test_providers_memory_records_span_with_attributes() -> None:
    providers = install_providers("memory")
    try:
        with step_span("lakehouse.run.write", {"lakehouse.layer": "bronze"}, log=_LOG):
            pass
        assert providers.span_exporter is not None
        write = next(s for s in providers.span_exporter.get_finished_spans() if s.name == "lakehouse.run.write")
        assert write.attributes is not None
        assert write.attributes["lakehouse.layer"] == "bronze"
        assert write.attributes["lakehouse.state"] == "ok"
    finally:
        install_providers("off")


def test_skipped_step_emits_span() -> None:
    providers = install_providers("memory")
    try:
        record_skipped("lakehouse.run.dbt", {"lakehouse.layer": "dbt"}, log=_LOG)
        assert providers.span_exporter is not None
        dbt = next(s for s in providers.span_exporter.get_finished_spans() if s.name == "lakehouse.run.dbt")
        assert dbt.attributes is not None
        assert dbt.attributes["lakehouse.state"] == "skipped"
        assert dbt.end_time is not None and dbt.start_time is not None and dbt.end_time >= dbt.start_time
    finally:
        install_providers("off")


# --- the calc-layer seam (telemetry spec B6) -------------------------------------------------------------------------


class _NullExporter(SpanExporter):
    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        return SpanExportResult.SUCCESS


def _spans(providers: telemetry.TelemetryProviders) -> tuple[ReadableSpan, ...]:
    assert providers.span_exporter is not None
    return providers.span_exporter.get_finished_spans()


def test_the_calc_layer_names_are_registered() -> None:
    assert {"lakehouse.compute.step", "lakehouse.compute.match", "lakehouse.dbt.model"} <= SPAN_NAMES
    assert {"lakehouse.delegate.fanout", "lakehouse.delegate.match", "lakehouse.delegate.jobs"} <= SPAN_NAMES
    assert EVENT_NAMES == {
        "lakehouse.compute.result",
        "lakehouse.compute.count",
        "lakehouse.compute.summary",
        "lakehouse.delegate.source",  # the three events of a fan-out (delegation spec D17)
        "lakehouse.delegate.unit",
        "lakehouse.delegate.job",
    }
    assert METRIC_NAMES == {"lakehouse.compute.items"}
    assert RESOURCE_ATTRIBUTE_NAMES == {
        "service.name",
        "service.version",
        "lakehouse.platform",
        "lakehouse.platform_source",
        "lakehouse.instance_type",
        "lakehouse.cpu_count",
        "host.arch",
        "host.cpu.model.name",
        "os.type",
    }
    assert {
        "lakehouse.card",
        "lakehouse.step",
        "lakehouse.model",
        "lakehouse.outcome",
        "lakehouse.kind",
        "lakehouse.reason",
        "lakehouse.items",
        "lakehouse.matches",
        "lakehouse.empty_matches",
        "lakehouse.failed_matches",
        "lakehouse.deferred_matches",
        "lakehouse.check_ms",
        "lakehouse.build_ms",
        "lakehouse.score_ms",
        "lakehouse.write_ms",
        "lakehouse.backend",
        "lakehouse.library_versions",
        "lakehouse.error_type",
        "lakehouse.code_digest",
        "lakehouse.platform_source",  # also on the run span (telemetry plan decision 2)
    } <= ATTRIBUTE_NAMES


def test_a_unit_span_carries_its_events_and_writes_no_log_line(caplog: pytest.LogCaptureFixture) -> None:
    providers = install_providers("memory")
    with (
        caplog.at_level(logging.INFO),
        unit_span("lakehouse.compute.match", {"lakehouse.step": "s", "lakehouse.match_key": 7}) as visit,
    ):
        visit.event("lakehouse.compute.result", {"lakehouse.card": "s", "lakehouse.outcome": "written"})
    (span,) = _spans(providers)
    assert [event.name for event in span.events] == ["lakehouse.compute.result"]
    assert dict(span.events[0].attributes or {}) == {"lakehouse.card": "s", "lakehouse.outcome": "written"}
    assert not [record for record in caplog.records if record.msg == "lakehouse.compute.match"]
    assert span.attributes is not None and span.attributes["lakehouse.state"] == "ok"


def test_a_step_span_takes_events_too_and_still_writes_its_log_line(caplog: pytest.LogCaptureFixture) -> None:
    providers = install_providers("memory")
    with (
        caplog.at_level(logging.INFO),
        step_span("lakehouse.compute.step", {"lakehouse.step": "s"}, log=_LOG) as step,
    ):
        step.event("lakehouse.compute.summary", {"lakehouse.card": "s", "lakehouse.matches": 3})
    (span,) = _spans(providers)
    assert [event.name for event in span.events] == ["lakehouse.compute.summary"]
    assert [record.msg for record in caplog.records] == ["lakehouse.compute.step"]


def test_fail_sets_the_error_status_and_does_not_raise() -> None:
    providers = install_providers("memory")
    with unit_span("lakehouse.compute.match") as visit:
        visit.fail("ValueError")
    (span,) = _spans(providers)
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes is not None
    assert span.attributes["lakehouse.error_type"] == "ValueError"
    assert span.attributes["lakehouse.state"] == "failed"


def test_a_unit_span_whose_body_raises_is_failed_and_the_exception_propagates() -> None:
    providers = install_providers("memory")
    with pytest.raises(RuntimeError, match="boom"), unit_span("lakehouse.compute.match"):
        raise RuntimeError("boom")
    (span,) = _spans(providers)
    assert span.attributes is not None and span.attributes["lakehouse.state"] == "failed"
    assert span.status.status_code is StatusCode.ERROR


def test_record_span_keeps_the_given_times(caplog: pytest.LogCaptureFixture) -> None:
    providers = install_providers("memory")
    start = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
    with caplog.at_level(logging.INFO):
        record_span(
            "lakehouse.dbt.model",
            {"lakehouse.model": "fct_actions"},
            start=start,
            end=start + timedelta(seconds=2),
            log=_LOG,
        )
    (span,) = _spans(providers)
    assert span.start_time is not None and span.end_time is not None
    assert span.end_time - span.start_time == 2_000_000_000
    assert span.start_time == int(start.timestamp()) * 1_000_000_000
    assert [getattr(r, "elapsed_ms", None) for r in caplog.records if r.msg == "lakehouse.dbt.model"] == [2000]


def test_record_span_is_a_child_of_the_current_span() -> None:
    providers = install_providers("memory")
    start = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
    with step_span("lakehouse.run.dbt", log=_LOG):
        record_span("lakehouse.dbt.model", {"lakehouse.model": "m"}, start=start, end=start, log=_LOG)
    spans = {span.name: span for span in _spans(providers)}
    model, build = spans["lakehouse.dbt.model"], spans["lakehouse.run.dbt"]
    assert model.parent is not None and build.context is not None
    assert model.parent.span_id == build.context.span_id


def test_record_span_refuses_a_time_without_a_zone() -> None:
    install_providers("memory")
    naive = datetime(2026, 11, 25, 3, 0, 0)
    with pytest.raises(ValueError, match="time zone"):
        record_span("lakehouse.dbt.model", {}, start=naive, end=naive, log=_LOG)


def _an_unknown_event(step: Step) -> None:
    step.event("lakehouse.compute.unknown", {})  # type: ignore[arg-type]


def _an_unknown_attribute(step: Step) -> None:
    step.event("lakehouse.compute.result", {"lakehouse.unknown": 1})  # type: ignore[dict-item]


@pytest.mark.parametrize(
    ("call", "registry"), [(_an_unknown_event, "EVENT_NAMES"), (_an_unknown_attribute, "ATTRIBUTE_NAMES")]
)
def test_an_unregistered_name_is_refused(call: Callable[[Step], None], registry: str) -> None:
    install_providers("memory")
    with pytest.raises(ValueError, match=registry), unit_span("lakehouse.compute.match") as visit:
        call(visit)


def test_an_unregistered_span_name_is_refused_by_every_span_function() -> None:
    install_providers("memory")
    moment = datetime(2026, 11, 25, tzinfo=UTC)
    with pytest.raises(ValueError, match="SPAN_NAMES"), unit_span("lakehouse.nope"):  # type: ignore[arg-type]
        pass
    with pytest.raises(ValueError, match="SPAN_NAMES"):
        record_span("lakehouse.nope", {}, start=moment, end=moment, log=_LOG)  # type: ignore[arg-type]


def test_count_items_reaches_an_in_memory_reader() -> None:
    reader = InMemoryMetricReader()
    install_providers("memory", metric_reader=reader)
    count_items("pitch_control", "input", "", 5)
    count_items("pitch_control", "input", "", 7)
    (point,) = points(reader, "lakehouse.compute.items")
    assert point.value == 12
    assert dict(point.attributes) == {
        "lakehouse.card": "pitch_control",
        "lakehouse.kind": "input",
        "lakehouse.reason": "",
    }


def test_count_items_with_telemetry_off_does_nothing() -> None:
    install_providers("off")
    count_items("pitch_control", "input", "", 1)  # the API with no SDK: a no-op, never an error


def test_the_resource_takes_registered_names_only() -> None:
    providers = install_providers("memory", resource={"service.name": "lakehouse", "lakehouse.platform": "local"})
    with unit_span("lakehouse.compute.match"):
        pass
    (span,) = _spans(providers)
    assert span.resource.attributes["lakehouse.platform"] == "local"
    assert span.resource.attributes["service.name"] == "lakehouse"
    with pytest.raises(ValueError, match="RESOURCE_ATTRIBUTE_NAMES"):
        install_providers("memory", resource={"deployment.environment": "x"})  # type: ignore[dict-item]


def test_an_operators_resource_attribute_is_on_the_resource(monkeypatch: pytest.MonkeyPatch) -> None:  # spec B12
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=staging")
    providers = install_providers("memory", resource={"service.name": "lakehouse"})
    with unit_span("lakehouse.compute.match"):
        pass
    (span,) = _spans(providers)
    assert span.resource.attributes["deployment.environment"] == "staging"  # for a Collector; never stored


def test_export_mode_installs_no_metric_reader() -> None:
    install_providers("export", exporter=_NullExporter())
    count_items("pitch_control", "input", "", 1)  # no reader: it stores nothing and does not raise
