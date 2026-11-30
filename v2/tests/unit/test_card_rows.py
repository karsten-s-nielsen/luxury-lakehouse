"""The card rows: the calc-layer telemetry that the run stores in three lake tables (telemetry spec B7).

The spans come from the compute driver itself (`driverkit.run_group`), so a row is checked against what the driver
really sends: a visit span with its result and count events, and a step span with its summary events and the run's
resource.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest
from driverkit import run_group
from namekit import unregistered_names, untyped_names
from opentelemetry.sdk.trace import ReadableSpan

from lakehouse import card_rows
from lakehouse.card_rows import CardRowBuffer
from lakehouse.compute import input_key as ik
from lakehouse.compute.backend import pitch_control_backend
from lakehouse.observability import InMemorySink
from lakehouse.telemetry import RESOURCE_ATTRIBUTE_NAMES, install_providers, record_span, step_span, unit_span
from lakehouse.telemetry_export import LakeSpanExporter

HF_RESOURCE: dict[str, Any] = {
    "service.name": "lakehouse",
    "service.version": "0.2.0",
    "lakehouse.platform": "hf_jobs",
    "lakehouse.platform_source": "detected",
    "lakehouse.instance_type": "cpu-basic",
    "lakehouse.cpu_count": 2,
    "host.arch": "amd64",
    "host.cpu.model.name": "Test CPU @ 2.90GHz",
    "os.type": "linux",
}
#: A local machine: no instance type, and an operating system that names no processor model.
LOCAL_RESOURCE: dict[str, Any] = {
    "service.name": "lakehouse",
    "service.version": "0.2.0",
    "lakehouse.platform": "local",
    "lakehouse.platform_source": "default",
    "lakehouse.cpu_count": 12,
    "host.arch": "arm64",
    "os.type": "darwin",
}
T0 = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
RATE_DATE = "2026-10-26"


@pytest.fixture
def conn(tmp_path: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"ATTACH '{(tmp_path / 'lake.duckdb').as_posix()}' AS lake")
    return con


def _rows(conn: duckdb.DuckDBPyConnection, sql: str) -> list[tuple[Any, ...]]:
    return conn.execute(sql).fetchall()


def _spans_of(name: str, **run: Any) -> tuple[ReadableSpan, ...]:
    spans, _lines = run_group(**run)
    return tuple(span for span in spans if span.name == name)


def _visit_spans(
    *, matches: Sequence[int], results: Mapping[str, Any], counts: Sequence[tuple[str, Any, str, int]] = (), **run: Any
) -> tuple[ReadableSpan, ...]:
    return _spans_of("lakehouse.compute.match", matches=matches, results=results, counts=counts, **run)


def _step_span(*, cards: Sequence[str], resource: Mapping[str, Any], **run: Any) -> ReadableSpan:
    (span,) = _spans_of(
        "lakehouse.compute.step", matches=[11], results=dict.fromkeys(cards, "written"), resource=resource, **run
    )
    return span


def _model_span(model: str, *, card: str | None, state: str = "ok", seconds: int = 3) -> ReadableSpan:
    providers = install_providers("memory", resource=cast("Any", HF_RESOURCE))
    attributes: dict[Any, Any] = {"lakehouse.model": model, "lakehouse.state": state}
    if card is not None:
        attributes["lakehouse.card"] = card
    try:
        log = __import__("logging").getLogger("lakehouse.test")
        with step_span("lakehouse.run.dbt", log=log):
            record_span("lakehouse.dbt.model", attributes, start=T0, end=T0 + timedelta(seconds=seconds), log=log)
        assert providers.span_exporter is not None
        (span,) = [s for s in providers.span_exporter.get_finished_spans() if s.name == "lakehouse.dbt.model"]
    finally:
        install_providers("off")
    return span


def _buffer(rate: float | None = None) -> CardRowBuffer:
    return CardRowBuffer(rate_usd_per_hour=rate, rate_table_date=RATE_DATE)


def test_a_visit_span_becomes_match_rows_and_count_rows(conn: duckdb.DuckDBPyConnection) -> None:
    buffer = CardRowBuffer(rate_usd_per_hour=0.01, rate_table_date="2026-10-26")
    for span in _visit_spans(
        matches=[11], results={"a": "written", "b": "done"}, counts=[("a", "rejected", "unrecognized_event", 2)]
    ):
        buffer.add_span(span)
    assert buffer.pending() == 3
    assert buffer.drain(conn, run_id="r1") == 3
    assert _rows(conn, "SELECT card, outcome FROM lake.main.ops_card_matches ORDER BY card") == [
        ("a", "written"),
        ("b", "done"),
    ]
    assert _rows(conn, "SELECT card, kind, reason, items FROM lake.main.ops_card_counts") == [
        ("a", "rejected", "unrecognized_event", 2),
    ]
    assert buffer.pending() == 0 and buffer.drain(conn, run_id="r1") == 0


def test_a_match_row_holds_what_the_result_event_holds(conn: duckdb.DuckDBPyConnection) -> None:
    (span,) = _visit_spans(matches=[11], results={"a": "written"}, private=True)
    (event,) = [e for e in span.events if e.name == "lakehouse.compute.result"]
    told = dict(event.attributes or {})
    buffer = _buffer()
    buffer.add_span(span)
    buffer.drain(conn, run_id="r1")
    assert _rows(
        conn,
        "SELECT run_id, card, step, match_key, visibility, outcome, rows, check_ms, build_ms, score_ms, write_ms, "
        "error_type FROM lake.main.ops_card_matches",
    ) == [
        (
            "r1",
            "a",
            "a",
            11,
            "private",
            "written",
            2,
            told["lakehouse.check_ms"],
            told["lakehouse.build_ms"],
            told["lakehouse.score_ms"],
            told["lakehouse.write_ms"],
            None,
        )
    ]
    assert span.start_time is not None
    (started,) = _rows(conn, "SELECT epoch_us(started_at) FROM lake.main.ops_card_matches")[0]
    assert started == span.start_time // 1000  # the start of the visit, to the microsecond


def test_a_match_row_holds_the_ids_of_its_visit_span(conn: duckdb.DuckDBPyConnection) -> None:
    (span,) = _visit_spans(matches=[11], results={"a": "written"})
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    buffer.add_span(span)
    buffer.drain(conn, run_id="r1")
    assert span.context is not None
    assert _rows(conn, "SELECT trace_id, span_id FROM lake.main.ops_card_matches") == [
        (format(span.context.trace_id, "032x"), format(span.context.span_id, "016x")),
    ]


def test_a_failed_card_keeps_the_class_of_its_error_and_never_the_message(conn: duckdb.DuckDBPyConnection) -> None:
    (span,) = _visit_spans(matches=[11], results={"a": ValueError("secret value 4711"), "b": "written"})
    buffer = _buffer()
    buffer.add_span(span)
    buffer.drain(conn, run_id="r1")
    assert _rows(conn, "SELECT card, outcome, error_type FROM lake.main.ops_card_matches ORDER BY card") == [
        ("a", "failed", "ValueError"),
        ("b", "written", None),
    ]
    stored = str(_rows(conn, "SELECT * FROM lake.main.ops_card_matches"))
    assert "4711" not in stored


def test_a_step_span_becomes_one_run_row_for_each_card_with_the_run_context(conn: Any) -> None:
    buffer = CardRowBuffer(rate_usd_per_hour=0.01, rate_table_date="2026-10-26")
    buffer.add_span(_step_span(cards=("a", "b"), resource=HF_RESOURCE))
    buffer.drain(conn, run_id="r1")
    assert _rows(
        conn,
        "SELECT card, unit, platform, instance_type, cpu_count, rate_usd_per_hour "
        "FROM lake.main.ops_card_runs ORDER BY card",
    ) == [
        ("a", "step", "hf_jobs", "cpu-basic", 2, 0.01),
        ("b", "step", "hf_jobs", "cpu-basic", 2, 0.01),
    ]


def test_a_run_row_holds_the_summary_the_step_facts_and_the_resource(conn: Any) -> None:
    span = _step_span(cards=("a", "b"), resource=HF_RESOURCE)
    buffer = _buffer(0.01)
    buffer.add_span(span)
    buffer.drain(conn, run_id="r1")
    assert span.context is not None and span.start_time is not None and span.end_time is not None
    assert _rows(
        conn,
        "SELECT run_id, name, layer, state, matches, rows, empty_matches, failed_matches, deferred_matches, backend, "
        "library_versions, code_digest, platform_source, cpu_model, cpu_arch, os_type, service_version, "
        "rate_table_date, trace_id, span_id, duration_ms FROM lake.main.ops_card_runs WHERE card = 'a'",
    ) == [
        (
            "r1",
            "a+b",
            1,
            "ok",
            1,
            2,
            0,
            0,
            0,
            pitch_control_backend(),
            ik.library_versions(ik.TRACKING_LIBRARIES),
            ik.code_digest(("lakehouse.compute.control",)),
            "detected",
            "Test CPU @ 2.90GHz",
            "amd64",
            "linux",
            "0.2.0",
            RATE_DATE,
            format(span.context.trace_id, "032x"),
            format(span.context.span_id, "016x"),
            (span.end_time - span.start_time) // 1_000_000,
        )
    ]


def test_a_local_run_row_has_no_instance_type_and_no_model_name(conn: Any) -> None:
    buffer = _buffer(0.0)
    buffer.add_span(_step_span(cards=("a",), resource=LOCAL_RESOURCE))
    buffer.drain(conn, run_id="r1")
    assert _rows(
        conn,
        "SELECT platform, platform_source, instance_type, cpu_model, rate_usd_per_hour FROM lake.main.ops_card_runs",
    ) == [("local", "default", None, None, 0.0)]


def test_a_rate_that_is_not_known_is_stored_as_null_and_never_as_zero(conn: Any) -> None:
    buffer = _buffer(None)
    buffer.add_span(_step_span(cards=("a",), resource=HF_RESOURCE))
    buffer.drain(conn, run_id="r1")
    assert _rows(conn, "SELECT rate_usd_per_hour FROM lake.main.ops_card_runs") == [(None,)]


def test_an_unregistered_resource_attribute_is_never_stored(conn: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # An operator's `OTEL_RESOURCE_ATTRIBUTES` are on the resource, for a Collector. The lake never holds them.
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "team.secret=x-4711")
    span = _step_span(cards=("a",), resource=LOCAL_RESOURCE)
    assert span.resource.attributes["team.secret"] == "x-4711"  # it is on the span, so the test can fail
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    buffer.add_span(span)
    buffer.drain(conn, run_id="r1")
    row = conn.execute("SELECT * FROM lake.main.ops_card_runs").fetchone()
    assert row is not None
    assert "x-4711" not in [str(value) for value in row]


def test_a_dbt_model_span_with_a_card_becomes_one_run_row(conn: Any) -> None:
    buffer = _buffer(0.01)
    buffer.add_span(_model_span("fct_actions", card="fct_actions", seconds=3))
    buffer.drain(conn, run_id="r1")
    assert _rows(
        conn,
        "SELECT card, unit, name, layer, state, matches, backend, code_digest, duration_ms, platform, "
        "epoch_us(started_at) FROM lake.main.ops_card_runs",
    ) == [
        (
            "fct_actions",
            "dbt_model",
            "fct_actions",
            None,
            "ok",
            None,
            None,
            None,
            3000,
            "hf_jobs",
            int(T0.timestamp()) * 1_000_000,
        )
    ]


def test_a_dbt_model_span_without_a_card_gives_no_row(conn: Any) -> None:
    buffer = _buffer()
    buffer.add_span(_model_span("dim_teams", card=None))
    assert buffer.pending() == 0
    assert buffer.drain(conn, run_id="r1") == 0


def test_a_span_that_is_not_a_card_span_is_refused() -> None:
    providers = install_providers("memory")
    try:
        with step_span("lakehouse.run.dbt", log=__import__("logging").getLogger("lakehouse.test")):
            pass
        assert providers.span_exporter is not None
        (span,) = providers.span_exporter.get_finished_spans()
    finally:
        install_providers("off")
    with pytest.raises(ValueError, match=r"lakehouse\.run\.dbt"):
        _buffer().add_span(span)


def test_a_step_span_without_the_run_resource_is_refused() -> None:
    # A run row needs the platform and the processor of the run. A span from a process with no resource cannot give
    # them, and a row with an invented platform would be a wrong fact. The buffer keeps the refusal for the run
    # (review finding CALT-IMPL-A-C1): an error out of `add_span` ends in the span processor of the SDK, which
    # writes it to its own logger, and the run never learns of it.
    (span,) = _spans_of("lakehouse.compute.step", matches=[11], results={"a": "written"})
    buffer = _buffer()
    buffer.add_span(span)
    assert buffer.pending() == 0  # no row of the span is held
    (cause,) = buffer.take_refusals()
    assert cause.startswith("lakehouse.compute.step: ValueError: ") and "'lakehouse.platform'" in cause
    assert buffer.take_refusals() == []  # a refusal is given once


def test_a_refused_visit_span_leaves_no_row_of_its_first_events() -> None:
    # The first result event of the visit is whole and the second has no outcome. No row of the span is held: a
    # visit with the row of one card and not of the other would read as a visit that the other card did not make.
    whole: dict[Any, Any] = {
        "lakehouse.card": "a",
        "lakehouse.outcome": "written",
        "lakehouse.rows": 3,
        "lakehouse.check_ms": 1,
        "lakehouse.build_ms": 2,
        "lakehouse.score_ms": 3,
        "lakehouse.write_ms": 4,
    }
    visit: dict[Any, Any] = {"lakehouse.step": "a+b", "lakehouse.match_key": 11, "lakehouse.visibility": "public"}
    providers = install_providers("memory", resource=cast("Any", HF_RESOURCE))
    try:
        with unit_span("lakehouse.compute.match", visit) as unit:
            unit.event("lakehouse.compute.result", whole)
            unit.event("lakehouse.compute.result", {"lakehouse.card": "b"})
        assert providers.span_exporter is not None
        (span,) = providers.span_exporter.get_finished_spans()
    finally:
        install_providers("off")
    buffer = _buffer()
    buffer.add_span(span)
    assert buffer.pending() == 0
    assert buffer.take_refusals() == ["lakehouse.compute.match: KeyError: 'lakehouse.outcome'"]


def test_a_card_span_that_the_exporter_of_a_run_cannot_store_is_kept_for_the_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The path of a real run: the span processor of the SDK calls the exporter when a span ends, and it catches
    # every error of the exporter. Here the providers have no resource, so the step span cannot give its run row.
    buffer = _buffer()
    install_providers("export", exporter=LakeSpanExporter(InMemorySink(), cards=buffer))
    summary: dict[Any, Any] = {
        "lakehouse.card": "a",
        "lakehouse.matches": 1,
        "lakehouse.rows": 3,
        "lakehouse.empty_matches": 0,
        "lakehouse.failed_matches": 0,
        "lakehouse.deferred_matches": 0,
        "lakehouse.code_digest": "d" * 64,
    }
    try:
        with caplog.at_level("WARNING"):
            log = __import__("logging").getLogger("lakehouse.test")
            with step_span("lakehouse.compute.step", {"lakehouse.step": "a", "lakehouse.layer": 1}, log=log) as step:
                step.event("lakehouse.compute.summary", summary)
    finally:
        install_providers("off")
    assert buffer.pending() == 0
    (cause,) = buffer.take_refusals()
    assert "'lakehouse.platform'" in cause
    assert [record.name for record in caplog.records if record.name.startswith("opentelemetry")] == []


def test_a_summary_with_no_code_digest_gives_a_run_row_with_none(conn: Any) -> None:
    # A step that failed before its digest was made tells none (review finding SKTI-B-04). Its run row is stored.
    summary: dict[Any, Any] = {
        "lakehouse.card": "a",
        "lakehouse.matches": 0,
        "lakehouse.rows": 0,
        "lakehouse.empty_matches": 0,
        "lakehouse.failed_matches": 0,
        "lakehouse.deferred_matches": 0,
    }
    providers = install_providers("memory", resource=cast("Any", HF_RESOURCE))
    try:
        log = __import__("logging").getLogger("lakehouse.test")
        with step_span("lakehouse.compute.step", {"lakehouse.step": "a", "lakehouse.layer": 1}, log=log) as step:
            step.event("lakehouse.compute.summary", summary)
            step.fail("ModuleNotFoundError")
        assert providers.span_exporter is not None
        (span,) = providers.span_exporter.get_finished_spans()
    finally:
        install_providers("off")
    buffer = _buffer()
    buffer.add_span(span)
    assert (buffer.pending(), buffer.take_refusals()) == (1, [])
    buffer.drain(conn, run_id="r1")
    assert _rows(conn, "SELECT card, state, code_digest FROM lake.main.ops_card_runs") == [("a", "failed", None)]


def test_the_rows_of_two_drains_stay_apart(conn: Any) -> None:
    buffer = _buffer()
    first, second = _visit_spans(matches=[11, 12], results={"a": "written"})
    buffer.add_span(first)
    assert buffer.drain(conn, run_id="r1") == 1
    buffer.add_span(second)
    assert buffer.drain(conn, run_id="r1") == 1
    assert _rows(conn, "SELECT match_key FROM lake.main.ops_card_matches ORDER BY match_key") == [(11,), (12,)]


# --- the names that the reader looks for (telemetry spec O8) ----------------------------------------------------------


def test_each_name_that_the_card_rows_read_is_in_the_register() -> None:
    """A producer writes each name as a literal at its call site, and the register holds it (ADR-009). This module
    reads the spans back: it held 25 names as plain text, so a renamed attribute passed the type check and the rows
    lost a column (review finding SKTI-R-B07). Each name is in a register, and the module holds each with the type
    of its register: as a typed constant, or as the argument of a typed read."""
    assert unregistered_names(card_rows) == []
    assert untyped_names(card_rows) == []
    context = card_rows._CONTEXT  # pyright: ignore[reportPrivateUsage]
    assert {attribute for _column, attribute, _needed in context} <= RESOURCE_ATTRIBUTE_NAMES
    assert len(context) == 8


def test_the_name_check_sees_a_name_that_is_plain_text_and_one_that_no_register_holds() -> None:
    """The two helpers of the check, on a module that is made for this test."""
    import types

    source = (
        "from typing import Final\n"
        'STEP: Final[SpanName] = "lakehouse.compute.step"\n'
        'PLAIN: Final = "lakehouse.compute.match"\n'
        "def read(told):\n"
        '    """lakehouse.not_a_name is a word of a docstring."""\n'
        '    card = _attribute(told, "lakehouse.card")\n'
        '    gone = told["lakehouse.renamed_attribute"]\n'
        '    rows = told.get("lakehouse.rows")\n'
        "    return card, gone, rows\n"
    )
    module = types.ModuleType("made_for_the_test")
    module.__dict__["__source__"] = source

    import inspect

    kept = inspect.getsource
    inspect.getsource = lambda found: source if found is module else kept(found)  # type: ignore[assignment]
    try:
        assert unregistered_names(module) == ["line 7: lakehouse.renamed_attribute"]
        assert untyped_names(module) == [
            "line 3: lakehouse.compute.match",
            "line 7: lakehouse.renamed_attribute",
            "line 8: lakehouse.rows",
        ]
    finally:
        inspect.getsource = kept
