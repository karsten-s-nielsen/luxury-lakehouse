"""Skeleton tests: package metadata, errors, JSON logging, secret masking and telemetry names."""

from __future__ import annotations

import ast
import io
import json
import logging
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

import lakehouse
from lakehouse import errors, telemetry
from lakehouse import logging as lh_logging
from lakehouse.mask import Masker

SECRET = "hf_abc123secretvalue"  # noqa: S105 - a fake test value, not a credential
SRC_ROOT = Path(lakehouse.__file__).resolve().parent


def test_version_is_string() -> None:
    assert isinstance(lakehouse.__version__, str)
    assert lakehouse.__version__


def test_errors_subclass_base() -> None:
    assert errors.__all__
    for name in errors.__all__:
        cls = getattr(errors, name)
        assert isinstance(cls, type)
        assert issubclass(cls, errors.LakehouseError)


def test_get_logger_writes_one_json_line(capsys: pytest.CaptureFixture[str]) -> None:
    lh_logging.get_logger("x").info("m", extra={"rows": 3})
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["msg"] == "m"
    assert record["rows"] == 3
    assert record["level"] == "INFO"
    assert record["logger"].endswith("x")
    assert "ts" in record


def test_secret_values_masked(capsys: pytest.CaptureFixture[str]) -> None:
    lh_logging.install_secret_masking({"HF_TOKEN": SECRET})
    try:
        lh_logging.get_logger("masking").info("token is %s", SECRET)
        print(f"printed {SECRET}")
        sys.stdout.flush()
        out = capsys.readouterr().out
    finally:
        lh_logging.remove_secret_masking()
    assert SECRET not in out
    assert out.count("***") >= 2


def test_secret_in_uncaught_exception_masked(tmp_path: Path) -> None:
    script = tmp_path / "boom.py"
    script.write_text(
        textwrap.dedent(
            """
            import os
            from lakehouse.logging import install_secret_masking
            install_secret_masking(os.environ)
            raise RuntimeError("leaked " + os.environ["HF_TOKEN"])
            """
        ),
        encoding="utf-8",
    )
    env = {**os.environ, "HF_TOKEN": SECRET}
    result = subprocess.run(  # noqa: S603
        [sys.executable, str(script)], capture_output=True, text=True, env=env, check=False, timeout=60
    )
    assert result.returncode != 0
    assert "RuntimeError" in result.stderr
    assert SECRET not in result.stderr
    assert "***" in result.stderr


def test_masker_masks_secret_split_across_chunks() -> None:
    masker = Masker([SECRET])
    out = io.BytesIO()
    stream = masker.stream(out)
    half = len(SECRET) // 2
    stream.feed(b"before " + SECRET[:half].encode())
    stream.feed(SECRET[half:].encode() + b" after\n")
    stream.close()
    text = out.getvalue().decode()
    assert SECRET not in text
    assert text == "before *** after\n"


def test_masker_ignores_short_values() -> None:
    masker = Masker(["abc", ""])
    assert masker.mask_bytes(b"abc def") == b"abc def"


def test_mask_wrapper_covers_failing_pytest(tmp_path: Path) -> None:
    test_file = tmp_path / "test_leak.py"
    test_file.write_text(
        textwrap.dedent(
            """
            import logging
            import os

            def test_leak():
                secret = os.environ["HF_TOKEN"]
                print("captured " + secret)
                logging.getLogger("child.logger").warning("logged %s", secret)
                assert secret == "something else"
            """
        ),
        encoding="utf-8",
    )
    env = {**os.environ, "HF_TOKEN": SECRET}
    cmd = [
        sys.executable,
        "-m",
        "lakehouse.mask",
        "--",
        sys.executable,
        "-m",
        "pytest",
        str(test_file),
        "-p",
        "no:cacheprovider",
        "-o",
        "addopts=",
        "--rootdir",
        str(tmp_path),
    ]
    result = subprocess.run(  # noqa: S603
        cmd, capture_output=True, text=True, env=env, cwd=tmp_path, check=False, timeout=120
    )
    combined = result.stdout + result.stderr
    assert "1 failed" in combined
    assert SECRET not in combined
    assert "***" in combined
    assert result.returncode == 1


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal forwarding; runs on macOS and Linux")
def test_mask_wrapper_forwards_sigterm(tmp_path: Path) -> None:
    child = tmp_path / "child.py"
    child.write_text(
        textwrap.dedent(
            """
            import signal
            import sys
            import time

            def handler(signum, frame):
                print("got-term", flush=True)
                sys.exit(7)

            signal.signal(signal.SIGTERM, handler)
            print("ready", flush=True)
            time.sleep(60)
            """
        ),
        encoding="utf-8",
    )
    proc = subprocess.Popen(  # noqa: S603
        [sys.executable, "-m", "lakehouse.mask", "--", sys.executable, str(child)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    deadline = time.monotonic() + 30
    line = ""
    while time.monotonic() < deadline:
        line = proc.stdout.readline()
        if "ready" in line:
            break
    assert "ready" in line
    proc.send_signal(signal.SIGTERM)
    rest, _ = proc.communicate(timeout=30)
    assert "got-term" in rest
    assert proc.returncode == 7


TELEMETRY = SRC_ROOT / "telemetry.py"
#: The seam functions that take a span name as their first argument (ADR-009; telemetry spec B6).
_SPAN_FUNCTIONS = frozenset({"step_span", "unit_span", "record_span", "record_skipped"})
#: The method of the object that a span function gives; it takes an event name as its first argument.
_EVENT_METHOD = "event"
#: The OpenTelemetry calls that make a span, a span event or an instrument. Only the seam may make them.
_SDK_CALLS = frozenset(
    {
        "start_as_current_span",
        "start_span",
        "add_event",
        "create_counter",
        "create_up_down_counter",
        "create_histogram",
        "create_gauge",
        "create_observable_counter",
        "create_observable_gauge",
        "create_observable_up_down_counter",
    }
)
_WATCHED = _SPAN_FUNCTIONS | _SDK_CALLS | {_EVENT_METHOD, "count_items"}


def _calls(root: Path) -> list[tuple[Path, str, object]]:
    """Every call of a watched function under `root`: (file, function name, first argument). The first argument is
    its value when it is a literal, else the AST node."""
    found: list[tuple[Path, str, object]] = []
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""
            if name in _WATCHED:
                first = node.args[0] if node.args else None
                found.append((path, name, first.value if isinstance(first, ast.Constant) else first))
    return found


def _string_constants(root: Path) -> set[str]:
    found: set[str] = set()
    for path in root.rglob("*.py"):
        if path == TELEMETRY:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                found.add(node.value)
    return found


def _name_problems(root: Path, *, seam: Path) -> list[str]:
    """Every call under `root` that breaks a name rule of ADR-009: a span, a span event or an instrument that the
    seam module `seam` did not make, and a span or event name that is not a registered string literal."""
    problems: list[str] = []
    for path, function, name in _calls(root):
        if path == seam or function == "count_items":
            continue  # the seam makes them; `count_items` holds its one metric name itself
        if function in _SDK_CALLS:
            problems.append(f"{path.name}: {function} outside lakehouse.telemetry")
            continue
        registry, label = (
            (telemetry.EVENT_NAMES, "EVENT_NAMES")
            if function == _EVENT_METHOD
            else (telemetry.SPAN_NAMES, "SPAN_NAMES")
        )
        if not isinstance(name, str):
            problems.append(f"{path.name}: the name of {function} must be a string literal")
        elif name not in registry:
            problems.append(f"{path.name}: {name!r} is not in {label}")
    return problems


def test_span_names_registered() -> None:
    """A literal registered name at every call site, and no span, event or instrument outside the seam."""
    assert _name_problems(SRC_ROOT, seam=TELEMETRY) == []


_USES_THE_SEAM = "from lakehouse.telemetry import record_span, unit_span\n"


@pytest.mark.parametrize(
    ("code", "problem"),
    [
        ('NAME = "lakehouse.compute.match"\nwith unit_span(NAME):\n    pass\n', "must be a string literal"),
        ('with unit_span("lakehouse.nope"):\n    pass\n', "is not in SPAN_NAMES"),
        ('record_span("lakehouse.nope", {}, start=None, end=None, log=None)\n', "is not in SPAN_NAMES"),
        ('def f(step):\n    name = "lakehouse.compute.result"\n    step.event(name, {})\n', "must be a string literal"),
        ('def f(step):\n    step.event("lakehouse.compute.nope", {})\n', "is not in EVENT_NAMES"),
        ('def f(meter):\n    return meter.create_counter("lakehouse.compute.items")\n', "create_counter outside"),
        ('def f(span):\n    span.add_event("lakehouse.compute.result")\n', "add_event outside"),
        ('def f(tracer):\n    return tracer.start_span("lakehouse.run")\n', "start_span outside"),
    ],
)
def test_the_name_guard_finds_each_kind_of_problem(tmp_path: Path, code: str, problem: str) -> None:
    # The guard above is green on the source tree, so this shows that it can fail: one scratch module per rule.
    (tmp_path / "scratch.py").write_text(_USES_THE_SEAM + code, encoding="utf-8")
    problems = _name_problems(tmp_path, seam=tmp_path / "telemetry.py")
    assert len(problems) == 1, problems
    assert problem in problems[0]


def test_the_name_guard_passes_registered_literals(tmp_path: Path) -> None:
    code = (
        'with unit_span("lakehouse.compute.match") as visit:\n'
        '    visit.event("lakehouse.compute.result", {})\n'
        'count_items("pitch_control", "input", "", 1)\n'
    )
    (tmp_path / "scratch.py").write_text(_USES_THE_SEAM + code, encoding="utf-8")
    assert _name_problems(tmp_path, seam=tmp_path / "telemetry.py") == []


def _unused_names(root: Path) -> dict[str, set[str]]:
    """The registered names that nothing under `root` uses, by registry. A span name is used when a span function
    opens it, an event name when an `event` call adds it, an attribute or resource attribute name when it is a string
    in a module other than the seam, and the one metric when a module other than the seam calls `count_items`."""
    calls = _calls(root)
    constants = _string_constants(root)
    opened = {name for _, function, name in calls if function in _SPAN_FUNCTIONS and isinstance(name, str)}
    added = {name for _, function, name in calls if function == _EVENT_METHOD and isinstance(name, str)}
    counted = any(function == "count_items" and path != TELEMETRY for path, function, _ in calls)
    unused: dict[str, set[str]] = {
        "SPAN_NAMES": set(telemetry.SPAN_NAMES - opened),
        "EVENT_NAMES": set(telemetry.EVENT_NAMES - added),
        "ATTRIBUTE_NAMES": set(telemetry.ATTRIBUTE_NAMES - constants),
        "RESOURCE_ATTRIBUTE_NAMES": set(telemetry.RESOURCE_ATTRIBUTE_NAMES - constants),
        "METRIC_NAMES": set() if counted else set(telemetry.METRIC_NAMES),
    }
    return {registry: names for registry, names in unused.items() if names}


def test_every_registered_name_is_used() -> None:
    """The name lists hold no dead names: each span name opens a span, each event name is added, each attribute name
    is set somewhere, and the metric is counted."""
    assert _unused_names(SRC_ROOT) == {}


def test_step_span_logs_source_rows_and_timing(capsys: pytest.CaptureFixture[str]) -> None:
    log = lh_logging.get_logger("step-test")
    with telemetry.step_span("lakehouse.run.write", {"lakehouse.module_id": "idsse_public"}, log=log) as step:
        step.set("lakehouse.rows", 3)
    with (
        pytest.raises(RuntimeError, match="boom"),
        telemetry.step_span("lakehouse.run.parse", {"lakehouse.provider": "idsse"}, log=log),
    ):
        raise RuntimeError("boom")
    ok, failed = (json.loads(line) for line in capsys.readouterr().out.splitlines()[-2:])
    assert (ok["msg"], ok["source"], ok["rows"], ok["status"]) == ("lakehouse.run.write", "idsse_public", 3, "ok")
    assert ok["module_id"] == "idsse_public"
    assert isinstance(ok["elapsed_ms"], int)
    assert (failed["msg"], failed["source"], failed["status"]) == ("lakehouse.run.parse", "idsse", "error")
    assert "rows" not in failed


def test_step_span_refuses_unregistered_names() -> None:
    log = lh_logging.get_logger("step-test")
    with pytest.raises(ValueError, match="SPAN_NAMES"), telemetry.step_span("lakehouse.nope", log=log):  # type: ignore[arg-type]
        pass
    with (
        pytest.raises(ValueError, match="ATTRIBUTE_NAMES"),
        telemetry.step_span(
            "lakehouse.run",
            {"lakehouse.nope": 1},  # type: ignore[dict-item]
            log=log,
        ),
    ):
        pass
    with telemetry.step_span("lakehouse.run", log=log) as step, pytest.raises(ValueError, match="ATTRIBUTE_NAMES"):
        step.set("lakehouse.nope", 1)  # type: ignore[arg-type]


#: The resource attribute names that are standard OpenTelemetry names; every other registered name is `lakehouse.*`.
_STANDARD_RESOURCE_NAMES = frozenset({"service.name", "service.version", "host.arch", "host.cpu.model.name", "os.type"})


def test_telemetry_names_are_namespaced() -> None:
    assert telemetry.SPAN_NAMES
    assert telemetry.ATTRIBUTE_NAMES
    assert telemetry.EVENT_NAMES
    assert telemetry.METRIC_NAMES
    assert _STANDARD_RESOURCE_NAMES < telemetry.RESOURCE_ATTRIBUTE_NAMES
    own = telemetry.SPAN_NAMES | telemetry.ATTRIBUTE_NAMES | telemetry.EVENT_NAMES | telemetry.METRIC_NAMES
    for name in own | (telemetry.RESOURCE_ATTRIBUTE_NAMES - _STANDARD_RESOURCE_NAMES):
        assert name.startswith("lakehouse.")


def test_logging_uses_no_root_handlers() -> None:
    lh_logging.get_logger("y")
    assert not any(isinstance(h, lh_logging.JsonLineHandler) for h in logging.getLogger().handlers)
