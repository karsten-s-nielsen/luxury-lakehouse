"""Where a run executes: the platform resolver, the processor facts and the resource attributes (telemetry spec B12)."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from lakehouse import platform_info
from lakehouse.platform_info import (
    PlatformInfo,
    ProcessorInfo,
    execution_context_of,
    read_processor,
    resolve_platform,
    resource_attributes,
)
from lakehouse.telemetry import RESOURCE_ATTRIBUTE_NAMES


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic"}, PlatformInfo("hf_jobs", "detected", "cpu-basic")),
        (
            {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic", "LAKEHOUSE_EXECUTION_CONTEXT": "local"},
            PlatformInfo("hf_jobs", "detected", "cpu-basic"),
        ),  # the marker wins over a key
        (
            {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic", "LAKEHOUSE_HF_FLAVOUR": "cpu-upgrade"},
            PlatformInfo("hf_jobs", "detected", "cpu-basic"),
        ),  # the platform's own flavour wins over the key too
        ({"HF_JOB_ID": "j1"}, PlatformInfo("hf_jobs", "detected", None)),
        (
            {"LAKEHOUSE_EXECUTION_CONTEXT": "hf_job", "LAKEHOUSE_HF_FLAVOUR": "cpu-upgrade"},
            PlatformInfo("hf_jobs", "key", "cpu-upgrade"),
        ),
        ({"LAKEHOUSE_EXECUTION_CONTEXT": "local"}, PlatformInfo("local", "key", None)),
        ({"LAKEHOUSE_EXECUTION_CONTEXT": "mainframe"}, PlatformInfo("mainframe", "key", None)),
        ({}, PlatformInfo("local", "default", None)),
        ({"HF_JOB_ID": "", "LAKEHOUSE_EXECUTION_CONTEXT": ""}, PlatformInfo("local", "default", None)),  # empty: unset
        # the flavour key with no context key: the platform is still the default, and the run says so
        ({"LAKEHOUSE_HF_FLAVOUR": "cpu-basic"}, PlatformInfo("local", "default", "cpu-basic")),
    ],
)
def test_the_resolver_order_is_marker_then_key_then_default(env: dict[str, str], expected: PlatformInfo) -> None:
    assert resolve_platform(env) == expected


@pytest.mark.parametrize(
    ("platform", "context"), [("hf_jobs", "hf_job"), ("local", "local"), ("mainframe", "mainframe")]
)
def test_the_execution_context_keeps_its_two_values(platform: str, context: str) -> None:
    # ADR-009: the run span's `execution_context` never changes its values, so an old run object still reads.
    assert execution_context_of(platform) == context


def test_the_processor_model_comes_from_cpuinfo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cpuinfo = tmp_path / "cpuinfo"
    cpuinfo.write_text("processor\t: 0\nmodel name\t: Test CPU @ 2.90GHz\n", encoding="utf-8")
    monkeypatch.setattr(platform_info.platform, "system", lambda: "Linux")
    assert read_processor({}, cpuinfo=cpuinfo).model == "Test CPU @ 2.90GHz"
    assert read_processor({}, cpuinfo=tmp_path / "missing").model is None
    assert read_processor({}, cpuinfo=cpuinfo).os_type == "linux"


def test_cpuinfo_with_no_model_name_gives_none(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cpuinfo = tmp_path / "cpuinfo"
    cpuinfo.write_text("processor\t: 0\nBogoMIPS\t: 50.00\n", encoding="utf-8")  # an ARM kernel names no model
    monkeypatch.setattr(platform_info.platform, "system", lambda: "Linux")
    assert read_processor({}, cpuinfo=cpuinfo).model is None


def test_macos_asks_sysctl_with_an_argument_list_and_a_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[Any, dict[str, Any]]] = []

    def run(args: Any, **kwargs: Any) -> Any:
        calls.append((args, kwargs))
        return subprocess.CompletedProcess(args, 0, stdout="Apple M2 Pro\n", stderr="")

    monkeypatch.setattr(platform_info.platform, "system", lambda: "Darwin")
    monkeypatch.setattr(platform_info.subprocess, "run", run)
    processor = read_processor({})
    assert (processor.model, processor.os_type) == ("Apple M2 Pro", "darwin")
    ((args, kwargs),) = calls
    assert args == ["/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"]  # a list: no shell reads it
    assert kwargs["timeout"] == 5
    assert not kwargs.get("shell", False)


# Each case makes its own exception. An exception object in the `parametrize` list keeps its traceback after the
# test, and with it the frames of the test and of the product code, to the end of the session (ADR-022).
@pytest.mark.parametrize(
    "make_failure",
    [
        lambda: OSError("no sysctl"),
        lambda: subprocess.TimeoutExpired("sysctl", 5),
        lambda: subprocess.CalledProcessError(1, "sysctl"),
    ],
    ids=["OSError", "TimeoutExpired", "CalledProcessError"],
)
def test_a_sysctl_failure_gives_no_model(
    monkeypatch: pytest.MonkeyPatch, make_failure: Callable[[], Exception]
) -> None:
    def run(args: Any, **kwargs: Any) -> Any:
        raise make_failure()

    monkeypatch.setattr(platform_info.platform, "system", lambda: "Darwin")
    monkeypatch.setattr(platform_info.subprocess, "run", run)
    assert read_processor({}).model is None


@pytest.mark.parametrize(("reported", "expected"), [("Intel64 Family 6", "Intel64 Family 6"), ("", None)])
def test_another_system_takes_the_name_that_python_reports(
    monkeypatch: pytest.MonkeyPatch, reported: str, expected: str | None
) -> None:
    monkeypatch.setattr(platform_info.platform, "system", lambda: "Windows")
    monkeypatch.setattr(platform_info.platform, "processor", lambda: reported)
    processor = read_processor({})
    assert (processor.model, processor.os_type) == (expected, "windows")


@pytest.mark.parametrize(
    ("machine", "arch"),
    [("x86_64", "amd64"), ("AMD64", "amd64"), ("arm64", "arm64"), ("aarch64", "arm64"), ("riscv64", "riscv64")],
)
def test_the_architecture_has_the_standard_value(monkeypatch: pytest.MonkeyPatch, machine: str, arch: str) -> None:
    # `host.arch` is a standard OpenTelemetry name, so the two common machines get its standard values.
    monkeypatch.setattr(platform_info.platform, "machine", lambda: machine)
    assert read_processor({}).arch == arch


def _system_count() -> int:
    affinity = getattr(os, "sched_getaffinity", None)
    return len(affinity(0)) if affinity is not None else (os.cpu_count() or 1)


@pytest.mark.parametrize(("value", "expected"), [("2", 2), ("2000m", None), ("", None), ("0", None), ("-1", None)])
def test_cpu_cores_counts_only_as_a_whole_number(value: str, expected: int | None) -> None:
    count = read_processor({"CPU_CORES": value}).cpu_count
    assert count == (expected if expected is not None else _system_count())


def test_no_cpu_cores_gives_the_count_of_the_system() -> None:
    assert read_processor({}).cpu_count == _system_count()
    assert read_processor({}).cpu_count >= 1


def test_the_resource_attributes_are_registered_and_leave_out_what_is_unknown() -> None:
    known = resource_attributes(
        PlatformInfo("hf_jobs", "detected", "cpu-basic"),
        ProcessorInfo(arch="amd64", model="Test CPU", os_type="linux", cpu_count=2),
        service_version="0.2.0",
    )
    assert known == {
        "service.name": "lakehouse",
        "service.version": "0.2.0",
        "lakehouse.platform": "hf_jobs",
        "lakehouse.platform_source": "detected",
        "lakehouse.instance_type": "cpu-basic",
        "lakehouse.cpu_count": 2,
        "host.arch": "amd64",
        "host.cpu.model.name": "Test CPU",
        "os.type": "linux",
    }
    assert set(known) == RESOURCE_ATTRIBUTE_NAMES  # every registered name has a source
    unknown = resource_attributes(
        PlatformInfo("local", "default", None),
        ProcessorInfo(arch="arm64", model=None, os_type="darwin", cpu_count=8),
        service_version="0.2.0",
    )
    assert "lakehouse.instance_type" not in unknown  # no key for a value that is not known: never an empty string
    assert "host.cpu.model.name" not in unknown
    assert unknown["lakehouse.platform_source"] == "default"
