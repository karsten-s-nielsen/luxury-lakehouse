"""Where a run executes: the platform, the instance type and the processor (telemetry spec B12).

Telemetry names the place of a run in generic terms. `platform` is where the run executes (`local` or `hf_jobs`
today; a new platform is a new value). `instance_type` is the machine class on that platform (an HF Jobs flavour such
as `cpu-basic`; not known on `local`). One resolver gives them from the run's environment, in one order: the markers
that the platform itself sets, then the two keys that an operator sets, then the default `local`. The resolver also
says which of the three it used, so a default is visible as a default.

The processor facts are what the operating system tells: the architecture, the model name, the system type and the
number of CPUs that the process may use. They go to the resource of the run's tracer provider with the platform, so
every span of the run carries them once (`resource_attributes`).
"""

from __future__ import annotations

import os
import platform
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final, Literal

if TYPE_CHECKING:
    from collections.abc import Mapping

    from lakehouse.telemetry import AttributeValue, ResourceAttributeName

__all__ = [
    "HF_JOBS",
    "HF_JOB_CONTEXT",
    "LOCAL",
    "PlatformInfo",
    "PlatformSource",
    "ProcessorInfo",
    "execution_context_of",
    "platform_of_context",
    "read_processor",
    "resolve_platform",
    "resource_attributes",
]

#: How the resolver found the platform: a marker of the platform itself, an operator's key, or the default.
PlatformSource = Literal["detected", "key", "default"]

# The names of a platform have their one definition here (telemetry spec O7). The rate table and the spend of a
# run (`observability.py`) read them from this module.
#: The platform of a run on the operator's own machine. It is free, and it is the default.
LOCAL: Final = "local"
#: The platform of a run as an HF Job.
HF_JOBS: Final = "hf_jobs"
#: The value of the run span's `execution_context` (ADR-012) for `hf_jobs`: the one platform whose name differs from
#: its value on the span. The span's values never change (ADR-009).
HF_JOB_CONTEXT: Final = "hf_job"
_CONTEXT_OF_PLATFORM: Final = {HF_JOBS: HF_JOB_CONTEXT}
_PLATFORM_OF_CONTEXT: Final = {context: name for name, context in _CONTEXT_OF_PLATFORM.items()}
#: HF Jobs sets these in every job (measured on 2026-11-25: `HF_JOB_FLAVOR` is the flavour name, `CPU_CORES` the
#: whole number of CPUs of the flavour).
_HF_JOB_MARKER: Final = "HF_JOB_ID"
_HF_JOB_FLAVOUR: Final = "HF_JOB_FLAVOR"
_CPU_ALLOWANCE: Final = "CPU_CORES"
#: The operator's keys (ADR-012).
_CONTEXT_KEY: Final = "LAKEHOUSE_EXECUTION_CONTEXT"
_FLAVOUR_KEY: Final = "LAKEHOUSE_HF_FLAVOUR"
#: `platform.machine()` -> the standard `host.arch` value of OpenTelemetry, for the machines that v2 runs on.
_STANDARD_ARCH: Final = {"x86_64": "amd64", "amd64": "amd64", "arm64": "arm64", "aarch64": "arm64"}
_SYSCTL: Final = ("/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string")
_SYSCTL_TIMEOUT_SECONDS: Final = 5


@dataclass(frozen=True)
class PlatformInfo:
    """Where a run executes. `platform` is `local`, `hf_jobs`, or the value of a key that names another place.
    `instance_type` is None where it is not known."""

    platform: str
    source: PlatformSource
    instance_type: str | None


@dataclass(frozen=True)
class ProcessorInfo:
    """What the run executes on. `model` is None where the operating system gives no model name. `os_type` is
    `linux`, `darwin` or `windows`. `cpu_count` is the number of CPUs that the process may use."""

    arch: str
    model: str | None
    os_type: str
    cpu_count: int

    @property
    def name(self) -> str:
        """The model name, or the architecture where the operating system gives none."""
        return self.model or self.arch


def resolve_platform(env: Mapping[str, str]) -> PlatformInfo:
    """The platform and the instance type of the run with the environment `env`.

    1. A process with `HF_JOB_ID` runs on `hf_jobs`, and `HF_JOB_FLAVOR` is its instance type. The markers win, so a
       wrong key cannot hide where a run executes.
    2. With no marker, the keys: `LAKEHOUSE_EXECUTION_CONTEXT` (`local`, or `hf_job` for `hf_jobs`; another value
       passes through as the platform) and `LAKEHOUSE_HF_FLAVOUR` (the instance type).
    3. With no marker and no context key: `local`, as a default.

    An empty value counts as unset.
    """
    if env.get(_HF_JOB_MARKER):
        return PlatformInfo(HF_JOBS, "detected", env.get(_HF_JOB_FLAVOUR) or None)
    instance_type = env.get(_FLAVOUR_KEY) or None
    context = env.get(_CONTEXT_KEY)
    if context:
        return PlatformInfo(platform_of_context(context), "key", instance_type)
    return PlatformInfo(LOCAL, "default", instance_type)


def execution_context_of(platform_name: str) -> str:
    """The `execution_context` of the run span for a platform: `hf_job` for `hf_jobs`, and the platform's own name
    for every other one. The span's values never change (ADR-009), so an old run object still reads."""
    return _CONTEXT_OF_PLATFORM.get(platform_name, platform_name)


def platform_of_context(execution_context: str) -> str:
    """The platform that an `execution_context` of the run span names: `hf_jobs` for `hf_job`, and the value itself
    for every other one. It is the other direction of `execution_context_of`."""
    return _PLATFORM_OF_CONTEXT.get(execution_context, execution_context)


def read_processor(env: Mapping[str, str], *, cpuinfo: Path = Path("/proc/cpuinfo")) -> ProcessorInfo:
    """The processor of this process, as far as the operating system tells it. No failure here stops a run: a fact
    that cannot be read is None (the model) or the system's own count (the CPUs)."""
    system = platform.system().lower()
    machine = platform.machine()
    return ProcessorInfo(
        arch=_STANDARD_ARCH.get(machine.lower(), machine.lower()),
        model=_model_name(system, cpuinfo),
        os_type=system,
        cpu_count=_cpu_count(env),
    )


def _model_name(system: str, cpuinfo: Path) -> str | None:
    if system == "linux":
        return _cpuinfo_model(cpuinfo)
    if system == "darwin":
        return _sysctl_model()
    return platform.processor().strip() or None


def _cpuinfo_model(cpuinfo: Path) -> str | None:
    """The first `model name` of `/proc/cpuinfo`. An ARM kernel writes no such line: None."""
    try:
        text = cpuinfo.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    for line in text.splitlines():
        key, _, value = line.partition(":")
        if key.strip() == "model name" and value.strip():
            return value.strip()
    return None


def _sysctl_model() -> str | None:
    """The brand string that macOS gives. The command is a fixed argument list with no shell and a short timeout."""
    try:
        done = subprocess.run(  # noqa: S603 - a fixed argument list, no shell, no outside input
            list(_SYSCTL), capture_output=True, text=True, timeout=_SYSCTL_TIMEOUT_SECONDS, check=True
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout.strip() or None


def _cpu_count(env: Mapping[str, str]) -> int:
    """The CPUs that the process may use: the platform's allowance where it gives a whole number (`CPU_CORES` on HF
    Jobs, where the system reports the CPUs of the whole host), else the affinity count where the system has one,
    else the count that the system reports."""
    allowance = env.get(_CPU_ALLOWANCE, "")
    if allowance.isascii() and allowance.isdigit() and int(allowance) > 0:
        return int(allowance)
    affinity = getattr(os, "sched_getaffinity", None)
    if affinity is not None:
        return len(affinity(0))
    return os.cpu_count() or 1


def resource_attributes(
    platform_info: PlatformInfo, processor: ProcessorInfo, *, service_version: str
) -> dict[ResourceAttributeName, AttributeValue]:
    """The resource attributes of a run's tracer provider. A value that is not known has no key: never an empty
    string that reads as a value."""
    attributes: dict[ResourceAttributeName, AttributeValue] = {
        "service.name": "lakehouse",
        "service.version": service_version,
        "lakehouse.platform": platform_info.platform,
        "lakehouse.platform_source": platform_info.source,
        "lakehouse.cpu_count": processor.cpu_count,
        "host.arch": processor.arch,
        "os.type": processor.os_type,
    }
    if platform_info.instance_type is not None:
        attributes["lakehouse.instance_type"] = platform_info.instance_type
    if processor.model is not None:
        attributes["host.cpu.model.name"] = processor.model
    return attributes
