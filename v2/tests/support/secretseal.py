"""The test suite's secret seal (local-install spec §13.1; plan Task 3).

Every test sees exactly the registry secrets that it declares, and nothing else:

- An autouse fixture removes every registry name from the environment and points `LAKEHOUSE_CREDENTIALS_FILE` at an
  empty credentials file, so no test, and no subprocess that a test starts, loads the operator's file (the Mac's holds
  the lake's key). A default-tier test declares nothing, so it is sealed.
- A test of an opt-in tier (`live`, `hf`, `hf_job`, `hf_space`, `bench`, `heavy`, `install`) declares its secrets with
  `@pytest.mark.secrets(*required, optional=(...))`, on the function or the module. Each declared name comes from the
  session's start environment (an HF Job's platform secrets) or else from the operator's credentials file, read once
  into a private map and never into the environment. A required name that is missing fails the test with the name;
  it never skips.
- A session-scoped fixture runs before the per-test seal, so it reads a secret through `secret_for_session`, never
  through `os.environ`.

The root `conftest.py` imports the fixtures and calls `check_declarations` and `register_markers`; the seal's own tests
run it in an inner session.
"""

from __future__ import annotations

import functools
import os
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Final

import pytest
from credkit import make_owner_only
from pydantic import SecretStr

from lakehouse.credentials import CREDENTIALS_FILE_ENV, SECRET_REGISTRY, read_credentials

__all__ = [
    "HF_JOB_SECRETS",
    "HF_SPACE_SECRETS",
    "OPT_IN_MARKERS",
    "SESSION_ENV",
    "check_declarations",
    "declared_secrets_only",
    "declared_value",
    "empty_credentials_file",
    "operator_credentials",
    "register_markers",
    "secret_for_session",
]

OPT_IN_MARKERS: Final = frozenset({"live", "hf", "hf_job", "hf_space", "hf_launch", "bench", "heavy", "install"})
# The secrets of the hf_job tier, which runs inside an owner-launched HF Job with the Job's secrets: the HF token, and
# the gateway key and the pining token that the run path reads from the environment when a test needs them.
HF_JOB_SECRETS: Final = pytest.mark.secrets(
    "HF_TOKEN", optional=("HF_S3_ACCESS_KEY_ID", "HF_S3_SECRET_ACCESS_KEY", "PINING_FOR_THE_DATA_TOKEN")
)
# The secrets of the hf_space tier: the Space's data token, and the job-control token of the schedule tests (they fall
# back to HF_TOKEN without it, as the Space does).
HF_SPACE_SECRETS: Final = pytest.mark.secrets("HF_TOKEN", optional=("LAKEHOUSE_HF_JOBS_TOKEN",))
# The environment at the session's start, before any test runs: an HF Job's platform secrets live here.
SESSION_ENV: Final[Mapping[str, str]] = dict(os.environ)


@functools.cache
def operator_credentials() -> Mapping[str, str]:
    """The operator's credentials file (the one `SESSION_ENV` names, or the default path), read once into a private
    map. Only an opt-in test that declares a secret ever reaches it."""
    return read_credentials(SESSION_ENV).values


def declared_value(name: str) -> str | None:
    """A declared secret's value: from the session's start environment, else from the operator's credentials file."""
    return SESSION_ENV.get(name) or operator_credentials().get(name)


def secret_for_session(name: str) -> SecretStr:
    """A secret for a session-scoped fixture of an opt-in tier, which runs before the per-test seal."""
    value = declared_value(name)
    if not value:
        pytest.fail(f"{name} is required and is missing from the environment and the credentials file", pytrace=False)
    return SecretStr(value)


def register_markers(config: pytest.Config) -> None:
    """The seal's markers, for a session whose ini file does not list them (the seal's own inner sessions)."""
    config.addinivalue_line("markers", "secrets(*names, optional=()): the registry secrets that an opt-in test needs")
    for marker in sorted(OPT_IN_MARKERS):
        config.addinivalue_line("markers", f"{marker}: an opt-in tier")


def _has_opt_in(item: pytest.Item) -> bool:
    return any(item.get_closest_marker(marker) is not None for marker in OPT_IN_MARKERS)


def check_declarations(items: list[pytest.Item]) -> None:
    """A default-tier test may declare no secret: the seal is the default tier's guarantee."""
    wrong = [item.nodeid for item in items if item.get_closest_marker("secrets") is not None and not _has_opt_in(item)]
    if wrong:
        raise pytest.UsageError(
            "a default-tier test may declare no secret (local-install spec 13.1); mark it as an opt-in tier or drop "
            "the secrets marker: " + ", ".join(wrong)
        )


def _declared(item: pytest.Item) -> tuple[tuple[str, ...], tuple[str, ...]]:
    required: list[str] = []
    optional: list[str] = []
    for marker in item.iter_markers("secrets"):
        required.extend(marker.args)
        optional.extend(marker.kwargs.get("optional", ()))
    unknown = sorted({name for name in (*required, *optional) if name not in SECRET_REGISTRY})
    if unknown:
        pytest.fail(f"not a registry secret name: {', '.join(unknown)} (lakehouse.credentials)", pytrace=False)
    return tuple(dict.fromkeys(required)), tuple(name for name in dict.fromkeys(optional) if name not in required)


@pytest.fixture(scope="session")
def empty_credentials_file(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """An empty credentials file that only the current user can read: what every test's environment names."""
    path = tmp_path_factory.mktemp("credentials") / "empty.env"
    path.write_text("", encoding="utf-8")
    make_owner_only(path)
    return path


@pytest.fixture(autouse=True)
def declared_secrets_only(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, empty_credentials_file: Path
) -> Iterator[None]:
    for name in SECRET_REGISTRY:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(CREDENTIALS_FILE_ENV, str(empty_credentials_file))
    required, optional = _declared(request.node)
    for name in (*required, *optional):
        value = declared_value(name)
        if value:
            monkeypatch.setenv(name, value)
        elif name in required:
            pytest.fail(
                f"{name} is required by this test and is missing from the environment and the credentials file",
                pytrace=False,
            )
    yield
