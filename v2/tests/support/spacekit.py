"""A stand-in for the HF Hub calls of the Space deploy and of `doctor --hf` (plan Task 13), and for the jobs seam.

`FakeSpaceApi` records every call with the token that it got, so a test proves that each Space call carries the deploy
token; `upload_folder` keeps the file list and the `BUILD.json` of each stage. `FakeJobs` records the jobs seam's
calls. Both write their events into one shared list when given one, so a test reads their order.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from huggingface_hub.errors import RemoteEntryNotFoundError

from lakehouse.install.stamp import BUILD_FILE, BuildStamp
from lakehouse.schedule.base import ScheduleStatus

__all__ = ["FakeJobs", "FakeSpaceApi"]


class FakeSpaceApi:
    def __init__(
        self,
        *,
        stamps: Mapping[str, BuildStamp | None] | None = None,
        runtimes: Mapping[str, Sequence[tuple[str, str | None]]] | None = None,
        variables: Mapping[str, Mapping[str, str]] | None = None,
        events: list[str] | None = None,
        download_error: BaseException | None = None,
        upload_error: Exception | None = None,
        upload_lands: bool = False,
        runtime_errors: Sequence[Exception | None] = (),
    ) -> None:
        self.stamps = dict(stamps or {})
        self.download_error = download_error  # `hf_hub_download` raises it, after the call is recorded
        self.upload_error = upload_error  # `upload_folder` raises it
        self.upload_lands = upload_lands  # it does so after its first commit landed
        self.runtime_errors = list(runtime_errors)  # the next reads of the state raise these, in turn; None answers
        self.runtimes = {repo: list(stages) for repo, stages in (runtimes or {}).items()}
        self.variables = dict(variables or {})
        self.events = events if events is not None else []
        self.tokens: list[tuple[str, str]] = []  # (call, token)
        self.uploads: dict[str, list[str]] = {}  # repo -> the stage's files
        self.uploaded: dict[str, BuildStamp] = {}  # repo -> the stage's BUILD.json

    def _call(self, name: str, repo_id: str, token: str | None) -> None:
        self.events.append(f"{name} {repo_id}")
        self.tokens.append((name, str(token)))

    def hf_hub_download(self, repo_id: str, filename: str, *, repo_type: str, token: str | None, cache_dir: str) -> str:
        self._call("download", repo_id, token)
        if self.download_error is not None:
            raise self.download_error
        stamp = self.stamps.get(repo_id)
        if stamp is None or filename != BUILD_FILE:
            # the error reads the response's headers and request: a 404 with neither is enough
            missing = SimpleNamespace(headers={}, request=None, status_code=404)
            raise RemoteEntryNotFoundError(f"{filename} not in {repo_id}", response=missing)  # type: ignore[arg-type]
        path = Path(cache_dir) / BUILD_FILE
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(stamp.model_dump_json(), encoding="utf-8")
        return str(path)

    def upload_folder(
        self,
        *,
        repo_id: str,
        repo_type: str,
        folder_path: str,
        delete_patterns: list[str],
        commit_message: str,
        token: str | None,
    ) -> object:
        self._call("upload", repo_id, token)
        assert repo_type == "space" and delete_patterns == ["**"]
        if self.upload_error is not None and not self.upload_lands:
            raise self.upload_error
        root = Path(folder_path)
        self.uploads[repo_id] = sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())
        self.uploaded[repo_id] = BuildStamp.model_validate_json((root / BUILD_FILE).read_text(encoding="utf-8"))
        self.stamps[repo_id] = self.uploaded[repo_id]
        if self.upload_error is not None:
            raise self.upload_error
        return SimpleNamespace(oid="0" * 40)

    def get_space_runtime(self, repo_id: str, *, token: str | None) -> Any:
        self._call("runtime", repo_id, token)
        error = self.runtime_errors.pop(0) if self.runtime_errors else None
        if error is not None:
            raise error
        stages = self.runtimes.get(repo_id) or [("RUNNING", None)]
        stage, message = stages.pop(0) if len(stages) > 1 else stages[0]
        return SimpleNamespace(stage=stage, raw={"errorMessage": message} if message else {})

    def get_space_variables(self, repo_id: str, *, token: str | None) -> dict[str, Any]:
        self._call("variables", repo_id, token)
        return {name: SimpleNamespace(value=value) for name, value in self.variables.get(repo_id, {}).items()}


class FakeJobs:
    """The jobs seam: the scheduled job's state, and suspend and resume."""

    def __init__(
        self,
        *,
        enabled: bool = True,
        last_result: str | None = "COMPLETED",
        events: list[str] | None = None,
        flavor: str = "cpu-basic",
        timeout: int | None = 21600,
        cron: str = "0 3 * * *",
        errors: Mapping[str, Exception] | None = None,
    ) -> None:
        self.enabled = enabled
        self.last_result = last_result
        self.events = events if events is not None else []
        self.flavor = flavor
        self.timeout = timeout
        self.cron = cron
        self.errors = dict(errors or {})  # `suspend` or `resume` raises its error, after the call is recorded

    def _change(self, call: str, *, enabled: bool) -> None:
        self.events.append(f"job {call}")
        if call in self.errors:
            raise self.errors[call]
        self.enabled = enabled

    def status(self) -> ScheduleStatus:
        self.events.append("job status")
        return ScheduleStatus("hf_jobs", True, self.enabled, self.cron, datetime(2026, 12, 2, 3), self.last_result)

    def suspend(self) -> None:
        self._change("suspend", enabled=False)

    def resume(self) -> None:
        self._change("resume", enabled=True)

    def spec(self) -> SimpleNamespace:
        self.events.append("job spec")
        return SimpleNamespace(cron=self.cron, flavor=self.flavor, timeout=self.timeout, suspended=not self.enabled)
