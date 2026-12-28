"""A stand-in for the Hub client of the HF lease ledger (T6 spec D1): a helper module, not a test.

`FakeApi` holds the head commit of one control repository and the `lease.json` of each commit. `HubLedger` runs on
it as on the real `HfApi`. `download_error` plants a failure of the file read: the Hub's own "absent" answer is
`RemoteEntryNotFoundError`, and a network failure reaches the caller as another class.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx2
from huggingface_hub.errors import HfHubHTTPError, RemoteEntryNotFoundError, RepositoryNotFoundError

from lakehouse.storage import ledger as ledger_module

__all__ = ["REPO", "FakeApi", "T", "http_error"]

REPO = "ns/lake-test-control"
T = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)


def http_error(cls: type[HfHubHTTPError], status: int) -> HfHubHTTPError:
    request = httpx2.Request("POST", "https://huggingface.co/api/datasets/ns/lake-test-control/commit/main")
    return cls(f"HTTP {status}", response=httpx2.Response(status, request=request))


@dataclass
class _Info:
    sha: str | None
    last_modified: datetime | None


@dataclass
class _Commit:
    oid: str


@dataclass
class FakeApi:
    tmp: Path
    files: dict[str, bytes] = field(default_factory=dict[str, bytes])  # sha -> lease.json bytes
    head_sha: str = "c0"
    calls: list[str] = field(default_factory=list[str])
    commit_error: BaseException | None = None
    missing_repo: bool = False
    download_error: BaseException | None = None  # the file read raises it, after the call is recorded

    def repo_info(self, repo_id: str, *, repo_type: str) -> _Info:
        self.calls.append("repo_info")
        assert (repo_id, repo_type) == (REPO, "dataset")
        if self.missing_repo:
            raise http_error(RepositoryNotFoundError, 404)
        return _Info(sha=self.head_sha, last_modified=T)

    def hf_hub_download(self, repo_id: str, filename: str, *, repo_type: str, revision: str) -> str:
        self.calls.append("hf_hub_download")
        assert (repo_id, filename, repo_type) == (REPO, "lease.json", "dataset")
        if self.download_error is not None:
            raise self.download_error
        if revision not in self.files:
            raise http_error(RemoteEntryNotFoundError, 404)
        path = self.tmp / f"{revision}.json"
        path.write_bytes(self.files[revision])
        return str(path)

    def create_commit(self, repo_id: str, **kw: Any) -> _Commit:
        self.calls.append("create_commit")
        if self.commit_error is not None:
            raise self.commit_error
        if kw["parent_commit"] != self.head_sha:
            raise http_error(HfHubHTTPError, min(ledger_module.PARENT_CHECK_STATUS))
        new = f"c{len(self.files) + 1}"
        [operation] = kw["operations"]
        self.files[new] = operation.path_or_fileobj
        self.head_sha = new
        return _Commit(oid=new)

    def list_repo_commits(self, *args: Any, **kw: Any) -> list[Any]:
        raise AssertionError("head() must never page the commit history")
