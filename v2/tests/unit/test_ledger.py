"""The HF lease ledger seam (T6 spec D1, plan Task 3): `HubLedger` over a fake `HfApi`.

`head()` reads the head commit (`repo_info`: sha and `last_modified`) and `lease.json` at that sha, with at most two
requests and one when the head is unchanged; it never pages the commit history. `commit()` is a `create_commit` with
`parent_commit`: a parent-check failure is `LedgerConflictError`, HTTP 429 is `LedgerUnavailableError`, every other
error propagates.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from huggingface_hub.errors import HfHubHTTPError, LocalEntryNotFoundError
from ledgerkit import REPO, FakeApi, T, http_error

from lakehouse.errors import ConfigError, IntegrityError, LedgerConflictError, LedgerUnavailableError
from lakehouse.storage import hf
from lakehouse.storage.ledger import HubLedger, LedgerEntry
from lakehouse.storage.roots import open_storage, resolve_roots


def _entry(generation: int = 1) -> LedgerEntry:
    return LedgerEntry(generation=generation, holder_id="h", run_id=f"r{generation}", acquired_at=T)


def test_head_of_an_empty_repo_has_no_entry(tmp_path: Path) -> None:
    head = HubLedger(FakeApi(tmp_path), REPO).head()  # type: ignore[arg-type]
    assert (head.sha, head.entry, head.committed_at) == ("c0", None, T)


def test_head_reads_the_entry_at_its_sha(tmp_path: Path) -> None:
    api = FakeApi(tmp_path)
    ledger = HubLedger(api, REPO)  # type: ignore[arg-type]
    sha = ledger.claim(_entry(3), parent="c0")
    head = ledger.head()
    assert head.sha == sha and head.entry == _entry(3)


def test_head_is_bounded(tmp_path: Path) -> None:
    api = FakeApi(tmp_path, files={"c0": _entry(1).model_dump_json().encode()})
    ledger = HubLedger(api, REPO)  # type: ignore[arg-type]
    ledger.head()
    assert api.calls == ["repo_info", "hf_hub_download"]
    ledger.head()
    assert api.calls == ["repo_info", "hf_hub_download", "repo_info"]  # an unchanged head reads no file


def test_unparsable_entry_is_an_integrity_error(tmp_path: Path) -> None:
    api = FakeApi(tmp_path, files={"c0": b'{"generation": "not a number"}'})
    with pytest.raises(IntegrityError, match=r"lease\.json"):
        HubLedger(api, REPO).head()  # type: ignore[arg-type]


def test_parent_check_failure_is_a_conflict(tmp_path: Path) -> None:
    api = FakeApi(tmp_path)
    ledger = HubLedger(api, REPO)  # type: ignore[arg-type]
    ledger.claim(_entry(1), parent="c0")
    with pytest.raises(LedgerConflictError):
        ledger.claim(_entry(2), parent="c0")  # the head moved on


def test_rate_limit_is_unavailable(tmp_path: Path) -> None:
    api = FakeApi(tmp_path, commit_error=http_error(HfHubHTTPError, 429))
    with pytest.raises(LedgerUnavailableError, match="429"):
        HubLedger(api, REPO).claim(_entry(1), parent="c0")  # type: ignore[arg-type]


@pytest.mark.parametrize("status", [412, 503])
def test_other_errors_propagate(tmp_path: Path, status: int) -> None:
    """Only the parent-check status the Task 1 probe measured (409, 40 of 40 losers) is a conflict; any other status,
    412 included, propagates and the lease decides the outcome by reading the head."""
    api = FakeApi(tmp_path, commit_error=http_error(HfHubHTTPError, status))
    with pytest.raises(HfHubHTTPError):
        HubLedger(api, REPO).claim(_entry(1), parent="c0")  # type: ignore[arg-type]


def test_missing_control_repo_fails_at_check(tmp_path: Path) -> None:
    api = FakeApi(tmp_path, missing_repo=True)
    with pytest.raises(ConfigError, match=REPO):
        HubLedger(api, REPO).check()  # type: ignore[arg-type]


def test_missing_control_repo_fails_at_open(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`open_storage` checks the control repository before any work (Review Focus 4)."""

    def fake_api(token: object) -> FakeApi:
        return FakeApi(tmp_path, missing_repo=True)

    def fake_s3(key: object) -> object:
        return object()

    monkeypatch.setattr(hf, "_default_api", fake_api)
    monkeypatch.setattr(hf, "_default_s3_client", fake_s3)
    env = {
        "HF_TOKEN": "hf_faketoken",
        "HF_S3_ACCESS_KEY_ID": "AKIAEXAMPLEKEY",
        "HF_S3_SECRET_ACCESS_KEY": "example-secret-value",  # pragma: allowlist secret
        "LAKEHOUSE_LAKE_ROOT": "hf://buckets/ns/lake-test",
        "LAKEHOUSE_RESTRICTED_ROOT": "hf://buckets/ns/restricted-test",
        "LAKEHOUSE_LAKE_S3_PATH": "s3://ns/lake-test",
        "LAKEHOUSE_RESTRICTED_S3_PATH": "s3://ns/restricted-test",
        "LAKEHOUSE_CONTROL_REPO": REPO,
    }
    resolved = resolve_roots(cli_lake=None, cli_restricted=None, env=env, bootstrap_file=tmp_path / "x")
    with pytest.raises(ConfigError, match=REPO):
        open_storage(resolved, env)


def test_entry_round_trips_as_json() -> None:
    assert LedgerEntry.model_validate_json(json.dumps(json.loads(_entry(2).model_dump_json()))) == _entry(2)


def test_a_network_failure_is_not_a_fresh_ledger(tmp_path: Path) -> None:
    """`hf_hub_download` raises `LocalEntryNotFoundError` when the Hub does not answer and no cache holds the file.
    That is not the Hub's answer "the file is absent", so the head is not that of a fresh ledger: the error
    propagates."""
    api = FakeApi(tmp_path, download_error=LocalEntryNotFoundError("planted: the Hub did not answer"))
    with pytest.raises(LocalEntryNotFoundError, match="planted: the Hub did not answer"):
        HubLedger(api, REPO).head()  # type: ignore[arg-type]
