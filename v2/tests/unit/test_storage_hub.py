"""One client for every request to the Hub, with a time limit on each (Hub client limits spec; ADR-024).

The tests use the real client of the pinned `huggingface_hub` and replace the network below it (`hubwire`). They set
no session factory, so the factory under test is the one that `lakehouse/storage/hub.py` installed.
"""

from __future__ import annotations

import ast
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

import httpx2
import pytest
from hubwire import BUCKET, LIMITS, Wire, hub_wire
from huggingface_hub.errors import HfHubHTTPError, LocalEntryNotFoundError
from huggingface_hub.utils import are_progress_bars_disabled
from ledgerkit import http_error
from pydantic import SecretStr

from lakehouse.config.model import DelegateHfConfig
from lakehouse.delegate.hf import HfStagingStore
from lakehouse.deploy.hf import space_api
from lakehouse.errors import NoAnswerError
from lakehouse.schedule.hf_jobs import JOBS_TOKEN_ENV, HfJobsSchedule
from lakehouse.storage.hf import HfStorage
from lakehouse.storage.hub import error_text, hub_api, no_clear_answer
from lakehouse.storage.keys import RootMap, StorageRootInfo
from lakehouse.storage.ledger import HubLedger, LedgerEntry

V2: Final = Path(__file__).resolve().parents[2]
#: An object that the storage writes and reads with the Hub client, not with the gateway.
KEY: Final = "out/results/a/rows.parquet"
TOKEN: Final = "a-made-up-value-of-a-test"  # noqa: S105 - a made-up value, not a secret


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch) -> Wire:
    """The network of a test, and no pause between the repeats of the client."""

    def no_pause(_seconds: float) -> None: ...

    monkeypatch.setattr("time.sleep", no_pause)
    return hub_wire(monkeypatch)


def _lake() -> HfStorage:
    """The storage of a lake on HF with no gateway key, as the Ops Space has it."""
    info = StorageRootInfo(local_path=None, hf_bucket=BUCKET, s3_bucket_path=None)
    return HfStorage(RootMap(lake=info, restricted=info), hf_token=SecretStr(TOKEN), s3_key=None)


def _store() -> HfStagingStore:
    return HfStagingStore(DelegateHfConfig(namespace="acct", bucket="stage"), TOKEN)


def _ask_storage() -> None:
    lake = _lake()
    assert [info.size for info in lake.list("lake", "out/")] == [4]
    lake.delete("lake", KEY)
    with pytest.raises(ValueError, match="xet file data"):  # the answer names no bytes, so the transfer does not start
        lake.get("lake", KEY)


def _ask_ledger() -> None:
    ledger = HubLedger(hub_api(TOKEN), "acct/control")
    ledger.check()
    entry = LedgerEntry(generation=1, holder_id="h", run_id="r", acquired_at=datetime(2027, 1, 1, tzinfo=UTC))
    ledger.claim(entry, parent="a" * 40)


def _ask_schedule() -> None:
    schedule = HfJobsSchedule.for_job({JOBS_TOKEN_ENV: TOKEN}, "s1")
    schedule.spec()
    schedule.status()
    schedule.reschedule("@daily")
    schedule.suspend()
    schedule.resume()
    schedule.trigger()


def _ask_space() -> None:
    api = space_api()
    api.get_space_runtime("acct/ops", token=TOKEN)
    api.get_space_variables("acct/ops", token=TOKEN)


@pytest.mark.parametrize(
    ("ask", "requests"), [(_ask_storage, 5), (_ask_ledger, 3), (_ask_schedule, 7), (_ask_space, 2)]
)
def test_each_request_has_the_limits(wire: Wire, ask: Callable[[], None], requests: int) -> None:
    """T1, one case for each maker of a client; `test_delegate_hf.py` holds the ports of the delegation. The break: the
    module no longer installs its session factory, so a request can wait for ever (spec F1, F2)."""
    ask()
    assert wire.limits() == [LIMITS] * requests, wire.routes()


@pytest.mark.parametrize("maker", ["lake", "staging"])
def test_a_repeat_after_a_refused_connection_has_the_limits(wire: Wire, maker: str) -> None:
    """T2. The client closes its session after a `ConnectError` and repeats the request on a new one. The break: a
    limit on the first session only, so the repeat can wait for ever (spec F3)."""
    wire.errors = [httpx2.ConnectError]
    if maker == "lake":
        _lake().delete("lake", KEY, missing_ok=True)
    else:
        _store().delete([KEY])
    assert wire.routes() == [("POST", "/api/buckets/acct/stage/batch")] * 2
    assert wire.limits() == [LIMITS] * 2


def test_a_lazy_listing_has_the_limits(wire: Wire) -> None:
    """T3. The client sends the request of a listing when the caller reads the result. The break: a limit that holds
    only while the call itself runs (spec F4)."""
    listing = _lake().list("lake", "out/")
    assert wire.seen == []
    assert [info.key for info in listing] == ["out/results/a/rows.parquet"]
    assert _lake().stat("lake", KEY).size == 4
    assert wire.limits() == [LIMITS] * 2


def test_a_request_keeps_a_limit_of_its_own(wire: Wire, tmp_path: Path) -> None:
    """T4. The client gives the first request of a file download 10 s. The break: a hook that overwrites it."""
    with pytest.raises(LocalEntryNotFoundError):  # the test has no file to give
        space_api().hf_hub_download(
            "acct/control", "absent.json", repo_type="dataset", token=TOKEN, cache_dir=str(tmp_path)
        )
    assert wire.limits()[0] == {"connect": 10.0, "read": 10.0, "write": 10.0, "pool": 10.0}


def test_the_client_draws_no_progress_bar() -> None:
    """T5. Each redraw of a bar is a line of a log file: a run wrote 110 KB of them for 54 files."""
    assert are_progress_bars_disabled()


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (httpx2.ReadTimeout("no answer"), True),
        (httpx2.ConnectError("refused"), True),
        (NoAnswerError("no answer"), True),
        (http_error(HfHubHTTPError, 408), True),
        (http_error(HfHubHTTPError, 504), True),
        (http_error(HfHubHTTPError, 403), False),
        (http_error(HfHubHTTPError, 409), False),
        (http_error(HfHubHTTPError, 429), False),
        (ValueError("a fault of the code"), False),
    ],
    ids=["read_timeout", "connect_error", "named", "408", "504", "403", "409", "429", "value_error"],
)
def test_what_is_no_clear_answer(failure: Exception, expected: bool) -> None:
    """The one rule of spec D7. The break: a 504 that reads as a refusal, so an operator starts a second run."""
    assert no_clear_answer(failure) is expected


@pytest.mark.parametrize(
    ("text", "told"),
    [
        ("for https://c.example/a?Signature=S&Expires=1 now", "for https://c.example/a now"),
        ("for 'https://c.example/a/?Signature=S'", "for 'https://c.example/a/'"),
        ("what is wrong?yes no", "what is wrong?yes no"),
    ],
    ids=["file", "folder", "no_url"],
)
def test_an_error_text_holds_no_query_of_a_url(text: str, told: str) -> None:
    """The query can hold a signature, and the text goes into a log or a terminal."""
    assert error_text(ValueError(text)) == f"ValueError: {told}"


def _second_makers(source: str) -> list[str]:
    """What a module does that only `storage/hub.py` may do (spec D9): it makes a client, or sets the session factory.
    A module that takes a function of the Hub library must load the limits itself, so it imports `storage/hub.py`."""
    found: list[str] = []
    makers = {"HfApi", "set_client_factory"}
    tree = ast.parse(source)
    imports = [node for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
    taken = [
        (alias.name, alias.asname or alias.name)
        for node in imports
        if (node.module or "").split(".")[0] == "huggingface_hub"
        for alias in node.names
    ]
    makers |= {local for name, local in taken if name in makers}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", None)
            found += [f"calls {name}"] if name in makers else []
        elif isinstance(node, ast.Import):
            found += [f"imports {alias.name}" for alias in node.names if alias.name.startswith("huggingface_hub")]
    if not any(node.module == "lakehouse.storage.hub" for node in imports):
        found += [f"takes {name} with no limits" for name, _local in taken if name[0].islower() and name != "errors"]
    return found


def test_one_module_makes_the_client() -> None:
    """T6 (spec D9). The break: a second client of the Hub, which another person adds with no limit on it."""
    files = [path for folder in ("src", "scripts") for path in sorted((V2 / folder).rglob("*.py"))]
    found = {path.relative_to(V2).as_posix(): _second_makers(path.read_text(encoding="utf-8")) for path in files}
    assert {"calls HfApi", "calls set_client_factory"} <= set(found.pop("src/lakehouse/storage/hub.py"))
    assert {name: faults for name, faults in found.items() if faults} == {}


@pytest.mark.parametrize(
    "source",
    [
        "from huggingface_hub import HfApi\nHfApi(token='x')",
        "from huggingface_hub import HfApi as Api\nApi()",
        "from lakehouse.storage.hub import hub_api\nfrom huggingface_hub import set_client_factory as s\ns(None)",
        "import huggingface_hub\nhuggingface_hub.get_session()",
        "from huggingface_hub import get_session\nget_session()",
        "from huggingface_hub.utils import http_backoff",
    ],
)
def test_the_guard_sees_a_second_maker(source: str) -> None:
    assert _second_makers(source) != []
