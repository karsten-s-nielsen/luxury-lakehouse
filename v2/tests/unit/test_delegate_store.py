"""The staging layout, the lake id, the owner mark and the two ports (delegation spec D13; plan Task 4).

Each test names the break it catches: a path that is not the path of the spec, a part that leaves its folder (a
delete by prefix would then take more than it should), a lake that changes its id, two lakes that share one id, a
bucket that a second lake uses, and an upload or a launch that is made with no privacy read.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest
from delegatekit import FolderStore
from lakekit import local_storage

from lakehouse.delegate import layout
from lakehouse.delegate.identity import (
    IDENTITY_KEY,
    WrongLake,
    check_owner,
    lake_id,
    read_lake_id,
    read_owner,
    wrong_owner,
)
from lakehouse.delegate.ports import (
    Executor,
    JobRequest,
    JobState,
    NotPrivate,
    PortUnavailable,
    StagingStore,
    StoredObject,
    private_ports,
)
from lakehouse.storage.hf import is_gateway_key
from lakehouse.storage.keys import RootMap, StorageRootInfo

if TYPE_CHECKING:
    from lakehouse.storage.base import Storage

LAKE_A = "a" * 32
LAKE_B = "b" * 32


# --- the layout -----------------------------------------------------------------------------------------------------


def test_layout_paths() -> None:
    assert layout.OWNER_MARK == "owner.json"
    assert layout.code_path("c0de") == "in/code/c0de"
    assert layout.bundle_prefix(-42, "ab12") == "in/bundles/-42/ab12/"
    assert layout.fanout_prefix("20261230T080000Z-1a2b3c4d", "pitch_control+shape_graphs") == (
        "in/fanouts/20261230T080000Z-1a2b3c4d/pitch_control-shape_graphs/"  # pragma: allowlist secret
    )
    assert layout.result_prefix("c0de", "pitch_control", 42, "k3y", "p1", 2) == (
        "out/results/c0de/pitch_control/42/k3y/p1/2/"
    )
    assert layout.block_path("c0de", "line_breaking") == "out/blocked/c0de/line_breaking"
    # the folder of each block object: the doctor and `lakehouse delegate purge --blocks` list it
    assert layout.BLOCK_ROOT == "out/blocked/"
    assert layout.block_path("c0de", "line_breaking").startswith(layout.BLOCK_ROOT)
    # the folder of each result of one card under a code id: a result of that card starts with it
    assert layout.card_prefix("c0de", "pitch_control") == "out/results/c0de/pitch_control/"
    assert layout.result_prefix("c0de", "pitch_control", 42, "k3y", "p1", 2).startswith(
        layout.card_prefix("c0de", "pitch_control")
    )
    assert layout.proof_prefix("proof-1") == "out/proofs/proof-1/"


def test_result_path_reads_what_result_prefix_makes() -> None:
    """The cleaning, the index of a listing and the read of a refusal all take the parts of a result path from here."""
    path = layout.result_prefix(LAKE_A, "pitch_control", -7, "key", "p1", 2) + "manifest.json"
    found = layout.result_path(path)
    assert found == (LAKE_A, "pitch_control", "-7", "key", "p1", "2", "manifest.json")
    assert found is not None and (found.card, found.unit, found.name) == ("pitch_control", "p1", "manifest.json")
    deeper = layout.result_path(path + "/more")
    assert deeper is not None and deeper.name == "manifest.json/more"  # no name of an object that a job writes
    assert layout.result_path(path.rpartition("/")[0]) is None  # a part is not there
    assert layout.result_path("out/proofs/p/" + path) is None


def test_a_result_under_the_folder_of_a_proof() -> None:
    """The job of a proof writes its results under the folder of the proof, with the same names below it."""
    assert layout.RESULT_ROOT == "out/results/"
    result = layout.result_prefix("c0de", "pitch_control", 42, "k3y", "p1", 2) + "manifest.json"
    assert result.startswith(layout.RESULT_ROOT)
    assert layout.result_under(layout.RESULT_ROOT, result) == result
    assert layout.result_under(layout.proof_prefix("proof-1"), result) == (
        "out/proofs/proof-1/c0de/pitch_control/42/k3y/p1/2/manifest.json"
    )
    for other in ("in/code/c0de", "out/blocked/c0de/line_breaking", "out/resultsx/c0de", "results/c0de", ""):
        with pytest.raises(ValueError, match="is not the path of a result"):
            layout.result_under(layout.proof_prefix("proof-1"), other)
    for root in ("out/proofs/proof-1", "in/proofs/proof-1/", "out/", "out/proofs/../", "/out/proofs/p/", "out//"):
        with pytest.raises(ValueError, match="is not a result root"):
            layout.result_under(root, result)


def test_step_slug_is_a_label() -> None:
    assert layout.step_slug("pitch_control+shape_graphs") == "pitch_control-shape_graphs"
    assert layout.step_slug("line_breaking") == "line_breaking"
    assert layout.step_slug("x" * 100) == "x" * 100
    for step in ("", "a b", "a/b", "a.b", "a:b", "..", "x" * 101):
        with pytest.raises(ValueError, match="step"):
            layout.step_slug(step)


@pytest.mark.parametrize("part", ["", ".", "..", "a/b", "a b", "a\\b", "a:b", "a.b", "a\n"])
def test_layout_refuses_a_part_that_is_not_one_name(part: str) -> None:
    """A part with a separator, a dot name or no text would name another folder, and the cleaning deletes by
    prefix. So each function refuses it."""
    calls = (
        lambda: layout.code_path(part),
        lambda: layout.bundle_prefix(1, part),
        lambda: layout.fanout_prefix(part, "line_breaking"),
        lambda: layout.result_prefix(part, "card", 1, "key", "p1", 1),
        lambda: layout.result_prefix("code", part, 1, "key", "p1", 1),
        lambda: layout.result_prefix("code", "card", 1, part, "p1", 1),
        lambda: layout.result_prefix("code", "card", 1, "key", part, 1),
        lambda: layout.block_path(part, "line_breaking"),
        lambda: layout.card_prefix(part, "card"),
        lambda: layout.card_prefix("code", part),
        lambda: layout.proof_prefix(part),
    )
    for call in calls:
        with pytest.raises(ValueError, match="path part"):
            call()


def test_layout_refuses_an_attempt_below_one() -> None:
    with pytest.raises(ValueError, match="attempt"):
        layout.result_prefix("code", "card", 1, "key", "p1", 0)


# --- the lake id ----------------------------------------------------------------------------------------------------


def test_lake_id_is_made_once(tmp_path: Path) -> None:
    storage = local_storage(tmp_path)
    assert read_lake_id(storage) is None
    first = lake_id(storage)
    assert len(first) == 32 and int(first, 16) >= 0  # 128 random bits as hex: also a job label (spec R26)
    assert lake_id(storage) == first
    assert lake_id(local_storage(tmp_path)) == first  # another storage object of the same lake
    assert read_lake_id(storage) == first
    assert json.loads(storage.get("lake", IDENTITY_KEY)) == {"schema_version": 1, "lake_id": first}
    assert IDENTITY_KEY == "delegate/identity.json"


def test_two_lakes_with_equal_paths_differ(tmp_path: Path) -> None:
    first = lake_id(local_storage(tmp_path))
    shutil.rmtree(tmp_path / "lake")
    assert lake_id(local_storage(tmp_path)) != first


def test_a_moved_lake_keeps_its_id(tmp_path: Path) -> None:
    first = lake_id(local_storage(tmp_path / "here"))
    shutil.copytree(tmp_path / "here" / "lake", tmp_path / "there" / "lake")
    assert read_lake_id(local_storage(tmp_path / "there")) == first
    assert lake_id(local_storage(tmp_path / "there")) == first


@pytest.mark.parametrize(
    "text",
    [
        "",
        "not json",
        "[]",
        f'{{"lake_id": "{LAKE_A}"}}',
        f'{{"schema_version": 2, "lake_id": "{LAKE_A}"}}',
        '{"schema_version": 1, "lake_id": "A b"}',
        f'{{"schema_version": 1, "lake_id": "{LAKE_A}", "x": 1}}',
    ],
)
def test_an_identity_that_cannot_be_read_is_an_error_and_is_not_replaced(tmp_path: Path, text: str) -> None:
    """A damaged identity object is never read as "no id": a new id would give the lake another bucket owner."""
    storage = local_storage(tmp_path)
    storage.put("lake", IDENTITY_KEY, text.encode())
    with pytest.raises(ValueError, match=r"delegate/identity\.json"):
        read_lake_id(storage)
    with pytest.raises(ValueError, match=r"delegate/identity\.json"):
        lake_id(storage)
    assert storage.get("lake", IDENTITY_KEY) == text.encode()


class _HfLake:
    """A lake on HF, as far as the lake id needs it: the key of the identity object is not a key of the S3 gateway,
    so `put_if_absent` refuses it with the text of `HfStorage` (`storage/hf.py`), and a plain `put` writes it."""

    roots = RootMap(
        lake=StorageRootInfo(local_path=None, hf_bucket="ns/lake", s3_bucket_path="s3://ns/lake"),
        restricted=StorageRootInfo(local_path=None, hf_bucket="ns/restricted", s3_bucket_path="s3://ns/restricted"),
    )

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.puts: list[str] = []

    def get(self, root: str, key: str) -> bytes:
        if key not in self.objects:
            raise FileNotFoundError(f"{root}:{key}")
        return self.objects[key]

    def put(self, root: str, key: str, data: bytes) -> None:
        self.puts.append(key)
        self.objects[key] = data

    def put_if_absent(self, root: str, key: str, data: bytes) -> bool:
        raise ValueError(f"{key} has no conditional write on HF: only gateway keys support put_if_absent")


def test_lake_id_on_an_hf_lake_is_a_plain_write() -> None:
    """The identity object is a config-side object, and an HF lake has a conditional write only for the keys of the
    S3 gateway. So the id of an HF lake is made with a plain write, and never with a call that HF refuses."""
    assert is_gateway_key(IDENTITY_KEY) is False  # with a gateway key, the plain write of this test is the wrong form
    lake = _HfLake()
    storage = cast("Storage", lake)
    first = lake_id(storage)
    assert json.loads(lake.objects[IDENTITY_KEY]) == {"schema_version": 1, "lake_id": first}
    assert lake_id(storage) == first
    assert read_lake_id(storage) == first
    assert lake.puts == [IDENTITY_KEY]  # one write: the second call found the id


# --- the owner mark -------------------------------------------------------------------------------------------------


def test_owner_mark(tmp_path: Path) -> None:
    store = FolderStore(tmp_path / "bucket")
    check_owner(store, LAKE_A)
    mark = store.read(layout.OWNER_MARK)
    assert json.loads(mark) == {"schema_version": 1, "lake_id": LAKE_A}
    store.calls.clear()
    check_owner(store, LAKE_A)
    assert store.puts() == []  # the mark of this lake is not written again
    with pytest.raises(WrongLake, match=LAKE_A) as raised:
        check_owner(store, LAKE_B)
    assert LAKE_B in str(raised.value) and "its own bucket" in str(raised.value)
    assert store.read(layout.OWNER_MARK) == mark


def test_wrong_owner() -> None:
    """The one text for a bucket of another lake: a fan-out, `doctor` and a purge all tell it."""
    assert wrong_owner(None, LAKE_A) is None  # a bucket with no mark is free
    assert wrong_owner(LAKE_A, LAKE_A) is None
    assert wrong_owner(LAKE_B, LAKE_A) == (
        f"the staging bucket has the owner mark of lake {LAKE_B}, and this lake is {LAKE_A}"
    )
    assert wrong_owner(LAKE_B, None, "owner/staging") == (
        f"the staging bucket owner/staging has the owner mark of lake {LAKE_B}, and this lake has no lake id yet"
    )


def test_read_owner(tmp_path: Path) -> None:
    """The doctor and `lakehouse delegate purge` read the owner mark, and they write none (delegation plan Task 12)."""
    store = FolderStore(tmp_path / "bucket")
    assert read_owner(store) is None
    assert store.list("") == []
    check_owner(store, LAKE_A)
    store.calls.clear()
    assert read_owner(store) == LAKE_A
    assert store.calls == [("read", layout.OWNER_MARK)]
    store.put(layout.OWNER_MARK, b"not json")
    with pytest.raises(ValueError, match=r"owner\.json"):
        read_owner(store)


def test_owner_mark_that_another_lake_wrote_at_the_same_time_is_seen(tmp_path: Path) -> None:
    """Two lakes find an empty bucket. The store has no conditional write, so the mark is read again after the write:
    the lake whose mark did not stay stops."""

    class _Raced(FolderStore):
        def put(self, path: str, data: bytes) -> None:
            super().put(path, data.replace(LAKE_A.encode(), LAKE_B.encode()))

    with pytest.raises(WrongLake, match=LAKE_B):
        check_owner(_Raced(tmp_path / "bucket"), LAKE_A)


@pytest.mark.parametrize("text", ["", "not json", '{"lake_id": "x"}', '{"schema_version": 2, "lake_id": "x"}'])
def test_an_owner_mark_that_cannot_be_read_is_an_error(tmp_path: Path, text: str) -> None:
    store = FolderStore(tmp_path / "bucket")
    store.put(layout.OWNER_MARK, text.encode())
    with pytest.raises(ValueError, match=r"owner\.json"):
        check_owner(store, LAKE_A)
    assert store.read(layout.OWNER_MARK) == text.encode()


# --- the folder store -----------------------------------------------------------------------------------------------


def test_folder_store_is_a_staging_store(tmp_path: Path) -> None:
    store: StagingStore = FolderStore(tmp_path / "bucket")
    assert store.private() is True
    store.put("in/code/c0de", b"abc")
    store.put("in/bundles/1/ad/part.parquet", b"12345")
    store.put("out/results/x", b"")
    assert store.list("in/") == [StoredObject("in/bundles/1/ad/part.parquet", 5), StoredObject("in/code/c0de", 3)]
    assert [item.path for item in store.list("")] == ["in/bundles/1/ad/part.parquet", "in/code/c0de", "out/results/x"]
    assert store.list("in/co") == [StoredObject("in/code/c0de", 3)]
    assert store.list("none/") == []
    assert store.read("in/code/c0de") == b"abc"
    store.put("in/code/c0de", b"abcd")  # a put replaces
    assert store.read("in/code/c0de") == b"abcd"
    store.delete(["in/code/c0de", "in/code/never-there"])  # a path that is not there is not an error
    assert [item.path for item in store.list("in/")] == ["in/bundles/1/ad/part.parquet"]
    with pytest.raises(FileNotFoundError):
        store.read("in/code/c0de")
    for path in ("../x", "/x", "a//b", "a/../b", ""):
        with pytest.raises(ValueError, match="invalid storage key"):
            store.put(path, b"x")
        with pytest.raises(ValueError, match="invalid storage key"):
            store.read(path)


def test_folder_store_options(tmp_path: Path) -> None:
    public = FolderStore(tmp_path / "public", private=False)
    assert public.private() is False
    public.private_now = True
    assert public.private() is True
    lossy = FolderStore(tmp_path / "lossy", hide=lambda path: path.endswith("lost"))
    lossy.put("out/kept", b"1")
    lossy.put("out/lost", b"22")
    assert lossy.list("out/") == [StoredObject("out/kept", 1)]  # a write that the store lost is in no listing
    assert lossy.calls == [("put", "out/kept"), ("put", "out/lost"), ("list", "out/")]


# --- the privacy wrapper --------------------------------------------------------------------------------------------


class _Store:
    def __init__(self, calls: list[str], *, private: bool) -> None:
        self.calls = calls
        self.is_private = private

    def private(self) -> bool:
        self.calls.append("private")
        return self.is_private

    def put(self, path: str, data: bytes) -> None:
        self.calls.append("put")

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        self.calls.append("put_all")

    def list(self, prefix: str) -> Sequence[StoredObject]:
        self.calls.append("list")
        return [StoredObject("a", 1)]

    def read(self, path: str) -> bytes:
        self.calls.append("read")
        return b"data"

    def delete(self, paths: Sequence[str]) -> None:
        self.calls.append("delete")


class _Jobs:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls

    def launch(self, request: JobRequest) -> str:
        self.calls.append("launch")
        return "job-1"

    def state(self, job_id: str) -> JobState | None:
        self.calls.append("state")
        return None

    def cancel(self, job_id: str) -> None:
        self.calls.append("cancel")

    def active(self) -> Sequence[JobState]:
        self.calls.append("active")
        return []

    def storage_used_bytes(self) -> int:
        self.calls.append("storage_used_bytes")
        return 7


REQUEST = JobRequest(
    job_file="in/fanouts/run/step/job-1.json",
    code_id="c0de",
    flavor="cpu-upgrade",
    timeout_seconds=1200,
    scheduling_timeout_seconds=600,
    labels={"lake": LAKE_A, "run": "run", "step": "step"},
)


def test_private_ports() -> None:
    """Spec D13, "private or nothing": the privacy is read before every upload and every launch, never from a value
    that an earlier read kept."""
    calls: list[str] = []
    inner_store = _Store(calls, private=True)
    executor, store = private_ports(_Jobs(calls), inner_store)
    store.put("in/x", b"1")
    assert executor.launch(REQUEST) == "job-1"
    store.put("in/y", b"2")
    store.put_all([("in/a", b"3"), ("in/b", b"4")])
    assert calls == ["private", "put", "private", "launch", "private", "put", "private", "put_all"]

    calls.clear()
    assert store.list("") == [StoredObject("a", 1)]
    assert store.read("a") == b"data"
    store.delete(["a"])
    assert executor.state("job-1") is None
    executor.cancel("job-1")
    assert executor.active() == []
    assert executor.storage_used_bytes() == 7
    assert calls == ["list", "read", "delete", "state", "cancel", "active", "storage_used_bytes"]  # no privacy read
    assert store.private() is True

    calls.clear()
    inner_store.is_private = False  # the bucket was made public after the first uploads
    with pytest.raises(NotPrivate):
        store.put("in/z", b"3")
    with pytest.raises(NotPrivate):
        store.put_all([("in/z", b"3")])
    with pytest.raises(NotPrivate):
        executor.launch(REQUEST)
    assert calls == ["private", "private", "private"]  # the wrapped objects got no put and no launch
    assert store.private() is False


def test_private_ports_are_ports() -> None:
    calls: list[str] = []
    wrapped: tuple[Executor, StagingStore] = private_ports(_Jobs(calls), _Store(calls, private=True))
    assert len(wrapped) == 2


def test_port_unavailable_names_its_phase_and_cause() -> None:
    error = PortUnavailable("token", "open")
    assert (error.cause, error.phase) == ("token", "open")
    assert str(error) == "open: token"
