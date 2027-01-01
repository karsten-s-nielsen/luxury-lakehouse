"""The upload of one part (delegation spec D7, D13): few calls of the store, and the manifest last."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

import pytest
from delegatekit import FolderStore

from lakehouse.delegate import stage
from lakehouse.delegate.bundle import MANIFEST_NAME, FileEntry
from lakehouse.delegate.stage import put_part

PREFIX = "in/bundles/11/x/"


class _Calls(FolderStore):
    """A folder store that keeps the paths of each upload call: one call is one request to the Hub."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.uploads: list[list[str]] = []

    def put(self, path: str, data: bytes) -> None:
        self.uploads.append([path])
        super().put(path, data)

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        self.uploads.append([path for path, _data in files])
        for path, data in files:
            super().put(path, data)


def _files(sizes: Sequence[int], made: list[str] | None = None) -> Iterator[tuple[FileEntry, bytes]]:
    for number, size in enumerate(sizes):
        name, data = f"{number}.parquet", b"x" * size
        if made is not None:
            made.append(name)
        digest = hashlib.sha256(data).hexdigest()
        yield FileEntry(path=name, table="t", period=None, by_period=False, rows=1, size=size, sha256=digest), data


def _times(count: int) -> Callable[[], bool]:
    """A `go_on` that gives True `count` times and then False."""
    left = [True] * count

    def go_on() -> bool:
        return left.pop() if left else False

    return go_on


def _names(uploads: Sequence[Sequence[str]]) -> list[list[str]]:
    return [[path.removeprefix(PREFIX) for path in paths] for paths in uploads]


def test_a_part_of_small_files_is_two_calls(tmp_path: Path) -> None:
    """The files of the part go up in one call, and the manifest goes in a call of its own after it: a job that sees
    the manifest sees each file. The break: one call for each file, which took 18 s for a match in run 2, and a
    manifest in the batch of its files."""
    store = _Calls(tmp_path)
    uploaded, complete = put_part(store, PREFIX, _files([10] * 18), go_on=_times(99))
    assert complete
    assert _names(store.uploads) == [[f"{number}.parquet" for number in range(18)], [MANIFEST_NAME]]
    manifest = store.read(PREFIX + MANIFEST_NAME)
    assert uploaded == 180 + len(manifest)
    assert [entry["path"] for entry in json.loads(manifest)["files"]] == [f"{number}.parquet" for number in range(18)]


def test_a_batch_ends_at_its_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A batch goes up as soon as it holds `UPLOAD_BATCH_BYTES`, before the next file is made. The break: a large match
    whole in memory, and one upload that no time limit can end."""
    monkeypatch.setattr(stage, "UPLOAD_BATCH_BYTES", 100)
    made: list[str] = []
    store = _Calls(tmp_path)
    held: list[int] = []
    put_all = store.put_all

    def putting(files: Sequence[tuple[str, bytes]]) -> None:
        held.append(len(made))
        put_all(files)

    monkeypatch.setattr(store, "put_all", putting)
    _uploaded, complete = put_part(store, PREFIX, _files([60, 40, 250, 10, 10], made), go_on=_times(99))
    assert complete
    assert _names(store.uploads) == [
        ["0.parquet", "1.parquet"],
        ["2.parquet"],
        ["3.parquet", "4.parquet"],
        [MANIFEST_NAME],
    ]
    assert held == [2, 3, 5]


@pytest.mark.parametrize(
    ("asks", "uploads", "sent"),
    [
        (0, [], 0),
        (1, [], 0),
        (2, [["0.parquet", "1.parquet"]], 100),
        (3, [["0.parquet", "1.parquet"]], 100),
        (4, [["0.parquet", "1.parquet"], ["2.parquet"]], 110),
    ],
)
def test_a_part_that_ends_early_has_no_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, asks: int, uploads: list[list[str]], sent: int
) -> None:
    """`go_on` is asked before each file and before the manifest. With the answer False nothing more goes up, and the
    part is not complete. The break: a manifest for a part whose time had ended, or an upload after that end."""
    monkeypatch.setattr(stage, "UPLOAD_BATCH_BYTES", 100)
    store = _Calls(tmp_path)
    assert put_part(store, PREFIX, _files([60, 40, 10]), go_on=_times(asks)) == (sent, False)
    assert _names(store.uploads) == uploads


def test_a_part_with_no_file_is_its_manifest(tmp_path: Path) -> None:
    store = _Calls(tmp_path)
    _uploaded, complete = put_part(store, PREFIX, _files([]), go_on=_times(1))
    assert (complete, _names(store.uploads)) == (True, [[MANIFEST_NAME]])
