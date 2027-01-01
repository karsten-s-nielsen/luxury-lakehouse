"""The disk scan of the live delegation test (delegation spec G8, U7, U17; plan Task 14).

Run 1 of the delegation uploads no match data before it has shown that the Hub client writes no staged byte to disk.
`diskkit` is the detector of that run, so each of its rules has a test here: a detector that finds nothing proves
nothing.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
from diskkit import NewFile, changed, changed_folders, new_files, probes, snapshot

_WINDOW = 32


def _payload(seed: int, size: int = 4096) -> bytes:
    """Bytes with no repeat: the payload of a test. Two seeds give two payloads that share no window."""
    blocks = (hashlib.sha256(f"{seed}-{number}".encode()).digest() for number in range(size // _WINDOW))
    return b"".join(blocks)


def test_a_snapshot_has_each_file_below_each_folder(tmp_path: Path) -> None:
    (tmp_path / "a" / "deep").mkdir(parents=True)
    (tmp_path / "a" / "one.bin").write_bytes(b"12345")
    (tmp_path / "a" / "deep" / "two.bin").write_bytes(b"")
    (tmp_path / "b").mkdir()
    (tmp_path / "b" / "three.bin").write_bytes(b"123")
    found = snapshot([tmp_path / "a", tmp_path / "b", tmp_path / "not-there"])
    assert {path: size for path, (size, _changed) in found.files.items()} == {
        tmp_path / "a" / "one.bin": 5,
        tmp_path / "a" / "deep" / "two.bin": 0,
        tmp_path / "b" / "three.bin": 3,
    }
    assert sorted(found.folders) == [tmp_path / "a", tmp_path / "a" / "deep", tmp_path / "b"]
    # a folder below another folder of the call gives each file once
    assert snapshot([tmp_path, tmp_path / "a"]) == snapshot([tmp_path])


def test_changed_gives_each_new_file_and_each_file_with_another_size_or_time(tmp_path: Path) -> None:
    same, grown, touched = tmp_path / "same.bin", tmp_path / "grown.bin", tmp_path / "touched.bin"
    for file in (same, grown, touched):
        file.write_bytes(b"abc")
    gone = tmp_path / "gone.bin"
    gone.write_bytes(b"abc")
    before = snapshot([tmp_path])
    made = tmp_path / "new" / "made.bin"
    made.parent.mkdir()
    made.write_bytes(b"x")
    grown.write_bytes(b"abcdef")
    moved = before.files[touched][1] + 5_000_000_000  # the same bytes, written again five seconds later
    os.utime(touched, ns=(moved, moved))
    gone.unlink()
    assert changed(before.files, snapshot([tmp_path]).files) == sorted([grown, made, touched])
    assert changed(before.files, before.files) == []


def test_a_file_that_is_made_and_removed_changes_its_folder(tmp_path: Path) -> None:
    """A client can write a file and remove it before the next snapshot. No snapshot has the file, and the folder
    of the file has a new time: that folder is told. A folder with no change is not told."""
    used, quiet = tmp_path / "used", tmp_path / "quiet"
    for folder in (used, quiet):
        folder.mkdir()
        (folder / "kept.bin").write_bytes(b"abc")
        os.utime(folder, ns=(1_000_000_000, 1_000_000_000))  # an old time: the next change gives another one
    before = snapshot([used, quiet])
    (used / "passing.bin").write_bytes(b"data")
    (used / "passing.bin").unlink()
    after = snapshot([used, quiet])
    assert changed(before.files, after.files) == []
    assert changed_folders(before, after) == [str(used)]
    # a new folder is told too
    (quiet / "made").mkdir()
    assert changed_folders(after, snapshot([used, quiet])) == [str(quiet), str(quiet / "made")]


def test_a_file_with_the_bytes_of_a_payload_holds_it(tmp_path: Path) -> None:
    """Each form in which a client can keep a payload: the whole payload, the payload inside other bytes, and one
    piece of it. A file with other bytes of the same size holds nothing."""
    payload, other = _payload(1), _payload(2)
    before = snapshot([tmp_path])
    forms = {
        "whole.bin": payload,
        "inside.bin": b"head" * 100 + payload + b"tail" * 100,
        "first-half.bin": payload[: len(payload) // 2],
        "last-quarter.bin": payload[-len(payload) // 4 :],
        "other.bin": other,
        "empty.bin": b"",
    }
    for name, data in forms.items():
        (tmp_path / name).write_bytes(data)
    found = new_files(before, snapshot([tmp_path]), probes([payload]))
    assert found == [
        NewFile(str(tmp_path / "empty.bin"), 0, False),
        NewFile(str(tmp_path / "first-half.bin"), 2048, True),
        NewFile(str(tmp_path / "inside.bin"), 4896, True),
        NewFile(str(tmp_path / "last-quarter.bin"), 1024, True),
        NewFile(str(tmp_path / "other.bin"), 4096, False),
        NewFile(str(tmp_path / "whole.bin"), 4096, True),
    ]


def test_a_file_of_before_that_did_not_change_is_not_read(tmp_path: Path) -> None:
    """Only what the work wrote is told: a file that held the payload before the work is not a file of the work."""
    payload = _payload(3)
    (tmp_path / "old.bin").write_bytes(payload)
    before = snapshot([tmp_path])
    assert new_files(before, snapshot([tmp_path]), probes([payload])) == []


def test_each_payload_has_probes_over_its_whole_length() -> None:
    """A payload gives windows at its start, at its end and between them, so a piece of an eighth of it holds one.
    Two payloads give the windows of both."""
    first, second = _payload(4, 8192), _payload(5, 8192)
    found = probes([first, second])
    assert all(len(window) == _WINDOW for window in found)
    assert first[:_WINDOW] in found and first[-_WINDOW:] in found
    assert second[:_WINDOW] in found and second[-_WINDOW:] in found
    for payload in (first, second):
        eighth = len(payload) // 8
        pieces = [payload[start : start + eighth + _WINDOW] for start in range(0, len(payload) - eighth, eighth)]
        assert all(any(window in piece for window in found) for piece in pieces)


def test_a_window_that_many_files_hold_is_no_probe() -> None:
    """The padding of an archive is a run of one byte, and each database file holds such a run. A window with few
    different bytes is no probe, so it names no file. A payload below the window length gives no probe."""
    padded = _payload(6, 2048) + bytes(4096) + _payload(7, 2048)
    found = probes([padded, b"short", bytes(10_000), b"ab" * 5000])
    assert found  # the two ends of the padded payload
    assert all(len(set(window)) >= 8 for window in found)
    assert bytes(_WINDOW) not in found


def test_a_file_that_cannot_be_read_is_told_as_not_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A new file of another program can refuse a read. It is in the answer with `holds` None: the caller records
    it, and it is never told as a file without the bytes."""
    payload = _payload(8)
    before = snapshot([tmp_path])
    locked, plain = tmp_path / "locked.bin", tmp_path / "plain.bin"
    locked.write_bytes(payload)
    plain.write_bytes(payload)
    read = Path.read_bytes

    def refuse(self: Path) -> bytes:
        if self == locked:
            raise PermissionError(13, "Permission denied")
        return read(self)

    monkeypatch.setattr(Path, "read_bytes", refuse)
    assert new_files(before, snapshot([tmp_path]), probes([payload])) == [
        NewFile(str(locked), 4096, None),
        NewFile(str(plain), 4096, True),
    ]
