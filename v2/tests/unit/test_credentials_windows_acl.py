"""The Windows check of the credentials file against real access lists (owner decisions O10 and O11; PR #676 CI).

It runs on Windows only. `icacls` makes the entries; the check reads the file's security descriptor through the Windows
API; the printed fix runs as printed. The breaks it catches: a check that refuses an entry that Windows adds (OWNER
RIGHTS on the GitHub runner), and a printed fix that does not leave the file to its user (the former fix named the user
by a shell variable and kept explicit entries). This module has no fixture that fakes the access list.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from credkit import swap_before_open, write_credentials

from lakehouse.credentials import CREDENTIALS_FILE_ENV, CredentialsError, read_credentials

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="the Windows access list of a real file")
VALUE = "fake-value-0123456789abcdef"


def _check(path: Path) -> tuple[str, ...]:
    """The warnings of a read of the file: the checks run only inside the read (owner decision O13)."""
    return read_credentials({CREDENTIALS_FILE_ENV: str(path)}).warnings


def _grant(path: Path, *entries: str) -> None:
    """Add explicit entries with `icacls /grant` (an argument list of `*SID:(rights)`)."""
    subprocess.run(["icacls", str(path), "/grant", *entries], capture_output=True, check=True)  # noqa: S603, S607


def _set_null_access_list(path: Path) -> None:
    """Give the file a NULL access list (all users have full control) through the Windows API, as a careless tool can:
    `SetNamedSecurityInfoW` with the access list part and no list."""
    assert sys.platform == "win32"  # the module runs on Windows only; this also tells pyright on macOS and Linux
    import ctypes

    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    se_file_object, dacl_security_information = 1, 0x4
    status = advapi32.SetNamedSecurityInfoW(
        str(path), se_file_object, dacl_security_information, None, None, None, None
    )
    assert status == 0, status


def _run_the_printed_fix(error: CredentialsError) -> None:
    """Run each command after ": run " (joined by ", then ") exactly as printed: CreateProcess parses it, as a terminal
    hands it to icacls."""
    for fix in str(error).split(": run ", 1)[1].split(", then "):
        done = subprocess.run(fix, capture_output=True, text=True, check=False)  # noqa: S603
        assert done.returncode == 0, done.stdout + done.stderr


def test_the_check_runs_no_tool_to_find_the_user(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The user's SID comes from the process token, not from `whoami` by name, which Windows would look for in the
    current folder before System32 (owner decision O12; the security review of PR #676)."""
    path = write_credentials(tmp_path / "credentials.env", "")

    def no_tool(*args: object, **kwargs: object) -> None:
        raise AssertionError(f"the check ran a tool: {args}")

    monkeypatch.setattr(subprocess, "run", no_tool)
    assert _check(path) == ()


def test_an_owner_only_file_with_an_owner_rights_entry_passes(tmp_path: Path) -> None:
    path = write_credentials(tmp_path / "credentials.env", "")
    _grant(path, "*S-1-3-4:(F)")
    assert _check(path) == ()


def test_the_printed_fix_runs_as_printed_and_leaves_the_file_to_its_user(tmp_path: Path) -> None:
    path = write_credentials(tmp_path / "credentials.env", "")
    _grant(path, "*S-1-5-11:(R)", "*S-1-1-0:(R)")  # Authenticated Users and Everyone, as explicit entries
    with pytest.raises(CredentialsError) as caught:
        _check(path)
    message = str(caught.value)
    assert "S-1-5-11" in message and "S-1-1-0" in message
    _run_the_printed_fix(caught.value)
    assert _check(path) == ()


def test_a_null_access_list_is_refused_and_the_printed_fix_runs(tmp_path: Path) -> None:
    """Review R12-S01: a NULL access list has no entry, so a check that reads the entries only passed it."""
    path = write_credentials(tmp_path / "credentials.env", "")
    _set_null_access_list(path)
    with pytest.raises(CredentialsError, match="NULL access list") as caught:
        _check(path)
    _run_the_printed_fix(caught.value)
    assert _check(path) == ()


def test_a_file_put_at_the_path_before_the_open_is_checked_as_it_is_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The security review of PR #676 (owner decision O13): the check read the security descriptor by the path, and the
    read opened the path again, so a file put in its place between the two was read unchecked. Here every look before
    the open, by any reader, sees an owner-only file, and the open finds a file that lets Everyone read it (review A23:
    the former test faked one path reader by its name, so a look under another name passed it)."""
    path = write_credentials(tmp_path / "credentials.env", "")
    readable = write_credentials(tmp_path / "readable.env", f"HF_TOKEN={VALUE}\n")
    _grant(readable, "*S-1-1-0:(R)")
    swap_before_open(monkeypatch, lambda: os.replace(readable, path))
    with pytest.raises(CredentialsError, match="S-1-1-0"):
        _check(path)


def test_a_link_put_at_the_path_before_the_open_is_never_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner decision O13: every look before the open sees a plain owner-only file, and a link to another owner-only
    file is at the path when it is opened. The open takes the link itself, so the file that the link names is never
    read."""
    path = write_credentials(tmp_path / "credentials.env", "")
    target = write_credentials(tmp_path / "target.env", f"HF_TOKEN={VALUE}\n")
    try:
        (tmp_path / "probe.link").symlink_to(target)
    except OSError as exc:
        if getattr(exc, "winerror", None) != 1314:  # ERROR_PRIVILEGE_NOT_HELD: no Developer Mode, no elevation
            raise
        pytest.skip("this account may not create a symbolic link")

    def put_a_link() -> None:
        path.unlink()
        path.symlink_to(target)

    swap_before_open(monkeypatch, put_a_link)
    with pytest.raises(CredentialsError, match="link"):
        _check(path)
