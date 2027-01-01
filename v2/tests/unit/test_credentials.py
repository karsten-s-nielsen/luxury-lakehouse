"""The secret registry and the credentials file (local-install spec §4.1-§4.3; plan Task 1).

Each test names the break it catches: a secret name that loads but is not masked, a loose parse that lets a typo or a
stray character through, a file that other users can read, a message that leaks a value, or two sources for one
secret that disagree in silence. All values here are fake and at least 16 characters long, so a test can assert that
no message holds one.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from credkit import swap_after_open, swap_before_open

from lakehouse.credentials import (
    CREDENTIALS_FILE_ENV,
    SECRET_REGISTRY,
    CredentialsError,
    default_credentials_path,
    load_credentials,
    parse_credentials,
    read_credentials,
    windows_dacl_others,
    windows_owner_fix,
    windows_owner_only_fix,
    windows_owner_problem,
)
from lakehouse.mask import Masker, secret_values
from lakehouse.schedule.base import check_env

# The spec's list (§4.3) and the staging token of the compute delegation (delegation spec D12), written out by hand:
# the registry must accept and mask each of these.
SPEC_NAMES = (
    "LAKEHOUSE_ENCRYPTION_KEY",
    "PINING_FOR_THE_DATA_TOKEN",
    "PINING_LIST_TOKEN",
    "LAKEHOUSE_SESSION_SECRET",
    "HF_TOKEN",
    "LAKEHOUSE_HF_JOBS_TOKEN",
    "HF_S3_ACCESS_KEY_ID",
    "HF_S3_SECRET_ACCESS_KEY",
    "OAUTH_CLIENT_SECRET",
    "GITHUB_TOKEN",
    "HF_LAKE_TEST",
    "LAKEHOUSE_HF_DEPLOY_TOKEN",
    "LAKEHOUSE_HF_STAGING_TOKEN",
)
EXAMPLE = Path(__file__).resolve().parents[2] / "deploy" / "credentials.example"
VALUE = "fake-value-0123456789abcdef"
OTHER = "fake-other-fedcba9876543210"
POSIX = pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes and owners")
USER_SID = "S-1-5-21-1004336348-1177238915-682003330-1001"
# What the Windows API gives for the SDDL aliases of these tests (`ConvertStringSidToSidW`); a full SID stays as it is.
ALIASES = {
    "SY": "S-1-5-18",
    "BA": "S-1-5-32-544",
    "OW": "S-1-3-4",
    "AU": "S-1-5-11",
    "WD": "S-1-1-0",
    "BU": "S-1-5-32-545",
}


def _resolve(trustee: str) -> str:
    return ALIASES.get(trustee, trustee)


@pytest.fixture(autouse=True)
def _owner_only_acl_on_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    """On Windows a test folder inherits the access list of its drive, which can name other users; the tests of the
    parse, the path and the volume are not about that, so the ACL reader reports an owner-only file there. The ACL
    rule has its own tests over SDDL text here, and `test_credentials_windows_acl.py` checks real files."""
    if sys.platform == "win32":
        import lakehouse.credentials as credentials

        def owner_only(path: Path, fd: int) -> tuple[str, str | None, list[str]]:
            return USER_SID, None, []

        monkeypatch.setattr(credentials, "_windows_access_of", owner_only)


def _file(tmp_path: Path, text: str, name: str = "credentials.env") -> Path:
    path = tmp_path / name
    path.write_bytes(text.encode("utf-8"))
    if sys.platform != "win32":
        path.chmod(0o600)
    return path


def _checked(path: Path, *, lake_root: Path | None = None) -> tuple[str, ...]:
    """The warnings of a read of the file at `path`. The checks run only inside the read, on the open file, so a test
    of a check reads the file (owner decision O13)."""
    return read_credentials({CREDENTIALS_FILE_ENV: str(path)}, lake_root=lake_root).warnings


# --- the registry -------------------------------------------------------------------------------------------------


def test_registry_holds_the_thirteen_secret_names() -> None:
    text = "".join(f"{name}={VALUE}-{index}\n" for index, name in enumerate(SPEC_NAMES))
    assert parse_credentials(text, source="t") == {name: f"{VALUE}-{index}" for index, name in enumerate(SPEC_NAMES)}
    assert sorted(SECRET_REGISTRY) == sorted(SPEC_NAMES)


def test_staging_token_is_a_registry_name() -> None:
    """Delegation spec D12: the staging token is a secret name of its own. One module reads it, and the entry says
    what the token is: fine-grained with write on the one staging bucket, and the classic token in the interim."""
    spec = SECRET_REGISTRY["LAKEHOUSE_HF_STAGING_TOKEN"]
    assert "delegate/hf.py" in spec.scope
    assert "fine-grained" in spec.description and "staging bucket" in spec.description
    assert "classic" in spec.description and "interim" in spec.description
    assert "local install" in spec.used_by


def test_launch_token_names_both_readers() -> None:
    """Delegation spec D12: the launch token of a fan-out is the job-control token. It has two reader modules, and
    the local install is one of its places."""
    spec = SECRET_REGISTRY["LAKEHOUSE_HF_JOBS_TOKEN"]
    assert "schedule/hf_jobs.py" in spec.scope and "delegate/hf.py" in spec.scope
    assert "local install" in spec.used_by
    assert {"HF ops Space", "workstation"} <= set(spec.used_by)  # the places of before stay


def test_example_holds_the_staging_token_as_a_comment() -> None:
    """Delegation spec D12: a release refuses a credentials file with a name that it does not know. So the comment of
    the staging token in the template names the token and says when its line can go into a file."""
    lines = EXAMPLE.read_text(encoding="utf-8").splitlines()
    at = lines.index("LAKEHOUSE_HF_STAGING_TOKEN=")
    comment: list[str] = []
    for line in reversed(lines[:at]):
        if not line.startswith("#"):
            break
        comment.append(line)
    assert any(
        "LAKEHOUSE_HF_STAGING_TOKEN" in line and "after the install runs release 0.5.0 or later" in line
        for line in comment
    )


def test_mask_reads_the_registry() -> None:
    env = {name: f"{VALUE}-{name.lower()}" for name in SPEC_NAMES}
    masker = Masker(secret_values(env))
    for value in env.values():
        assert masker.mask_text(f"a {value} b") == "a *** b"


def test_check_env_refuses_every_registry_name() -> None:
    for name in SPEC_NAMES:
        with pytest.raises(ValueError, match=name):
            check_env({name: "x"})


# --- parse ---------------------------------------------------------------------------------------------------------


def test_parse_reads_names_values_comments_and_blank_lines() -> None:
    text = f"# the owner's pining token\n\nPINING_FOR_THE_DATA_TOKEN={VALUE}\n# end\n"
    assert parse_credentials(text, source="t") == {"PINING_FOR_THE_DATA_TOKEN": VALUE}


def test_parse_splits_at_the_first_equals_sign_and_keeps_a_hash() -> None:
    assert parse_credentials("HF_TOKEN=ab=cd#ef0123456789\n", source="t") == {"HF_TOKEN": "ab=cd#ef0123456789"}


def test_parse_accepts_crlf_and_a_bom() -> None:
    assert parse_credentials(f"\ufeffHF_TOKEN={VALUE}\r\nGITHUB_TOKEN={OTHER}\r\n", source="t") == {
        "HF_TOKEN": VALUE,
        "GITHUB_TOKEN": OTHER,
    }


def test_parse_refuses_an_unknown_name_with_its_line_and_never_its_text() -> None:
    """The line points at the typo; the text is not named, since an unknown all-caps "name" can be a value (an access
    key id), and no masker knows it yet (owner decision O12)."""
    with pytest.raises(CredentialsError) as caught:
        parse_credentials(f"# c\nHF_TOKN={VALUE}\n", source="the file")
    message = str(caught.value)
    assert "line 2" in message and "the file" in message
    assert "HF_TOKN" not in message and VALUE not in message


@pytest.mark.parametrize(
    "line",
    [
        f"HF_TOKEN ={VALUE}",
        f"HF_TOKEN= {VALUE}",
        f"HF_TOKEN={VALUE} ",
        f'HF_TOKEN="{VALUE}"',
        f"export HF_TOKEN={VALUE}",
    ],
)
def test_parse_refuses_whitespace_quotes_and_export(line: str) -> None:
    with pytest.raises(CredentialsError) as caught:
        parse_credentials(line + "\n", source="t")
    assert VALUE not in str(caught.value)


def test_parse_refuses_an_empty_value() -> None:
    with pytest.raises(CredentialsError, match="remove the line or give a value"):
        parse_credentials("HF_TOKEN=\n", source="t")


def test_parse_refuses_a_line_without_an_equals_sign() -> None:
    with pytest.raises(CredentialsError, match="line 1"):
        parse_credentials("HF_TOKEN\n", source="t")


def test_parse_refuses_a_name_set_twice() -> None:
    with pytest.raises(CredentialsError, match=r"line 2.*line 1") as caught:
        parse_credentials(f"HF_TOKEN={VALUE}\nHF_TOKEN={OTHER}\n", source="t")
    assert VALUE not in str(caught.value) and OTHER not in str(caught.value)


def test_a_loaded_result_shows_names_and_never_values(tmp_path: Path) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    loaded = read_credentials({CREDENTIALS_FILE_ENV: str(path)})
    assert "HF_TOKEN" in repr(loaded) and VALUE not in repr(loaded)


# --- the file checks -----------------------------------------------------------------------------------------------


@POSIX
def test_file_with_group_or_other_bits_is_refused_with_the_chmod_fix(tmp_path: Path) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    path.chmod(0o640)
    with pytest.raises(CredentialsError, match=f"chmod 600 {path}"):
        _checked(path)


@POSIX
def test_symlinked_file_is_refused(tmp_path: Path) -> None:
    real = _file(tmp_path, f"HF_TOKEN={VALUE}\n", "real.env")
    link = tmp_path / "credentials.env"
    link.symlink_to(real)
    with pytest.raises(CredentialsError, match="symbolic link"):
        _checked(link)


@POSIX
def test_file_of_another_owner_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    monkeypatch.setattr(os, "getuid", lambda: path.stat().st_uid + 1)
    with pytest.raises(CredentialsError, match="another user"):
        _checked(path)


@POSIX
def test_a_file_put_at_the_path_before_the_open_is_checked_as_it_is_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The security review of PR #676 (owner decision O13): the check looked at the path, and the read opened the path
    again, so a file put in its place between the two was read unchecked. Here every look before the open sees an
    owner-only file, and the open finds a file that other users can read."""
    path = _file(tmp_path, "")
    readable = _file(tmp_path, f"HF_TOKEN={VALUE}\n", "readable.env")
    readable.chmod(0o644)
    swap_before_open(monkeypatch, lambda: os.replace(readable, path))
    with pytest.raises(CredentialsError, match=f"chmod 600 {path}"):
        _checked(path)


@POSIX
def test_a_link_put_at_the_path_before_the_open_is_never_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner decision O13: every look before the open sees a plain owner-only file, and a link to another owner-only
    file is at the path when it is opened. The open does not follow it, so the file that the link names is never
    read."""
    path = _file(tmp_path, "")
    target = _file(tmp_path, f"HF_TOKEN={OTHER}\n", "target.env")

    def put_a_link() -> None:
        path.unlink()
        path.symlink_to(target)

    swap_before_open(monkeypatch, put_a_link)
    with pytest.raises(CredentialsError, match="symbolic link"):
        _checked(path)


@POSIX
def test_the_read_is_of_the_open_file_not_of_what_is_at_the_path_after_the_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review A24 (owner decision O13): the checks of the open file bind only when the read is of that same file. Here
    a file that other users can read is put at the path right after the open; a read by the path would give its
    value."""
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    other = _file(tmp_path, f"HF_TOKEN={OTHER}\n", "other.env")
    other.chmod(0o644)
    swap_after_open(monkeypatch, lambda: os.replace(other, path))
    assert read_credentials({CREDENTIALS_FILE_ENV: str(path)}).values == {"HF_TOKEN": VALUE}


def test_a_file_that_is_not_utf8_is_refused_with_no_byte_of_it_in_the_message(tmp_path: Path) -> None:
    """No message holds a value (module rule). The decoder's own error names the byte that it cannot read, and it was
    not a `CredentialsError`, so the CLI ended in a traceback instead of the fix (owner decision O13)."""
    path = tmp_path / "credentials.env"
    path.write_bytes(b"HF_TOKEN=\xa3" + VALUE.encode("ascii") + b"\n")
    if sys.platform != "win32":
        path.chmod(0o600)
    with pytest.raises(CredentialsError, match="UTF-8") as caught:
        _checked(path)
    assert "0xa3" not in str(caught.value) and VALUE not in str(caught.value)


def test_windows_access_list_with_another_user_is_refused() -> None:
    """The access list as the Windows API writes it (SDDL): the user, SYSTEM, Administrators, and Authenticated Users
    (an inherited read). SIDs and aliases, never display names, so the rule holds on any display language (owner
    decision O11; review A06/A18: the names were English only)."""
    sddl = f"D:AI(A;;FA;;;{USER_SID})(A;ID;FA;;;SY)(A;ID;FA;;;BA)(A;ID;0x1200a9;;;AU)"
    assert windows_dacl_others(sddl, user_sid=USER_SID, resolve=_resolve) == ["S-1-5-11"]
    clean = sddl.replace("(A;ID;0x1200a9;;;AU)", "")
    assert windows_dacl_others(clean, user_sid=USER_SID, resolve=_resolve) == []


def test_windows_access_list_with_owner_rights_is_the_owner_s_alone() -> None:
    """`OWNER RIGHTS` (SID S-1-3-4, alias OW) stands for the file's owner, and an owner can read and change the access
    list anyway, so it grants no other principal (owner decision O10). Windows adds it to the default access list on
    some hosts (the GitHub Windows runner): the check refused every credentials file there (PR #676 CI)."""
    sddl = f"D:P(A;;FA;;;{USER_SID})(A;;FA;;;OW)(A;;FA;;;SY)(A;;FA;;;BA)"
    assert windows_dacl_others(sddl, user_sid=USER_SID, resolve=_resolve) == []


def test_windows_access_list_entries_that_let_nobody_at_the_file_and_one_that_does() -> None:
    """A deny entry and an entry that only children inherit (`IO`) let nobody at the file. A conditional allow entry
    does, and its condition holds parentheses; an entry kind that the rule does not know counts as access (fail
    closed). The same trustee once in the answer."""
    sddl = (
        f"D:(A;;FA;;;{USER_SID})(D;;FA;;;WD)(A;OICIIO;FA;;;BU)"
        '(XA;;FR;;;WD;(@User.Project == "x"))(A;;FR;;;WD)(ZZ;;FR;;;S-1-5-32-546)'
    )
    assert windows_dacl_others(sddl, user_sid=USER_SID, resolve=_resolve) == ["S-1-1-0", "S-1-5-32-546"]


def test_windows_access_list_that_is_null_absent_or_empty_is_refused() -> None:
    """A NULL access list lets all users at the file, and it has no entry to read; no access list part counts the same
    way; an empty one lets nobody read it, its user included. Each is refused and named, never read as "no other
    principal" (review R12-S01: the SID check passed a NULL access list, a regression from the icacls check)."""
    for sddl in ("D:PAINO_ACCESS_CONTROL", "D:NO_ACCESS_CONTROL", "", "O:BAG:SY"):
        assert windows_dacl_others(sddl, user_sid=USER_SID, resolve=_resolve) == ["all users (a NULL access list)"]
    assert windows_dacl_others("D:P", user_sid=USER_SID, resolve=_resolve) == [
        "nobody, not even its user (an empty access list)"
    ]


def test_windows_access_list_text_inside_a_condition_cannot_shorten_the_read() -> None:
    """A condition's string literal can hold "S:" or a parenthesis; neither ends the access list or an entry early, so
    no entry after it goes unread. An access list whose parentheses do not balance is named, not read as owner-only
    (review A20: a cut at "S:" read the list below as owner-only)."""
    after_s = f'D:(A;;FA;;;{USER_SID})(XA;;FR;;;WD;(@User.x == "S:1"))(A;;FR;;;BU)'
    assert windows_dacl_others(after_s, user_sid=USER_SID, resolve=_resolve) == ["S-1-1-0", "S-1-5-32-545"]
    paren = f'D:(A;;FA;;;{USER_SID})(XA;;FR;;;WD;(@User.x == "a)b"))(A;;FR;;;BU)'
    assert windows_dacl_others(paren, user_sid=USER_SID, resolve=_resolve) == ["S-1-1-0", "S-1-5-32-545"]
    unbalanced = f"D:(A;;FA;;;{USER_SID})(A;;FR;;;BU"
    assert windows_dacl_others(unbalanced, user_sid=USER_SID, resolve=_resolve) == [
        "anyone (an access list that this check cannot read in full)"
    ]


def test_the_windows_fix_removes_only_sids_so_icacls_accepts_it() -> None:
    """With no SID to remove (a NULL or an empty access list), the fix has no bare `/remove:g`, which icacls refuses
    with exit 87 (review R12-S01)."""
    path = Path(r"C:\Users\ops\AppData\Roaming\lakehouse\credentials.env")
    fix = windows_owner_only_fix(path, user_sid=USER_SID, others=["all users (a NULL access list)"])
    assert fix[1:] == [str(path), "/inheritance:r", "/grant:r", f"*{USER_SID}:F"]


def _is_system_icacls(program: str) -> bool:
    """`icacls` by its absolute System32 path, never a bare name that the current folder could answer (O12)."""
    return program.lower().endswith("\\system32\\icacls.exe") and program.lower() != "icacls"


def test_a_parse_error_never_echoes_text_that_is_not_a_registry_name() -> None:
    """A mistyped line can hold a value before "=", and no masker knows that value yet: the error names the line and
    the reason, and a name only when it is a registry name (owner decision O12; the security review of PR #676)."""
    # pragma: allowlist nextline secret
    for line in (f"{VALUE}=x", f" {VALUE}=x", "AKIAFAKEKEYID0123456=x", "export HF_TOKEN=x"):
        with pytest.raises(CredentialsError) as caught:
            parse_credentials(line + "\n", source="t")
        message = str(caught.value)
        assert "line 1" in message and line.split("=", 1)[0].strip() not in message, message
    with pytest.raises(CredentialsError, match="HF_TOKEN: no space is allowed around the name"):
        parse_credentials(f" HF_TOKEN={VALUE}\n", source="t")  # a registry name may be named


def test_windows_owner_is_the_user_system_or_administrators() -> None:
    """The owner can read and change the access list whatever it says, so the file must belong to the user, as POSIX
    asks (owner decision O12): SYSTEM and Administrators may own it too; another owner, or none that the check can
    read, is a finding."""
    for owner in (USER_SID, "SY", "BA", "S-1-5-18"):
        assert windows_owner_problem(f"O:{owner}D:(A;;FA;;;{USER_SID})", user_sid=USER_SID, resolve=_resolve) is None
    other = "S-1-5-21-1004336348-1177238915-682003330-1002"
    assert windows_owner_problem(f"O:{other}D:", user_sid=USER_SID, resolve=_resolve) == other
    assert windows_owner_problem(f"D:(A;;FA;;;{USER_SID})", user_sid=USER_SID, resolve=_resolve) == (
        "an owner that this check cannot read"
    )


def test_the_windows_fixes_name_icacls_by_its_absolute_path() -> None:
    path = Path(r"C:\Users\ops\AppData\Roaming\lakehouse\credentials.env")
    assert _is_system_icacls(windows_owner_only_fix(path, user_sid=USER_SID, others=["S-1-5-11"])[0])
    owner_fix = windows_owner_fix(path, user_sid=USER_SID)
    assert _is_system_icacls(owner_fix[0]) and owner_fix[1:] == [str(path), "/setowner", f"*{USER_SID}"]


def test_the_windows_fix_names_sids_so_it_runs_on_any_display_language() -> None:
    """The printed fix: no inherited entries, full control for the user's SID, and each refused SID removed. It names
    SIDs (`*S-...`), so it runs where the display names are not English, and an explicit entry goes too (review A18:
    the former `/grant:r "%USERNAME%:F"` kept explicit entries and named the user by a shell variable)."""
    path = Path(r"C:\Users\Op Name\AppData\Roaming\lakehouse\credentials.env")
    assert windows_owner_only_fix(path, user_sid=USER_SID, others=["S-1-5-11", "S-1-1-0"])[1:] == [
        str(path),
        "/inheritance:r",
        "/grant:r",
        f"*{USER_SID}:F",
        "/remove:g",
        "*S-1-5-11",
        "*S-1-1-0",
    ]


def test_file_on_the_lake_volume_gives_the_residual_warning(tmp_path: Path) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    lake = tmp_path / "lake"
    lake.mkdir()
    warnings = _checked(path, lake_root=lake)  # tmp_path: the same volume
    assert len(warnings) == 1 and "S1-IMPL-18" in warnings[0]


def test_file_on_another_volume_gives_no_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    lake = tmp_path / "lake"
    lake.mkdir()
    real_stat = os.stat

    def stat(target: object, *args: object, **kwargs: object) -> os.stat_result:
        result = real_stat(target, *args, **kwargs)  # type: ignore[arg-type]
        if Path(str(target)) == lake:
            fields = list(result)
            fields[2] = result.st_dev + 1  # st_dev: another device
            return os.stat_result(fields)
        return result

    monkeypatch.setattr(os, "stat", stat)
    assert _checked(path, lake_root=lake) == ()


# --- the path ------------------------------------------------------------------------------------------------------


def test_explicitly_named_missing_file_is_an_error(tmp_path: Path) -> None:
    missing = tmp_path / "nowhere.env"
    with pytest.raises(CredentialsError, match="does not exist"):
        read_credentials({CREDENTIALS_FILE_ENV: str(missing)})


def test_missing_default_file_loads_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    env = {"APPDATA": str(tmp_path / "appdata"), "XDG_CONFIG_HOME": str(tmp_path / "xdg")}
    loaded = load_credentials(env)
    assert loaded.path is None and loaded.names == frozenset() and set(env) == {"APPDATA", "XDG_CONFIG_HOME"}


@pytest.mark.parametrize(
    ("platform", "env", "expected"),
    [
        ("darwin", {}, ("Library", "Application Support", "lakehouse", "credentials.env")),
        ("linux", {}, (".config", "lakehouse", "credentials.env")),
        ("linux", {"XDG_CONFIG_HOME": "XDG"}, ("XDG", "lakehouse", "credentials.env")),
        ("win32", {"APPDATA": "ROAMING"}, ("ROAMING", "lakehouse", "credentials.env")),
    ],
)
def test_default_path_ignores_lakehouse_config_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
    env: dict[str, str],
    expected: tuple[str, ...],
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    full = {key: str(tmp_path / value) for key, value in env.items()}
    full["LAKEHOUSE_CONFIG_DIR"] = str(tmp_path / "config-home")  # the Mac's: on the lake's disk
    got = default_credentials_path(full, platform=platform)
    assert got.parts[-len(expected) :] == expected
    assert "config-home" not in got.parts


# --- load: the equal-value rule ------------------------------------------------------------------------------------


def test_equal_values_load_and_a_different_value_is_refused_with_the_fix(tmp_path: Path) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\n")
    env = {CREDENTIALS_FILE_ENV: str(path), "HF_TOKEN": VALUE}
    load_credentials(env)
    assert env["HF_TOKEN"] == VALUE
    env["HF_TOKEN"] = OTHER
    with pytest.raises(CredentialsError) as caught:
        load_credentials(env)
    message = str(caught.value)
    assert "HF_TOKEN" in message and str(path) in message and "environment" in message
    assert "remove HF_TOKEN from the environment of the process that started this one" in message
    assert "restart that process after the change" in message
    assert VALUE not in message and OTHER not in message


def test_load_sets_the_names_and_returns_every_name_that_the_file_sets(tmp_path: Path) -> None:
    path = _file(tmp_path, f"HF_TOKEN={VALUE}\nGITHUB_TOKEN={OTHER}\n")
    env = {CREDENTIALS_FILE_ENV: str(path), "HF_TOKEN": VALUE}
    loaded = load_credentials(env)
    assert loaded.names == frozenset({"HF_TOKEN", "GITHUB_TOKEN"})
    assert env["GITHUB_TOKEN"] == OTHER and loaded.path == path
