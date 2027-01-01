"""The secret registry and the credentials file of a local install (local-install spec §4.1-§4.3; ADR-021).

`SECRET_REGISTRY` is the complete list of the secret names that v2 reads. Masking, the task-definition guard
(`schedule.base.check_env`), the credentials loader and `deploy/credentials.example` read it; a guard test catches a
secret-like name in the code that is not in it.

The credentials file is the owner's: one per machine, written by hand, mode `0600`, ideally off the lake's volume
(S1 decision 2). v2 only reads it. Its form is strict so that nothing is left to guess: one `NAME=value` per line,
`#` comments and blank lines, no quotes, no `export`, no whitespace around a name or a value, only registry names,
each name once. A line ends at `\\n` or `\\r\\n`, and a leading UTF-8 BOM is dropped (files from Windows editors). No
message of this module ever holds a value. The checks and the read go through one open of the file, which never follows
a link at its path (owner decision O13). Standard library only: the process wrapper (`lakehouse.mask`) imports it.
"""

from __future__ import annotations

import errno
import os
import re
import stat
import subprocess
import sys
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Final

from lakehouse.errors import ConfigError
from lakehouse.user_folders import user_config_folder

__all__ = [
    "CREDENTIALS_FILE_ENV",
    "CREDENTIALS_FILE_NAME",
    "SECRET_REGISTRY",
    "CredentialsError",
    "LoadedCredentials",
    "SecretSpec",
    "default_credentials_path",
    "load_credentials",
    "parse_credentials",
    "read_credentials",
    "windows_dacl_others",
    "windows_owner_fix",
    "windows_owner_only_fix",
    "windows_owner_problem",
]


@dataclass(frozen=True)
class SecretSpec:
    """One secret name that v2 reads: what it is, its scope, and which installs or machines use it."""

    name: str
    description: str
    scope: str
    used_by: tuple[str, ...]


_SPECS: Final[tuple[SecretSpec, ...]] = (
    SecretSpec(
        "LAKEHOUSE_ENCRYPTION_KEY",
        "the key of an encrypted local lake: 64 hex characters (openssl rand -hex 32)",
        "the one local lake that init made with it; losing it loses the lake (S1 has no key recovery)",
        ("local install",),
    ),
    SecretSpec(
        "PINING_FOR_THE_DATA_TOKEN",
        "the pining owner token: lists and fetches every pining artifact",
        "the owner's pining account",
        ("local install with a pining module", "HF job"),
    ),
    SecretSpec(
        "PINING_LIST_TOKEN",
        "the pining list-only token: lists private entries, never fetches",
        "the owner's pining account, list only",
        ("HF ops Space",),
    ),
    SecretSpec(
        "LAKEHOUSE_SESSION_SECRET",
        "the key that signs the web app's sessions (32 bytes or more), so a restart keeps the operator signed in",
        "one web app",
        ("local web service", "HF ops Space"),
    ),
    SecretSpec(
        "HF_TOKEN",
        "an HF token: the data token of the ops Space or the Job; on a workstation, Read on the lake bucket",
        "see deploy.md 'HF credentials and token scopes'",
        ("HF ops Space", "HF job", "workstation"),
    ),
    SecretSpec(
        "LAKEHOUSE_HF_JOBS_TOKEN",
        "the job-control token: the Settings schedule, and the launch token of the compute delegation "
        "(a classic write-role token for a personal-namespace job)",
        "read only by the HF Jobs seam (schedule/hf_jobs.py) and by the delegation's HF module (delegate/hf.py)",
        ("HF ops Space", "workstation", "local install", "HF job"),
    ),
    SecretSpec(
        "HF_S3_ACCESS_KEY_ID",
        "the id of the S3 gateway key of the HF job",
        "the lake and restricted buckets, through the gateway",
        ("HF job",),
    ),
    SecretSpec(
        "HF_S3_SECRET_ACCESS_KEY",
        "the secret of the S3 gateway key of the HF job",
        "the lake and restricted buckets, through the gateway",
        ("HF job",),
    ),
    SecretSpec(
        "OAUTH_CLIENT_SECRET",
        "the OAuth client secret that HF sets for the ops Space",
        "the ops Space's sign-in",
        ("HF ops Space",),
    ),
    SecretSpec(
        "GITHUB_TOKEN",
        "a GitHub token that raises the rate limit of the public sources",
        "public repositories, read only",
        ("any install, optional",),
    ),
    SecretSpec(
        "HF_LAKE_TEST",
        "the token of the HF test buckets: the hf_space tier and scripts/check_hf_token.py",
        "Write on the lake-test bucket only",
        ("workstation",),
    ),
    SecretSpec(
        "LAKEHOUSE_HF_DEPLOY_TOKEN",
        "the token of lakehouse deploy hf-space and hf-job",
        "Write on the ops Space and the job-image Space repositories",
        ("workstation",),
    ),
    SecretSpec(
        "LAKEHOUSE_HF_STAGING_TOKEN",
        "the staging token of the compute delegation: a fine-grained token with write on the one staging bucket; "
        "in the interim the classic write token",
        "the one staging bucket of the lake; read only by the delegation's HF module (delegate/hf.py)",
        ("local install", "HF job"),
    ),
)

SECRET_REGISTRY: Final[Mapping[str, SecretSpec]] = MappingProxyType({spec.name: spec for spec in _SPECS})
CREDENTIALS_FILE_ENV: Final = "LAKEHOUSE_CREDENTIALS_FILE"
CREDENTIALS_FILE_NAME: Final = "credentials.env"
_EXAMPLE: Final = "deploy/credentials.example"
_NAME: Final = re.compile(r"^[A-Z][A-Z0-9_]*$")
_BOM: Final = "﻿"
_QUOTES: Final = ('"', "'")
# The SIDs that Windows adds beside the user: SYSTEM, Administrators, and OWNER RIGHTS (S-1-3-4), which stands for the
# file's owner, who can read and change the access list anyway, so it grants no other principal (owner decision O10;
# the GitHub Windows runner adds it). The check compares SIDs, never display names, so it holds on any display
# language (owner decision O11, spec §4.2).
_WINDOWS_ALLOWED_SIDS: Final = frozenset({"S-1-5-18", "S-1-5-32-544", "S-1-3-4"})
# The access-list entry kinds that deny; any other kind counts as access to the file (fail closed).
_DENY_ACES: Final = frozenset({"D", "OD", "XD", "ZD"})
_SID: Final = re.compile(r"S-1-\d+(?:-\d+)+")
# The two access-list states that have no entry to read: they finish "<file> grants access to ..." (review R12-S01).
_NULL_ACCESS_LIST: Final = "all users (a NULL access list)"
_EMPTY_ACCESS_LIST: Final = "nobody, not even its user (an empty access list)"
_UNREADABLE_ACCESS_LIST: Final = "anyone (an access list that this check cannot read in full)"
# The owners that the file may have besides its user. An owner can always read and change the access list, so the file
# must belong to the user, as POSIX asks of `st_uid` (owner decision O12; the security review of PR #676).
_WINDOWS_ALLOWED_OWNERS: Final = frozenset({"S-1-5-18", "S-1-5-32-544"})
_OWNER: Final = re.compile(r"O:(S-1-\d+(?:-\d+)+|[A-Z]{2})")
_UNREADABLE_OWNER: Final = "an owner that this check cannot read"
# icacls in a printed fix by its absolute path, never a bare name that the current folder could answer (O12)
_ICACLS: Final = r"%SystemRoot%\System32\icacls.exe"

if sys.platform == "win32":
    import ctypes
    import msvcrt
    from ctypes import wintypes

    _advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _SE_FILE_OBJECT: Final = 1
    # the owner and the access list (`O:` and `D:`): the owner counts as on POSIX (owner decision O12)
    _SECURITY_INFORMATION: Final = 0x1 | 0x4
    _SDDL_REVISION_1: Final = 1
    _TOKEN_QUERY: Final = 0x0008
    _TOKEN_USER: Final = 1  # TOKEN_INFORMATION_CLASS.TokenUser: TOKEN_USER starts with the user's PSID
    _GENERIC_READ: Final = 0x80000000  # with READ_CONTROL, which reads the owner and the access list
    # Others may read and write the file while it is open, as Python's own `open` lets them. A writer needs a grant
    # that the check refuses, unless it is the user, SYSTEM or Administrators.
    _FILE_SHARE_READ_WRITE: Final = 0x1 | 0x2
    _OPEN_EXISTING: Final = 3
    _FILE_FLAG_OPEN_REPARSE_POINT: Final = 0x00200000
    _INVALID_HANDLE: Final = ctypes.c_void_p(-1).value
    _OUT = ctypes.POINTER(ctypes.c_void_p)
    _kernel32.CreateFileW.restype = wintypes.HANDLE
    _kernel32.CreateFileW.argtypes = (
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    )
    _advapi32.GetSecurityInfo.restype = wintypes.DWORD
    _advapi32.GetSecurityInfo.argtypes = (
        wintypes.HANDLE,
        ctypes.c_int,
        wintypes.DWORD,
        _OUT,
        _OUT,
        _OUT,
        _OUT,
        _OUT,
    )
    _advapi32.ConvertSecurityDescriptorToStringSecurityDescriptorW.restype = wintypes.BOOL
    _advapi32.ConvertSecurityDescriptorToStringSecurityDescriptorW.argtypes = (
        ctypes.c_void_p,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.LPWSTR),
        ctypes.POINTER(wintypes.ULONG),
    )
    _advapi32.ConvertStringSidToSidW.restype = wintypes.BOOL
    _advapi32.ConvertStringSidToSidW.argtypes = (wintypes.LPCWSTR, _OUT)
    _advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
    _advapi32.ConvertSidToStringSidW.argtypes = (ctypes.c_void_p, ctypes.POINTER(wintypes.LPWSTR))
    _kernel32.LocalFree.restype = ctypes.c_void_p
    _kernel32.LocalFree.argtypes = (ctypes.c_void_p,)
    _advapi32.OpenProcessToken.restype = wintypes.BOOL
    _advapi32.OpenProcessToken.argtypes = (wintypes.HANDLE, wintypes.DWORD, ctypes.POINTER(wintypes.HANDLE))
    _advapi32.GetTokenInformation.restype = wintypes.BOOL
    _advapi32.GetTokenInformation.argtypes = (
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    )
    _kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    _kernel32.GetCurrentProcess.argtypes = ()
    _kernel32.CloseHandle.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)

    def _sid_text(sid: int | ctypes.c_void_p | None) -> str | None:
        """The string form of a SID pointer (`S-1-...`), or None when the Windows API cannot write it."""
        text = wintypes.LPWSTR()
        if not _advapi32.ConvertSidToStringSidW(sid, ctypes.byref(text)):
            return None
        try:
            return text.value
        finally:
            _kernel32.LocalFree(ctypes.cast(text, ctypes.c_void_p))

    def _open_no_follow(path: Path) -> int:
        """A file descriptor of `path` for reading. A link or another reparse point at `path` is opened as itself,
        never followed (`FILE_FLAG_OPEN_REPARSE_POINT`), so the check of the open file sees it (owner decision O13)."""
        handle = _kernel32.CreateFileW(
            str(path), _GENERIC_READ, _FILE_SHARE_READ_WRITE, None, _OPEN_EXISTING, _FILE_FLAG_OPEN_REPARSE_POINT, None
        )
        if handle is None or handle == _INVALID_HANDLE:
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            return msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
        except OSError:
            _kernel32.CloseHandle(handle)
            raise

    def _open_sddl(fd: int) -> str:
        """The owner and the access list of the open file's security descriptor as SDDL (`O:...D:...`): the descriptor
        of the file that is read, never of a later look at its path (owner decision O13)."""
        descriptor = ctypes.c_void_p()
        status = _advapi32.GetSecurityInfo(
            msvcrt.get_osfhandle(fd),
            _SE_FILE_OBJECT,
            _SECURITY_INFORMATION,
            None,
            None,
            None,
            None,
            ctypes.byref(descriptor),
        )
        if status != 0:
            raise ctypes.WinError(status)
        try:
            text = wintypes.LPWSTR()
            if not _advapi32.ConvertSecurityDescriptorToStringSecurityDescriptorW(
                descriptor, _SDDL_REVISION_1, _SECURITY_INFORMATION, ctypes.byref(text), None
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            try:
                return text.value or ""
            finally:
                _kernel32.LocalFree(ctypes.cast(text, ctypes.c_void_p))
        finally:
            _kernel32.LocalFree(descriptor)

    def _sid_of(trustee: str) -> str:
        """The SID of an SDDL trustee: an alias (`AU`, `LA`, ...) as the Windows API resolves it, a SID as it is. A
        trustee that the API does not know stays as it is, and so counts as another principal (fail closed)."""
        sid = ctypes.c_void_p()
        if not _advapi32.ConvertStringSidToSidW(trustee, ctypes.byref(sid)):
            return trustee
        try:
            return _sid_text(sid) or trustee
        finally:
            _kernel32.LocalFree(sid)

    def _current_user_sid() -> str:
        """The SID of the user that runs this process, from its token: no tool runs, so no `whoami` that the current
        folder could answer (owner decision O12; the security review of PR #676)."""
        token = wintypes.HANDLE()
        if not _advapi32.OpenProcessToken(_kernel32.GetCurrentProcess(), _TOKEN_QUERY, ctypes.byref(token)):
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            size = wintypes.DWORD()
            _advapi32.GetTokenInformation(token, _TOKEN_USER, None, 0, ctypes.byref(size))  # asks for the size
            buffer = ctypes.create_string_buffer(size.value)
            if not _advapi32.GetTokenInformation(token, _TOKEN_USER, buffer, size, ctypes.byref(size)):
                raise ctypes.WinError(ctypes.get_last_error())
            sid = _sid_text(ctypes.cast(buffer, ctypes.POINTER(ctypes.c_void_p))[0])
            if sid is None:
                raise ctypes.WinError(ctypes.get_last_error())
            return sid
        finally:
            _kernel32.CloseHandle(token)

else:

    def _open_no_follow(path: Path) -> int:
        """A file descriptor of `path` for reading. With `O_NOFOLLOW` a link at `path` fails the open (`ELOOP`) instead
        of being followed; with `O_NONBLOCK` a FIFO put at `path` cannot hold the open (owner decision O13)."""
        return os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)

    def _open_sddl(fd: int) -> str:
        raise OSError("a Windows security descriptor exists on Windows only")

    def _sid_of(trustee: str) -> str:
        return trustee

    def _current_user_sid() -> str:
        raise OSError("a Windows user SID exists on Windows only")


class CredentialsError(ConfigError):
    """The credentials file cannot be used as it is. The message names the line or the file and the fix, never a
    value. A `ConfigError`, so the CLI exits 2 (`cli.py`)."""


@dataclass(frozen=True)
class LoadedCredentials:
    """What a read of the credentials file gave: the file (None when no file exists at the default path), the
    values (never in the repr), every name that the file sets, and the warnings of its checks."""

    path: Path | None
    values: Mapping[str, str] = field(repr=False)
    names: frozenset[str]
    warnings: tuple[str, ...]


def default_credentials_path(env: Mapping[str, str], *, platform: str | None = None) -> Path:
    """`lakehouse/credentials.env` in the user's config folder. It never follows `LAKEHOUSE_CONFIG_DIR`: on the Mac
    that folder is on the lake's volume, and the key stays off it (S1 decision 2)."""
    return user_config_folder(env, platform=platform) / "lakehouse" / CREDENTIALS_FILE_NAME


def parse_credentials(text: str, *, source: str) -> dict[str, str]:
    """The names and values of a credentials file's text, or a `CredentialsError` that names the line."""
    if text.startswith(_BOM):
        text = text[len(_BOM) :]
    values: dict[str, str] = {}
    first_line: dict[str, int] = {}
    for number, raw in enumerate(text.split("\n"), start=1):
        line = raw.removesuffix("\r")
        if not line or line.startswith("#"):
            continue
        where = f"{source}: line {number}"
        if "=" not in line:
            raise CredentialsError(f"{where}: a line must be NAME=value (see {_EXAMPLE})")
        name, value = line.split("=", 1)
        # A message names a variable only when it is a registry name: the text before "=" of a mistyped line can be a
        # value, which no masker knows yet (owner decision O12; the security review of PR #676).
        if name != name.strip():
            named = f"{name.strip()}: " if name.strip() in SECRET_REGISTRY else ""
            raise CredentialsError(f"{where}: {named}no space is allowed around the name")
        if not _NAME.match(name):
            raise CredentialsError(f"{where}: the text before = is not a name: write NAME=value, with no export")
        if name not in SECRET_REGISTRY:
            raise CredentialsError(f"{where}: the name is not a secret name that v2 knows: check it against {_EXAMPLE}")
        if not value:
            raise CredentialsError(f"{where}: {name} has no value: remove the line or give a value")
        if value != value.strip():
            raise CredentialsError(f"{where}: {name}: no space is allowed around the value")
        if len(value) >= 2 and value[0] in _QUOTES and value[-1] == value[0]:
            raise CredentialsError(f"{where}: {name}: write the value without quotes")
        if name in values:
            raise CredentialsError(f"{where}: {name} is set again (first at line {first_line[name]})")
        values[name] = value
        first_line[name] = number
    return values


def _sddl_entries(dacl: str) -> list[list[str]] | None:
    """The `;` fields of each top-level `(...)` entry of an SDDL access list, or None when its parentheses do not
    balance. A conditional entry keeps its condition, which holds parentheses, in its seventh field; text inside a
    condition's double-quoted literal is never a parenthesis (review A20)."""
    entries: list[list[str]] = []
    depth, start, quoted = 0, 0, False
    for index, char in enumerate(dacl):
        if char == '"' and depth > 0:
            quoted = not quoted
        elif quoted:
            continue
        elif char == "(":
            depth += 1
            if depth == 1:
                start = index + 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return None
            if depth == 0:
                entries.append(dacl[start:index].split(";", 6))
    return entries if depth == 0 and not quoted else None


def windows_dacl_others(sddl: str, *, user_sid: str, resolve: Callable[[str], str] = str) -> list[str]:
    """The SIDs other than `user_sid`, SYSTEM, Administrators and OWNER RIGHTS that the access list (`D:`) of the
    security descriptor `sddl` lets at the file, each once. `resolve` turns an SDDL alias (`AU`, `WD`, `LA`, ...) into
    its SID. An entry that denies, or that only children inherit (`IO`), lets nobody at the file; an entry kind that
    this rule does not know counts as access, and a malformed entry is named as it stands (fail closed). A NULL access
    list (or none) lets all users at the file and an empty one lets nobody read it: each is named as one finding, never
    read as "no other principal" (review R12-S01)."""
    owner = _OWNER.match(sddl)
    body = sddl[owner.end() :] if owner else sddl  # an owner alias that ends in "D" never reads as the `D:` part
    if "D:" not in body:
        return [_NULL_ACCESS_LIST]
    dacl = body.split("D:", 1)[1]  # the reader asks for the owner and the access list only: no `S:` part (review A20)
    if "NO_ACCESS_CONTROL" in dacl.split("(", 1)[0]:
        return [_NULL_ACCESS_LIST]
    entries = _sddl_entries(dacl)
    if entries is None:
        return [_UNREADABLE_ACCESS_LIST]
    if not entries:
        return [_EMPTY_ACCESS_LIST]
    allowed = _WINDOWS_ALLOWED_SIDS | {user_sid}
    others: list[str] = []
    for fields in entries:
        if len(fields) < 6:
            found = "(" + ";".join(fields) + ")"
        else:
            flags = {fields[1][index : index + 2] for index in range(0, len(fields[1]), 2)}
            if fields[0] in _DENY_ACES or "IO" in flags:
                continue
            found = resolve(fields[5])
        if found not in allowed and found not in others:
            others.append(found)
    return others


def windows_owner_only_fix(path: Path, *, user_sid: str, others: Sequence[str]) -> list[str]:
    """The `icacls` command (an argument list) that leaves the file to its user: no inherited entries, full control for
    the user's SID, and no explicit entry for any SID of `others`. It names SIDs, so it runs on any display language,
    and it removes an explicit entry that `/inheritance:r` keeps (review A18)."""
    removed = [f"*{sid}" for sid in others if _SID.fullmatch(sid)]
    fix = [os.path.expandvars(_ICACLS), str(path), "/inheritance:r", "/grant:r", f"*{user_sid}:F"]
    return [*fix, "/remove:g", *removed] if removed else fix  # icacls refuses a bare /remove:g (exit 87)


def windows_owner_problem(sddl: str, *, user_sid: str, resolve: Callable[[str], str] = str) -> str | None:
    """The owner (`O:`) of the security descriptor `sddl` when it is not `user_sid`, SYSTEM or Administrators, or the
    note that no owner can be read (fail closed); None when the owner is one of them (owner decision O12)."""
    owner = _OWNER.match(sddl)
    if owner is None:
        return _UNREADABLE_OWNER
    sid = resolve(owner.group(1))
    return None if sid in _WINDOWS_ALLOWED_OWNERS | {user_sid} else sid


def windows_owner_fix(path: Path, *, user_sid: str) -> list[str]:
    """The `icacls` command (an argument list) that makes the user the file's owner. A user with full control of the
    file may take its ownership; else it needs an elevated prompt."""
    return [os.path.expandvars(_ICACLS), str(path), "/setowner", f"*{user_sid}"]


def _windows_access_of(path: Path, fd: int) -> tuple[str, str | None, list[str]]:
    """The current user's SID, `windows_owner_problem` and `windows_dacl_others` of the open file's security
    descriptor, all through the Windows API: no tool runs (owner decision O12), and the descriptor is the one of the
    file that is read (owner decision O13)."""
    try:
        user_sid = _current_user_sid()
        sddl = _open_sddl(fd)
    except OSError as exc:
        raise CredentialsError(f"the owner and the access list of {path} cannot be read: {exc}") from exc
    owner = windows_owner_problem(sddl, user_sid=user_sid, resolve=_sid_of)
    return user_sid, owner, windows_dacl_others(sddl, user_sid=user_sid, resolve=_sid_of)


def _link_error(path: Path) -> CredentialsError:
    return CredentialsError(f"{path} is a symbolic link: point {CREDENTIALS_FILE_ENV} at the file itself")


def _check_stat(path: Path, info: os.stat_result) -> None:
    """The checks that a stat result answers: a plain file (no link, no other reparse point) and, on POSIX, the user's
    own file, which no other user may read or write."""
    if stat.S_ISLNK(info.st_mode):
        raise _link_error(path)
    if getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:  # Windows: a link opened as itself
        raise CredentialsError(
            f"{path} is a link or another reparse point (a cloud placeholder, say): keep the credentials file a plain "
            "local file"
        )
    if not stat.S_ISREG(info.st_mode):
        raise CredentialsError(f"{path} is not a regular file")
    if sys.platform != "win32":
        if info.st_uid != os.getuid():
            raise CredentialsError(f"{path} belongs to another user: it must belong to the user that runs lakehouse")
        if info.st_mode & 0o077:
            raise CredentialsError(f"{path} can be read by other users: run chmod 600 {path}")


def _check_windows_access(path: Path, fd: int) -> None:
    """Stop on an open file that is not the user's alone: its owner first, then its access list, each with its
    `icacls` fix (owner decisions O10 to O13)."""
    user_sid, owner, others = _windows_access_of(path, fd)
    problems: list[str] = []
    fixes: list[list[str]] = []
    if owner is not None:  # the owner first: ownership lets the user write the access list
        problems.append(f"belongs to {owner}, not to the user that runs lakehouse")
        fixes.append(windows_owner_fix(path, user_sid=user_sid))
    if others:
        problems.append(f"grants access to {', '.join(others)}")
        fixes.append(windows_owner_only_fix(path, user_sid=user_sid, others=others))
    if problems:
        run = ", then ".join(subprocess.list2cmdline(fix) for fix in fixes)
        raise CredentialsError(f"{path} {' and '.join(problems)}: run {run}")


def _volume_warnings(path: Path, info: os.stat_result, lake_root: Path | None) -> tuple[str, ...]:
    """The warning of an open file on the lake root's volume (the accepted residual S1-IMPL-18, owner decision O2)."""
    if lake_root is not None and lake_root.exists() and info.st_dev == os.stat(lake_root).st_dev:
        return (
            f"{path} is on the same volume as the lake root {lake_root}: keep the encryption key off the lake's volume "
            "where another volume exists (the accepted residual S1-IMPL-18)",
        )
    return ()


def _read_checked(path: Path, *, lake_root: Path | None) -> tuple[str, tuple[str, ...]]:
    """The text and the warnings of the credentials file, or a `CredentialsError` for a file that is not the operator's
    alone.

    The checks and the read go through one open of the file. The open never follows a link at `path`, and every check
    that decides is made on the open file, so a file or a link put at `path` after a look at it is never read (owner
    decision O13; the security review of PR #676). The look at the path comes first for its messages, and so that a
    special file is never opened. The text layer is the one of `Path.read_text`: UTF-8, universal newlines.
    """
    _check_stat(path, os.lstat(path))
    try:
        fd = _open_no_follow(path)
    except OSError as exc:
        if exc.errno == errno.ELOOP:  # POSIX `O_NOFOLLOW`: a link is at `path` now
            raise _link_error(path) from exc
        raise CredentialsError(f"{path} cannot be opened: {exc.strerror or exc}") from exc
    with os.fdopen(fd, "r", encoding="utf-8") as opened:
        info = os.fstat(opened.fileno())
        _check_stat(path, info)
        if sys.platform == "win32":
            _check_windows_access(path, opened.fileno())
        try:
            text = opened.read()
        except UnicodeDecodeError:
            # not the decoder's own message: it names the byte that it cannot read, and a byte can be part of a value
            raise CredentialsError(f"{path} is not UTF-8 text: save it as UTF-8") from None
    return text, _volume_warnings(path, info, lake_root)


def read_credentials(env: Mapping[str, str], *, lake_root: Path | None = None) -> LoadedCredentials:
    """Read and check the credentials file that `env` names, or the default one; touch no environment."""
    named = env.get(CREDENTIALS_FILE_ENV)
    path = Path(named) if named else default_credentials_path(env)
    if not os.path.lexists(path):
        if named:
            raise CredentialsError(
                f"{CREDENTIALS_FILE_ENV} names {path}, which does not exist: create it from {_EXAMPLE}, or unset "
                f"{CREDENTIALS_FILE_ENV}"
            )
        return LoadedCredentials(None, MappingProxyType({}), frozenset(), ())
    text, warnings = _read_checked(path, lake_root=lake_root)
    values = parse_credentials(text, source=str(path))
    return LoadedCredentials(path, MappingProxyType(values), frozenset(values), warnings)


def load_credentials(env: MutableMapping[str, str], *, lake_root: Path | None = None) -> LoadedCredentials:
    """Read the credentials file and set its names in `env`. A name that `env` already holds with another value
    stops the load before any name is set: one secret, one source (spec §4.2)."""
    loaded = read_credentials(env, lake_root=lake_root)
    for name, value in loaded.values.items():
        current = env.get(name)
        if current is not None and current != value:
            raise CredentialsError(
                f"{name} differs between the environment and {loaded.path}: remove {name} from the environment of the "
                "process that started this one, or restart that process after the change"
            )
    for name, value in loaded.values.items():
        env[name] = value
    return loaded
