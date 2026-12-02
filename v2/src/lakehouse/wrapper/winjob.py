"""A Windows job object that kills the wrapper's child when the wrapper ends (local-install spec §8, "No orphan").

launchd kills the job's process group and systemd the unit's control group when the wrapper ends. Windows has neither,
so the wrapper puts each child in a job object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: when the wrapper's handle
closes (its exit, a crash, or a kill), Windows ends every process in the job. The child joins the job right after it
starts; it runs Python startup code first, so it starts no process of its own before that. The job allows breakaway:
a process started with `CREATE_BREAKAWAY_FROM_JOB` (the Run button's run, which has its own session on POSIX) leaves
it, so a restart of the web service never kills a run.

On POSIX the class exists with the same methods so that every import stays at module level (spec §5), and making one
is an error.
"""

from __future__ import annotations

import sys
from typing import Final

__all__ = ["CREATE_BREAKAWAY_FROM_JOB", "KillOnCloseJob"]

# The process creation flag that starts a process outside its parent's job object (the job must allow it).
CREATE_BREAKAWAY_FROM_JOB: Final = 0x01000000
JOB_OBJECT_LIMIT_BREAKAWAY_OK: Final = 0x00000800
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: Final = 0x00002000
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: Final = 9
_PROCESS_SET_QUOTA: Final = 0x0100
_PROCESS_TERMINATE: Final = 0x0001

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    class _BasicLimits(ctypes.Structure):
        _fields_ = (
            ("PerProcessUserTimeLimit", ctypes.c_int64),
            ("PerJobUserTimeLimit", ctypes.c_int64),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        )

    class _IoCounters(ctypes.Structure):
        _fields_ = tuple(
            (name, ctypes.c_uint64)
            for name in (
                "ReadOperationCount",
                "WriteOperationCount",
                "OtherOperationCount",
                "ReadTransferCount",
                "WriteTransferCount",
                "OtherTransferCount",
            )
        )

    class _ExtendedLimits(ctypes.Structure):
        _fields_ = (
            ("BasicLimitInformation", _BasicLimits),
            ("IoInfo", _IoCounters),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        )

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    _kernel32.CreateJobObjectW.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
    _kernel32.SetInformationJobObject.restype = wintypes.BOOL
    _kernel32.SetInformationJobObject.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD)
    _kernel32.OpenProcess.restype = wintypes.HANDLE
    _kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    _kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    _kernel32.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    _kernel32.CloseHandle.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)

    def _fail(call: str) -> OSError:
        code = ctypes.get_last_error()
        return OSError(code, f"{call} failed: {ctypes.FormatError(code)}")

    class KillOnCloseJob:
        """A job object whose processes end when its last handle closes; the wrapper holds the only handle."""

        def __init__(self) -> None:
            handle = _kernel32.CreateJobObjectW(None, None)
            if not handle:
                raise _fail("CreateJobObjectW")
            limits = _ExtendedLimits()
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK
            if not _kernel32.SetInformationJobObject(
                handle, _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION, ctypes.byref(limits), ctypes.sizeof(limits)
            ):
                error = _fail("SetInformationJobObject")
                _kernel32.CloseHandle(handle)
                raise error
            self._handle: int | None = handle

        def assign(self, pid: int) -> None:
            """Put a running process in the job."""
            if self._handle is None:
                raise OSError("the job object is closed")
            process = _kernel32.OpenProcess(_PROCESS_SET_QUOTA | _PROCESS_TERMINATE, False, pid)
            if not process:
                raise _fail("OpenProcess")
            try:
                if not _kernel32.AssignProcessToJobObject(self._handle, process):
                    raise _fail("AssignProcessToJobObject")
            finally:
                _kernel32.CloseHandle(process)

        def close(self) -> None:
            """Close the handle: Windows ends every process in the job."""
            if self._handle is not None:
                _kernel32.CloseHandle(self._handle)
                self._handle = None

else:

    class KillOnCloseJob:
        """Windows only: on POSIX, launchd's process group and systemd's control group do this work."""

        def __init__(self) -> None:
            raise OSError("job objects exist on Windows only")

        def assign(self, pid: int) -> None:
            raise OSError("job objects exist on Windows only")

        def close(self) -> None:
            raise OSError("job objects exist on Windows only")
