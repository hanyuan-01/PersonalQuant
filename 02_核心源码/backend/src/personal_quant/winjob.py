"""Windows Job Object lifecycle guard for compute children.

The job is created with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE and the child is assigned
immediately after CreateProcess. The worker keeps the only job handle: if the worker
is terminated or crashes, the OS closes that handle and tears down every process in
the job. Cleanup is therefore handle-based, never PID-based, so PID reuse cannot
cause an unrelated process to be killed.
"""

from __future__ import annotations

import ctypes
import os
import subprocess
from ctypes import wintypes
from typing import Any

JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
JobObjectExtendedLimitInformation = 9


class _IO_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_ulonglong),
        ("WriteOperationCount", ctypes.c_ulonglong),
        ("OtherOperationCount", ctypes.c_ulonglong),
        ("ReadTransferCount", ctypes.c_ulonglong),
        ("WriteTransferCount", ctypes.c_ulonglong),
        ("OtherTransferCount", ctypes.c_ulonglong),
    ]


class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", _IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class WindowsJobObject:
    """One kill-on-close job per compute run."""

    def __init__(self) -> None:
        if os.name != "nt":
            raise OSError("WindowsJobObject is only available on Windows")
        win_dll = ctypes.WinDLL
        get_last_error = ctypes.get_last_error
        self._kernel32: Any = win_dll("kernel32", use_last_error=True)
        self._kernel32.CreateJobObjectW.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR]
        self._kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        self._kernel32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
        ]
        self._kernel32.SetInformationJobObject.restype = wintypes.BOOL
        self._kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        self._kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
        self._kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        self._kernel32.CloseHandle.restype = wintypes.BOOL
        handle = self._kernel32.CreateJobObjectW(None, None)
        if not handle:
            raise ctypes.WinError(get_last_error())
        self.handle = int(handle)
        info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        ok = self._kernel32.SetInformationJobObject(
            wintypes.HANDLE(self.handle),
            JobObjectExtendedLimitInformation,
            ctypes.cast(ctypes.byref(info), ctypes.c_void_p),
            ctypes.sizeof(info),
        )
        if not ok:
            error = get_last_error()
            self.close()
            raise ctypes.WinError(error)

    def assign(self, process: subprocess.Popen[Any]) -> None:
        if not self.handle:
            raise OSError("job object is closed")
        process_handle = getattr(process, "_handle", None)
        if process_handle is None:
            raise OSError("child process has no OS handle")
        ok = self._kernel32.AssignProcessToJobObject(
            wintypes.HANDLE(self.handle), wintypes.HANDLE(int(process_handle)),
        )
        if not ok:
            raise ctypes.WinError(ctypes.get_last_error())

    def close(self) -> None:
        handle, self.handle = getattr(self, "handle", 0), 0
        if handle:
            self._kernel32.CloseHandle(wintypes.HANDLE(handle))

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


def attach_kill_on_close_job(process: subprocess.Popen[Any]) -> WindowsJobObject | None:
    """Attach a Windows child to a kill-on-close job; None on non-Windows platforms."""
    if os.name != "nt":
        return None
    job = WindowsJobObject()
    try:
        job.assign(process)
    except BaseException:
        job.close()
        raise
    return job
