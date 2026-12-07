"""Windows kill-on-close job objects for ProcessRegistry pipe jobs (shared/claude-plugins#1042, #1052).

``taskkill /PID <pid> /T /F`` (``_terminate_host_pid``'s Windows branch) walks Windows' own
ParentProcessId table. MSYS/Cygwin background (``&``) semantics reparent the child to a
Cygwin-internal process the moment it is spawned, so its ParentProcessId never points back into
the invoking bash's chain: taskkill /T reports SUCCESS on the recorded pid while the descendant
keeps running (``npm run dev`` surviving ``agent_close`` was the live incident). Job membership
propagates through process creation regardless of ParentProcessId, so a job pipe process is
spawned CREATE_SUSPENDED, assigned to a fresh ``KILL_ON_JOB_CLOSE`` job, then resumed; closing the
handle kills every member. Everything here is additive: any failure degrades to the taskkill /T path.
"""

import logging
import platform
import subprocess
from contextlib import suppress
from typing import Any, Optional

logger = logging.getLogger(__name__)

_IS_WINDOWS = platform.system() == "Windows"
CREATE_SUSPENDED = 0x00000004
_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_EXTENDED_LIMIT_INFO_CLASS = 9  # JobObjectExtendedLimitInformation

if _IS_WINDOWS:
    import ctypes
    from ctypes import wintypes

    class _IoCounters(ctypes.Structure):
        _fields_ = [(n, ctypes.c_ulonglong) for n in (
            "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
            "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

    class _BasicLimitInformation(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", wintypes.LARGE_INTEGER), ("PerJobUserTimeLimit", wintypes.LARGE_INTEGER),
            ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.POINTER(wintypes.ULONG)), ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class _ExtendedLimitInformation(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _BasicLimitInformation),
            ("IoInfo", _IoCounters),
            *((n, ctypes.c_size_t) for n in (
                "ProcessMemoryLimit", "JobMemoryLimit", "PeakProcessMemoryUsed", "PeakJobMemoryUsed")),
        ]

    def _set_limit_flags(job: int, flags: int) -> bool:
        info = _ExtendedLimitInformation()
        info.BasicLimitInformation.LimitFlags = flags
        return bool(ctypes.windll.kernel32.SetInformationJobObject(
            job, _EXTENDED_LIMIT_INFO_CLASS, ctypes.byref(info), ctypes.sizeof(info)))

    def create_kill_on_close_job() -> Optional[int]:
        """A fresh kill-on-close job handle, or None on any failure."""
        try:
            kernel32 = ctypes.windll.kernel32
            kernel32.CreateJobObjectW.restype = wintypes.HANDLE
            job = kernel32.CreateJobObjectW(None, None)
            if not job:
                return None
            if not _set_limit_flags(job, _LIMIT_KILL_ON_JOB_CLOSE):
                kernel32.CloseHandle(job)
                return None
            return int(job)
        except Exception:
            logger.debug("Windows job object creation failed", exc_info=True)
            return None

    def assign_to_job(job: int, process_handle: int) -> bool:
        try:
            kernel32 = ctypes.windll.kernel32
            kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
            return bool(kernel32.AssignProcessToJobObject(job, process_handle))
        except Exception:
            logger.debug("Windows job object assignment failed", exc_info=True)
            return False

    def close_job(job: int, kill: bool) -> None:
        """kill=True: closing the handle fires KILL_ON_JOB_CLOSE on every member. kill=False: drop the
        limit first, so closing only frees the handle and deliberate survivors (``server &``) live on."""
        with suppress(Exception):
            if not kill:
                _set_limit_flags(job, 0)
            kernel32 = ctypes.windll.kernel32
            kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
            kernel32.CloseHandle(job)
else:  # pragma: no cover - the registry only calls these on Windows
    def create_kill_on_close_job() -> Optional[int]:
        return None

    def assign_to_job(job: int, process_handle: int) -> bool:
        return False

    def close_job(job: int, kill: bool) -> None:
        return None


class ProcessWindowsJobMixin:
    """Spawn-time job assignment and the kill/release of it. ``ProcessSession._win_job`` is the handle."""

    @staticmethod
    def _assign_win_job_and_resume(session: Any, proc: subprocess.Popen) -> None:
        """*proc* was spawned CREATE_SUSPENDED: assign it to a kill-on-close job, then resume it
        whether or not the assignment worked (a command the caller asked to run must still run)."""
        job = create_kill_on_close_job()
        if job is not None:
            if assign_to_job(job, int(proc._handle)):
                session._win_job = job
            else:
                close_job(job, kill=False)
        try:
            import psutil

            psutil.Process(proc.pid).resume()
        except Exception:
            logger.error("Failed to resume CREATE_SUSPENDED pid=%d after job-object setup; "
                         "it may never produce output.", proc.pid, exc_info=True)

    @staticmethod
    def _kill_win_job(session: Any) -> None:
        """Primary Windows tree kill: reaches MSYS descendants taskkill /T cannot see."""
        job = getattr(session, "_win_job", None)  # None on every non-Windows spawn and on test doubles
        if job is not None:
            session._win_job = None
            close_job(job, kill=True)

    @staticmethod
    def _release_win_job(session: Any) -> None:
        """The job's process ended on its own: free the handle without killing what it left on purpose."""
        job = getattr(session, "_win_job", None)  # None on every non-Windows spawn and on test doubles
        if job is not None:
            session._win_job = None
            close_job(job, kill=False)
