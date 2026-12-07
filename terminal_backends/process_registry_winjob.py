"""Windows job objects for ProcessRegistry pipe jobs (shared/claude-plugins#1042, #1052).

``taskkill /PID <pid> /T /F`` (``_terminate_host_pid``'s Windows branch) walks Windows' own
ParentProcessId table. MSYS/Cygwin background (``&``) semantics reparent the child to a
Cygwin-internal process the moment it is spawned, so its ParentProcessId never points back into
the invoking bash's chain: taskkill /T reports SUCCESS on the recorded pid while the descendant
keeps running (``npm run dev`` surviving ``agent_close`` was the live incident). Job membership
propagates through process creation regardless of ParentProcessId, so a job pipe process is
spawned CREATE_SUSPENDED, assigned to a fresh job, then resumed; ``TerminateJobObject`` on a deliberate kill reaches every member. The job deliberately has NO
KILL_ON_JOB_CLOSE: per-turn worker jobs, gateway jobs and ``persist_on_release`` jobs must outlive the
process that started them (see ``ProcessOwnershipMixin._owns_job``), so closing the handle never kills.
Everything here is additive: any failure degrades to the taskkill /T path.
"""

import logging
import platform
import subprocess
import threading
from contextlib import suppress
from typing import Any, Optional

import psutil

logger = logging.getLogger(__name__)

_IS_WINDOWS = platform.system() == "Windows"
CREATE_SUSPENDED = 0x00000004

if _IS_WINDOWS:
    import ctypes
    from ctypes import wintypes

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # private: never touch ctypes.windll's shared argtypes
    _kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    _kernel32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    _kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    _kernel32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    _kernel32.CloseHandle.argtypes = [wintypes.HANDLE]

    def create_job() -> Optional[int]:
        """A fresh plain job handle (no limits), or None on any failure."""
        try:
            job = _kernel32.CreateJobObjectW(None, None)
            return int(job) if job else None
        except Exception:
            logger.debug("Windows job object creation failed", exc_info=True)
            return None

    def assign_to_job(job: int, process_handle: int) -> bool:
        try:
            return bool(_kernel32.AssignProcessToJobObject(job, process_handle))
        except Exception:
            logger.debug("Windows job object assignment failed", exc_info=True)
            return False

    def close_job(job: int, kill: bool) -> None:
        """kill=True: TerminateJobObject reaches every member, MSYS descendants included. Closing the
        handle alone never kills (no KILL_ON_JOB_CLOSE), so deliberate survivors live on."""
        with suppress(Exception):
            if kill:
                _kernel32.TerminateJobObject(job, 1)
            _kernel32.CloseHandle(job)
else:  # pragma: no cover - the registry only calls these on Windows
    def create_job() -> Optional[int]:
        return None

    def assign_to_job(job: int, process_handle: int) -> bool:
        return False

    def close_job(job: int, kill: bool) -> None:
        return None


class ProcessWindowsJobMixin:
    """Spawn-time job assignment and the kill/release of it. ``ProcessSession._win_job`` is the handle."""

    _win_job_lock = threading.Lock()  # one closer per handle: a kill racing a natural exit must not double-close

    @staticmethod
    def _assign_win_job_and_resume(session: Any, proc: subprocess.Popen) -> None:
        """*proc* was spawned CREATE_SUSPENDED: assign it to a job, then resume it
        whether or not the assignment worked (a command the caller asked to run must still run)."""
        job = create_job()
        if job is not None:
            if assign_to_job(job, int(proc._handle)):
                session._win_job = job
            else:
                close_job(job, kill=False)
        try:
            psutil.Process(proc.pid).resume()
        except Exception:
            logger.error("Failed to resume CREATE_SUSPENDED pid=%d after job-object setup; "
                         "it may never produce output.", proc.pid, exc_info=True)

    @staticmethod
    def _kill_win_job(session: Any) -> None:
        """Primary Windows tree kill (TerminateJobObject): reaches MSYS descendants taskkill /T cannot see."""
        with ProcessWindowsJobMixin._win_job_lock:
            job = getattr(session, "_win_job", None)  # None on every non-Windows spawn and on test doubles
            if job is not None:
                session._win_job = None
        if job is not None:
            close_job(job, kill=True)

    @staticmethod
    def _release_win_job(session: Any) -> None:
        """The job's process ended on its own: free the handle; nothing dies, what it left on purpose lives on."""
        with ProcessWindowsJobMixin._win_job_lock:
            job = getattr(session, "_win_job", None)  # None on every non-Windows spawn and on test doubles
            if job is not None:
                session._win_job = None
        if job is not None:
            close_job(job, kill=False)
