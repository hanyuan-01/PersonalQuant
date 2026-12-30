"""Real-process regression for Windows Job Object compute lifecycle."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from conftest import submit
from personal_quant.api import create_app
from personal_quant.config import load_settings

BACKEND_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = BACKEND_DIR.parent.parent


def _base_python() -> str:
    return getattr(sys, "_base_executable", None) or sys.executable


def _worker_env(runtime: Path, logs: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("PQ_")}
    # Launch the base interpreter directly so worker_proc.pid is the real worker, not the
    # .venv launcher; its dependencies therefore come from the project venv via PYTHONPATH.
    env["PYTHONPATH"] = os.pathsep.join(
        [str(BACKEND_DIR / "src"), str(BACKEND_DIR / ".venv" / "Lib" / "site-packages")]
    )
    env["PYTHONUTF8"] = "1"
    env["PQ_RUNTIME_DIR"] = str(runtime)
    env["PQ_DB_PATH"] = str(runtime / "personal_quant.sqlite3")
    env["PQ_LOG_DIR"] = str(logs)
    env["PQ_LOOP_SLEEP_MS"] = "10"
    env["PQ_WATCH_INTERVAL_MS"] = "10"
    env["PQ_COMPUTE_POLL_MS"] = "20"
    env["PQ_CANCEL_GRACE_MS"] = "200"
    env["PQ_MAX_CONCURRENT"] = "1"
    return env


def _start_worker(runtime: Path, logs: Path, ready_file: Path) -> subprocess.Popen[bytes]:
    if ready_file.exists():
        ready_file.unlink()
    proc = subprocess.Popen(
        [_base_python(), "-m", "personal_quant.cli", "worker", "--ready-file", str(ready_file)],
        cwd=str(BACKEND_DIR),
        env=_worker_env(runtime, logs),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if ready_file.exists():
            return proc
        if proc.poll() is not None:
            raise AssertionError(f"worker exited before ready: {proc.returncode}")
        time.sleep(0.05)
    proc.kill()
    proc.wait(timeout=5.0)
    raise AssertionError("worker did not become ready")


def _pid_alive(pid: int) -> bool:
    if os.name != "nt":
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True
    import ctypes
    from ctypes import wintypes

    kernel32: Any = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = kernel32.OpenProcess(0x1000, False, int(pid))  # PROCESS_QUERY_LIMITED_INFORMATION
    if not handle:
        return False
    try:
        code = wintypes.DWORD()
        if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
            return False
        return int(code.value) == 259  # STILL_ACTIVE
    finally:
        kernel32.CloseHandle(handle)


def _read(db_path: Path, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object is the M0 lifecycle guard")
def test_force_killed_worker_terminates_compute_via_job_object_and_restart_isolates_run(tmp_path: Path) -> None:
    runtime = tmp_path / "runtime"
    logs = tmp_path / "logs"
    ready_file = tmp_path / "worker.ready.json"
    settings = load_settings(root=REPO_ROOT).model_copy(
        update={
            "runtime_dir": runtime,
            "db_path": runtime / "personal_quant.sqlite3",
            "log_dir": logs,
            "watch_interval_ms": 10,
            "loop_sleep_ms": 10,
            "compute_poll_ms": 20,
            "cancel_grace_ms": 200,
            "max_concurrent": 1,
        }
    )
    worker_proc: subprocess.Popen[bytes] | None = None
    worker2: subprocess.Popen[bytes] | None = None
    sentinel: subprocess.Popen[bytes] | None = None
    try:
        # An unrelated process must survive the worker death: cleanup is Job-handle based, not PID based.
        sentinel = subprocess.Popen(
            [_base_python(), "-c", "import time; time.sleep(120)"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        worker_proc = _start_worker(runtime, logs, ready_file)
        client = TestClient(create_app(settings))
        request_id = submit(client, "compute.sleep", {"seconds": 60, "mode": "cpu_io"})
        deadline = time.monotonic() + 15.0
        row: sqlite3.Row | None = None
        while time.monotonic() < deadline:
            rows = _read(settings.db_path, "SELECT * FROM compute_runs WHERE request_id=?", (request_id,))
            if rows and rows[0]["status"] == "RUNNING":
                row = rows[0]
                break
            time.sleep(0.05)
        assert row is not None, "worker did not register a RUNNING compute child"
        compute_pid = int(row["pid"])
        job_id = int(row["job_id"])
        assert _pid_alive(compute_pid)
        assert sentinel.pid is not None and _pid_alive(sentinel.pid)
        runs_dir = runtime / "compute" / "runs" / request_id
        dirs_before = sorted(p for p in runs_dir.iterdir() if p.is_dir())
        assert len(dirs_before) == 1
        assert not (dirs_before[0] / "result.json").exists()

        # Hard-kill the worker process (TerminateProcess); no worker cleanup code runs.
        worker_proc.kill()
        worker_proc.wait(timeout=10.0)
        worker_proc = None
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and _pid_alive(compute_pid):
            time.sleep(0.05)
        assert not _pid_alive(compute_pid), "Job Object must terminate the compute child when the worker dies"
        assert _pid_alive(sentinel.pid), "an unrelated process must not be killed by PID-based cleanup"
        assert not (dirs_before[0] / "result.json").exists(), "a killed run must not leave a business result"

        # Restart: recovery marks the old run ORPHANED, requeues the job, and starts a fresh isolated run.
        worker2 = _start_worker(runtime, logs, ready_file)
        deadline = time.monotonic() + 15.0
        new_row: sqlite3.Row | None = None
        while time.monotonic() < deadline:
            rows = _read(settings.db_path, "SELECT * FROM compute_runs WHERE request_id=?", (request_id,))
            if rows and rows[0]["status"] == "RUNNING" and int(rows[0]["pid"]) != compute_pid:
                new_row = rows[0]
                break
            time.sleep(0.05)
        assert new_row is not None, "restarted worker did not launch a new compute attempt"
        new_pid = int(new_row["pid"])
        assert new_pid != compute_pid and _pid_alive(new_pid)
        dirs_after = sorted(p for p in runs_dir.iterdir() if p.is_dir())
        assert len(dirs_after) >= 2, "each attempt must get its own result directory"
        assert dirs_before[0] in dirs_after
        assert not (dirs_before[0] / "result.json").exists()
        job = _read(settings.db_path, "SELECT * FROM jobs WHERE id=?", (job_id,))[0]
        assert job["status"] == "RUNNING" and int(job["attempts"]) == 2
        recovered = _read(
            settings.db_path,
            "SELECT * FROM audit_log WHERE event_type='WORKER_RECOVERED' ORDER BY id DESC LIMIT 1",
        )
        assert recovered and '"orphaned_compute_runs": 1' in recovered[0]["payload_json"]
    finally:
        for proc in (worker_proc, worker2, sentinel):
            if proc is None:
                continue
            if proc.poll() is None:
                proc.kill()
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass
