"""Subprocess compute and Kill Switch prototype tests (corresponds to ADR-024 T-K checks)."""

from __future__ import annotations

import os
import sqlite3
import threading
import time

from fastapi.testclient import TestClient

from conftest import command, submit, tick_until, wait_command_via_ticks
from personal_quant.config import Settings
from personal_quant.worker import Worker


def _pid_exists(pid: int) -> bool:
    if os.name == "nt":
        # A native process handle avoids tasklist's locale/service-account
        # dependencies and distinguishes exit from a failed process query.
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            error = ctypes.get_last_error()
            if error == 87:  # ERROR_INVALID_PARAMETER: PID no longer exists
                return False
            raise ctypes.WinError(error)
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                raise ctypes.WinError(ctypes.get_last_error())
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _start_job(worker: Worker, client: TestClient, seconds: float = 30.0, *, mode: str = "cpu",
               ignore_cancel: bool = False) -> tuple[str, int]:
    rid = submit(client, "compute.sleep", {"seconds": seconds, "mode": mode, "ignore_cancel": ignore_cancel})
    c = wait_command_via_ticks(worker, client, rid)
    assert c["status"] == "done", c
    job_id = int(c["result"]["job_id"])
    tick_until(worker, lambda: client.get(f"/api/v1/jobs/{job_id}").json()["status"] == "RUNNING")
    return rid, job_id


def test_compute_runs_in_isolated_subprocess_and_succeeds(worker: Worker, client: TestClient, settings: Settings) -> None:
    rid, job_id = _start_job(worker, client, 0.4, mode="cpu_io")
    rt = client.get("/api/v1/runtime/status").json()
    run = next(r for r in rt["compute_runs"] if r["request_id"] == rid)
    assert run["pid"] != os.getpid()
    assert run["job_id"] == job_id and run["status"] == "RUNNING"
    final = tick_until(worker, lambda: (lambda j: j if j["status"] == "SUCCEEDED" else None)(
        client.get(f"/api/v1/jobs/{job_id}").json()), timeout=15)
    assert final["result"]["status"] == "succeeded"
    assert final["result"]["pid"] == run["pid"]
    assert final["compute_run"]["status"] == "SUCCEEDED" and final["compute_run"]["ended_at"]
    con = sqlite3.connect(settings.db_path)
    try:
        audit = con.execute("SELECT event_type FROM audit_log WHERE request_id=?", (rid,)).fetchall()
    finally:
        con.close()
    assert ("COMPUTE_STARTED",) in audit and ("COMPUTE_FINISHED",) in audit
    assert _pid_exists(run["pid"]) is False


def test_kill_terminates_compute_that_ignores_cancel_and_worker_stays_responsive(worker: Worker, client: TestClient,
                                                                                 settings: Settings) -> None:
    rid, job_id = _start_job(worker, client, 60.0, mode="cpu_io", ignore_cancel=True)
    rt = client.get("/api/v1/runtime/status").json()
    pid = next(r for r in rt["compute_runs"] if r["request_id"] == rid)["pid"]
    assert _pid_exists(pid)
    t0 = time.perf_counter()
    k = client.post("/api/v1/control/kill-switch", json={"reason": "kill ignoring compute"})
    assert k.status_code == 202
    kid = k.json()["request_id"]
    # One tick drains kill, writes active, cancels/terminates the child, and finishes the job.
    worker.tick()
    active = client.get("/api/v1/control/kill-switch/status").json()
    assert active["active"] is True
    assert command(client, kid)["status"] == "active"
    final = client.get(f"/api/v1/jobs/{job_id}").json()
    assert final["status"] == "CANCELLED"
    assert final["result"]["forced"] is True
    assert final["compute_run"]["status"] == "CANCELLED"
    assert _pid_exists(pid) is False
    assert (time.perf_counter() - t0) < 6.0  # hard-upper bound only; T-K1 SLO measured separately
    # Worker/API still responsive while the gate is latched.
    assert client.get("/api/v1/health").json()["status"] == "ok"
    rejected = wait_command_via_ticks(worker, client, submit(client, "demo.echo", {"value": "blocked"}))
    assert rejected["status"] == "rejected" and rejected["error"] == "KILL_SWITCH_ACTIVE"
    # Reset with explicit reason + confirm lets the worker accept commands again.
    rr = client.post("/api/v1/control/kill-switch/reset", json={"reason": "test reset", "confirm": True})
    assert rr.status_code == 202
    tick_until(worker, lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is False)
    ok = wait_command_via_ticks(worker, client, submit(client, "demo.echo", {"value": "after reset"}))
    assert ok["status"] == "done" and ok["result"]["value"] == "after reset"
    # No new job can start while the switch is active (tested above via echo); persisted state is intact.
    st = client.get("/api/v1/control/kill-switch/status").json()
    assert st["active"] is False and st["generation"] == 1 and st["reset_reason"] == "test reset"


def test_api_read_only_survives_latched_worker_and_new_api_instance_sees_state(worker: Worker, settings: Settings) -> None:
    api_client = TestClient(create_app(settings))
    k = api_client.post("/api/v1/control/kill-switch", json={"reason": "persist across API restart"})
    assert k.status_code == 202

    def latched() -> bool:
        return bool(api_client.get("/api/v1/control/kill-switch/status").json()["active"])

    tick_until(worker, latched)
    # A fresh API app has no shared in-memory state.
    fresh = TestClient(create_app(settings))
    st = fresh.get("/api/v1/control/kill-switch/status").json()
    assert st["active"] is True and st["reason"] == "persist across API restart"


def test_kill_activation_bounded_while_short_writer_holds_transaction(worker: Worker, client: TestClient,
                                                                      settings: Settings) -> None:
    """T-K3 prototype check: a short order-like writer delays, but cannot strand, kill activation.

    The holder is a real second SQLite connection; it releases its write lock after 300 ms
    (an order transaction is expected to be millisecond-scale). The worker tick waits
    through the bounded SQLite retry and commits active well under the 2 s budget.
    """
    holder = sqlite3.connect(str(settings.db_path), timeout=5.0, isolation_level=None, check_same_thread=False)
    holder.execute("BEGIN IMMEDIATE")
    released = threading.Event()

    def release() -> None:
        try:
            time.sleep(0.30)
            holder.execute("ROLLBACK")
        finally:
            released.set()

    releaser = threading.Thread(target=release, daemon=True)
    releaser.start()
    try:
        t0 = time.perf_counter()
        response = client.post("/api/v1/control/kill-switch", json={"reason": "T-K3 short writer holds lock"})
        assert response.status_code == 202
        kid = response.json()["request_id"]
        worker.tick()
        elapsed = time.perf_counter() - t0
        assert released.is_set()
        assert client.get("/api/v1/control/kill-switch/status").json()["active"] is True
        assert command(client, kid)["status"] == "active"
        assert elapsed < 2.0, f"Kill activation waited {elapsed:.3f}s for a 0.30s short writer"
    finally:
        if not released.is_set():
            try:
                holder.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            released.set()
        releaser.join(timeout=2.0)
        holder.close()

    reset = client.post("/api/v1/control/kill-switch/reset", json={"reason": "T-K3 cleanup", "confirm": True})
    assert reset.status_code == 202
    tick_until(worker, lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is False)


# imported late to keep the top imports focused on the module under test
from personal_quant.api import create_app  # noqa: E402
