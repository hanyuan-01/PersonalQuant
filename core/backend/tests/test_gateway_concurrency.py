"""T-K2 proof: concurrent paper submissions paused after pre-check lose to the kill latch.

The test starts one real 60-second quant-compute child through the normal worker/API path,
then pauses 100 separate gateway connections in `pre_submit_hook` after each has passed its
pre-check. The kill request is submitted through the real HTTP API while all 100 are paused.
After the latch commits, none of the 100 may insert an order or enter compute.
"""

from __future__ import annotations

import sqlite3
import threading

from fastapi.testclient import TestClient

from conftest import RunningWorker, wait_until
from personal_quant.config import Settings
from personal_quant.control import KillSwitchActive
from personal_quant.db import connect_rw
from personal_quant.gateway import OrderGateway
from personal_quant.worker import Worker

N = 100


def test_tk2_precheck_paused_submissions_and_enter_compute_all_rejected(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    with RunningWorker(worker):
        r = client.post(
            "/api/v1/commands",
            json={"kind": "compute.sleep", "payload": {"seconds": 60, "mode": "cpu", "ignore_cancel": False}},
            headers={"Idempotency-Key": "tk2-long-compute"},
        )
        assert r.status_code == 202, r.text
        compute_rid = r.json()["request_id"]
        def accepted_done() -> bool:
            r = client.get(f"/api/v1/commands/{compute_rid}")
            return r.status_code == 200 and r.json()["status"] == "done"

        wait_until(accepted_done, timeout=10)
        assert worker.compute is not None
        wait_until(lambda: len(worker.compute.active_runs()) == 1, timeout=10)
        run = worker.compute.active_runs()[0]
        assert run.proc.poll() is None, "the 60s compute child must still be running during this proof"

        gate = worker.gate
        ready_lock = threading.Lock()
        ready = 0
        all_ready = threading.Event()
        release = threading.Event()

        accepted: list[str] = []
        rejected: list[str] = []
        errors: list[str] = []
        compute_rejected = 0
        compute_entered = 0
        result_lock = threading.Lock()
        connections: list[sqlite3.Connection] = [
            connect_rw(settings.db_path, busy_timeout_ms=settings.busy_timeout_ms) for _ in range(N)
        ]

        def hook() -> None:
            nonlocal ready
            with ready_lock:
                ready += 1
                if ready == N:
                    all_ready.set()
            assert release.wait(timeout=30), "test did not release the pre-submit hook"

        def attempt(index: int) -> None:
            nonlocal compute_rejected, compute_entered
            con = connections[index]
            try:
                gw = OrderGateway(con, gate, max_retries=settings.max_retries, retry_base_ms=settings.retry_base_ms)
                payload = {
                    "account_id": "paper-default",
                    "client_order_id": f"tk2-paused-{index:03d}",
                    "symbol": "600000",
                    "side": "BUY",
                    "quantity": 100,
                    "limit_price_cents": 1000,
                }
                try:
                    gw.submit(f"tk2-{index:03d}", f"tk2-idem-{index:03d}", payload, pre_submit_hook=hook)
                except KillSwitchActive:
                    with result_lock:
                        rejected.append(str(index))
                except Exception as exc:  # pragma: no cover - only shown on failure
                    with result_lock:
                        errors.append(f"submit {index}: {type(exc).__name__}: {exc}")
                else:
                    with result_lock:
                        accepted.append(str(index))
                try:
                    with gate.enter_compute(lambda: False), result_lock:
                        compute_entered += 1
                except KillSwitchActive:
                    with result_lock:
                        compute_rejected += 1
                except Exception as exc:  # pragma: no cover - only shown on failure
                    with result_lock:
                        errors.append(f"compute {index}: {type(exc).__name__}: {exc}")
            finally:
                con.close()

        threads = [threading.Thread(target=attempt, args=(i,), daemon=True) for i in range(N)]
        try:
            for t in threads:
                t.start()
            assert all_ready.wait(timeout=20), f"only {ready}/{N} gateways reached the pre-submit hook"
            # While every gateway is paused after its pre-check, request a kill via the real API.
            r_kill = client.post(
                "/api/v1/control/kill-switch",
                json={"reason": "T-K2 100 concurrent paused paper submissions"},
                headers={"Idempotency-Key": "tk2-kill"},
            )
            assert r_kill.status_code == 202, r_kill.text
            kill_rid = r_kill.json()["request_id"]
            wait_until(lambda: gate.is_latched(), timeout=10)
            wait_until(
                lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is True, timeout=10
            )
            wait_until(lambda: run.proc.poll() is not None, timeout=3)
            release.set()
            for t in threads:
                t.join(timeout=30)
            assert not any(t.is_alive() for t in threads), "submission threads did not finish after kill released"
            assert errors == [], errors
            assert accepted == [], f"orders accepted after kill latch: {accepted}"
            assert len(rejected) == N, f"expected {N} latch rejections, got {len(rejected)}"
            assert compute_entered == 0 and compute_rejected == N, (compute_entered, compute_rejected)
            status = client.get("/api/v1/runtime/status").json()
            assert status["orders_by_status"] == [], status
            # The API exposes a recoverable status for the control request after activation.
            ctl = client.get(f"/api/v1/commands/{kill_rid}")
            assert ctl.status_code == 200
            assert ctl.json()["status"] in {"active", "applied", "done", "accepted"}
        finally:
            release.set()
            for t in threads:
                t.join(timeout=10)
            for con in connections:
                try:
                    con.close()
                except sqlite3.Error:
                    pass
            if gate.is_latched():
                r_reset = client.post(
                    "/api/v1/control/kill-switch/reset",
                    json={"reason": "T-K2 proof cleanup", "confirm": True},
                    headers={"Idempotency-Key": "tk2-reset"},
                )
                assert r_reset.status_code == 202, r_reset.text
                wait_until(
                    lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is False, timeout=10
                )
