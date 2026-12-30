"""Shared pytest fixtures for the M0 prototype (temp dirs only, never the default runtime DB)."""

from __future__ import annotations

import io
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from personal_quant.api import create_app
from personal_quant.config import Settings, load_settings
from personal_quant.worker import Worker


def test_settings(tmp_path: Path) -> Settings:
    base = load_settings()
    runtime = tmp_path / "runtime"
    return base.model_copy(
        update={
            "runtime_dir": runtime,
            "db_path": runtime / "personal_quant.sqlite3",
            "log_dir": tmp_path / "logs",
            "data_dir": tmp_path / "market_data",
            "watch_interval_ms": 10,
            "loop_sleep_ms": 5,
            "cancel_grace_ms": 300,
        }
    )


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return test_settings(tmp_path)


@pytest.fixture
def worker(settings: Settings) -> Worker:
    w = Worker(settings, log_stream=io.StringIO()).start()
    try:
        yield w
    finally:
        w.shutdown()


@pytest.fixture
def client(settings: Settings, worker: Worker) -> TestClient:
    return TestClient(create_app(settings))


class RunningWorker:
    """Runs worker.run_forever in a background thread for real-time API tests."""

    def __init__(self, worker: Worker) -> None:
        self.worker = worker
        self.thread = threading.Thread(target=worker.run_forever, daemon=True)

    def __enter__(self) -> RunningWorker:
        self.thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.worker.stop()
        self.thread.join(timeout=10)
        assert not self.thread.is_alive(), "worker did not stop in time"


def wait_until(fn: Callable[[], Any], timeout: float = 10.0, interval: float = 0.01) -> Any:
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"wait_until timeout after {timeout}s (last={last!r})")


def tick_until(worker: Worker, fn: Callable[[], Any], timeout: float = 10.0, interval: float = 0.005) -> Any:
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        worker.tick()
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"tick_until timeout after {timeout}s (last={last!r})")


def submit(client: TestClient, kind: str, payload: dict[str, Any], **extra: Any) -> str:
    body = {"kind": kind, "payload": payload, **extra}
    r = client.post("/api/v1/commands", json=body)
    assert r.status_code == 202, r.text
    return r.json()["request_id"]


def command(client: TestClient, request_id: str) -> dict[str, Any]:
    r = client.get(f"/api/v1/commands/{request_id}")
    assert r.status_code == 200, r.text
    return r.json()


def wait_command_via_ticks(worker: Worker, client: TestClient, request_id: str,
                           terminal: tuple[str, ...] = ("done", "rejected", "failed"), timeout: float = 15.0) -> dict[str, Any]:
    def check() -> dict[str, Any] | None:
        c = command(client, request_id)
        return c if c.get("status") in terminal else None

    result: dict[str, Any] = tick_until(worker, check, timeout=timeout)
    return result
