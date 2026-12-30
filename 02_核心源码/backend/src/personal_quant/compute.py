"""quant-compute child process and parent-side manager.

The child never receives a DB path, PQ_* settings, or broker credentials. It reads only its task file,
checks a cancel file, and atomically writes a result file. Real compute would replace the simulated
CPU/I/O workload with research jobs; the isolation and cancellation contract stays the same.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import signal
import subprocess
import sys
import sysconfig
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .control import EmergencyGate
from .fsutil import atomic_write_json, read_json
from .timeutil import utc_from_ns, utc_now_iso
from .winjob import attach_kill_on_close_job


def _run_io_sim(stop: threading.Event, scratch: Path, blocking: bool) -> None:
    """Small local scratch writes as a stand-in for a long result/fetch stream (no network in M0)."""
    chunk = b"personal-quant-m0-io-sim\n" * 128
    while not stop.is_set():
        with scratch.open("ab") as fh:
            fh.write(chunk)
            fh.flush()
            if blocking:
                os.fsync(fh.fileno())
        stop.wait(0.2)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="quant-compute")
    parser.add_argument("--task-file", required=True)
    parser.add_argument("--result-file", required=True)
    args = parser.parse_args(argv)
    task_path = Path(args.task_file)
    result_path = Path(args.result_file)
    task = read_json(task_path)
    mode = str(task.get("mode", "cpu_io"))
    if mode == "market_collect":
        from .marketdata.collector import run_collection_task

        task["_pid"] = os.getpid()
        payload = run_collection_task(task)
        payload.setdefault("pid", os.getpid())
        payload.setdefault("mode", mode)
        atomic_write_json(result_path, payload)
        return 0
    seconds = float(task["seconds"])
    ignore_cancel = bool(task.get("ignore_cancel", False))
    cancel_path = Path(task["cancel_file"])
    scratch = Path(task["scratch_file"])
    started_ns = time.time_ns()
    started_mono = time.monotonic()
    deadline = started_mono + seconds
    stop = threading.Event()
    threads: list[threading.Thread] = []
    if mode in {"io", "cpu_io"}:
        t = threading.Thread(target=_run_io_sim, args=(stop, scratch, mode == "cpu_io"), name="io-sim", daemon=True)
        t.start()
        threads.append(t)
    buf = b"personal-quant-m0-cpu-sim" * 1024
    digest = hashlib.sha256()
    iterations = 0
    cancelled = False
    try:
        while time.monotonic() < deadline:
            if not ignore_cancel and cancel_path.exists():
                cancelled = True
                break
            if mode in {"cpu", "cpu_io"}:
                digest.update(buf)
                digest.update(digest.digest())
                iterations += 1
            else:
                time.sleep(min(0.02, max(0.0, deadline - time.monotonic())))
        status = "cancelled" if cancelled else "succeeded"
    finally:
        stop.set()
    ended_ns = time.time_ns()
    payload = {
        "status": status,
        "pid": os.getpid(),
        "started_at": utc_from_ns(started_ns),
        "ended_at": utc_from_ns(ended_ns),
        "elapsed_s": round(time.monotonic() - started_mono, 4),
        "mode": mode,
        "seconds_requested": seconds,
        "iterations": iterations,
        "digest": digest.hexdigest(),
    }
    atomic_write_json(result_path, payload)
    return 0


@dataclass
class ComputeRun:
    request_id: str
    run_id: str
    run_dir: Path
    job_id: int | None
    proc: subprocess.Popen[bytes]
    task_file: Path
    result_file: Path
    cancel_file: Path
    scratch_file: Path
    started_at_ns: int
    started_at: str
    seconds: float
    mode: str
    ignore_cancel: bool
    result: dict[str, Any] | None = field(default=None)
    cancel_requested_at: str | None = None
    job: Any | None = None


def clean_child_env(src_dir: Path | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("PQ_")}
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    if src_dir is not None:
        # On Windows, .venv/Scripts/python.exe is a launcher that starts another Python process.
        # Spawning the base interpreter directly lets Popen.pid be the real worker so termination is reliable.
        # The base interpreter does not look inside the project venv by itself, so explicitly
        # expose the current environment's site-packages (M1 market-data dependencies) while
        # keeping src first for the in-repository package.
        python_paths = [str(src_dir)]
        for key in ("purelib", "platlib"):
            site_dir = sysconfig.get_path(key)
            if site_dir and site_dir not in python_paths:
                python_paths.append(site_dir)
        env["PYTHONPATH"] = os.pathsep.join(python_paths)
    return env


class ComputeManager:
    def __init__(self, settings: Any, gate: EmergencyGate, active_check: Any, *, backend_dir: Path | None = None) -> None:
        self.settings = settings
        self.gate = gate
        self.active_check = active_check
        self.compute_dir = Path(settings.compute_dir)
        self.compute_dir.mkdir(parents=True, exist_ok=True)
        self.backend_dir = backend_dir or Path(__file__).resolve().parents[2]
        self.runs: dict[str, ComputeRun] = {}

    def start(self, request_id: str, *, seconds: float, mode: str = "cpu_io", ignore_cancel: bool = False,
              job_id: int | None = None, extra_task: dict[str, Any] | None = None) -> ComputeRun:
        run_id = f"{time.time_ns()}-{uuid.uuid4().hex[:8]}"
        # Every execution gets a brand-new directory. A result/cancel/scratch file from
        # a previous attempt (even with the same request_id) can never be observed here.
        run_dir = self.compute_dir / "runs" / request_id / run_id
        task_file = run_dir / "task.json"
        result_file = run_dir / "result.json"
        cancel_file = run_dir / "cancel.json"
        scratch_file = run_dir / "scratch.bin"
        # The mutex is held only across the latch re-check + process creation, never for the job runtime.
        with self.gate.enter_compute(self.active_check):
            run_dir.mkdir(parents=True, exist_ok=False)
            task = {
                "schema_version": 2,
                "request_id": request_id,
                "run_id": run_id,
                "job_id": job_id,
                "seconds": float(seconds),
                "mode": mode,
                "ignore_cancel": bool(ignore_cancel),
                "cancel_file": str(cancel_file),
                "result_file": str(result_file),
                "scratch_file": str(scratch_file),
                "created_at": utc_now_iso(),
            }
            if extra_task:
                task.update(extra_task)
            atomic_write_json(task_file, task)
            child_python = getattr(sys, "_base_executable", None) or sys.executable
            popen_kwargs: dict[str, Any] = {
                "cwd": str(self.backend_dir),
                "env": clean_child_env(self.backend_dir / "src"),
                "stdin": subprocess.DEVNULL,
            }
            if os.name != "nt":
                # POSIX fallback: own process group so forced cancellation also reaches descendants.
                popen_kwargs["start_new_session"] = True
            proc = subprocess.Popen(
                [child_python, "-m", "personal_quant.compute", "--task-file", str(task_file), "--result-file", str(result_file)],
                **popen_kwargs,
            )
            try:
                job = attach_kill_on_close_job(proc)
            except BaseException:
                # Never leave an untracked child running if lifecycle assignment failed.
                proc.kill()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass
                raise
            started_ns = time.time_ns()
            run = ComputeRun(request_id=request_id, run_id=run_id, run_dir=run_dir, job_id=job_id, proc=proc,
                             task_file=task_file, result_file=result_file,
                             cancel_file=cancel_file, scratch_file=scratch_file, started_at_ns=started_ns,
                             started_at=utc_from_ns(started_ns), seconds=float(seconds), mode=mode,
                             ignore_cancel=bool(ignore_cancel), job=job)
            self.runs[request_id] = run
            return run

    @staticmethod
    def _release_run_resources(run: ComputeRun) -> None:
        job, run.job = run.job, None
        if job is not None:
            job.close()

    def poll(self, run: ComputeRun) -> dict[str, Any] | None:
        """Return a final result dict once finished, else None. Never blocks."""
        if run.result is not None:
            return run.result
        code = run.proc.poll()
        if code is None:
            if run.result_file.exists():
                try:
                    parsed = read_json(run.result_file)
                except (OSError, ValueError):
                    return None
                if run.proc.poll() is not None:
                    run.result = parsed
                    self._release_run_resources(run)
                    if self.runs.get(run.request_id) is run:
                        self.runs.pop(run.request_id, None)
                    return parsed
            return None
        result: dict[str, Any]
        if run.result_file.exists():
            try:
                loaded = read_json(run.result_file)
                result = loaded if isinstance(loaded, dict) else {"status": "failed", "detail": "invalid result"}
            except (OSError, ValueError) as exc:
                result = {"status": "failed", "detail": f"unreadable result: {exc}"}
        else:
            result = {"status": "failed", "detail": f"child exited with code {code} without result"}
        result.setdefault("exit_code", code)
        if run.job is not None:
            result.setdefault("job_object", True)
        run.result = result
        self._release_run_resources(run)
        if self.runs.get(run.request_id) is run:
            self.runs.pop(run.request_id, None)
        return result

    def active_runs(self) -> list[ComputeRun]:
        return [r for r in self.runs.values() if r.proc.poll() is None]

    def cancel(self, run: ComputeRun, *, grace_ms: int | None = None) -> dict[str, Any]:
        """Signal cancellation; after grace, terminate then kill. Returns the final result."""
        grace = self.settings.cancel_grace_ms if grace_ms is None else grace_ms
        if run.result is None and run.proc.poll() is None and run.cancel_requested_at is None:
            run.cancel_requested_at = utc_now_iso()
            atomic_write_json(run.cancel_file, {"requested_at": run.cancel_requested_at, "request_id": run.request_id})
        deadline = time.monotonic() + max(0, grace) / 1000.0
        while run.proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        forced = False
        if run.proc.poll() is None:
            forced = True
            job, run.job = run.job, None
            if job is not None:
                # Closing the kill-on-close job terminates the child and all descendants.
                job.close()
                try:
                    run.proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    run.proc.kill()
                    run.proc.wait(timeout=2.0)
            else:
                run.proc.terminate()
                try:
                    run.proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    if os.name != "nt":
                        killpg = getattr(os, "killpg", None)
                        sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
                        try:
                            if killpg is not None:
                                killpg(run.proc.pid, sigkill)
                        except OSError:
                            pass
                    run.proc.kill()
                    run.proc.wait(timeout=2.0)
        result = self.poll(run)
        if result is None:
            result = {"status": "terminated", "forced": forced, "exit_code": run.proc.poll()}
            run.result = result
            self._release_run_resources(run)
            if self.runs.get(run.request_id) is run:
                self.runs.pop(run.request_id, None)
        elif forced or run.cancel_requested_at is not None:
            result.setdefault("forced", forced)
        return result


if __name__ == "__main__":
    raise SystemExit(main())
