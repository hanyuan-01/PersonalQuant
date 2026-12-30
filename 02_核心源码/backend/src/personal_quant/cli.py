"""Console entry points: quant-worker / quant-api / quant."""

from __future__ import annotations

import argparse
import json
import sys

from .config import load_settings
from .fsutil import atomic_write_json
from .timeutil import utc_now_iso


def worker_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="quant-worker")
    parser.add_argument("--ready-file", default=None)
    args = parser.parse_args(argv)
    from .worker import Worker, WorkerAlreadyRunning
    settings = load_settings()
    worker = Worker(settings)
    try:
        worker.start()
    except WorkerAlreadyRunning as exc:
        print(json.dumps({"level": "ERROR", "event": "worker_already_running", "detail": str(exc)}), file=sys.stderr)
        return 2
    if args.ready_file:
        atomic_write_json(args.ready_file, {"pid": worker.worker_id.split("-")[0], "worker_id": worker.worker_id,
                                            "ready_at": utc_now_iso(), "db": str(settings.db_path)})
    try:
        worker.run_forever()
    except KeyboardInterrupt:
        worker.stop()
        worker.shutdown()
    return 0


def api_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="quant-api")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    args = parser.parse_args(argv)
    import uvicorn
    settings = load_settings()
    from .api import create_app
    app = create_app(settings)
    uvicorn.run(app, host=args.host or settings.api_host, port=args.port or settings.api_port, log_level="warning")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="quant")
    parser.add_argument("command", choices=["worker", "api", "backup", "version", "data", "strategy"])
    args, rest = parser.parse_known_args(argv)
    if args.command == "worker":
        return worker_main(rest)
    if args.command == "api":
        return api_main(rest)
    if args.command == "backup":
        from .backup import main as backup_main
        return backup_main(rest)
    if args.command == "data":
        from .data_cli import main as data_main
        return data_main(rest)
    if args.command == "strategy":
        from .strategy_cli import main as strategy_main
        return strategy_main(rest)
    from . import __version__
    print(__version__)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
