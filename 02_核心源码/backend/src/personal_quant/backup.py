"""Online SQLite backup for the M0 prototype (safe while the worker is writing).

Uses the SQLite online backup API through a read-only source connection, so the API
process never needs a write connection. The destination is a new standalone database
that is checked with PRAGMA quick_check before it is reported as usable.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any

from .config import load_settings
from .db import connect_ro, quick_check


def backup_database(source: str | Path, destination: str | Path) -> dict[str, Any]:
    src_path = Path(source)
    dst_path = Path(destination)
    if not src_path.exists():
        raise FileNotFoundError(f"source database not found: {src_path}")
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    if dst_path.exists():
        raise FileExistsError(f"backup destination already exists: {dst_path}")
    src = connect_ro(src_path)
    dst = sqlite3.connect(str(dst_path))
    try:
        src.backup(dst)
        dst.commit()
        quick_check(dst)
        src_user_version = int(src.execute("PRAGMA user_version").fetchone()[0])
        dst_user_version = int(dst.execute("PRAGMA user_version").fetchone()[0])
    finally:
        dst.close()
        src.close()
    digest = hashlib.sha256(dst_path.read_bytes()).hexdigest()
    return {
        "source": str(src_path.resolve()),
        "destination": str(dst_path.resolve()),
        "bytes": dst_path.stat().st_size,
        "sha256": digest,
        "quick_check": "ok",
        "user_version": dst_user_version,
        "source_user_version": src_user_version,
        "method": "sqlite3.Connection.backup (online, read-only source)",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="quant-backup")
    parser.add_argument("--source", default=None, help="default: configured runtime DB")
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    settings = load_settings()
    source = Path(args.source) if args.source else settings.db_path
    result = backup_database(source, args.output)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
