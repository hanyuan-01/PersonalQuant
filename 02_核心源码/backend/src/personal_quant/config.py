"""Application settings loaded from config/default.toml + PQ_* environment overrides."""

from __future__ import annotations

import os
import tomllib
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


def project_root() -> Path:
    """Repository root: .../02_核心源码/backend/src/personal_quant/config.py -> parents[4]."""
    return Path(__file__).resolve().parents[4]


class Settings(BaseModel):
    app_name: str = "personal-quant"
    environment: str = "m0"
    prototype_api_enabled: bool = True
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    db_path: Path = Field(default_factory=lambda: project_root() / "runtime" / "personal_quant.sqlite3")
    runtime_dir: Path = Field(default_factory=lambda: project_root() / "runtime")
    log_dir: Path = Field(default_factory=lambda: project_root() / "logs")
    data_dir: Path = Field(default_factory=lambda: project_root() / "03_行情数据")
    log_level: str = "INFO"
    watch_interval_ms: int = 20
    loop_sleep_ms: int = 10
    busy_timeout_ms: int = 5000
    max_retries: int = 5
    retry_base_ms: int = 50
    jobs_lease_seconds: int = 30
    cancel_grace_ms: int = 1000
    compute_poll_ms: int = 20
    max_concurrent: int = 2

    @property
    def commands_dir(self) -> Path:
        return self.runtime_dir / "commands"

    @property
    def control_dir(self) -> Path:
        return self.runtime_dir / "control"

    @property
    def compute_dir(self) -> Path:
        return self.runtime_dir / "compute"


class _EnvOverrides(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PQ_", env_file=None, extra="ignore", case_sensitive=False)

    environment: str | None = None
    prototype_api_enabled: bool | None = None
    api_host: str | None = None
    api_port: int | None = None
    db_path: str | None = None
    runtime_dir: str | None = None
    log_dir: str | None = None
    data_dir: str | None = None
    log_level: str | None = None
    watch_interval_ms: int | None = None
    loop_sleep_ms: int | None = None
    busy_timeout_ms: int | None = None
    max_retries: int | None = None
    retry_base_ms: int | None = None
    jobs_lease_seconds: int | None = None
    cancel_grace_ms: int | None = None
    compute_poll_ms: int | None = None
    max_concurrent: int | None = None


def _abs(root: Path, value: str | Path) -> Path:
    p = Path(value).expanduser()
    return p if p.is_absolute() else (root / p)


def load_settings(config_path: str | Path | None = None, *, root: Path | None = None) -> Settings:
    """Read TOML defaults, resolve relative paths against repository root, then apply PQ_* env."""
    proj = (root or project_root()).resolve()
    cfg_path = Path(config_path) if config_path else proj / "config" / "default.toml"
    data: dict[str, Any] = {}
    if cfg_path.exists():
        with cfg_path.open("rb") as fh:
            data = tomllib.load(fh)
    app = data.get("app", {})
    api = data.get("api", {})
    paths = data.get("paths", {})
    worker = data.get("worker", {})
    compute = data.get("compute", {})
    logging_cfg = data.get("logging", {})
    values: dict[str, Any] = {
        "app_name": app.get("name", "personal-quant"),
        "environment": app.get("environment", "m0"),
        "prototype_api_enabled": bool(app.get("prototype_api_enabled", True)),
        "api_host": api.get("host", "127.0.0.1"),
        "api_port": int(api.get("port", 8000)),
        "db_path": _abs(proj, paths.get("db", "runtime/personal_quant.sqlite3")),
        "runtime_dir": _abs(proj, paths.get("runtime_dir", "runtime")),
        "log_dir": _abs(proj, paths.get("log_dir", "logs")),
        "data_dir": _abs(proj, paths.get("data_dir", "03_行情数据")),
        "log_level": logging_cfg.get("level", "INFO"),
        "watch_interval_ms": int(worker.get("watch_interval_ms", 20)),
        "loop_sleep_ms": int(worker.get("loop_sleep_ms", 10)),
        "busy_timeout_ms": int(worker.get("busy_timeout_ms", 5000)),
        "max_retries": int(worker.get("max_retries", 5)),
        "retry_base_ms": int(worker.get("retry_base_ms", 50)),
        "jobs_lease_seconds": int(worker.get("jobs_lease_seconds", 30)),
        "cancel_grace_ms": int(compute.get("cancel_grace_ms", 1000)),
        "compute_poll_ms": int(compute.get("compute_poll_ms", 20)),
        "max_concurrent": int(compute.get("max_concurrent", 2)),
    }
    env = _EnvOverrides()
    for name in env.model_fields_set:
        val = getattr(env, name)
        if val is None:
            continue
        if name in {"db_path", "runtime_dir", "log_dir", "data_dir"}:
            values[name] = _abs(proj, val)
        else:
            values[name] = val
    # Keep runtime/db/log coherent when an env override points runtime elsewhere without overriding the rest.
    if env.runtime_dir is not None and env.db_path is None:
        values["db_path"] = Path(values["runtime_dir"]) / "personal_quant.sqlite3"
    if env.runtime_dir is not None and env.log_dir is None and env.log_level is not None:
        values["log_dir"] = proj / "logs"
    return Settings(**values)


def ensure_dirs(settings: Settings) -> None:
    for p in (settings.runtime_dir, settings.log_dir, settings.db_path.parent, settings.data_dir):
        p.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        # Keep runtime local and out of git; file ACLs remain the OS user's default.
        pass
