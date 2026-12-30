"""Immutable Parquet + DuckDB dataset store, manifests and quarantine artifacts."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import uuid
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from ..fsutil import atomic_create_json, atomic_write_json, read_json
from ..timeutil import utc_now_iso
from .contract import NORMALIZED_COLUMNS, RawRecord, canonical_json_bytes, sha256_bytes

_DATASET_VERSION_RE = re.compile(r"ds-[0-9a-f]{16}")
_MANIFEST_REQUIRED_FIELDS = (
    "schema_version",
    "dataset_version",
    "market",
    "asset",
    "timeframe",
    "adjust_mode",
    "start_date",
    "end_date",
    "symbols",
    "row_count",
    "symbol_count",
    "content_hash",
    "parquet_sha256",
    "data_file",
    "duckdb_file",
    "created_at",
    "quality",
    "raw_files",
    "raw_index_sha256",
)
_HEX64_RE = re.compile(r"[0-9a-f]{64}")


class DatasetIntegrityError(RuntimeError):
    """An immutable dataset is missing or no longer matches its manifest."""


class DatasetConflict(DatasetIntegrityError):
    """The same dataset_version id points at different content."""


def normalized_rows(frame: pd.DataFrame) -> list[dict[str, Any]]:
    ordered = frame[NORMALIZED_COLUMNS].sort_values(["symbol", "date"], kind="stable").reset_index(drop=True)
    rows: list[dict[str, Any]] = []
    for record in ordered.to_dict(orient="records"):
        rows.append(
            {
                "symbol": str(record["symbol"]),
                "date": str(record["date"]),
                "open": float(record["open"]),
                "high": float(record["high"]),
                "low": float(record["low"]),
                "close": float(record["close"]),
                "volume": float(record["volume"]),
                "amount": float(record["amount"]),
                "turnover": float(record["turnover"]),
                "adjust_mode": str(record["adjust_mode"]),
                "source": str(record["source"]),
            }
        )
    return rows


def content_hash(
    frame: pd.DataFrame,
    *,
    market: str,
    asset: str,
    timeframe: str,
    adjust_mode: str,
    start_date: str,
    end_date: str,
    symbols: list[str],
) -> str:
    payload = {
        "schema": "m1-dataset-v1",
        "market": market,
        "asset": asset,
        "timeframe": timeframe,
        "adjust_mode": adjust_mode,
        "start_date": start_date,
        "end_date": end_date,
        "symbols": sorted(symbols),
        "rows": normalized_rows(frame),
    }
    return sha256_bytes(canonical_json_bytes(payload))


def dataset_version_from_hash(value: str) -> str:
    return f"ds-{value[:16]}"


def provenance_snapshot(metadata: dict[str, Any]) -> dict[str, Any]:
    """Return the stable provenance fields that identify a manifest's evidence.

    Data bytes alone are not a dataset identity: the same bars can be accompanied by
    different missing-bar evidence (for example an older listing-date announcement or
    a newer exchange notice).  This snapshot is intentionally limited to semantic
    fields; request timestamps, run ids and retry logs stay out of the identity so a
    deterministic rerun still reproduces the same version.
    """
    raw_quality = metadata.get("quality")
    quality: dict[str, Any] = raw_quality if isinstance(raw_quality, dict) else {}
    raw_stats = quality.get("stats")
    stats: dict[str, Any] = raw_stats if isinstance(raw_stats, dict) else {}
    evidence = stats.get("missing_evidence") if isinstance(stats.get("missing_evidence"), list) else []
    sources = metadata.get("sources") if isinstance(metadata.get("sources"), list) else []
    return {
        "schema": "m1-provenance-v1",
        "missing_evidence": evidence,
        "sources": sources,
        "primary_provider": metadata.get("primary_provider"),
        "actual_source": metadata.get("actual_source"),
        "degraded": bool(metadata.get("degraded")),
    }


def provenance_hash(metadata: dict[str, Any]) -> str:
    return sha256_bytes(canonical_json_bytes(provenance_snapshot(metadata)))


def dataset_identity_hash(content_hash_value: str, provenance_hash_value: str) -> str:
    """Combine market content and evidence provenance into the dataset identity."""
    return sha256_bytes(canonical_json_bytes({
        "schema": "m1-dataset-identity-v1",
        "content_hash": content_hash_value,
        "provenance_hash": provenance_hash_value,
    }))


class DatasetStore:
    def __init__(self, data_dir: str | Path) -> None:
        self.data_dir = Path(data_dir).resolve()
        self.datasets_dir = self.data_dir / "datasets"
        self.raw_dir = self.data_dir / "raw"
        self.quarantine_dir = self.data_dir / "quarantine"
        self.staging_dir = self.data_dir / "staging"

    def write_raw(self, run_id: str, records: list[RawRecord]) -> list[dict[str, Any]]:
        target = self.raw_dir / run_id
        index: list[dict[str, Any]] = []
        for record in records:
            sha = record.content_sha256
            safe_symbol = record.symbol or "market"
            name = (f"{record.provider}__{record.kind}__{safe_symbol}__{record.adjust_mode or 'na'}__"
                    f"{sha[:12]}.json")
            payload = record.to_json_obj()
            atomic_create_json(target / name, payload)
            entry = {
                "path": f"raw/{run_id}/{name}",
                "sha256": sha256_bytes(canonical_json_bytes(payload)),
                "content_sha256": sha,
                "provider": record.provider,
                "provider_version": record.version,
                "kind": record.kind,
                "symbol": record.symbol,
                "adjust_mode": record.adjust_mode,
                "function": record.function,
                "params": record.params,
                "fetched_at": record.fetched_at,
                "license": record.license,
                "source_url": record.source_url,
                "row_count": len(record.rows),
            }
            index.append(entry)
        return index

    def write_quarantine(
        self,
        run_id: str,
        *,
        request_id: str,
        reason: str,
        report: dict[str, Any],
        frame: pd.DataFrame | None,
        raw_files: list[dict[str, Any]],
    ) -> dict[str, Any]:
        target = self.quarantine_dir / run_id
        target.mkdir(parents=True, exist_ok=True)
        paths: dict[str, str] = {}
        if frame is not None:
            try:
                parquet_path = target / "normalized.parquet"
                frame.to_parquet(parquet_path, index=False, engine="pyarrow")
                paths["normalized_parquet"] = str(parquet_path.relative_to(self.data_dir))
            except Exception as exc:
                paths["normalized_parquet_error"] = str(exc)
        document = {
            "schema_version": 1,
            "request_id": request_id,
            "run_id": run_id,
            "reason": reason,
            "created_at": utc_now_iso(),
            "report": report,
            "raw_files": raw_files,
            "paths": paths,
        }
        report_path = atomic_write_json(target / "quarantine.json", document)
        return {
            "quarantine_path": str(report_path),
            "quarantine_dir": str(target),
            "normalized_parquet": paths.get("normalized_parquet"),
            "raw_files": raw_files,
        }

    def quarantine_unregistered_dataset(self, dataset_version: str, *, reason: str) -> str | None:
        """Move an orphan dataset directory out of the immutable catalogue root.

        A collector publishes files before the worker registers them in SQLite. If a kill
        switch wins before that registration commits, the bytes remain valid provenance
        but must not be visible through ``datasets/*/manifest.json``. Move the directory
        to quarantine while retaining its manifest, data and raw references for audit.
        """
        if not isinstance(dataset_version, str) or not _DATASET_VERSION_RE.fullmatch(dataset_version):
            raise DatasetIntegrityError(f"invalid dataset_version {dataset_version!r}")
        directory = self.datasets_dir / dataset_version
        if not directory.exists():
            return None
        directory = self._dataset_dir(dataset_version)
        root = self.quarantine_dir / "unregistered"
        root.mkdir(parents=True, exist_ok=True)
        target = root / f"{dataset_version}-{uuid.uuid4().hex[:8]}"
        manifest_path = directory / "manifest.json"
        manifest_sha = sha256_bytes(manifest_path.read_bytes()) if manifest_path.is_file() else None
        original_path = directory.relative_to(self.data_dir).as_posix()
        os.rename(directory, target)
        document = {
            "schema_version": 1,
            "dataset_version": dataset_version,
            "reason": reason,
            "original_path": original_path,
            "manifest_sha256": manifest_sha,
            "quarantined_at": utc_now_iso(),
        }
        atomic_write_json(target / "unregistered.json", document)
        return str(target)

    def _manifest_path(self, dataset_version: str) -> Path:
        if not isinstance(dataset_version, str) or not _DATASET_VERSION_RE.fullmatch(dataset_version):
            raise DatasetIntegrityError(f"invalid dataset_version {dataset_version!r}")
        return self.datasets_dir / dataset_version / "manifest.json"

    def _parse_manifest(
        self, dataset_version: str, *, expected_manifest_sha256: str | None = None
    ) -> dict[str, Any]:
        path = self._manifest_path(dataset_version)
        if not path.exists() or not path.is_file() or path.is_symlink():
            raise DatasetIntegrityError(f"dataset {dataset_version} is not registered on disk")
        raw = path.read_bytes()
        if expected_manifest_sha256 is not None:
            if not isinstance(expected_manifest_sha256, str) or not _HEX64_RE.fullmatch(expected_manifest_sha256):
                raise DatasetIntegrityError("registered manifest_sha256 is malformed")
            if sha256_bytes(raw) != expected_manifest_sha256:
                raise DatasetIntegrityError("manifest sha256 does not match registered manifest_sha256")
        try:
            manifest = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise DatasetIntegrityError(f"manifest is not valid UTF-8 JSON: {exc}") from exc
        if not isinstance(manifest, dict):
            raise DatasetIntegrityError("manifest is not a JSON object")
        return manifest

    def _dataset_dir(self, dataset_version: str) -> Path:
        directory = self.datasets_dir / dataset_version
        if not directory.exists() or not directory.is_dir() or directory.is_symlink():
            raise DatasetIntegrityError(f"missing dataset directory for {dataset_version}")
        try:
            directory.resolve().relative_to(self.datasets_dir.resolve())
        except ValueError as exc:
            raise DatasetIntegrityError("dataset directory escapes datasets root") from exc
        return directory

    def _safe_member_file(self, directory: Path, value: Any, expected_name: str, label: str) -> Path:
        """Resolve a canonical manifest member path, rejecting traversal/replacement/symlinks."""
        if not isinstance(value, str) or value != expected_name:
            raise DatasetIntegrityError(f"{label} must be exactly {expected_name!r}, got {value!r}")
        path = directory / expected_name
        if path.is_symlink():
            raise DatasetIntegrityError(f"{label} must not be a symlink")
        try:
            path.resolve().relative_to(directory.resolve())
        except ValueError as exc:
            raise DatasetIntegrityError(f"{label} escapes dataset directory") from exc
        if not path.exists() or not path.is_file():
            raise DatasetIntegrityError(f"missing {expected_name} for dataset")
        return path

    def _safe_raw_file(self, value: Any) -> Path:
        if not isinstance(value, str) or not value or "\\" in value or value.startswith("/"):
            raise DatasetIntegrityError("raw file path must be a relative POSIX path")
        parts = Path(value).parts
        if (not parts or parts[0] != "raw" or any(part in {"", ".", ".."} for part in parts)
                or Path(value).is_absolute()):
            raise DatasetIntegrityError(f"raw file path escapes raw directory: {value!r}")
        candidate = self.data_dir / Path(*parts)
        if candidate.is_symlink():
            raise DatasetIntegrityError(f"raw file must not be a symlink: {value}")
        try:
            candidate.resolve().relative_to(self.raw_dir.resolve())
        except ValueError as exc:
            raise DatasetIntegrityError(f"raw file path escapes raw directory: {value!r}") from exc
        if not candidate.exists() or not candidate.is_file():
            raise DatasetIntegrityError(f"missing raw file: {value}")
        return candidate

    def _verify_quality(self, manifest: dict[str, Any], frame: pd.DataFrame) -> None:
        quality = manifest.get("quality")
        if not isinstance(quality, dict):
            raise DatasetIntegrityError("manifest quality must be an object")
        status = quality.get("status")
        errors = quality.get("errors")
        warnings = quality.get("warnings")
        stats = quality.get("stats")
        if status not in {"PASSED", "PASSED_WITH_WARNINGS"}:
            raise DatasetIntegrityError(f"manifest quality status is not publishable: {status!r}")
        if not isinstance(errors, list) or not isinstance(warnings, list) or not isinstance(stats, dict):
            raise DatasetIntegrityError("manifest quality requires list errors/warnings and object stats")
        if errors:
            raise DatasetIntegrityError("manifest quality errors must be empty for a published dataset")
        expected_status = "PASSED_WITH_WARNINGS" if warnings else "PASSED"
        if status != expected_status:
            raise DatasetIntegrityError(
                f"manifest quality status {status!r} is inconsistent with warnings ({expected_status})"
            )
        row_count = manifest.get("row_count")
        symbol_count = manifest.get("symbol_count")
        if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count <= 0:
            raise DatasetIntegrityError("manifest row_count must be a positive integer")
        if isinstance(symbol_count, bool) or not isinstance(symbol_count, int) or symbol_count <= 0:
            raise DatasetIntegrityError("manifest symbol_count must be a positive integer")
        if len(frame) != row_count:
            raise DatasetIntegrityError("manifest row_count does not match data.parquet")
        if int(frame["symbol"].nunique()) != symbol_count:
            raise DatasetIntegrityError("manifest symbol_count does not match data.parquet")
        if stats.get("row_count") != row_count:
            raise DatasetIntegrityError("manifest quality stats row_count does not match manifest row_count")
        if "symbol_count" in stats and stats.get("symbol_count") != symbol_count:
            raise DatasetIntegrityError("manifest quality stats symbol_count does not match manifest symbol_count")
        manifest_symbols = manifest.get("symbols")
        requested_symbols = manifest.get("requested_symbols", manifest_symbols)
        if not isinstance(manifest_symbols, list) or not isinstance(requested_symbols, list):
            raise DatasetIntegrityError("manifest symbols/requested_symbols must be lists")
        if "requested_symbols" in manifest:
            stats_requested = stats.get("requested_symbols")
            stats_observed = stats.get("observed_symbols")
            if (
                not isinstance(stats_requested, list)
                or {str(value) for value in stats_requested} != {str(value) for value in requested_symbols}
            ):
                raise DatasetIntegrityError(
                    "manifest quality stats requested_symbols does not match manifest requested_symbols"
                )
            if (
                not isinstance(stats_observed, list)
                or {str(value) for value in stats_observed} != {str(value) for value in manifest_symbols}
            ):
                raise DatasetIntegrityError(
                    "manifest quality stats observed_symbols does not match manifest symbols"
                )
            if stats.get("requested_symbol_count") != len(requested_symbols):
                raise DatasetIntegrityError(
                    "manifest quality stats requested_symbol_count does not match manifest requested_symbols"
                )
        absent = {str(value) for value in requested_symbols} - {str(value) for value in manifest_symbols}
        if absent:
            if "requested_symbols" not in manifest:
                raise DatasetIntegrityError(
                    "manifest with absent requested symbols must declare requested_symbols"
                )
            expected_sessions = stats.get("expected_sessions")
            requested_sessions = stats.get("requested_sessions")
            missing_bars = stats.get("missing_bars")
            evidenced = stats.get("evidenced_missing_bars")
            unverified = stats.get("unverified_missing_bars")
            missing_evidence = stats.get("missing_evidence")
            if isinstance(expected_sessions, bool) or not isinstance(expected_sessions, int) or expected_sessions <= 0:
                raise DatasetIntegrityError("manifest quality stats expected_sessions must be a positive integer")
            if (
                not isinstance(requested_sessions, list)
                or len(requested_sessions) != expected_sessions
                or len(set(str(value) for value in requested_sessions)) != expected_sessions
            ):
                raise DatasetIntegrityError(
                    "manifest quality stats requested_sessions must contain expected_sessions unique sessions"
                )
            if not isinstance(missing_bars, dict) or not isinstance(evidenced, dict) or not isinstance(missing_evidence, list):
                raise DatasetIntegrityError(
                    "manifest quality stats with absent requested symbols require complete missing-bar evidence"
                )
            if unverified not in (None, {}):
                raise DatasetIntegrityError(
                    "manifest quality stats has unverified missing bars for a published dataset"
                )
            requested_session_set = {str(value) for value in requested_sessions}
            for symbol in sorted(absent):
                days = evidenced.get(symbol)
                if (
                    not isinstance(days, list)
                    or len(days) != expected_sessions
                    or len(set(str(value) for value in days)) != expected_sessions
                    or {str(value) for value in days} != requested_session_set
                ):
                    raise DatasetIntegrityError(
                        f"absent requested symbol {symbol} lacks complete evidenced missing-bar coverage"
                    )
                if missing_bars.get(symbol) != expected_sessions:
                    raise DatasetIntegrityError(
                        f"absent requested symbol {symbol} missing_bars does not cover every requested session"
                    )
                if not any(
                    isinstance(record, dict)
                    and record.get("symbol") == symbol
                    and isinstance(record.get("reference"), str)
                    and record.get("reference", "").strip()
                    for record in missing_evidence
                ):
                    raise DatasetIntegrityError(
                        f"absent requested symbol {symbol} lacks traceable missing_evidence provenance"
                    )

    def verify_dataset(
        self, dataset_version: str, *, expected_manifest_sha256: str | None = None
    ) -> dict[str, Any]:
        # Reject a missing or symlinked dataset directory before reading any file through it.
        self._dataset_dir(dataset_version)
        manifest = self._parse_manifest(
            dataset_version, expected_manifest_sha256=expected_manifest_sha256
        )
        missing_fields = [field for field in _MANIFEST_REQUIRED_FIELDS if field not in manifest or manifest[field] is None]
        if missing_fields:
            raise DatasetIntegrityError(f"manifest missing required fields: {missing_fields}")
        if manifest.get("schema_version") != 1:
            raise DatasetIntegrityError(f"unsupported manifest schema_version {manifest.get('schema_version')!r}")
        if manifest.get("dataset_version") != dataset_version:
            raise DatasetIntegrityError("manifest dataset_version mismatch")
        for field in ("market", "asset", "timeframe", "created_at"):
            if not isinstance(manifest.get(field), str) or not str(manifest.get(field)).strip():
                raise DatasetIntegrityError(f"manifest {field} must be a non-empty string")
        if manifest.get("adjust_mode") not in {"none", "qfq", "hfq"}:
            raise DatasetIntegrityError("manifest adjust_mode is invalid")
        try:
            start = date.fromisoformat(str(manifest["start_date"]))
            end = date.fromisoformat(str(manifest["end_date"]))
        except ValueError as exc:
            raise DatasetIntegrityError("manifest start_date/end_date must be ISO dates") from exc
        if start > end:
            raise DatasetIntegrityError("manifest start_date is after end_date")
        symbols = manifest.get("symbols")
        if not isinstance(symbols, list) or not symbols or any(not isinstance(value, str) or not value for value in symbols):
            raise DatasetIntegrityError("manifest symbols must be a non-empty list of strings")
        if len(set(symbols)) != len(symbols):
            raise DatasetIntegrityError("manifest symbols must not contain duplicates")
        requested_symbols = manifest.get("requested_symbols", symbols)
        if (
            not isinstance(requested_symbols, list)
            or not requested_symbols
            or any(not isinstance(value, str) or not value for value in requested_symbols)
        ):
            raise DatasetIntegrityError("manifest requested_symbols must be a non-empty list of strings")
        if len(set(requested_symbols)) != len(requested_symbols):
            raise DatasetIntegrityError("manifest requested_symbols must not contain duplicates")
        if not set(symbols).issubset(set(requested_symbols)):
            raise DatasetIntegrityError("manifest symbols must be a subset of requested_symbols")
        for field in ("content_hash", "parquet_sha256", "raw_index_sha256"):
            if not isinstance(manifest.get(field), str) or not _HEX64_RE.fullmatch(manifest[field]):
                raise DatasetIntegrityError(f"manifest {field} must be a lowercase sha256 hex digest")
        raw_files = manifest.get("raw_files")
        if not isinstance(raw_files, list):
            raise DatasetIntegrityError("manifest raw_files must be a list")
        if raw_index_sha256(raw_files) != manifest.get("raw_index_sha256"):
            raise DatasetIntegrityError("raw index hash does not match manifest raw_index_sha256")
        for index, entry in enumerate(raw_files):
            if not isinstance(entry, dict):
                raise DatasetIntegrityError(f"raw_files[{index}] must be an object")
            raw_path = self._safe_raw_file(entry.get("path"))
            expected_raw_hash = entry.get("sha256")
            if not isinstance(expected_raw_hash, str) or not _HEX64_RE.fullmatch(expected_raw_hash):
                raise DatasetIntegrityError(f"raw_files[{index}] has malformed sha256")
            if sha256_bytes(raw_path.read_bytes()) != expected_raw_hash:
                raise DatasetIntegrityError(f"raw file hash mismatch: {entry.get('path')}")

        directory = self._dataset_dir(dataset_version)
        data_path = self._safe_member_file(directory, manifest.get("data_file"), "data.parquet", "data_file")
        file_hash = sha256_bytes(data_path.read_bytes())
        if file_hash != manifest.get("parquet_sha256"):
            raise DatasetIntegrityError("data.parquet hash does not match manifest")
        try:
            frame = pd.read_parquet(data_path)
            computed_hash = content_hash(
                frame,
                market=str(manifest["market"]),
                asset=str(manifest["asset"]),
                timeframe=str(manifest["timeframe"]),
                adjust_mode=str(manifest["adjust_mode"]),
                start_date=str(manifest["start_date"]),
                end_date=str(manifest["end_date"]),
                symbols=list(requested_symbols),
            )
        except Exception as exc:
            raise DatasetIntegrityError(f"data.parquet cannot be read/normalized: {exc}") from exc
        if computed_hash != manifest.get("content_hash"):
            raise DatasetIntegrityError("normalized content hash does not match manifest")
        if set(str(value) for value in frame["symbol"].unique()) != set(symbols):
            raise DatasetIntegrityError("manifest symbols do not match data.parquet")
        self._verify_quality(manifest, frame)
        manifest_provenance = manifest.get("provenance")
        if manifest_provenance is not None or "provenance_hash" in manifest:
            if manifest_provenance != provenance_snapshot(manifest):
                raise DatasetIntegrityError("manifest provenance does not match its quality/source fields")
            computed_provenance = provenance_hash(manifest)
            if manifest.get("provenance_hash") != computed_provenance:
                raise DatasetIntegrityError("manifest provenance_hash does not match provenance")
            computed_identity = dataset_identity_hash(computed_hash, computed_provenance)
            if manifest.get("identity_hash") != computed_identity:
                raise DatasetIntegrityError("manifest identity_hash does not match content/provenance")
            expected_version = dataset_version_from_hash(computed_identity)
        else:
            # Backward compatibility for M1 datasets published before provenance-aware
            # identity existed.  New datasets always carry provenance_hash/identity_hash.
            expected_version = dataset_version_from_hash(computed_hash)
        if expected_version != dataset_version:
            raise DatasetIntegrityError("dataset_version is not derived from dataset identity")

        # DuckDB is a required query-ready component of every M1 published dataset.
        db_path = self._safe_member_file(directory, manifest.get("duckdb_file"), "dataset.duckdb", "duckdb_file")
        try:
            con = duckdb.connect(str(db_path), read_only=True)
            try:
                row = con.execute("SELECT COUNT(*) FROM bars").fetchone()
                count = int(row[0]) if row is not None else -1
                db_frame = con.execute("SELECT * FROM bars").df()
            finally:
                con.close()
        except Exception as exc:
            raise DatasetIntegrityError(f"DuckDB mirror cannot be read: {exc}") from exc
        if count != manifest["row_count"]:
            raise DatasetIntegrityError("DuckDB bars table row count does not match manifest")
        try:
            db_hash = content_hash(
                db_frame,
                market=str(manifest["market"]),
                asset=str(manifest["asset"]),
                timeframe=str(manifest["timeframe"]),
                adjust_mode=str(manifest["adjust_mode"]),
                start_date=str(manifest["start_date"]),
                end_date=str(manifest["end_date"]),
                symbols=list(requested_symbols),
            )
        except Exception as exc:
            raise DatasetIntegrityError(f"DuckDB bars content cannot be normalized: {exc}") from exc
        if db_hash != manifest.get("content_hash"):
            raise DatasetIntegrityError("DuckDB bars content does not match manifest")
        return manifest

    def publish_dataset(
        self, *, run_id: str, frame: pd.DataFrame, metadata: dict[str, Any]
    ) -> dict[str, Any]:
        """Write an immutable version; never overwrite an existing valid/different dataset."""
        ordered = frame[NORMALIZED_COLUMNS].sort_values(["symbol", "date"], kind="stable").reset_index(drop=True)
        observed_symbols = sorted({str(value) for value in ordered["symbol"].dropna().unique()})
        requested_source = metadata.get("requested_symbols", metadata["symbols"])
        if not isinstance(requested_source, list) or not requested_source:
            raise DatasetConflict("metadata requested_symbols/symbols must be a non-empty list")
        requested_symbols = sorted({str(value) for value in requested_source})
        if not set(observed_symbols).issubset(set(requested_symbols)):
            raise DatasetConflict("metadata requested_symbols does not include every observed symbol")
        computed = content_hash(
            ordered,
            market=str(metadata["market"]),
            asset=str(metadata["asset"]),
            timeframe=str(metadata["timeframe"]),
            adjust_mode=str(metadata["adjust_mode"]),
            start_date=str(metadata["start_date"]),
            end_date=str(metadata["end_date"]),
            symbols=requested_symbols,
        )
        provenance = provenance_snapshot(metadata)
        computed_provenance = provenance_hash(metadata)
        identity_hash = dataset_identity_hash(computed, computed_provenance)
        version = dataset_version_from_hash(identity_hash)
        target = self.datasets_dir / version
        staging = self.staging_dir / f"{run_id}-{uuid.uuid4().hex[:8]}"
        staging.mkdir(parents=True, exist_ok=False)
        try:
            parquet_path = staging / "data.parquet"
            ordered.to_parquet(parquet_path, index=False, engine="pyarrow")
            parquet_sha = sha256_bytes(parquet_path.read_bytes())
            # Persist a self-contained DuckDB relation as the query-ready mirror. The
            # Parquet file + canonical content hash remain the authoritative data.
            duck_path = staging / "dataset.duckdb"
            con = duckdb.connect(str(duck_path))
            try:
                con.execute(
                    "CREATE TABLE bars AS SELECT * FROM read_parquet(?) ORDER BY symbol, date",
                    [str(parquet_path)],
                )
            finally:
                con.close()
            manifest = dict(metadata)
            quality = dict(manifest.get("quality") or {}) if isinstance(manifest.get("quality"), dict) else {}
            stats = dict(quality.get("stats") or {}) if isinstance(quality.get("stats"), dict) else {}
            stats.setdefault("row_count", len(ordered))
            stats.setdefault("symbol_count", int(ordered["symbol"].nunique()))
            stats["requested_symbols"] = requested_symbols
            stats["observed_symbols"] = observed_symbols
            stats["requested_symbol_count"] = len(requested_symbols)
            quality["stats"] = stats
            raw_files = manifest.get("raw_files", [])
            if not isinstance(raw_files, list):
                raise DatasetConflict("metadata raw_files must be a list")
            manifest["quality"] = quality
            manifest["raw_files"] = raw_files
            manifest["raw_index_sha256"] = metadata.get("raw_index_sha256") or raw_index_sha256(raw_files)
            manifest.update(
                {
                    "schema_version": 1,
                    "dataset_version": version,
                    "content_hash": computed,
                    "provenance": provenance,
                    "provenance_hash": computed_provenance,
                    "identity_hash": identity_hash,
                    "parquet_sha256": parquet_sha,
                    "row_count": len(ordered),
                    "symbol_count": int(ordered["symbol"].nunique()),
                    "symbols": observed_symbols,
                    "requested_symbols": requested_symbols,
                    "data_file": "data.parquet",
                    "duckdb_file": "dataset.duckdb",
                    "created_at": metadata.get("created_at") or utc_now_iso(),
                    "sorted_by": ["symbol", "date"],
                }
            )
            if manifest["provenance"] != provenance_snapshot(manifest):
                raise DatasetConflict("manifest provenance changed while publishing")
            manifest_path = atomic_write_json(staging / "manifest.json", manifest)
            manifest_sha = sha256_bytes(manifest_path.read_bytes())
            if target.exists():
                existing = self.verify_dataset(version)
                if existing.get("content_hash") != computed or existing.get("parquet_sha256") != parquet_sha:
                    raise DatasetConflict(f"dataset {version} already exists with different bytes")
                return {
                    "dataset_version": version,
                    "manifest": existing,
                    "manifest_path": str(self._manifest_path(version)),
                    "manifest_sha256": sha256_bytes(self._manifest_path(version).read_bytes()),
                    "created": False,
                }
            self.datasets_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.rename(staging, target)
            except OSError:
                if not target.exists():
                    raise
                existing = self.verify_dataset(version)
                if existing.get("parquet_sha256") != parquet_sha or existing.get("content_hash") != computed:
                    raise DatasetConflict(f"dataset {version} published concurrently with different bytes") from None
                return {
                    "dataset_version": version,
                    "manifest": existing,
                    "manifest_path": str(self._manifest_path(version)),
                    "manifest_sha256": sha256_bytes(self._manifest_path(version).read_bytes()),
                    "created": False,
                }
            self.verify_dataset(version)
            return {
                "dataset_version": version,
                "manifest": manifest,
                "manifest_path": str(self._manifest_path(version)),
                "manifest_sha256": manifest_sha,
                "created": True,
            }
        finally:
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)

    def read_dataset(
        self,
        dataset_version: str,
        *,
        symbols: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        expected_manifest_sha256: str | None = None,
        manifest_sha256: str | None = None,
    ) -> pd.DataFrame:
        """Read a verified dataset through DuckDB (read-only, parameterized filters)."""
        if (
            expected_manifest_sha256 is not None
            and manifest_sha256 is not None
            and expected_manifest_sha256 != manifest_sha256
        ):
            raise DatasetIntegrityError("conflicting expected manifest_sha256 values")
        expected = expected_manifest_sha256 or manifest_sha256
        manifest = self.verify_dataset(dataset_version, expected_manifest_sha256=expected)
        data_path = self._dataset_dir(dataset_version) / str(manifest["data_file"])
        clauses = ["1=1"]
        params: list[Any] = [str(data_path)]
        if symbols:
            placeholders = ",".join("?" for _ in symbols)
            clauses.append(f"symbol IN ({placeholders})")
            params.extend(symbols)
        if start_date:
            clauses.append("date >= ?")
            params.append(start_date)
        if end_date:
            clauses.append("date <= ?")
            params.append(end_date)
        query = f"SELECT * FROM read_parquet(?) WHERE {' AND '.join(clauses)} ORDER BY symbol, date"
        con = duckdb.connect(":memory:")
        try:
            return con.execute(query, params).df()
        finally:
            con.close()

    def list_datasets(self) -> list[dict[str, Any]]:
        if not self.datasets_dir.exists():
            return []
        manifests: list[dict[str, Any]] = []
        for path in sorted(self.datasets_dir.glob("*/manifest.json")):
            try:
                value = read_json(path)
                if isinstance(value, dict):
                    manifests.append(value)
            except (OSError, ValueError):
                continue
        return sorted(manifests, key=lambda item: str(item.get("created_at", "")))


def raw_index_sha256(raw_files: list[dict[str, Any]]) -> str:
    return hashlib.sha256(json.dumps(raw_files, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
