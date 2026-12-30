# ruff: noqa: RUF001
"""M1-07 historical coverage collector and offline audit generator.

Usage (from ``02_核心源码/backend``)::

    uv run python scripts/m1_07_coverage.py collect \
        --evidence-root ..\..\07_测试验收\_evidence\m1_07 \
        --markdown ..\..\00_项目总览\DATA_COVERAGE_AUDIT.md

    uv run python scripts/m1_07_coverage.py audit \
        --evidence-root ..\..\07_测试验收\_evidence\m1_07 \
        --markdown ..\..\00_项目总览\DATA_COVERAGE_AUDIT.md

The collector only calls free public endpoints (no token, registration or purchase).
All raw responses are written under ``raw/`` and recorded with SHA-256 in ``index.json``.
The audit command is offline: it verifies the index and recomputes every conclusion.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

import akshare as ak  # type: ignore[import-untyped]
import baostock as bs  # type: ignore[import-untyped]
import httpx

from personal_quant.marketdata.coverage_evidence import build_audit, render_markdown

AUDIT_ID = "M1-07-AUDIT-2026-12-29"
COLLECTED_DATE = "2026-12-29"
BAOSTOCK_FIELDS = "date,open,high,low,close,volume,amount,adjustflag,tradestatus,isST,pctChg"

# Narrow windows keep the free provider responsive; every sample is deliberately small.
DELISTED_DAILY_WINDOWS: dict[str, tuple[str, str]] = {
    "sh.600001": ("2009-11-01", "2009-12-29"),
    "sh.600087": ("2014-03-01", "2014-06-05"),
    "sz.000005": ("2024-02-01", "2024-04-26"),
    "sz.300799": ("2024-05-01", "2024-07-29"),
}
ST_DAILY_WINDOWS: dict[str, list[tuple[str, str]]] = {
    "sh.600816": [("2020-04-20", "2020-06-05"), ("2023-10-20", "2023-11-20")],
    "sh.600518": [("2020-01-02", "2020-01-10"), ("2024-06-25", "2024-07-15")],
    "sz.000004": [("2025-04-25", "2025-05-09"), ("2026-06-18", "2026-06-26")],
    "sh.600087": [("2013-01-01", "2013-01-10"), ("2014-04-15", "2014-06-05")],
}
SAMPLE_BASIC_CODES = sorted(set(DELISTED_DAILY_WINDOWS) | set(ST_DAILY_WINDOWS))
CNINFO_STOCK_QUERIES: dict[str, dict[str, str]] = {
    "cninfo_stock_600518_2024": {
        "stock": "600518,gssh0600518",
        "seDate": "2024-06-25~2024-07-05",
        "searchkey": "",
        "category": "",
        "query_scope": "600518 康美药业 2024-06-25..2024-07-05 全部公告",
    },
    "cninfo_stock_600816_2020": {
        "stock": "600816,gssh0600816",
        "seDate": "2020-05-25~2020-06-05",
        "searchkey": "",
        "category": "",
        "query_scope": "600816 安信信托 2020-05-25..2020-06-05 全部公告",
    },
}


def _utc_now() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _clean(value: Any) -> Any:
    """Convert numpy/pandas scalars and missing values to JSON-safe primitives."""
    if value is None:
        return None
    if hasattr(value, "item") and callable(value.item):
        try:
            value = value.item()
        except (TypeError, ValueError):
            pass
    if isinstance(value, float) and value != value:  # NaN
        return ""
    if isinstance(value, (datetime,)):
        return value.isoformat()
    if isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _records(frame: Any) -> list[dict[str, Any]]:
    """Convert a pandas DataFrame into JSON-safe row dicts without importing pandas directly."""
    rows: list[dict[str, Any]] = []
    columns = [str(column) for column in frame.columns]
    for row in frame.itertuples(index=False, name=None):
        rows.append({column: _clean(value) for column, value in zip(columns, row, strict=True)})
    return rows


def _retry(label: str, function: Callable[[], Any], attempts: int = 3, delay: float = 2.0) -> Any:
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return function()
        except Exception as exc:  # network/provider endpoints can fail transiently
            last_error = exc
            print(f"[retry {attempt}/{attempts}] {label}: {type(exc).__name__}: {exc}", flush=True)
            if attempt < attempts:
                time.sleep(delay)
    raise RuntimeError(f"{label} failed after {attempts} attempts: {last_error}") from last_error


def _ak_rows(function: Callable[..., Any], **kwargs: Any) -> list[dict[str, Any]]:
    return _records(_retry(str(kwargs), lambda: function(**kwargs)))


class EvidenceWriter:
    def __init__(self, evidence_dir: Path) -> None:
        self.evidence_dir = evidence_dir
        self.raw_dir = evidence_dir / "raw"
        self.entries: list[dict[str, Any]] = []
        if self.raw_dir.exists():
            shutil.rmtree(self.raw_dir)
        self.raw_dir.mkdir(parents=True, exist_ok=True)

    def write(
        self,
        identifier: str,
        payload: Any,
        *,
        provider: str,
        source: str,
        url: str,
        record_count: int | None = None,
        columns: list[str] | None = None,
        notes: str = "",
        query_scope: str = "",
        fetched_at: str | None = None,
    ) -> None:
        rel_path = f"raw/{identifier}.json"
        target = self.evidence_dir / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        encoded = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False, default=str) + "\n"
        target.write_text(encoded, encoding="utf-8", newline="\n")
        entry: dict[str, Any] = {
            "id": identifier,
            "path": rel_path,
            "sha256": _sha256(target),
            "bytes": target.stat().st_size,
            "fetched_at": fetched_at or _utc_now(),
            "provider": provider,
            "source": source,
            "url": url,
            "record_count": record_count if record_count is not None else (len(payload) if isinstance(payload, list) else None),
            "columns": columns or [],
        }
        if notes:
            entry["notes"] = notes
        if query_scope:
            entry["query_scope"] = query_scope
        self.entries = [old for old in self.entries if old["id"] != identifier]
        self.entries.append(entry)
        print(f"  wrote {rel_path} ({entry['bytes']} bytes, sha256={entry['sha256'][:12]}…)", flush=True)

    def write_index(self, collected_at: str) -> None:
        index = {
            "schema_version": 1,
            "audit_id": AUDIT_ID,
            "collected_at": collected_at,
            "collection_date": COLLECTED_DATE,
            "environment": {
                "python": sys.version.split()[0],
                "akshare": getattr(ak, "__version__", "unknown"),
                "baostock": getattr(bs, "__version__", "unknown"),
            },
            "scope_note": (
                "A 股日线历史覆盖专项：免费公开源小样本真实采集 + 交易所/巨潮官方清单/公告交叉验证。"
                "未注册/未购买任何数据源，未使用 token；原始响应原样保存，SHA-256 可复核。"
            ),
            "files": sorted(self.entries, key=lambda entry: entry["id"]),
        }
        path = self.evidence_dir / "index.json"
        path.write_text(
            json.dumps(index, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        print(f"  wrote {path} ({len(self.entries)} indexed files)", flush=True)


def _cninfo_query(client: httpx.Client, payload: dict[str, Any]) -> dict[str, Any]:
    response = client.post(
        "https://www.cninfo.com.cn/new/hisAnnouncement/query",
        data=payload,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36",
            "Referer": "https://www.cninfo.com.cn/",
            "Origin": "https://www.cninfo.com.cn",
            "X-Requested-With": "XMLHttpRequest",
            "Accept": "application/json, text/javascript, */*; q=0.01",
        },
        timeout=30.0,
    )
    response.raise_for_status()
    data: dict[str, Any] = response.json()
    if not isinstance(data, dict) or "announcements" not in data:
        raise ValueError(f"unexpected CNINFO response: {response.text[:200]}")
    return data


def _collect_baostock(writer: EvidenceWriter) -> None:
    bs_url = "https://baostock.com/mainContent?file=pythonAPI.md"
    login = bs.login()
    if str(login.error_code) != "0":
        raise RuntimeError(f"baostock login failed: {login.error_code} {login.error_msg}")
    try:
        # 1. Trading calendar (full supported history through the collection date).
        rs_calendar = bs.query_trade_dates(start_date="1990-12-01", end_date=COLLECTED_DATE)
        if str(rs_calendar.error_code) != "0":
            raise RuntimeError(f"query_trade_dates failed: {rs_calendar.error_msg}")
        calendar_rows: list[dict[str, str]] = []
        while rs_calendar.next():
            values = list(rs_calendar.get_row_data())
            calendar_rows.append(
                {"calendar_date": values[0], "is_trading_day": str(values[1])}
            )
        writer.write(
            "baostock_calendar",
            calendar_rows,
            provider="baostock",
            source="baostock query_trade_dates",
            url=bs_url,
            record_count=len(calendar_rows),
            columns=["calendar_date", "is_trading_day"],
            query_scope="start_date=1990-12-01,end_date=2026-12-29",
            notes="免费聚合日历；包含非交易日 is_trading_day=0 行。",
        )

        # 2. Stock basic rows for our deliberate samples.
        basic_rows: list[dict[str, str]] = []
        for code in SAMPLE_BASIC_CODES:
            result = bs.query_stock_basic(code=code)
            if str(result.error_code) != "0":
                raise RuntimeError(f"query_stock_basic({code}) failed: {result.error_msg}")
            while result.next():
                values = list(result.get_row_data())
                basic_rows.append(dict(zip(result.fields, values, strict=True)))
        writer.write(
            "baostock_stock_basic",
            basic_rows,
            provider="baostock",
            source="baostock query_stock_basic",
            url=bs_url,
            record_count=len(basic_rows),
            columns=["code", "name", "ipoDate", "outDate", "type", "status"],
            query_scope=", ".join(SAMPLE_BASIC_CODES),
            notes="覆盖四只退市样本（用于退市边界）及四只 ST 切换样本（用于状态日对账）。",
        )

        # 3. Narrow-window daily rows; merge windows per symbol into one sample table.
        all_daily: dict[str, list[dict[str, str]]] = {}
        for code in sorted(set(DELISTED_DAILY_WINDOWS) | set(ST_DAILY_WINDOWS)):
            windows: list[tuple[str, str]] = []
            if code in DELISTED_DAILY_WINDOWS:
                windows.append(DELISTED_DAILY_WINDOWS[code])
            windows.extend(ST_DAILY_WINDOWS.get(code, []))
            merged: dict[str, dict[str, str]] = {}
            for start, end in windows:
                result = bs.query_history_k_data_plus(
                    code,
                    BAOSTOCK_FIELDS,
                    start_date=start,
                    end_date=end,
                    frequency="d",
                    adjustflag="3",
                )
                if str(result.error_code) != "0":
                    raise RuntimeError(
                        f"query_history_k_data_plus({code},{start},{end}) failed: {result.error_msg}"
                    )
                rows = []
                while result.next():
                    values = list(result.get_row_data())
                    rows.append(dict(zip(result.fields, values, strict=True)))
                print(f"  baostock {code} {start}..{end}: {len(rows)} rows", flush=True)
                for row in rows:
                    merged[row["date"]] = row
            all_daily[code] = [merged[day] for day in sorted(merged)]
        writer.write(
            "baostock_daily_samples",
            all_daily,
            provider="baostock",
            source="baostock query_history_k_data_plus（不复权，adjustflag=3）",
            url=bs_url,
            record_count=sum(len(rows) for rows in all_daily.values()),
            columns=["date", "open", "high", "low", "close", "volume", "amount", "adjustflag", "tradestatus", "isST", "pctChg"],
            query_scope=json.dumps(
                {"delisted": DELISTED_DAILY_WINDOWS, "st": ST_DAILY_WINDOWS}, ensure_ascii=False
            ),
            notes=(
                "样本日线只覆盖列出的窄时间窗，不是全历史行情；用于退市边界、ST切换、停复牌闭区间核对。"
                "每只标的多个窗口按日期合并去重。"
            ),
        )

        # 4. 2024 annual dividend and adjustment-factor events for one SZ sample.
        dividend_rows: list[dict[str, str]] = []
        result = bs.query_dividend_data(code="sz.000001", year="2024", yearType="report")
        if str(result.error_code) != "0":
            raise RuntimeError(f"query_dividend_data failed: {result.error_msg}")
        while result.next():
            dividend_rows.append(dict(zip(result.fields, result.get_row_data(), strict=True)))
        writer.write(
            "baostock_dividends_000001_2024",
            dividend_rows,
            provider="baostock",
            source="baostock query_dividend_data（report 年度）",
            url=bs_url,
            record_count=len(dividend_rows),
            columns=list(dividend_rows[0].keys()) if dividend_rows else [],
            query_scope="code=sz.000001,year=2024,yearType=report",
            notes="分红字段可能含多种税负口径文本；只用于事件日对账，不直接当作唯一金额。",
        )
        factor_rows: list[dict[str, str]] = []
        result = bs.query_adjust_factor(code="sz.000001", start_date="2024-01-01", end_date="2024-12-31")
        if str(result.error_code) != "0":
            raise RuntimeError(f"query_adjust_factor failed: {result.error_msg}")
        while result.next():
            factor_rows.append(dict(zip(result.fields, result.get_row_data(), strict=True)))
        writer.write(
            "baostock_adjust_factors_000001_2024",
            factor_rows,
            provider="baostock",
            source="baostock query_adjust_factor",
            url=bs_url,
            record_count=len(factor_rows),
            columns=list(factor_rows[0].keys()) if factor_rows else [],
            query_scope="code=sz.000001,start_date=2024-01-01,end_date=2024-12-31",
            notes="仅一个标的、一个日历年的事件；不足以验证全市场复权因子和历史修订。",
        )
    finally:
        bs.logout()


def _collect_akshare(writer: EvidenceWriter) -> None:
    # Trading calendar (Sina via AKShare).
    calendar_frame = _retry("akshare calendar", lambda: ak.calendar_trade_date_hist_sina())
    calendar_values = [_clean(value) for value in calendar_frame.iloc[:, 0].tolist()]
    calendar_days = [str(value)[:10] for value in calendar_values if str(value).strip()]
    writer.write(
        "akshare_calendar_sina",
        calendar_days,
        provider="akshare / Sina",
        source="AKShare calendar_trade_date_hist_sina",
        url="https://finance.sina.com.cn/realstock/company/klc_td_sh.txt",
        record_count=len(calendar_days),
        columns=["trade_date"],
        notes="仅交易日列表；作为 baostock 日历的第二免费源。",
    )

    tables: dict[str, tuple[Callable[..., Any], dict[str, Any], str, str, str]] = {
        "sse_delisted_list": (
            ak.stock_info_sh_delist,
            {"symbol": "全部"},
            "SSE 官方终止上市公司清单（AKShare stock_info_sh_delist）",
            "https://query.sse.com.cn/commonQuery.do?sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L&type=inParams&STOCK_TYPE=1&isPagination=true&pageHelp.pageSize=5000&pageHelp.pageCount=50&pageHelp.pageNo=1&pageHelp.beginPage=1&pageHelp.cacheSize=1&pageHelp.endPage=5",
            "上交所终止上市公司页。注意：AKShare 将源字段 DELIST_DATE 映射为列名“暂停上市日期”；本审计只按终止上市日期使用并在调查报告中披露字段语义歧义。",
        ),
        "szse_delisted_list": (
            ak.stock_info_sz_delist,
            {"symbol": "终止上市公司"},
            "SZSE 官方终止上市公司清单（AKShare stock_info_sz_delist）",
            "https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID=1793_ssgs&TABKEY=tab2",
            "深交所终止上市公司清单，日期列为“终止上市日期”。",
        ),
        "szse_short_name_history": (
            ak.stock_info_sz_change_name,
            {"symbol": "简称变更"},
            "SZSE 官方简称变更表（AKShare stock_info_sz_change_name）",
            "https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID=1793_ssgs&TABKEY=tab3",
            "深交所全量历史简称变更表，含变更日期/变更前简称/变更后简称；用于 baostock isST 生效日的官方交叉验证。",
        ),
        "sse_main_listed": (
            ak.stock_info_sh_name_code,
            {"symbol": "主板A股"},
            "SSE 当前主板 A 股列表（AKShare stock_info_sh_name_code）",
            "https://query.sse.com.cn/sseQuery/commonQuery.do?sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L&type=inParams&STOCK_TYPE=1&isPagination=true&pageHelp.pageSize=5000&pageHelp.pageCount=50&pageHelp.pageNo=1&pageHelp.beginPage=1&pageHelp.cacheSize=1&pageHelp.endPage=5",
            "当前快照，不代表历史证券池；包含上市日期。",
        ),
        "sse_star_listed": (
            ak.stock_info_sh_name_code,
            {"symbol": "科创板"},
            "SSE 当前科创板列表（AKShare stock_info_sh_name_code）",
            "https://query.sse.com.cn/sseQuery/commonQuery.do?sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L&type=inParams&STOCK_TYPE=8&isPagination=true&pageHelp.pageSize=5000&pageHelp.pageCount=50&pageHelp.pageNo=1&pageHelp.beginPage=1&pageHelp.cacheSize=1&pageHelp.endPage=5",
            "当前快照，不代表历史证券池。",
        ),
        "szse_a_listed": (
            ak.stock_info_sz_name_code,
            {"symbol": "A股列表"},
            "SZSE 当前 A 股列表（AKShare stock_info_sz_name_code）",
            "https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID=1110&TABKEY=tab1",
            "当前快照，不代表历史证券池；日期列为 A股上市日期。",
        ),
    }
    for identifier, (function, kwargs, source, url, notes) in tables.items():
        rows = _ak_rows(function, **kwargs)
        print(f"  akshare {identifier}: {len(rows)} rows", flush=True)
        columns = [str(column) for column in rows[0]] if rows else []
        writer.write(
            identifier,
            rows,
            provider="akshare",
            source=source,
            url=url,
            record_count=len(rows),
            columns=columns,
            notes=notes,
            query_scope=json.dumps(kwargs, ensure_ascii=False),
        )

    # Sina historical stock names for one SH sample (has names but no effective dates).
    sina_names = _ak_rows(ak.stock_info_change_name, symbol="600816")
    writer.write(
        "sina_name_change_sh_600816",
        sina_names,
        provider="akshare / Sina",
        source="AKShare stock_info_change_name（新浪历史曾用名）",
        url="https://finance.sina.com.cn/realstock/company/sh600816/nc.shtml",
        record_count=len(sina_names),
        columns=[str(column) for column in sina_names[0]] if sina_names else [],
        query_scope="symbol=600816",
        notes="只有名称列表，未取得历史简称生效日期；仅作沪市观察，不足以升级 code_name_changes。",
    )

    # Current index constituents (CSI and CNI). These are snapshots, not histories.
    csi_queries = {
        "csindex_000300_current": ("000300", "中证沪深300 当前成份快照"),
        "csindex_000905_current": ("000905", "中证中证500 当前成份快照"),
    }
    for identifier, (symbol, label) in csi_queries.items():
        rows = _ak_rows(ak.index_stock_cons_csindex, symbol=symbol)
        print(f"  akshare {identifier}: {len(rows)} rows", flush=True)
        writer.write(
            identifier,
            rows,
            provider="akshare / 中证指数",
            source=f"AKShare index_stock_cons_csindex；{label}",
            url=f"https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile/cons/{symbol}cons.xls",
            record_count=len(rows),
            columns=[str(column) for column in rows[0]] if rows else [],
            query_scope=f"symbol={symbol}",
            notes="仅最新一期成份快照，不是历史时间序列；不得回填历史。",
        )

    cni_rows = _ak_rows(ak.index_detail_hist_cni, symbol="399001")
    print(f"  akshare cnindex_399001_current: {len(cni_rows)} rows", flush=True)
    writer.write(
        "cnindex_399001_current",
        cni_rows,
        provider="akshare / 国证指数",
        source="AKShare index_detail_hist_cni（实测仅返回最新快照日期）",
        url="https://www.cnindex.com.cn/sample-detail/download-history?indexcode=399001&dateStr=2026-11-30",
        record_count=len(cni_rows),
        columns=[str(column) for column in cni_rows[0]] if cni_rows else [],
        query_scope="symbol=399001",
        notes="接口名含 hist，但实测所有行的日期栏均为同一最新日期（2026-11-30），不是历史序列；据此判定历史成分数据不足。",
    )


def _collect_cninfo(writer: EvidenceWriter) -> None:
    with httpx.Client(timeout=30.0) as client:
        base_payload: dict[str, Any] = {
            "pageNum": 1,
            "pageSize": 30,
            "column": "szse",
            "tabName": "fulltext",
            "plate": "",
            "stock": "",
            "searchkey": "",
            "secid": "",
            "category": "",
            "trade": "",
            "seDate": "",
            "sortName": "",
            "sortType": "",
            "isHLtitle": "true",
        }
        global_payload = dict(base_payload)
        global_payload.update(
            {
                "pageSize": 10,
                "searchkey": "退市",
                "category": "category_tbclts_szsh",
                "seDate": "2026-12-01~2026-12-29",
            }
        )
        response = _retry("CNINFO 退市关键词", lambda: _cninfo_query(client, global_payload))
        announcements = response.get("announcements") or []
        print(f"  CNINFO global 退市 sample: {len(announcements)} announcements", flush=True)
        writer.write(
            "cninfo_special_treatment_search_2026_12",
            response,
            provider="cninfo（巨潮资讯官方披露站点）",
            source="CNINFO hisAnnouncement/query：searchkey=退市，category_tbclts_szsh",
            url="https://www.cninfo.com.cn/new/hisAnnouncement/query",
            record_count=len(announcements),
            columns=["secCode", "secName", "announcementTitle", "announcementTime", "adjunctUrl"],
            query_scope="seDate=2026-12-01~2026-12-29; searchkey=退市; category=category_tbclts_szsh; pageSize=10",
            notes="只是一月/单关键词的公告检索样本，不是全历史公告归档；公告时间保留原始毫秒值。",
        )
        for identifier, query in CNINFO_STOCK_QUERIES.items():
            payload = dict(base_payload)
            payload.update(
                {
                    "stock": query["stock"],
                    "searchkey": query["searchkey"],
                    "category": query["category"],
                    "seDate": query["seDate"],
                }
            )
            stock_response = _retry(
                f"CNINFO {query['stock']}", partial(_cninfo_query, client, payload)
            )
            rows = stock_response.get("announcements") or []
            print(f"  CNINFO {identifier}: {len(rows)} announcements", flush=True)
            writer.write(
                identifier,
                stock_response,
                provider="cninfo（巨潮资讯官方披露站点）",
                source="CNINFO hisAnnouncement/query 个股公告窗口",
                url="https://www.cninfo.com.cn/new/hisAnnouncement/query",
                record_count=len(rows),
                columns=["secCode", "secName", "announcementTitle", "announcementTime", "adjunctUrl"],
                query_scope=query["query_scope"],
                notes=(
                    "样本窗口用于核对停复牌/撤销风险警示公告日；orgId 通过 CNINFO "
                    "new/data/szse_stock.json 核对（stock 字段）。不是全历史公告。"
                ),
            )


def collect(evidence_dir: Path, markdown_path: Path | None) -> None:
    evidence_dir.mkdir(parents=True, exist_ok=True)
    writer = EvidenceWriter(evidence_dir)
    collected_at = _utc_now()
    print("Collecting AKShare official lists / snapshots / Sina calendar …", flush=True)
    _collect_akshare(writer)
    print("Collecting baostock calendar / narrow-window samples …", flush=True)
    _collect_baostock(writer)
    print("Collecting CNINFO announcement windows …", flush=True)
    _collect_cninfo(writer)
    writer.write_index(collected_at)
    audit = build_audit(evidence_dir)
    audit_path = evidence_dir / "coverage_audit.json"
    audit_path.write_text(
        json.dumps(audit, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    if markdown_path is not None:
        markdown_path.parent.mkdir(parents=True, exist_ok=True)
        markdown_path.write_text(render_markdown(audit), encoding="utf-8", newline="\n")
    print(
        "Audit written: "
        + json.dumps(audit["summary"], ensure_ascii=False)
        + f" → {audit_path}",
        flush=True,
    )


def audit_only(evidence_dir: Path, markdown_path: Path | None) -> None:
    audit = build_audit(evidence_dir)
    audit_path = evidence_dir / "coverage_audit.json"
    audit_path.write_text(
        json.dumps(audit, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    if markdown_path is not None:
        markdown_path.parent.mkdir(parents=True, exist_ok=True)
        markdown_path.write_text(render_markdown(audit), encoding="utf-8", newline="\n")
    print(
        "Audit verified offline: "
        + json.dumps(audit["summary"], ensure_ascii=False)
        + f" → {audit_path}",
        flush=True,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="M1-07 A-share historical data coverage evidence tool")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("collect", "audit"):
        sub = subparsers.add_parser(command)
        sub.add_argument("--evidence-root", type=Path, required=True)
        sub.add_argument("--markdown", type=Path, default=None)
    args = parser.parse_args()
    if args.command == "collect":
        collect(args.evidence_root, args.markdown)
    else:
        audit_only(args.evidence_root, args.markdown)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
