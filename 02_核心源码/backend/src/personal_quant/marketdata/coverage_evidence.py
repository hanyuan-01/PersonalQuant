# ruff: noqa: RUF001
"""M1-07 historical coverage evidence validation and audit generation.

This module deliberately keeps the coverage gate fail-closed.  The live collector stores
provider responses under ``07_测试验收/_evidence/m1_07/raw`` together with an index of
SHA-256 digests.  This module verifies that index and recomputes all checks from the
stored evidence.  Small samples can establish that a source is usable, but statuses stay
``partial``/``insufficient`` unless the evidence supports the full required dimension.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from .coverage import COVERAGE_ITEMS, evaluate_coverage_audit

INDEX_SCHEMA_VERSION = 1
AUDIT_SCHEMA_VERSION = 2

LABELS: dict[str, str] = {
    "delisted": "退市 / 终止上市",
    "historical_st": "历史 ST / *ST 状态",
    "historical_constituents": "历史指数成分 / 证券池",
    "adjustments_and_corporate_actions": "复权与公司行动",
    "suspension_resumption": "停牌 / 复牌 / 无成交",
    "trading_calendar": "历史交易日历",
    "listing_delisting_dates": "上市 / 退市日期",
    "code_name_changes": "代码 / 名称变更",
    "announcement_dates_and_historical_universe": "公告日与历史证券池",
}

STATUSES = ("verified", "partial", "insufficient")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _s(row: dict[str, Any], *keys: str) -> str:
    for key in keys:
        if row.get(key) is not None:
            return str(row[key]).strip()
    return ""


def _dates(rows: list[dict[str, Any]]) -> list[str]:
    return sorted({_s(row, "date") for row in rows if _s(row, "date")})


def verify_evidence_index(evidence_dir: Path) -> tuple[dict[str, Any], list[str]]:
    """Verify every indexed raw file exists, is inside the evidence root, and matches its hash."""
    index_path = evidence_dir / "index.json"
    if not index_path.is_file():
        return {}, [f"EVIDENCE_INDEX_MISSING: {index_path}"]
    index = load_json(index_path)
    if not isinstance(index, dict) or not isinstance(index.get("files"), list):
        return {}, ["EVIDENCE_INDEX_INVALID: index.json must contain a files list"]
    errors: list[str] = []
    root = evidence_dir.resolve()
    for item in index["files"]:
        if not isinstance(item, dict):
            errors.append("EVIDENCE_INDEX_INVALID: non-object file entry")
            continue
        rel = _s(item, "path")
        rel_path = Path(rel)
        if not rel or rel_path.is_absolute() or ".." in rel_path.parts:
            errors.append(f"EVIDENCE_PATH_INVALID: {rel!r}")
            continue
        target = (evidence_dir / rel_path).resolve()
        if root not in target.parents:
            errors.append(f"EVIDENCE_PATH_OUTSIDE_ROOT: {rel}")
            continue
        if not target.is_file():
            errors.append(f"EVIDENCE_FILE_MISSING: {rel}")
            continue
        actual_hash = sha256_file(target)
        if actual_hash != _s(item, "sha256"):
            errors.append(f"EVIDENCE_SHA256_MISMATCH: {rel}")
        if target.stat().st_size != item.get("bytes"):
            errors.append(f"EVIDENCE_SIZE_MISMATCH: {rel}")
        if not _s(item, "fetched_at"):
            errors.append(f"EVIDENCE_FETCHED_AT_MISSING: {rel}")
        if not (_s(item, "source") or _s(item, "provider")):
            errors.append(f"EVIDENCE_SOURCE_MISSING: {rel}")
        if not _s(item, "url"):
            errors.append(f"EVIDENCE_URL_MISSING: {rel}")
    return index, errors


def _tables(evidence_dir: Path, index: dict[str, Any]) -> dict[str, Any]:
    by_id = {_s(item, "id"): item for item in index.get("files", []) if isinstance(item, dict)}
    loaded: dict[str, Any] = {}
    for key, item in by_id.items():
        path = evidence_dir / _s(item, "path")
        if path.suffix.lower() == ".json":
            loaded[key] = load_json(path)
    return loaded


def _item(
    *,
    status: str,
    source: str,
    scope: str,
    gaps: list[str],
    bias: list[str],
    evidence_ids: list[str],
    checks: dict[str, Any],
    next_actions: str,
) -> dict[str, Any]:
    return {
        "status": status,
        "source": source,
        "scope": scope,
        "gaps": gaps,
        "bias": bias,
        "evidence_ids": evidence_ids,
        "checks": checks,
        "next_actions": next_actions,
    }


def analyze_calendar(sina_days: list[str], bao_rows: list[dict[str, Any]]) -> dict[str, Any]:
    sina = {str(day).strip() for day in sina_days if str(day).strip()}
    bao_trading: set[str] = set()
    invalid_days = 0
    for row in bao_rows:
        value = _s(row, "is_trading_day")
        day = _s(row, "calendar_date")
        if value not in {"0", "1"} or not day:
            invalid_days += 1
        elif value == "1":
            bao_trading.add(day)
    all_bao_days = {_s(row, "calendar_date") for row in bao_rows if _s(row, "calendar_date")}
    common_start = max(min(sina), min(bao_trading)) if sina and bao_trading else ""
    common_end = min(max(sina), max(bao_trading)) if sina and bao_trading else ""
    if common_start and common_end:
        in_window = lambda d: common_start <= d <= common_end  # noqa: E731
        sina_window = {d for d in sina if in_window(d)}
        bao_window = {d for d in bao_trading if in_window(d)}
        missing = sorted(sina_window - bao_window)
        extra = sorted(bao_window - sina_window)
    else:
        sina_window, bao_window, missing, extra = sina, bao_trading, sorted(sina - bao_trading), sorted(
            bao_trading - sina
        )
    agree = bool(sina_window) and not missing and not extra and invalid_days == 0
    status = "partial" if agree else "insufficient"
    return _item(
        status=status,
        source="AKShare calendar_trade_date_hist_sina (Sina) + baostock query_trade_dates",
        scope=(
            f"A 股交易日历双源全历史对账；对比窗口 {common_start}..{common_end}，"
            f"Sina {len(sina)} 个交易日、baostock {len(bao_trading)} 个交易日（原始日历 {len(all_bao_days)} 天）"
        ),
        gaps=[
            "只有两家免费聚合源互相一致，尚未逐项核对交易所临时休市/历史节假日规则变更公告。",
            "没有取得交易所官方全历史交易日历文件作为第三份独立来源。",
        ],
        bias=[
            "第三方日历可能在临时休市或未来排期调整上滞后；不能把双源一致等同于官方授权或 SLA。",
            "交易日历只决定理论开市日，不能替代逐标的停牌/上市前/退市后证据。",
        ],
        evidence_ids=["akshare_calendar_sina", "baostock_calendar"],
        checks={
            "window": [common_start, common_end],
            "sina_trading_days": len(sina),
            "baostock_trading_days": len(bao_trading),
            "in_window_sina_days": len(sina_window),
            "in_window_baostock_days": len(bao_window),
            "sina_outside_window_days": len(sina) - len(sina_window),
            "baostock_outside_window_days": len(bao_trading) - len(bao_window),
            "missing_in_baostock": len(missing),
            "extra_in_baostock": len(extra),
            "missing_examples": missing[:10],
            "extra_examples": extra[:10],
            "invalid_baostock_rows": invalid_days,
            "sources_agree": agree,
        },
        next_actions="接入交易所官方休市/临时调整公告并做逐日三方对账后，才可能升级为 verified。",
    )


def _norm_code(value: str) -> str:
    digits = "".join(ch for ch in value if ch.isdigit())
    return digits.zfill(6) if digits else value.strip()


def _code_with_exchange(code: str) -> tuple[str, str]:
    raw = code.strip().lower()
    if raw.startswith(("sh.", "sz.")):
        return raw[:2], _norm_code(raw[3:])
    norm = _norm_code(raw)
    return ("sh" if norm.startswith(("6", "9")) else "sz"), norm


def _date_gap_days(left: str, right: str) -> int:
    try:
        return (date.fromisoformat(left) - date.fromisoformat(right)).days
    except ValueError:
        return 999999


def analyze_delisted(
    sse_rows: list[dict[str, Any]],
    szse_rows: list[dict[str, Any]],
    basic_rows: list[dict[str, Any]],
    daily_samples: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    lists: dict[str, dict[str, Any]] = {}
    duplicate_codes = 0
    invalid_rows = 0
    for exchange, rows, code_keys, date_keys in (
        ("sh", sse_rows, ("公司代码", "STOCK_CODE"), ("暂停上市日期", "DELIST_DATE")),
        ("sz", szse_rows, ("证券代码",), ("终止上市日期",)),
    ):
        for row in rows:
            code = _norm_code(_s(row, *code_keys))
            listed = _s(row, *("上市日期",))
            delisted = _s(row, *date_keys)
            if len(code) != 6 or not listed or not delisted:
                invalid_rows += 1
                continue
            key = f"{exchange}.{code}"
            if key in lists:
                duplicate_codes += 1
                continue
            lists[key] = {
                "code": key,
                "listing_date": listed,
                "delisting_date": delisted,
                "name": _s(row, "公司简称", "证券简称"),
                "exchange": exchange,
            }
    basics = {_s(row, "code").lower(): row for row in basic_rows if _s(row, "code")}
    sample_checks: list[dict[str, Any]] = []
    for code, rows in sorted(daily_samples.items()):
        basic = basics.get(code.lower())
        if not basic:
            continue
        out_date = _s(basic, "outDate")
        if not out_date:
            continue
        exchange, code6 = _code_with_exchange(code)
        listed_row = lists.get(f"{exchange}.{code6}", {})
        exchange_date = _s(listed_row, "delisting_date")
        dates = _dates(rows)
        last_bar = max(dates) if dates else ""
        bars_after = [day for day in dates if exchange_date and day > exchange_date]
        sample_checks.append(
            {
                "code": code,
                "exchange_listing_date": _s(listed_row, "listing_date"),
                "baostock_ipo_date": _s(basic, "ipoDate"),
                "exchange_delisting_date": exchange_date,
                "baostock_out_date": out_date,
                "last_daily_row": last_bar,
                "bars_after_exchange_date": len(bars_after),
                "boundary_matches": bool(exchange_date)
                and exchange_date == out_date
                and bool(last_bar)
                and last_bar <= exchange_date
                and _date_gap_days(exchange_date, last_bar) <= 10
                and not bars_after,
            }
        )
    verified_samples = sum(1 for sample in sample_checks if sample["boundary_matches"])
    complete_ok = bool(lists) and invalid_rows == 0 and verified_samples >= 2
    gaps = [
        "仅对少量退市样本核对了历史日线边界；尚未逐只验证全部退市股的日线完整性/最后交易日。",
        "上交所列表的源字段 DELIST_DATE 被 AKShare 映射为“暂停上市日期”，字段语义存在歧义；"
        "本报告仅按终止上市日期使用并在原始索引备注中披露。",
        "未覆盖退市整理期、风险警示板期间规则及老三板/转板后的行情。",
    ]
    if duplicate_codes:
        gaps.insert(
            0,
            f"上交所终止上市清单有 {duplicate_codes} 个公司代码重复出现且上市日期不同（如 600190 为 "
            "1998-05-19 与 1999-06-09），疑似 A/B 股共用公司代码；审计按代码去重并保留首条，"
            "这不影响本轮的 A 股样本边界核对，但说明按公司代码直接关联存在歧义。",
        )
    status = "partial" if complete_ok else "insufficient"
    return _item(
        status=status,
        source=(
            "SSE 股票列表-终止上市公司（AKShare stock_info_sh_delist，源字段 DELIST_DATE）+ "
            "SZSE 终止上市公司（AKShare stock_info_sz_delist）+ baostock query_stock_basic/日线"
        ),
        scope=(
            f"交易所官方终止上市清单：沪市 {len(sse_rows)} 行、深市 {len(szse_rows)} 行；"
            f"去重后 {len(lists)} 个代码；选取 {len(sample_checks)} 只退市股做边界核对，"
            f"{verified_samples} 只的交易所日期、baostock outDate 与样本末行一致且无越界行情"
        ),
        gaps=gaps,
        bias=[
            "SSE/SZSE 终止上市公司页是当前回溯清单；若未来修订或遗漏，会带来幸存者/事后修订偏差。",
            "免费聚合端点可能不保留全部退市证券的历史日线；不能从这些样本外推全市场。",
        ],
        evidence_ids=["sse_delisted_list", "szse_delisted_list", "baostock_stock_basic", "baostock_daily_samples"],
        checks={
            "exchange_rows": {"sh": len(sse_rows), "sz": len(szse_rows)},
            "unique_codes": len(lists),
            "duplicate_codes": duplicate_codes,
            "invalid_rows": invalid_rows,
            "sample_boundary_checks": sample_checks,
            "verified_sample_boundaries": verified_samples,
        },
        next_actions="逐只对账全部退市证券的日线覆盖、首末交易日与退市整理期，并取得字段语义的官方文档说明。",
    )


def _st_flag(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes"}


def _name_has_st(name: str) -> bool:
    return "ST" in name.upper().replace(" ", "")


def _transitions(rows: list[dict[str, Any]]) -> list[dict[str, str]]:
    ordered = sorted(rows, key=lambda row: _s(row, "date"))
    result: list[dict[str, str]] = []
    previous: str | None = None
    for row in ordered:
        current = _s(row, "isST")
        day = _s(row, "date")
        if previous is not None and current != previous:
            result.append({"date": day, "from": previous, "to": current})
        previous = current
    return result


def analyze_historical_st(
    daily_samples: dict[str, list[dict[str, Any]]],
    szse_name_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    sample_transitions: dict[str, list[dict[str, str]]] = {}
    for code, rows in sorted(daily_samples.items()):
        transitions = _transitions(rows)
        if transitions:
            sample_transitions[code] = transitions
    official_by_code: dict[str, list[dict[str, Any]]] = {}
    name_invalid = 0
    for row in szse_name_rows:
        code6 = _norm_code(_s(row, "证券代码"))
        change_date = _s(row, "变更日期")
        before = _s(row, "变更前简称")
        after = _s(row, "变更后简称")
        if not code6 or not change_date or not before or not after:
            name_invalid += 1
            continue
        if _name_has_st(before) == _name_has_st(after):
            continue
        official_by_code.setdefault(code6, []).append(
            {
                "date": change_date,
                "before": before,
                "after": after,
                "becomes_st": _name_has_st(after),
            }
        )
    crosschecks: list[dict[str, Any]] = []
    for code, transitions in sample_transitions.items():
        exchange, code6 = _code_with_exchange(code)
        if exchange != "sz":
            continue
        rows = daily_samples[code]
        start, end = min(_dates(rows), default=""), max(_dates(rows), default="")
        for event in official_by_code.get(code6, []):
            if not (start <= event["date"] <= end):
                continue
            daily_match = next((t for t in transitions if t["date"] == event["date"]), None)
            target = "1" if event["becomes_st"] else "0"
            matched = daily_match is not None and daily_match["to"] == target
            crosschecks.append(
                {
                    "code": code,
                    "date": event["date"],
                    "official_before": event["before"],
                    "official_after": event["after"],
                    "expected_isST": target,
                    "baostock_transition": daily_match,
                    "matched": matched,
                }
            )
    matched_crosschecks = sum(1 for item in crosschecks if item["matched"])
    symbols_with_transition = len(sample_transitions)
    ok = symbols_with_transition >= 2 and matched_crosschecks >= 1
    status = "partial" if ok else "insufficient"
    return _item(
        status=status,
        source=(
            "baostock query_history_k_data_plus 历史 isST 标记 + SZSE 官方“简称变更”"
            "（AKShare stock_info_sz_change_name）逐日生效日对账"
        ),
        scope=(
            f"{symbols_with_transition} 只样本在窄时间窗观测到 ST 状态切换；"
            f"深市官方简称变更事件与 baostock 状态切换匹配 {matched_crosschecks}/{len(crosschecks)} 条"
        ),
        gaps=[
            "仅样本股票且限于所取时间窗；未覆盖全市场历史上所有 ST/*ST 实施、撤销、叠加情形。",
            "baostock 只在交易日日线给出 isST，无法直接提供公告日/公告时点；深市官方简称变更表只到日级。",
            "沪市没有取得全量官方历史简称变更表，仅能用透视/公告样本补充。",
        ],
        bias=[
            "用今日名称回填历史 ST 状态会产生未来函数；本审计只使用逐日 isST 与当日已生效的更名记录。",
            "免费源对早期历史或停牌期间的 ST 标记可能不完整；状态切换日未核对的样本不能外推。",
        ],
        evidence_ids=["baostock_daily_samples", "szse_short_name_history"],
        checks={
            "sample_transitions": sample_transitions,
            "official_crosschecks": crosschecks,
            "matched_official_crosschecks": matched_crosschecks,
            "symbols_with_transition": symbols_with_transition,
            "official_name_change_invalid_rows": name_invalid,
        },
        next_actions="补齐全市场 ST 公告日/生效日官方来源与沪市历史简称表，并逐日对齐后才可升级。",
    )


def _announcement_date(item: dict[str, Any]) -> str:
    for key in ("announcementTime", "announcement_time", "announcementDate"):
        value = item.get(key)
        if value is None:
            continue
        if isinstance(value, (int, float)):
            # CNINFO announcementTime is epoch milliseconds at UTC midnight.
            return datetime.utcfromtimestamp(float(value) / 1000.0).date().isoformat()
        return str(value)[:10]
    return ""


def _announcement_titles(response: Any) -> list[dict[str, Any]]:
    if not isinstance(response, dict):
        return []
    result: list[dict[str, Any]] = []
    for item in _as_list(response.get("announcements")):
        if not isinstance(item, dict):
            continue
        result.append(
            {
                "date": _announcement_date(item),
                "title": str(item.get("announcementTitle") or "").replace("<em>", "").replace("</em>", ""),
                "code": _s(item, "secCode"),
                "adjunct_url": _s(item, "adjunctUrl"),
            }
        )
    return result


def _suspension_intervals(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    ordered = sorted(rows, key=lambda row: _s(row, "date"))
    intervals: list[dict[str, str]] = []
    start = ""
    last = ""
    for row in ordered:
        if _s(row, "tradestatus") != "0":
            if start:
                next_day = _s(row, "date")
                intervals.append(
                    {"start": start, "last_suspended_date": last, "resumption_date": next_day}
                )
                start = ""
            continue
        if not start:
            start = _s(row, "date")
        last = _s(row, "date")
    # A run that reaches the end of a narrow window is not a closed interval.
    return intervals


def analyze_suspension_resumption(
    daily_samples: dict[str, list[dict[str, Any]]],
    announcement_responses: dict[str, Any],
) -> dict[str, Any]:
    intervals: list[dict[str, Any]] = []
    for code, rows in sorted(daily_samples.items()):
        for interval in _suspension_intervals(rows):
            intervals.append({"code": code, **interval})
    all_announcements: list[dict[str, Any]] = []
    for response in announcement_responses.values():
        all_announcements.extend(_announcement_titles(response))
    corroborated = 0
    for interval in intervals:
        code6 = _code_with_exchange(str(interval["code"]))[1]
        candidates = [a for a in all_announcements if a["code"] == code6]
        start = str(interval["start"])
        resume = str(interval["resumption_date"])
        for announcement in candidates:
            title = str(announcement["title"])
            ann_date = str(announcement["date"])
            # A suspension notice is normally published shortly before the effective date.
            suspended_notice = "停牌" in title and 0 <= _date_gap_days(start, ann_date) <= 5
            resume_notice = "复牌" in title and 0 <= _date_gap_days(resume, ann_date) <= 10
            if suspended_notice or resume_notice:
                interval["official_announcement"] = {
                    "date": ann_date,
                    "title": title,
                    "matched_on": "停牌" if suspended_notice else "复牌",
                }
                corroborated += 1
                break
    ok = len(intervals) >= 2 and corroborated >= 1
    status = "partial" if ok else "insufficient"
    return _item(
        status=status,
        source=(
            "baostock 日线 tradestatus=0 的连续区间 + CNINFO 官方公告标题/披露日"
            "（仅样本公司窗口，用于起止日佐证）"
        ),
        scope=(
            f"样本中识别出 {len(intervals)} 个闭区间停牌（区间末尾之后已有恢复交易日）；"
            f"{corroborated} 个区间有交易所/巨潮公告标题在对应披露日佐证起止"
        ),
        gaps=[
            "只有少量样本公司的停牌/复牌区间，未形成全市场停复牌事件表。",
            "baostock tradestatus=0 不包含停牌原因、盘中临时停牌与公告发布时间；公告日与生效日必须区分。",
            "样本窗口外的停牌段会被窄窗截断，不能据此断言其他日期没有停牌。",
        ],
        bias=[
            "把缺失行情直接当作停牌，或用零成交/零收益填充，会引入前视和流动性偏误。",
            "仅凭事后公告标题匹配不足以替代逐笔/逐公告日的全量证据。",
        ],
        evidence_ids=[
            "baostock_daily_samples",
            "cninfo_stock_600518_2024",
            "cninfo_stock_600816_2020",
        ],
        checks={
            "closed_intervals": intervals,
            "corroborated_intervals": corroborated,
            "announcement_rows_checked": len(all_announcements),
        },
        next_actions="从交易所停复牌公告建立全历史事件表，按公告时间和生效时间双时间入库并对账。",
    )


def analyze_corporate_actions(
    dividend_rows: list[dict[str, Any]], factor_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    dividend_dates = sorted(
        {_s(row, "dividOperateDate", "除权除息日") for row in dividend_rows if _s(row, "dividOperateDate", "除权除息日")}
    )
    factor_dates = sorted({_s(row, "dividOperateDate") for row in factor_rows if _s(row, "dividOperateDate")})
    matched = sorted(set(dividend_dates) & set(factor_dates))
    missing_factor = sorted(set(dividend_dates) - set(factor_dates))
    missing_dividend = sorted(set(factor_dates) - set(dividend_dates))
    ok = bool(dividend_dates) and bool(factor_dates) and matched == dividend_dates == factor_dates
    status = "partial" if ok else "insufficient"
    return _item(
        status=status,
        source=(
            "baostock query_dividend_data（分红送配明细）+ query_adjust_factor（复权因子）"
            "对同一标的、同一年度的事件日对账"
        ),
        scope=(
            f"样本 sz.000001 2024 报告年度：分红事件日 {len(dividend_dates)} 个、复权因子事件日 "
            f"{len(factor_dates)} 个，日期交集 {len(matched)} 个；仅事件级小样本"
        ),
        gaps=[
            "未覆盖全市场/全历史分红、送转、配股、增发与拆股等全部公司行动。",
            "尚未验证复权因子在历史修订、来源切换、精确小数位和不同 provider 方法间的一致性。",
            "本轮没有重新采集/验证 hfq 全历史视图；之前 M1 的 none/qfq 5 日小样本不能替代公司行动全量对账。",
        ],
        bias=[
            "前复权价格会因后续公司行动重新计算，可能向历史注入未来信息；研究/回测必须保存事件日与当时可知版本。",
            "分红字段可能含有“或”区间文本（如税费口径），不能直接当作唯一确定金额。",
        ],
        evidence_ids=["baostock_dividends_000001_2024", "baostock_adjust_factors_000001_2024"],
        checks={
            "dividend_rows": len(dividend_rows),
            "factor_rows": len(factor_rows),
            "dividend_operate_dates": dividend_dates,
            "factor_operate_dates": factor_dates,
            "matched_operate_dates": matched,
            "missing_in_factor": missing_factor,
            "missing_in_dividend": missing_dividend,
            "events_dates_agree": ok,
            "dividend_fields_sample": sorted({key for row in dividend_rows[:1] for key in row}),
        },
        next_actions="补全公司行动事件级三方对账（公告日、除权日、支付日）及历史复权因子版本化。",
    )


def analyze_constituents(
    csindex_snapshots: dict[str, list[dict[str, Any]]],
    cnindex_snapshots: dict[str, list[dict[str, Any]]],
    official_notice_count: int = 0,
) -> dict[str, Any]:
    snapshots: list[dict[str, Any]] = []
    for label, rows in sorted(csindex_snapshots.items()):
        snapshots.append(
            {
                "source": "csindex",
                "index": label,
                "rows": len(rows),
                "distinct_dates": sorted({_s(row, "日期") for row in rows if _s(row, "日期")}),
            }
        )
    for label, rows in sorted(cnindex_snapshots.items()):
        snapshots.append(
            {
                "source": "cnindex",
                "index": label,
                "rows": len(rows),
                "distinct_dates": sorted({_s(row, "日期") for row in rows if _s(row, "日期")}),
            }
        )
    multi_date = [snap for snap in snapshots if len(snap["distinct_dates"]) > 1]
    status = "partial" if multi_date else "insufficient"
    sources = (
        "中证指数 oss-ch 当前成份表（AKShare index_stock_cons_csindex）、"
        "国证指数 sample-detail/download-history（AKShare index_detail_hist_cni）"
    )
    if official_notice_count:
        sources += f"、官方样本调整公告 PDF {official_notice_count} 份（只存档未解析）"
    notice_scope = (
        f"官方样本调整公告 PDF {official_notice_count} 份（只存档未解析）"
        if official_notice_count
        else "未采集官方样本调整公告 PDF"
    )
    gaps = [
        "中证/国证当前免费接口仅返回单一最新快照；名为 download-history 的国证接口也只返回当前日期，不能构建历史成分。",
        "没有取得逐次样本调整的机读调出/调入名单、调整生效日与公告日完整序列。",
        "没有历史证券池（全市场当时上市且未退市的股票集合）数据。",
    ]
    if not official_notice_count:
        gaps.append("本轮未取得官方样本调整公告原文，不能把公告存在当作已覆盖证据。")
    evidence_ids = [
        "csindex_000300_current",
        "csindex_000905_current",
        "cnindex_399001_current",
    ]
    if official_notice_count:
        evidence_ids.append("csindex_adjustment_notice_20261127")
    return _item(
        status=status,
        source=sources,
        scope=(
            f"取得 {len(snapshots)} 个指数快照，行数 {[s['rows'] for s in snapshots]}；"
            f"每个快照 distinct 日期数 {[len(s['distinct_dates']) for s in snapshots]}；"
            f"{notice_scope}"
        ),
        gaps=gaps,
        bias=[
            "用当前成份回填历史会引入未来函数和幸存者偏差；指数公司也会在定期调整时修订样本。",
            "仅摘取一份当前公告 PDF 不能代表历史全量调整，不能将公告存在等同于历史成分已覆盖。",
        ],
        evidence_ids=evidence_ids,
        checks={
            "snapshots": snapshots,
            "snapshots_with_multiple_dates": len(multi_date),
            "official_notice_pdf_count": official_notice_count,
            "historical_adjustment_table_acquired": False,
        },
        next_actions="获取指数公司授权的历史成分/调整名单，或明确将研究范围限制在单一当前快照并重新审计/披露。",
    )


def analyze_listing_dates(
    sse_main: list[dict[str, Any]],
    sse_star: list[dict[str, Any]],
    szse_a: list[dict[str, Any]],
    sse_delisted: list[dict[str, Any]],
    szse_delisted: list[dict[str, Any]],
    basic_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    current: dict[str, str] = {}
    current_invalid = 0
    for rows, code_keys, date_keys in (
        (sse_main, ("证券代码",), ("上市日期",)),
        (sse_star, ("证券代码",), ("上市日期",)),
        (szse_a, ("A股代码",), ("A股上市日期",)),
    ):
        for row in rows:
            code = _norm_code(_s(row, *code_keys))
            listed = _s(row, *date_keys)
            if len(code) != 6 or not listed:
                current_invalid += 1
            else:
                current[code] = listed
    delisted: dict[str, dict[str, str]] = {}
    for exchange, rows, code_keys, date_keys in (
        ("sh", sse_delisted, ("公司代码",), ("暂停上市日期",)),
        ("sz", szse_delisted, ("证券代码",), ("终止上市日期",)),
    ):
        for row in rows:
            code = _norm_code(_s(row, *code_keys))
            if len(code) == 6 and _s(row, "上市日期") and _s(row, *date_keys):
                delisted[f"{exchange}.{code}"] = {
                    "listing_date": _s(row, "上市日期"),
                    "delisting_date": _s(row, *date_keys),
                }
    overlap = sorted(set(current) & {code.split(".", 1)[1] for code in delisted})
    samples: list[dict[str, Any]] = []
    for basic in basic_rows:
        code = _s(basic, "code").lower()
        exchange, code6 = _code_with_exchange(code)
        ipo = _s(basic, "ipoDate")
        out = _s(basic, "outDate")
        if out:
            exch = delisted.get(f"{exchange}.{code6}", {})
            samples.append(
                {
                    "code": code,
                    "exchange_ipo": exch.get("listing_date", ""),
                    "baostock_ipo": ipo,
                    "exchange_out": exch.get("delisting_date", ""),
                    "baostock_out": out,
                    "ipo_matches": bool(exch) and exch.get("listing_date") == ipo,
                    "out_matches": bool(exch) and exch.get("delisting_date") == out,
                }
            )
    sample_matches = sum(1 for sample in samples if sample["ipo_matches"] and sample["out_matches"])
    ok = bool(current) and bool(delisted) and len(samples) >= 2 and sample_matches >= 2 and not overlap
    status = "partial" if ok else "insufficient"
    return _item(
        status=status,
        source=(
            "SSE 当前股票列表（主板 A 股 + 科创板）、SZSE A 股列表、SSE 终止上市公司、"
            "SZSE 终止上市公司；baostock query_stock_basic 样本核对 IPO/outDate"
        ),
        scope=(
            f"当前上市公司 {len(current)} 个（无效 {current_invalid}），退市公司 {len(delisted)} 个，"
            f"当前/退市代码交集 {len(overlap)}；{len(samples)} 个退市样本中 {sample_matches} 个的"
            "交易所上市日/终止日与 baostock 完全一致"
        ),
        gaps=[
            "官方快照只覆盖当前与终止上市公司清单，未覆盖历史暂停上市阶段、退市整理期与板块转板全生命周期。",
            "没有取得全市场逐只首个/最后交易日与历史退市日期的独立全量对账；仅少量样本与 baostock 一致。",
            "B 股、北交所及历史早期上市公司边界未纳入本轮 A 股样本范围。",
        ],
        bias=[
            "用当前列表构造历史可交易池会遗漏已退市股票；上市日期以后见调整/代码复用可能污染历史。",
            "交易所页面上的列名与源字段存在历史命名歧义，未经逐字段核验不能直接映射为“暂停上市日期”。",
        ],
        evidence_ids=[
            "sse_main_listed",
            "sse_star_listed",
            "szse_a_listed",
            "sse_delisted_list",
            "szse_delisted_list",
            "baostock_stock_basic",
        ],
        checks={
            "current_unique_codes": len(current),
            "current_invalid_rows": current_invalid,
            "delisted_unique_codes": len(delisted),
            "current_delisted_overlap": len(overlap),
            "sample_date_checks": samples,
            "sample_full_date_matches": sample_matches,
        },
        next_actions="接入官方全生命周期证券主数据与首末交易日对账；当前只能视为部分样本证据。",
    )


def analyze_name_changes(
    szse_name_rows: list[dict[str, Any]],
    sina_name_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    valid = []
    invalid = 0
    for row in szse_name_rows:
        code = _norm_code(_s(row, "证券代码"))
        day = _s(row, "变更日期")
        before = _s(row, "变更前简称")
        after = _s(row, "变更后简称")
        if len(code) != 6 or not day or not before or not after:
            invalid += 1
        else:
            valid.append({"code": code, "date": day, "before": before, "after": after})
    dates = sorted(row["date"] for row in valid)
    distinct_codes = len({row["code"] for row in valid})
    sina_rows = sina_name_rows or []
    ok = len(valid) > 0 and distinct_codes > 0 and invalid == 0
    status = "partial" if ok else "insufficient"
    return _item(
        status=status,
        source="SZSE 官方简称变更表（AKShare stock_info_sz_change_name）；新浪曾用名仅作沪市抽样观察（无日期）",
        scope=(
            f"SZSE 简称变更 {len(valid)} 行、{distinct_codes} 个代码，日期 {dates[0] if dates else '?'}.."
            f"{dates[-1] if dates else '?'}；新浪沪市样本 {len(sina_rows)} 个名称（无变更日期）"
        ),
        gaps=[
            "交易所官方全量更名表只有深市；沪市没有取得带日期的全量历史简称/全称变更表。",
            "未覆盖证券代码变更、代码复用、跨市场迁移、退市后转老三板等标识映射。",
            "尚未逐条对比公司公告日与简称变更生效日；仅抽取 ST 状态切换样本做交叉验证。",
        ],
        bias=[
            "当前简称/曾用名列表缺少日期，直接用于历史回看会造成名称时点错配和未来函数。",
            "仅凭简称变化不能识别代码变化或实际控制人变更，必须保留公告日与生效日两套时间。",
        ],
        evidence_ids=["szse_short_name_history", "sina_name_change_sh_600816"],
        checks={
            "szse_rows": len(szse_name_rows),
            "szse_valid_rows": len(valid),
            "szse_invalid_rows": invalid,
            "distinct_codes": distinct_codes,
            "date_min": dates[0] if dates else "",
            "date_max": dates[-1] if dates else "",
            "sina_sample_names": len(sina_rows),
            "sina_has_dates": any("日期" in key or "date" in key.lower() for row in sina_rows for key in row),
        },
        next_actions="寻找 SSE 历史简称/公司全称变更官方数据、代码变更映射表，并接入公告日双时间。",
    )


def analyze_announcement_sample(
    response: Any,
    response_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    rows = _announcement_titles(response)
    with_times = [row for row in rows if row["date"]]
    with_urls = [row for row in rows if row["adjunct_url"]]
    ok = bool(rows) and len(with_times) == len(rows) and len(with_urls) == len(rows)
    status = "partial" if ok else "insufficient"
    meta = response_meta or {}
    return _item(
        status=status,
        source="CNINFO 巨潮资讯网 hisAnnouncement/query（官方指定披露站点，HTTPS 直连）",
        scope=(
            f"关键词/时间窗查询返回 {len(rows)} 条公告，均有公告日与 PDF 路径；"
            f"查询范围 {meta.get('date_range', '未知')}，关键词 {meta.get('keyword', '未知')}"
        ),
        gaps=[
            "只验证了一个短时间窗/关键词与两个样本公司窗口的公告检索，不是全历史公告归档覆盖。",
            "公告检索的公告日为日级时间戳，未取得精确到秒的披露时点；仍需与交易所/公司公告源交叉核验。",
            "没有历史证券池快照；不能将公告存在等同于历史可交易范围已完整。",
            "公告查询为公开网页接口，反爬/限流/SLA 与数据再分发授权未确认。",
        ],
        bias=[
            "若用生效日替代公告日或只检索事后关键词，会产生未来函数；必须保留公告时间与生效时间两个维度。",
            "CNINFO 全文检索可能分词/更新延迟；单关键词样本不能代表完整披露。",
        ],
        evidence_ids=[
            "cninfo_special_treatment_search_2026_12",
            "cninfo_stock_600518_2024",
            "cninfo_stock_600816_2020",
        ],
        checks={
            "announcements": len(rows),
            "with_announcement_date": len(with_times),
            "with_adjunct_url": len(with_urls),
            "first_dates": [row["date"] for row in rows[:5]],
            "query_meta": meta,
        },
        next_actions="建立全历史公告索引与历史证券池快照（带 published_at/effective_from），并核验公告精确时间。",
    )


def _source_meta(index: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        _s(item, "id"): item
        for item in index.get("files", [])
        if isinstance(item, dict)
    }


def build_audit(evidence_dir: Path) -> dict[str, Any]:
    """Validate raw files and build a fail-closed M1-07 audit from stored evidence."""
    index, errors = verify_evidence_index(evidence_dir)
    if errors:
        raise ValueError("; ".join(errors))
    tables = _tables(evidence_dir, index)
    meta = _source_meta(index)

    calendar = analyze_calendar(
        tables.get("akshare_calendar_sina", []),
        tables.get("baostock_calendar", []),
    )
    delisted = analyze_delisted(
        tables.get("sse_delisted_list", []),
        tables.get("szse_delisted_list", []),
        tables.get("baostock_stock_basic", []),
        tables.get("baostock_daily_samples", {}),
    )
    historical_st = analyze_historical_st(
        tables.get("baostock_daily_samples", {}),
        tables.get("szse_short_name_history", []),
    )
    suspension = analyze_suspension_resumption(
        tables.get("baostock_daily_samples", {}),
        {
            "600518": tables.get("cninfo_stock_600518_2024"),
            "600816": tables.get("cninfo_stock_600816_2020"),
        },
    )
    actions = analyze_corporate_actions(
        tables.get("baostock_dividends_000001_2024", []),
        tables.get("baostock_adjust_factors_000001_2024", []),
    )
    constituents = analyze_constituents(
        {
            "000300": tables.get("csindex_000300_current", []),
            "000905": tables.get("csindex_000905_current", []),
        },
        {"399001": tables.get("cnindex_399001_current", [])},
        official_notice_count=1
        if any(identifier.startswith("csindex_adjustment_notice") for identifier in meta)
        else 0,
    )
    listings = analyze_listing_dates(
        tables.get("sse_main_listed", []),
        tables.get("sse_star_listed", []),
        tables.get("szse_a_listed", []),
        tables.get("sse_delisted_list", []),
        tables.get("szse_delisted_list", []),
        tables.get("baostock_stock_basic", []),
    )
    names = analyze_name_changes(
        tables.get("szse_short_name_history", []),
        tables.get("sina_name_change_sh_600816", []),
    )
    announcements = analyze_announcement_sample(
        tables.get("cninfo_special_treatment_search_2026_12"),
        {
            "date_range": _s(meta.get("cninfo_special_treatment_search_2026_12", {}), "query_scope"),
            "keyword": "退市（category_tbclts_szsh）",
        },
    )
    items: dict[str, dict[str, Any]] = {
        "delisted": delisted,
        "historical_st": historical_st,
        "historical_constituents": constituents,
        "adjustments_and_corporate_actions": actions,
        "suspension_resumption": suspension,
        "trading_calendar": calendar,
        "listing_delisting_dates": listings,
        "code_name_changes": names,
        "announcement_dates_and_historical_universe": announcements,
    }
    for key, label in COVERAGE_ITEMS.items():
        items[key]["label"] = label
    audit: dict[str, Any] = {
        "schema_version": AUDIT_SCHEMA_VERSION,
        "audit_id": _s(index, "audit_id") or "M1-07-AUDIT-UNKNOWN",
        "status": "insufficient",
        "audited_at": _s(index, "collected_at")[:10],
        "scope": (
            "A 股日线研究范围；AKShare/baostock 免费公开源、交易所官方列表、CNINFO 公告与中证/国证"
            "官方现行快照的小规模真实采集；不等同于全市场全历史权威数据。"
        ),
        "decision": (
            "仍有 non-verified 审计项，M3 被 M1-07 硬门禁阻断（m3_allowed=false）。在九项均有完整、"
            "可追溯且通过独立交叉验证的数据之前，不得启动回测/M3，不得用当前成分/当前名称回填历史。"
        ),
        "evidence_index": "07_测试验收/_evidence/m1_07/index.json",
        "evidence_integrity": {
            "ok": True,
            "checked_files": len(index["files"]),
            "errors": [],
        },
        "methodology": {
            "fail_closed": True,
            "status_rule": (
                "verified 仅在全量覆盖与独立对账满足时使用；本专项仅做样本级证据，故没有 verified。"
                "partial=取得真实可追溯样本但仍有覆盖缺口；insufficient=核心历史维度未取得。"
            ),
            "sample_only": True,
            "collected_at": _s(index, "collected_at"),
            "collector": "02_核心源码/backend/scripts/m1_07_coverage.py",
            "validator": "02_核心源码/backend/src/personal_quant/marketdata/coverage_evidence.py",
        },
        "items": items,
    }
    counts = {status: sum(1 for item in items.values() if item["status"] == status) for status in STATUSES}
    gate = evaluate_coverage_audit(audit)
    audit["summary"] = {
        "counts": counts,
        "blocking_items": gate["blocking_items"],
        "m3_allowed": gate["m3_allowed"],
        "audit_status": gate["audit_status"],
    }
    audit["gate"] = gate
    return audit


def render_markdown(audit: dict[str, Any]) -> str:
    """Render the current audit as the reviewer-oriented DATA_COVERAGE_AUDIT.md document."""
    counts = _as_dict(audit.get("summary")).get("counts", {})
    lines: list[str] = [
        "# M1-07 数据覆盖审计（A 股日线）",
        "",
        f"> **审计 ID**：`{audit.get('audit_id')}` · **审计日期**：{audit.get('audited_at')} · "
        "**范围**：A 股，公开免费源小样本与官方清单交叉验证",
        "> **机器可读审计**：[coverage_audit.json](../07_测试验收/_evidence/m1_07/coverage_audit.json)",
        "> **证据索引（SHA-256）**：[index.json](../07_测试验收/_evidence/m1_07/index.json)",
        f"> **硬门禁结论**：当前 `verified={counts.get('verified', 0)}` / "
        f"`partial={counts.get('partial', 0)}` / `insufficient={counts.get('insufficient', 0)}`；"
        "`m3_allowed=false`，**未通过覆盖审计，不进入 M3**。",
        "",
        f"## 0. 结论与边界\n\n{audit.get('scope', '')}\n\n{audit.get('decision', '')}\n",
        "- 本轮冻结基线：M2 v0.7.2 `7ca67f8`。旧的 2026-12-22 审计证据仍保留在 "
        "[_evidence/m1/coverage_audit.json](../07_测试验收/_evidence/m1/coverage_audit.json)，"
        "本报告是 2026-12-29 专项更新，不删除旧证据。",
        "- 全部结论仅用于个人研究/模拟基础，不代表可接入 M10-01 真实资金交易中心，也不替代数据授权审查。",
        "",
        "## 1. 逐项状态总览",
        "",
        "| 审计项 | 状态 | 已核实证据 | 关键未闭合缺口 |",
        "|---|---|---|---|",
    ]
    items = _as_dict(audit.get("items"))
    for key in COVERAGE_ITEMS:
        item = _as_dict(items.get(key))
        gaps = _as_list(item.get("gaps"))
        first_gap = str(gaps[0]) if gaps else ""
        label = item.get("label", LABELS.get(key, key))
        source = str(item.get("source", "")).replace("|", "/")
        lines.append(f"| {label} | **{item.get('status', 'insufficient')}** | {source} | {first_gap} |")
    lines += [
        "",
        "## 2. 逐项证据、检查与偏差",
        "",
    ]
    for key in COVERAGE_ITEMS:
        item = _as_dict(items.get(key))
        label = item.get("label", LABELS.get(key, key))
        lines += [
            f"### {label}（`{key}`）",
            "",
            f"- **状态**：`{item.get('status', 'insufficient')}`",
            f"- **来源**：{item.get('source', '')}",
            f"- **实际范围**：{item.get('scope', '')}",
            "- **证据 ID**：" + ", ".join(f"`{eid}`" for eid in _as_list(item.get("evidence_ids"))),
            "- **关键检查**：",
            "```json",
            json.dumps(item.get("checks", {}), ensure_ascii=False, indent=2, default=str),
            "```",
            "- **缺口**：",
        ]
        lines += [f"  - {gap}" for gap in _as_list(item.get("gaps"))]
        lines.append("- **偏差/外推风险**：")
        lines += [f"  - {bias}" for bias in _as_list(item.get("bias"))]
        lines += [f"- **下一步**：{item.get('next_actions', '')}", ""]
    lines += [
        "## 3. 硬门禁判定与需要负责人决定的事项",
        "",
        "`quant-data coverage-check --audit-file 07_测试验收/_evidence/m1_07/coverage_audit.json` "
        "必须返回 `m3_allowed=false` 且 exit 1（这是硬门禁预期，不是测试失败）。任何一项未 verified "
        "都不得开启 M3 回测。",
        "",
        "1. 免费公开源没有给出可机读的完整历史指数成分、全市场 ST 公告日、全市场停复牌事件和"
        "公告日/历史证券池；是否购买/注册授权源需负责人另行决定，本轮未注册、未购买。",
        "2. 是否缩小研究范围（例如限定活跃证券/有限时间窗）必须显式批准并重新审计；不得把样本证据冒充全市场覆盖。",
        "3. M1-08 所需真实历史规则集/证券池来源仍待决定；在取得来源前只保留机制与测试夹具。",
        "4. 在任何数据用于 M10-01 真实资金决策前，仍需独立授权、权限与风控验证；真实资金与虚拟资金严格隔离。",
        "",
        "## 4. 复现与证据索引",
        "",
        "- 覆盖审计 JSON：[coverage_audit.json](../07_测试验收/_evidence/m1_07/coverage_audit.json)",
        "- 原始响应/Meta/SHA-256 索引：[index.json](../07_测试验收/_evidence/m1_07/index.json)",
        "- 数据源调查：[M1_07_DATA_SOURCE_SURVEY.md](M1_07_DATA_SOURCE_SURVEY.md)",
        "- 采集脚本：`02_核心源码/backend/scripts/m1_07_coverage.py`（`collect` 联网采小样本；"
        "`audit` 只读原始证据复算，不访问网络）",
        "- 校验与生成代码：`02_核心源码/backend/src/personal_quant/marketdata/coverage_evidence.py`；"
        "测试：`02_核心源码/backend/tests/test_coverage_evidence.py`",
        "- 原始证据目录：`07_测试验收/_evidence/m1_07/raw/`；每条文件的来源 URL、采集时间、记录数与 "
        "SHA-256 在索引中，审计器会逐一验证存在性、大小与哈希。",
        "",
        "### 复现命令（在 `02_核心源码/backend` 执行）",
        "",
        "```powershell",
        "# 只读复算（离线，校验原始文件 SHA-256 并重建 JSON/MD）",
        "uv run python scripts/m1_07_coverage.py audit --evidence-root ..\\..\\07_测试验收\\_evidence\\m1_07 "
        "--markdown ..\\..\\00_项目总览\\DATA_COVERAGE_AUDIT.md",
        "",
        "# 重新联网采集（小样本；不注册、不购买、不使用 token）",
        "uv run python scripts/m1_07_coverage.py collect --evidence-root ..\\..\\07_测试验收\\_evidence\\m1_07",
        "",
        "# 硬门禁检查（预期 exit 1 / m3_allowed=false）",
        "uv run python -m personal_quant.data_cli coverage-check "
        "--audit-file ..\\..\\07_测试验收\\_evidence\\m1_07\\coverage_audit.json",
        "```",
        "",
        "---",
        "",
        "旧审计（2026-12-22，`M1-07-AUDIT-2026-12-22`）保留在 `_evidence/m1/coverage_audit.json`，"
        "其结论为 0 verified / 2 partial / 7 insufficient；本次更新后结论仍为 0 verified，不能据此启动 M3。",
        "",
    ]
    return "\n".join(lines)
