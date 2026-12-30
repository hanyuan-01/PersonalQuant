"""M1-07 evidence audit unit tests: fail-closed checks and tamper detection."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from personal_quant.marketdata.coverage_evidence import (
    analyze_announcement_sample,
    analyze_calendar,
    analyze_constituents,
    analyze_corporate_actions,
    analyze_delisted,
    analyze_historical_st,
    analyze_listing_dates,
    analyze_name_changes,
    analyze_suspension_resumption,
    build_audit,
    render_markdown,
    sha256_file,
    verify_evidence_index,
)


def _daily(day: str, *, is_st: str = "0", trade: str = "1") -> dict[str, str]:
    return {"date": day, "isST": is_st, "tradestatus": trade}


def _announcement(day: str, title: str, code: str = "600518") -> dict[str, Any]:
    stamp = datetime.fromisoformat(day + "T00:00:00+00:00")
    return {
        "secCode": code,
        "secName": "样本",
        "announcementTitle": title,
        "announcementTime": int(stamp.timestamp() * 1000),
        "adjunctUrl": "finalpage/sample.PDF",
    }


def test_evidence_index_accepts_matching_file_and_detects_tamper(tmp_path: Path) -> None:
    evidence_dir = tmp_path / "m1_07"
    raw_dir = evidence_dir / "raw"
    raw_dir.mkdir(parents=True)
    payload = '{"rows": [1, 2]}\n'
    raw_file = raw_dir / "sample.json"
    raw_file.write_text(payload, encoding="utf-8", newline="\n")
    entry = {
        "id": "sample",
        "path": "raw/sample.json",
        "sha256": sha256_file(raw_file),
        "bytes": raw_file.stat().st_size,
        "fetched_at": "2026-12-29T00:00:00Z",
        "provider": "unit-test",
        "source": "fixture",
        "url": "https://example.test/sample",
    }
    index_path = evidence_dir / "index.json"
    index_path.write_text(json.dumps({"files": [entry]}), encoding="utf-8")
    _, errors = verify_evidence_index(evidence_dir)
    assert errors == []

    raw_file.write_text(payload + "tampered\n", encoding="utf-8", newline="\n")
    _, errors = verify_evidence_index(evidence_dir)
    assert "EVIDENCE_SHA256_MISMATCH: raw/sample.json" in errors


def test_evidence_index_rejects_missing_and_outside_root_files(tmp_path: Path) -> None:
    evidence_dir = tmp_path / "m1_07"
    evidence_dir.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text("{}\n", encoding="utf-8")
    base = {
        "id": "x",
        "bytes": 3,
        "fetched_at": "2026-12-29T00:00:00Z",
        "source": "fixture",
        "url": "https://example.test/x",
        "sha256": "0" * 64,
    }
    index_path = evidence_dir / "index.json"
    index_path.write_text(json.dumps({"files": [{**base, "path": "../outside.json"}]}), encoding="utf-8")
    _, errors = verify_evidence_index(evidence_dir)
    assert any(error.startswith("EVIDENCE_PATH_INVALID") for error in errors)

    index_path.write_text(json.dumps({"files": [{**base, "path": "raw/missing.json"}]}), encoding="utf-8")
    _, errors = verify_evidence_index(evidence_dir)
    assert "EVIDENCE_FILE_MISSING: raw/missing.json" in errors


def test_calendar_compares_only_overlapping_window_and_flags_mismatch() -> None:
    sina = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
    bao_rows = [{"calendar_date": "2023-12-30", "is_trading_day": "0"}]
    bao_rows += [
        {"calendar_date": "2024-01-02", "is_trading_day": "1"},
        {"calendar_date": "2024-01-03", "is_trading_day": "1"},
        {"calendar_date": "2024-01-04", "is_trading_day": "1"},
    ]
    item = analyze_calendar(sina, bao_rows)
    assert item["status"] == "partial"
    assert item["checks"]["sources_agree"] is True
    assert item["checks"]["in_window_sina_days"] == 3
    assert item["checks"]["sina_outside_window_days"] == 1

    missing = analyze_calendar(sina, [row for row in bao_rows if row["calendar_date"] != "2024-01-03"])
    assert missing["status"] == "insufficient"
    assert missing["checks"]["missing_in_baostock"] == 1


def _delisting_fixture() -> tuple[
    list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], dict[str, list[dict[str, Any]]]
]:
    sse = [
        {
            "公司代码": "600001",
            "公司简称": "邯郸钢铁",
            "上市日期": "1998-01-22",
            "暂停上市日期": "2009-12-29",
        },
        {
            "公司代码": "600190",
            "公司简称": "退市锦港",
            "上市日期": "1998-05-19",
            "暂停上市日期": "2025-07-28",
        },
        {
            "公司代码": "600190",
            "公司简称": "退市锦港",
            "上市日期": "1999-06-09",
            "暂停上市日期": "2025-07-28",
        },
    ]
    szse = [
        {
            "证券代码": "000005",
            "证券简称": "ST星源",
            "上市日期": "1990-12-10",
            "终止上市日期": "2024-04-26",
        }
    ]
    basics = [
        {"code": "sh.600001", "ipoDate": "1998-01-22", "outDate": "2009-12-29"},
        {"code": "sz.000005", "ipoDate": "1990-12-10", "outDate": "2024-04-26"},
    ]
    daily = {
        "sh.600001": [{"date": "2009-12-28"}, {"date": "2009-12-29"}],
        "sz.000005": [{"date": "2024-04-25"}, {"date": "2024-04-26"}],
    }
    return sse, szse, basics, daily


def test_delisted_checks_sample_boundary_and_duplicate_company_rows() -> None:
    sse, szse, basics, daily = _delisting_fixture()
    item = analyze_delisted(sse, szse, basics, daily)
    assert item["status"] == "partial"
    assert item["checks"]["duplicate_codes"] == 1
    assert item["checks"]["verified_sample_boundaries"] == 2
    assert len(item["checks"]["sample_boundary_checks"]) == 2
    assert any("A/B" in gap for gap in item["gaps"])

    daily["sh.600001"].append({"date": "2009-12-30"})
    broken = analyze_delisted(sse, szse, basics, daily)
    assert broken["status"] == "insufficient"
    check = next(row for row in broken["checks"]["sample_boundary_checks"] if row["code"] == "sh.600001")
    assert check["bars_after_exchange_date"] == 1
    assert check["boundary_matches"] is False


def test_historical_st_requires_official_name_change_agreement() -> None:
    daily = {
        "sh.600816": [_daily("2020-04-30"), _daily("2020-05-06", is_st="1")],
        "sh.600518": [_daily("2024-07-02", is_st="1"), _daily("2024-07-04")],
        "sz.000004": [
            _daily("2025-04-29"),
            _daily("2025-04-30", is_st="1"),
            _daily("2025-05-06", is_st="1"),
            _daily("2026-06-22", is_st="1"),
            _daily("2026-06-23"),
        ],
    }
    names = [
        {
            "变更日期": "2025-04-30",
            "证券代码": "000004",
            "变更前简称": "国华网安",
            "变更后简称": "*ST国华",
        },
        {
            "变更日期": "2026-06-23",
            "证券代码": "000004",
            "变更前简称": "*ST国华",
            "变更后简称": "国华退",
        },
        {
            "变更日期": "2021-05-06",
            "证券代码": "000005",
            "变更前简称": "世纪星源",
            "变更后简称": "ST星源",
        },
    ]
    item = analyze_historical_st(daily, names)
    assert item["status"] == "partial"
    assert item["checks"]["symbols_with_transition"] == 3
    assert item["checks"]["matched_official_crosschecks"] == 2
    assert len(item["checks"]["official_crosschecks"]) == 2
    assert all(row["matched"] for row in item["checks"]["official_crosschecks"])

    names[0]["变更日期"] = "2025-05-01"
    changed = analyze_historical_st(daily, names)
    assert changed["checks"]["matched_official_crosschecks"] == 1
    assert changed["status"] == "partial"


def test_suspension_pairs_closed_baostock_runs_with_cninfo_dates() -> None:
    daily = {
        "sh.600518": [_daily("2024-07-02"), _daily("2024-07-03", trade="0"), _daily("2024-07-04")],
        "sh.600816": [
            _daily("2020-04-29", trade="0"),
            _daily("2020-04-30", trade="0"),
            _daily("2020-05-06"),
        ],
        "sh.600001": [_daily("2009-12-29", trade="0")],
    }
    announcements = {
        "a": {
            "announcements": [
                _announcement("2024-07-01", "康美药业关于公司股票撤销其他风险警示暨停牌的公告", "600518")
            ]
        },
        "b": {
            "announcements": [
                _announcement("2020-05-01", "关于重大事项进展暨股票复牌的提示性公告", "600816")
            ]
        },
    }
    item = analyze_suspension_resumption(daily, announcements)
    assert item["status"] == "partial"
    assert len(item["checks"]["closed_intervals"]) == 2
    assert item["checks"]["corroborated_intervals"] == 2


def test_corporate_action_event_dates_must_agree() -> None:
    dividends = [{"dividOperateDate": "2024-06-14"}, {"dividOperateDate": "2024-10-10"}]
    factors = [{"dividOperateDate": "2024-06-14"}, {"dividOperateDate": "2024-10-10"}]
    item = analyze_corporate_actions(dividends, factors)
    assert item["status"] == "partial"
    assert item["checks"]["events_dates_agree"] is True

    factors.pop()
    broken = analyze_corporate_actions(dividends, factors)
    assert broken["status"] == "insufficient"
    assert broken["checks"]["missing_in_factor"] == ["2024-10-10"]


def test_historical_constituents_only_partial_if_snapshots_have_multiple_dates() -> None:
    one_date = {"000300": [{"日期": "2026-12-29", "成分券代码": "000001"}]}
    item = analyze_constituents(one_date, {"399001": [{"日期": "2026-11-30", "样本代码": "000001"}]}, 0)
    assert item["status"] == "insufficient"
    assert item["checks"]["snapshots_with_multiple_dates"] == 0
    assert item["checks"]["official_notice_pdf_count"] == 0
    assert "csindex_adjustment_notice_20261127" not in item["evidence_ids"]
    assert "未采集官方样本调整公告 PDF" in item["scope"]
    assert all(len(snapshot["distinct_dates"]) == 1 for snapshot in item["checks"]["snapshots"])

    another = {"000300": [{"日期": "2026-12-29"}, {"日期": "2026-06-30"}]}
    upgraded = analyze_constituents(another, {}, 0)
    assert upgraded["status"] == "partial"


def test_listing_dates_detects_overlap_and_requires_two_matches() -> None:
    sse_main = [{"证券代码": "600000", "上市日期": "1999-11-10"}]
    sse_star = [{"证券代码": "688001", "上市日期": "2019-07-22"}]
    szse_a = [{"A股代码": "000001", "A股上市日期": "1991-04-03"}]
    sse, szse, basics, _ = _delisting_fixture()
    item = analyze_listing_dates(sse_main, sse_star, szse_a, sse, szse, basics)
    assert item["status"] == "partial"
    assert item["checks"]["sample_full_date_matches"] == 2

    overlap = analyze_listing_dates(
        [*sse_main, {"证券代码": "600001", "上市日期": "1998-01-22"}],
        sse_star,
        szse_a,
        sse,
        szse,
        basics,
    )
    assert overlap["status"] == "insufficient"
    assert overlap["checks"]["current_delisted_overlap"] == 1


def test_name_change_evidence_is_partial_and_flags_dated_sina_absent() -> None:
    szse = [
        {
            "变更日期": "2025-04-30",
            "证券代码": "000004",
            "证券简称": "*ST国华",
            "变更前简称": "国华网安",
            "变更后简称": "*ST国华",
        }
    ]
    sina = [{"name": "ST国华"}]
    item = analyze_name_changes(szse, sina)
    assert item["status"] == "partial"
    assert item["checks"]["sina_has_dates"] is False
    broken = analyze_name_changes(
        [*szse, {"变更日期": "", "证券代码": "", "变更前简称": "", "变更后简称": ""}], sina
    )
    assert broken["status"] == "insufficient"


def test_announcement_sample_requires_title_date_and_pdf_path() -> None:
    response = {
        "announcements": [
            _announcement("2026-12-28", "<em>退市</em>整理期风险提示公告", "000001"),
            _announcement("2026-12-29", "关于股票终止上市公告", "000002"),
        ]
    }
    item = analyze_announcement_sample(response, {"date_range": "2026-12-01..2026-12-29", "keyword": "退市"})
    assert item["status"] == "partial"
    assert item["checks"]["with_announcement_date"] == 2
    assert item["checks"]["with_adjunct_url"] == 2

    response["announcements"][0]["adjunctUrl"] = ""
    broken = analyze_announcement_sample(response)
    assert broken["status"] == "insufficient"


def test_build_audit_with_empty_index_stays_fail_closed_and_renders_all_items(tmp_path: Path) -> None:
    evidence_dir = tmp_path / "m1_07"
    evidence_dir.mkdir()
    (evidence_dir / "index.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "audit_id": "M1-07-AUDIT-TEST",
                "collected_at": "2026-12-29T00:00:00Z",
                "files": [],
            }
        ),
        encoding="utf-8",
    )
    audit = build_audit(evidence_dir)
    assert audit["schema_version"] == 2
    assert audit["summary"]["counts"] == {"verified": 0, "partial": 0, "insufficient": 9}
    assert audit["summary"]["m3_allowed"] is False
    assert len(audit["summary"]["blocking_items"]) == 9
    markdown = render_markdown(audit)
    assert "verified=0" in markdown
    for label in ("退市", "历史 ST", "历史成分", "复权与公司行动", "停复牌", "交易日历", "代码和名称变更"):
        assert label in markdown
    assert "m3_allowed=false" in markdown
