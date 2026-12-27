from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from utils.import_lane_parent_identity_facts import (
    LaneImportConfig,
    nearest_filing,
    parse_filings,
    run_import,
    submissions_url,
)
from utils.resolution_v2_schema import prepare_fact


def test_parse_filings_and_nearest_filing() -> None:
    assert parse_filings("25-NSE:2026-02-09; 25:2024-01-02;;bad") == [
        ("25-NSE", "2026-02-09"),
        ("25", "2024-01-02"),
    ]
    candidate = {
        "evidence_status": "terminal_filing_available",
        "terminal_filings_near_last_day": "15-12G:2024-05-13;25-NSE:2024-05-03",
        "event_filings_near_last_day": "",
    }
    assert nearest_filing(candidate, "20240510") == ("15-12G", "2024-05-13")
    assert nearest_filing({"evidence_status": "parent_cik_missing"}, "20240510") is None
    assert submissions_url("0000320193") == ("https://data.sec.gov/submissions/CIK0000320193.json")


def test_run_import_builds_facts_and_skips_resolved(tmp_path: Path) -> None:
    candidates = pl.DataFrame(
        {
            "symbol_era_id": ["AAA#001", "BBB#001", "CCC#001", "DDD#001"],
            "symbol": ["AAA", "BBB", "CCC", "DDD"],
            "instrument_type": ["preferred_depositary", "adr", "etn", "adr"],
            "parent_cik": ["947484", "1830749", "", "1786511"],
            "parent_cik_source": ["selected_cik", "selected_cik", "none", "selected_cik"],
            "parent_issuer_name": [
                "Arch Capital Group Ltd",
                "Achilles Therapeutics plc",
                "",
                "AnPac",
            ],
            "evidence_status": [
                "terminal_filing_available",
                "event_filing_available",
                "parent_cik_missing",
                "event_filing_available",
            ],
            "terminal_filings_near_last_day": ["25-NSE:2021-09-29", "", "", ""],
            "event_filings_near_last_day": ["", "6-K:2025-03-20", "", "6-K:2023-08-15"],
        }
    )
    candidates_path = tmp_path / "candidates.csv"
    candidates.write_csv(candidates_path)
    review = pl.DataFrame(
        {
            "symbol_era_id": ["AAA#001", "BBB#001", "CCC#001", "DDD#001"],
            "symbol": ["AAA", "BBB", "CCC", "DDD"],
            "first_day": ["20170103"] * 4,
            "last_day": ["20210929", "20250320", "20200101", "20230519"],
            "trade_rows": [100, 200, 300, 400],
            "instrument_type": [
                "probable_preferred",
                "probable_operating_company",
                "probable_fund_or_trust",
                "probable_operating_company",
            ],
        }
    )
    review_path = tmp_path / "review.parquet"
    review.write_parquet(review_path)
    fact_root = tmp_path / "resolution"
    fact_root.mkdir()
    existing = prepare_fact(
        "identity",
        {
            "symbol_era_id": "DDD#001",
            "symbol": "DDD",
            "verification_state": "verified",
            "issuer": "Existing Inc",
            "evidence_method": "legacy_historical_override",
            "flags": [],
        },
    )
    (fact_root / "identity_facts.jsonl").write_text(json.dumps(existing) + "\n")
    output_root = tmp_path / "out"
    config = LaneImportConfig(
        candidates_path=candidates_path,
        review_queue_path=review_path,
        fact_root=fact_root,
        output_root=output_root,
        apply=True,
    )
    summary = run_import(config)
    assert summary["imported"] == 2
    assert summary["imported_trade_rows"] == 300
    assert summary["facts_added"] == 2
    assert summary["skipped_by_reason"]["already_resolved_fact"] == 1
    assert summary["skipped_by_reason"]["evidence_status:parent_cik_missing"] == 1
    facts = [
        json.loads(line)
        for line in (fact_root / "identity_facts.jsonl").read_text().splitlines()
        if line.strip()
    ]
    by_era = {fact["symbol_era_id"]: fact for fact in facts}
    aaa = by_era["AAA#001"]
    assert aaa["verification_state"] == "corroborated"
    assert aaa["entity_id"] == "947484"
    assert aaa["issuer"] == "Arch Capital Group Ltd"
    assert aaa["instrument"] == "probable_preferred"
    assert aaa["valid_from"] == "20170103"
    assert aaa["valid_through"] == "20210929"
    assert "filing:25-NSE:2021-09-29" in aaa["flags"]
    assert "parent_cik_source:selected_cik" in aaa["flags"]
    assert by_era["BBB#001"]["evidence_method"] == "instrument_lane_parent_sec_metadata"
    assert (output_root / "parent_identity_import_summary.json").exists()
    assert (output_root / "imported_parent_identity_facts.csv").exists()
