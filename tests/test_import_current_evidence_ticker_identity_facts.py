from __future__ import annotations

import csv
from pathlib import Path

import polars as pl

from utils.import_current_evidence_ticker_identity_facts import (
    CurrentEvidenceImportConfig,
    run_import,
)
from utils.resolution_v2_store import CanonicalFactStore


def _write_evidence(path: Path) -> None:
    columns = [
        "symbol_era_id",
        "symbol",
        "candidate_cik",
        "subs_name",
        "subs_tickers",
        "subs_first_filing",
        "matched_name",
        "matched_kind",
        "matched_from",
        "matched_to",
        "match_rule",
        "validation_status",
        "evidence_url",
        "evidence_date",
    ]
    rows = [
        {
            "symbol_era_id": "AAA#001",
            "symbol": "AAA",
            "candidate_cik": "100",
            "subs_name": "Alpha Holdings Inc",
            "subs_tickers": "ALPH",
            "subs_first_filing": "1999-01-01",
            "matched_name": "Alpha Holdings Inc",
            "matched_kind": "current",
            "matched_from": "",
            "matched_to": "",
            "match_rule": "exact",
            "validation_status": "validated_event_ticker_change",
            "evidence_url": "https://data.sec.gov/submissions/CIK0000000100.json",
            "evidence_date": "2026-12-26",
        },
        {
            "symbol_era_id": "BBB#001",
            "symbol": "BBB",
            "candidate_cik": "200",
            "subs_name": "Beta Group Inc",
            "subs_tickers": "BETA",
            "subs_first_filing": "1995-04-17",
            "matched_name": "Beta Corp",
            "matched_kind": "former",
            "matched_from": "1995-04-17",
            "matched_to": "2026-06-11",
            "match_rule": "exact",
            "validation_status": "validated_event_rename",
            "evidence_url": "https://data.sec.gov/submissions/CIK0000000200.json",
            "evidence_date": "2026-12-26",
        },
        {
            "symbol_era_id": "CCC#001",
            "symbol": "CCC",
            "candidate_cik": "300",
            "subs_name": "Gamma Inc",
            "subs_tickers": "GAM",
            "subs_first_filing": "2020-01-01",
            "matched_name": "Gamma Inc",
            "matched_kind": "current",
            "matched_from": "",
            "matched_to": "",
            "match_rule": "exact",
            "validation_status": "rejected_entity_postdates_era",
            "evidence_url": "https://data.sec.gov/submissions/CIK0000000300.json",
            "evidence_date": "2026-12-26",
        },
        {
            "symbol_era_id": "DDD#001",
            "symbol": "DDD",
            "candidate_cik": "400",
            "subs_name": "Delta Inc",
            "subs_tickers": "DELT",
            "subs_first_filing": "2026-04-03",
            "matched_name": "Delta Inc",
            "matched_kind": "current",
            "matched_from": "",
            "matched_to": "",
            "match_rule": "exact",
            "validation_status": "validated_event_ticker_change",
            "evidence_url": "https://data.sec.gov/submissions/CIK0000000400.json",
            "evidence_date": "2026-12-26",
        },
    ]
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def test_import_current_evidence_identity_facts_dry_run_then_apply(tmp_path: Path) -> None:
    review_path = tmp_path / "review.parquet"
    pl.DataFrame(
        [
            {
                "symbol_era_id": "AAA#001",
                "symbol": "AAA",
                "first_day": "20160101",
                "last_day": "20260501",
                "instrument_type": "operating_company",
            },
            {
                "symbol_era_id": "BBB#001",
                "symbol": "BBB",
                "first_day": "20160101",
                "last_day": "20260611",
                "instrument_type": "operating_company",
            },
            {
                "symbol_era_id": "CCC#001",
                "symbol": "CCC",
                "first_day": "20160101",
                "last_day": "20190228",
                "instrument_type": "operating_company",
            },
            {
                "symbol_era_id": "DDD#001",
                "symbol": "DDD",
                "first_day": "20250612",
                "last_day": "20260325",
                "instrument_type": "operating_company",
            },
        ]
    ).write_parquet(review_path)
    evidence_path = tmp_path / "validation.csv"
    _write_evidence(evidence_path)
    fact_root = tmp_path / "facts"
    base = dict(
        evidence_path=evidence_path,
        review_queue_path=review_path,
        fact_root=fact_root,
        output_root=tmp_path / "out",
    )

    summary = run_import(CurrentEvidenceImportConfig(**base, apply=False))
    assert summary["imported"] == 2
    assert summary["skipped_by_reason"] == {
        "validation_status_not_validated": 1,
        "entity_postdates_era": 1,
    }
    assert not fact_root.exists() or not CanonicalFactStore(fact_root).load("identity")

    applied = run_import(CurrentEvidenceImportConfig(**base, apply=True))
    assert applied["facts_added"] == 2
    facts = {fact["symbol_era_id"]: fact for fact in CanonicalFactStore(fact_root).load("identity")}
    assert facts["AAA#001"]["entity_id"] == "100"
    assert facts["AAA#001"]["evidence_method"] == "sec_submissions_current_evidence"
    assert facts["AAA#001"]["verification_state"] == "corroborated"
    assert "ticker_changed_after_era" in facts["AAA#001"]["flags"]
    assert facts["BBB#001"]["entity_id"] == "200"
    assert "issuer_renamed_after_era" in facts["BBB#001"]["flags"]
    assert "sec_former_name_overlaps_era" in facts["BBB#001"]["flags"]

    again = run_import(CurrentEvidenceImportConfig(**base, apply=True))
    assert again["imported"] == 0
    assert again["skipped_by_reason"] == {
        "already_resolved": 2,
        "validation_status_not_validated": 1,
        "entity_postdates_era": 1,
    }
