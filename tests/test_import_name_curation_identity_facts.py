from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from utils.import_name_curation_identity_facts import (
    NameCurationImportConfig,
    run_import,
)
from utils.resolution_v2_schema import prepare_fact


def _evidence_csv(tmp_path: Path) -> Path:
    path = tmp_path / "batch_name_evidence_enriched.csv"
    rows = [
        {
            "symbol_era_id": "AAA#001",
            "symbol": "AAA",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 100,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Alpha Corp",
            "directory_cleaned_names": "Alpha Corp",
            "confidence": "directory_single_name",
            "in_era_snapshot_count": 2,
            "evidence_primary_url": "https://web.archive.org/web/20200601000000/http://example/aaa",
            "selected_cik": "111",
        },
        {
            "symbol_era_id": "BBB#001",
            "symbol": "BBB",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 200,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Old Gamma Inc",
            "directory_cleaned_names": "Gamma Old Inc | Old Gamma Inc",
            "confidence": "directory_renamed",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20200701000000/http://example/bbb",
            "selected_cik": "222",
        },
        {
            "symbol_era_id": "CCC#001",
            "symbol": "CCC",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 300,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Wrong Issuer Corp",
            "directory_cleaned_names": "Wrong Issuer Corp | Correct Issuer LLC",
            "confidence": "directory_renamed",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20200801000000/http://example/ccc",
            "selected_cik": "333",
        },
        {
            "symbol_era_id": "DDD#001",
            "symbol": "DDD",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 50,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Delta Inc",
            "directory_cleaned_names": "Delta Inc",
            "confidence": "directory_near_era",
            "in_era_snapshot_count": 0,
            "evidence_primary_url": "https://web.archive.org/web/20200601000000/http://example/ddd",
            "selected_cik": "444",
        },
        {
            "symbol_era_id": "EEE#001",
            "symbol": "EEE",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 60,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Epsilon Inc",
            "directory_cleaned_names": "Epsilon Inc",
            "confidence": "directory_single_name",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20200601000000/http://example/eee",
            "selected_cik": "555",
        },
        {
            "symbol_era_id": "FFF#001",
            "symbol": "FFF",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 70,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "No Cik Inc",
            "directory_cleaned_names": "No Cik Inc",
            "confidence": "directory_single_name",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20200601000000/http://example/fff",
            "selected_cik": "",
        },
        {
            "symbol_era_id": "GGG#001",
            "symbol": "GGG",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 80,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Existing Inc",
            "directory_cleaned_names": "Existing Inc",
            "confidence": "directory_single_name",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20200601000000/http://example/ggg",
            "selected_cik": "777",
        },
        {
            "symbol_era_id": "HHH#001",
            "symbol": "HHH",
            "first_day": "20220719",
            "last_day": "20240401",
            "trade_rows": 90,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "WeTrade Group Inc.",
            "directory_cleaned_names": "WeTrade Group Inc.",
            "confidence": "directory_single_name",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20230928074518/http://example/hhh",
            "selected_cik": "888",
        },
        {
            "symbol_era_id": "III#001",
            "symbol": "III",
            "first_day": "20200102",
            "last_day": "20201231",
            "trade_rows": 95,
            "instrument_type": "probable_operating_company",
            "resolved_issuer_name": "Cached Missing Inc",
            "directory_cleaned_names": "Cached Missing Inc",
            "confidence": "directory_single_name",
            "in_era_snapshot_count": 1,
            "evidence_primary_url": "https://web.archive.org/web/20200601000000/http://example/iii",
            "selected_cik": "999",
        },
    ]
    pl.DataFrame(rows).write_csv(path)
    return path


def _submissions_cache(tmp_path: Path) -> Path:
    cache = tmp_path / "subs"
    cache.mkdir()
    payloads = {
        "111": {"name": "ALPHA CORP", "formerNames": []},
        "222": {
            "name": "New Gamma Inc",
            "formerNames": [
                {"name": "Old Gamma Inc", "from": "2019-01-01T00:00:00.000Z", "to": "2020-12-31T00:00:00.000Z"}
            ],
        },
        "333": {
            "name": "Correct Issuer LLC",
            "formerNames": [
                {"name": "Wrong Issuer Corp", "from": "2010-01-01", "to": "2019-01-01"}
            ],
        },
        "444": {"name": "Delta Inc", "formerNames": []},
        "555": {"name": "Something Else Inc", "formerNames": []},
        "777": {"name": "EXISTING INC", "formerNames": []},
        "888": {
            "name": "Next Technology Holding Inc.",
            "formerNames": [{"name": "WeTrade Group Inc.", "from": "2024-04-02", "to": "2024-04-02"}],
        },
    }
    for cik, payload in payloads.items():
        (cache / f"{cik}.json").write_text(json.dumps(payload))
    return cache


def test_run_import_builds_corroborated_facts_and_reports_skips(tmp_path: Path) -> None:
    evidence_path = _evidence_csv(tmp_path)
    submissions_cache = _submissions_cache(tmp_path)
    review = pl.DataFrame(
        {
            "symbol_era_id": [f"{x * 3}#001" for x in "ABCDEFGHI"],
            "symbol": [x * 3 for x in "ABCDEFGHI"],
            "first_day": [
                "20200102",
                "20200102",
                "20200102",
                "20200102",
                "20200102",
                "20200102",
                "20200102",
                "20220719",
                "20200102",
            ],
            "last_day": [
                "20201231",
                "20201231",
                "20201231",
                "20201231",
                "20201231",
                "20201231",
                "20201231",
                "20240401",
                "20201231",
            ],
            "trade_rows": [100, 200, 300, 50, 60, 70, 80, 90, 95],
            "instrument_type": ["probable_operating_company"] * 9,
        }
    )
    review_path = tmp_path / "review.parquet"
    review.write_parquet(review_path)
    fact_root = tmp_path / "resolution"
    fact_root.mkdir()
    existing = prepare_fact(
        "identity",
        {
            "symbol_era_id": "GGG#001",
            "symbol": "GGG",
            "verification_state": "verified",
            "issuer": "Existing Inc",
            "evidence_method": "legacy_historical_override",
            "flags": [],
        },
    )
    (fact_root / "identity_facts.jsonl").write_text(json.dumps(existing) + "\n")
    output_root = tmp_path / "out"
    config = NameCurationImportConfig(
        evidence_paths=(evidence_path,),
        review_queue_path=review_path,
        fact_root=fact_root,
        registry_db=tmp_path / "missing.sqlite",
        submissions_cache=submissions_cache,
        output_root=output_root,
        apply=True,
    )
    summary = run_import(config)
    assert summary["imported"] == 4
    assert summary["imported_trade_rows"] == 690
    assert summary["facts_added"] == 4
    assert summary["issuer_corrected"] == 1
    assert summary["skipped_by_reason"] == {
        "already_resolved_or_usable_fact": 1,
        "missing_selected_cik": 1,
        "no_in_era_directory_snapshot": 1,
        "sec_registrant_name_mismatch": 1,
        "submissions_cache_missing": 1,
    }
    facts = [
        json.loads(line)
        for line in (fact_root / "identity_facts.jsonl").read_text().splitlines()
        if line.strip()
    ]
    by_era = {fact["symbol_era_id"]: fact for fact in facts}
    aaa = by_era["AAA#001"]
    assert aaa["verification_state"] == "corroborated"
    assert aaa["evidence_method"] == "name_curation_directory_sec_metadata"
    assert aaa["entity_id"] == "111"
    assert aaa["issuer"] == "Alpha Corp"
    assert aaa["valid_from"] == "20200102"
    assert aaa["valid_through"] == "20201231"
    assert aaa["source"].startswith("https://web.archive.org/")
    assert "directory_snapshot_in_era" in aaa["flags"]
    assert "sec_cik_name_match:current" in aaa["flags"]
    bbb = by_era["BBB#001"]
    assert "sec_cik_name_match:former" in bbb["flags"]
    assert "sec_former_interval_overlaps_era" in bbb["flags"]
    assert "sec_former_name_interval:20190101..20201231" in bbb["flags"]
    hhh = by_era["HHH#001"]
    assert "sec_former_rename_grace_days:1" in hhh["flags"]
    assert "directory_snapshot_in_era" in hhh["flags"]
    assert (output_root / "summary.json").exists()
    assert (output_root / "imported_facts.csv").exists()
    assert (output_root / "skipped_rows.csv").exists()
    assert (output_root / "evidence_decisions.csv").exists()


def test_run_import_corrects_issuer_from_directory_variant(tmp_path: Path) -> None:
    evidence_path = _evidence_csv(tmp_path)
    submissions_cache = _submissions_cache(tmp_path)
    review = pl.DataFrame(
        {
            "symbol_era_id": ["CCC#001"],
            "symbol": ["CCC"],
            "first_day": ["20200102"],
            "last_day": ["20201231"],
            "trade_rows": [300],
            "instrument_type": ["probable_operating_company"],
        }
    )
    review_path = tmp_path / "review.parquet"
    review.write_parquet(review_path)
    config = NameCurationImportConfig(
        evidence_paths=(evidence_path,),
        review_queue_path=review_path,
        fact_root=tmp_path / "resolution",
        registry_db=tmp_path / "missing.sqlite",
        submissions_cache=submissions_cache,
        output_root=tmp_path / "out",
    )
    summary = run_import(config)
    assert summary["imported"] == 1
    assert summary["issuer_corrected"] == 1
    facts = pl.read_csv(tmp_path / "out" / "imported_facts.csv")
    row = facts.row(0, named=True)
    assert row["issuer"] == "Correct Issuer LLC"
    assert "issuer_corrected_from_directory_variant" in row["flags"]
