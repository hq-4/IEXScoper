from __future__ import annotations

import csv
import json
from pathlib import Path

import polars as pl

from utils.import_sec_filing_ticker_identity_facts import (
    FilingTickerImportConfig,
    run_import,
    symbol_equivalence,
)
from utils.resolution_v2_store import CanonicalFactStore


def _write_evidence(path: Path) -> None:
    columns = [
        "symbol_era_id",
        "symbol",
        "selected_cik",
        "issuer_name",
        "ticker_observed",
        "evidence_url",
        "evidence_date",
        "filing_form",
        "filing_accession",
        "evidence_note",
    ]
    rows = [
        {
            "symbol_era_id": "AAA#001",
            "symbol": "AAA",
            "selected_cik": "100",
            "issuer_name": "Alpha Corp",
            "ticker_observed": "AAA",
            "evidence_url": "https://www.sec.gov/Archives/edgar/data/100/aaa.htm",
            "evidence_date": "2020-06-01",
            "filing_form": "10-K",
            "filing_accession": "0000000100-20-000001",
            "evidence_note": "Item 5 lists AAA",
        },
        {
            "symbol_era_id": "BBB+#001",
            "symbol": "BBB+",
            "selected_cik": "200",
            "issuer_name": "Beta Corp",
            "ticker_observed": "BBB.U",
            "evidence_url": "https://www.sec.gov/Archives/edgar/data/200/bbb.htm",
            "evidence_date": "2020-06-02",
            "filing_form": "10-K",
            "filing_accession": "0000000200-20-000001",
            "evidence_note": "cover lists units as BBB.U",
        },
        {
            "symbol_era_id": "CCC#001",
            "symbol": "CCC",
            "selected_cik": "300",
            "issuer_name": "Wrong Name",
            "ticker_observed": "CCC",
            "evidence_url": "https://www.sec.gov/Archives/edgar/data/300/ccc.htm",
            "evidence_date": "2020-06-03",
            "filing_form": "10-K",
            "filing_accession": "0000000300-20-000001",
            "evidence_note": "not the registrant",
        },
    ]
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def test_import_sec_filing_ticker_identity_facts_dry_run_then_apply(tmp_path: Path) -> None:
    review_path = tmp_path / "review.parquet"
    pl.DataFrame(
        [
            {
                "symbol_era_id": "AAA#001",
                "symbol": "AAA",
                "first_day": "20200101",
                "last_day": "20201231",
                "instrument_type": "operating_company",
            },
            {
                "symbol_era_id": "BBB+#001",
                "symbol": "BBB+",
                "first_day": "20200101",
                "last_day": "20201231",
                "instrument_type": "unit",
            },
            {
                "symbol_era_id": "CCC#001",
                "symbol": "CCC",
                "first_day": "20200101",
                "last_day": "20201231",
                "instrument_type": "operating_company",
            },
        ]
    ).write_parquet(review_path)
    cache = tmp_path / "submissions"
    cache.mkdir()
    (cache / "100.json").write_text(json.dumps({"name": "Alpha Corp", "formerNames": []}))
    (cache / "200.json").write_text(json.dumps({"name": "Beta Corp", "formerNames": []}))
    (cache / "300.json").write_text(json.dumps({"name": "Gamma Corp", "formerNames": []}))
    evidence_path = tmp_path / "evidence.csv"
    _write_evidence(evidence_path)
    fact_root = tmp_path / "facts"
    base = dict(
        evidence_path=evidence_path,
        review_queue_path=review_path,
        fact_root=fact_root,
        registry_db=tmp_path / "missing.sqlite",
        submissions_cache=cache,
        output_root=tmp_path / "out",
    )

    summary = run_import(FilingTickerImportConfig(**base, apply=False))
    assert summary["imported"] == 2
    assert summary["skipped_by_reason"] == {"sec_registrant_name_mismatch": 1}
    assert summary["symbol_equivalences"] == {"exact": 1, "iex_plus_unit_to_dot_u": 1}
    assert not fact_root.exists() or not CanonicalFactStore(fact_root).load("identity")

    applied = run_import(FilingTickerImportConfig(**base, apply=True))
    assert applied["facts_added"] == 2
    facts = {fact["symbol_era_id"]: fact for fact in CanonicalFactStore(fact_root).load("identity")}
    assert facts["AAA#001"]["entity_id"] == "100"
    assert facts["AAA#001"]["verification_state"] == "corroborated"
    assert facts["AAA#001"]["evidence_method"] == "sec_filing_ticker_evidence"
    assert facts["BBB+#001"]["entity_id"] == "200"
    assert "symbol_equivalence:iex_plus_unit_to_dot_u" in facts["BBB+#001"]["flags"]
    assert "ticker_observed:BBB.U" in facts["BBB+#001"]["flags"]
    # A repeated apply is a no-op because the era now has a corroborated fact.
    again = run_import(FilingTickerImportConfig(**base, apply=True))
    assert again["imported"] == 0
    assert again["skipped_by_reason"] == {
        "already_resolved": 2,
        "sec_registrant_name_mismatch": 1,
    }


def test_symbol_equivalence_exact_and_unit_mapping() -> None:
    assert symbol_equivalence("PACE", "pace") == "exact"
    assert symbol_equivalence("BFT+", "BFT.U") == "iex_plus_unit_to_dot_u"
    assert symbol_equivalence("BFT+", "BFT") is None
    assert symbol_equivalence("CLA", "CLAA") is None
