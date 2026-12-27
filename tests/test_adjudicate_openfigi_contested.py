from __future__ import annotations

import json

import polars as pl

from utils.adjudicate_openfigi_contested import (
    CLEAR_UNCORROBORATED,
    CORROBORATE,
    KEEP_CONTESTED,
    AdjudicationConfig,
    adjudicate_fact,
    best_facts_by_era,
    new_fact_record,
    run_adjudication,
    write_changes,
)


def _fact(era: str, issuer: str, flags: list[str], state: str = "openfigi_asserted") -> dict:
    return {
        "fact_id": f"identity:{era}",
        "record_type": "identity",
        "resolver_version": "evidence_delta_v3",
        "created_at": "2026-08-04T23:20:35+00:00",
        "symbol": era.split("#")[0],
        "symbol_era_id": era,
        "entity_id": "BBG000000001",
        "issuer": issuer,
        "instrument": "equity_common",
        "evidence_method": "openfigi_symbol_identity",
        "verification_state": state,
        "flags": flags,
    }


def test_adjudicate_fact_corroborates_on_usable_reference() -> None:
    fact = _fact(
        "AAA#001",
        "ALPHA CORP",
        ["openfigi_ticker_mapping", "contested", "corroboration:sec_name_conflict"],
    )
    change = adjudicate_fact(fact, {}, {"AAA#001": "Alpha Corp"})
    assert change["disposition"] == CORROBORATE
    assert change["reference_source"] == "sec_name"
    assert change["match_rule"] == "exact"
    record = new_fact_record(change)
    assert record["verification_state"] == "corroborated"
    assert "contested" not in record["flags"]
    assert "corroboration:sec_name_agree" in record["flags"]
    assert "name_match:exact" in record["flags"]
    assert record["created_at"] == fact["created_at"]


def test_adjudicate_fact_clears_when_only_unusable_form25_reference() -> None:
    fact = _fact(
        "AAA#001", "AA MISSION ACQUISITION COR-A", ["contested", "corroboration:form25_conflict"]
    )
    change = adjudicate_fact(fact, {}, {})
    assert change["disposition"] == CLEAR_UNCORROBORATED
    assert change["match_rule"] == "no_reference"
    record = new_fact_record(change)
    assert record["verification_state"] == "openfigi_asserted"
    assert "contested" not in record["flags"]
    assert "corroboration:uncorroborated" in record["flags"]
    assert "form25_reference_unusable" in record["flags"]


def test_adjudicate_fact_keeps_genuine_conflict() -> None:
    fact = _fact(
        "AAA#001", "ATLANTIC COAST ACQ -CW23", ["contested", "corroboration:sec_name_conflict"]
    )
    change = adjudicate_fact(fact, {}, {"AAA#001": "Abpro Holdings, Inc."})
    assert change["disposition"] == KEEP_CONTESTED
    assert new_fact_record(change) == fact


def test_best_facts_by_era_prefers_higher_tier() -> None:
    down = _fact("AAA#001", "OLD", ["contested"])
    up = _fact("AAA#001", "NEW", [], state="verified")
    best = best_facts_by_era([down, up])
    assert best["AAA#001"]["issuer"] == "NEW"


def test_write_changes_replaces_only_affected_records(tmp_path) -> None:
    kept = _fact("AAA#001", "ALPHA CORP", ["contested", "corroboration:sec_name_conflict"])
    untouched = _fact("BBB#001", "BETA CORP", [])
    path = tmp_path / "identity_facts.jsonl"
    path.write_text("\n".join(json.dumps(f) for f in (kept, untouched)) + "\n")
    change = adjudicate_fact(kept, {}, {"AAA#001": "Alpha Corp"})
    assert write_changes(tmp_path, [kept, untouched], [change]) == 1
    records = [json.loads(line) for line in path.read_text().splitlines()]
    by_era = {r["symbol_era_id"]: r for r in records}
    assert by_era["AAA#001"]["verification_state"] == "corroborated"
    assert by_era["BBB#001"] == untouched


def test_run_adjudication_end_to_end(tmp_path) -> None:
    fact_root = tmp_path / "resolution"
    fact_root.mkdir()
    facts = [
        _fact("AAA#001", "ALPHA CORP", ["contested", "corroboration:sec_name_conflict"]),
        _fact(
            "BBB#001",
            "AA MISSION ACQUISITION COR-A",
            ["contested", "corroboration:form25_conflict"],
        ),
        _fact(
            "CCC#001", "ATLANTIC COAST ACQ -CW23", ["contested", "corroboration:sec_name_conflict"]
        ),
    ]
    (fact_root / "identity_facts.jsonl").write_text("\n".join(json.dumps(f) for f in facts) + "\n")
    matches = pl.DataFrame(
        {
            "symbol_era_id": ["BBB#001"],
            "source": ["sec_form25"],
            "catalog_name": ["Class A Common Stock"],
            "catalog_issuer": ["AA Mission Acquisition Corp"],
        }
    )
    matches_path = tmp_path / "matches.parquet"
    matches.write_parquet(matches_path)
    sec = pl.DataFrame(
        {
            "symbol_era_id": ["AAA#001", "CCC#001"],
            "sec_name": ["Alpha Corp", "Abpro Holdings, Inc."],
        }
    )
    sec_path = tmp_path / "sec.parquet"
    sec.write_parquet(sec_path)
    queue = pl.DataFrame(
        {"symbol_era_id": ["AAA#001", "BBB#001", "CCC#001"], "trade_rows": [100, 50, 25]}
    )
    queue_path = tmp_path / "queue.parquet"
    queue.write_parquet(queue_path)
    output_root = tmp_path / "out"
    config = AdjudicationConfig(
        fact_root=fact_root,
        matches_path=matches_path,
        sec_eras_path=sec_path,
        queue_path=queue_path,
        output_root=output_root,
        apply=True,
    )
    summary = run_adjudication(config)
    assert summary["contested_best_facts"] == 3
    # BBB#001's Form 25 reference is now a usable issuer ("AA Mission Acquisition Corp")
    # and agrees with the issuer, so it corroborates too.
    assert summary["dispositions"][CORROBORATE] == {"eras": 2, "trade_rows": 150}
    assert summary["dispositions"][KEEP_CONTESTED] == {"eras": 1, "trade_rows": 25}
    assert summary["applied"] is True
    assert summary["facts_written"] == 2
    assert (output_root / "adjudication_rows.csv").exists()
    assert (output_root / "adjudication_report.md").exists()
    post = summary["post_apply"]
    assert post["usable_default_eras"] == 2
    assert post["usable_default_trade_rows"] == 150
