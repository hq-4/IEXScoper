from __future__ import annotations

import polars as pl

from utils.build_lane_instrument_seeds import build_seeds


def test_build_seeds_maps_lane_buckets(tmp_path) -> None:
    candidates = pl.DataFrame(
        {
            "symbol_era_id": ["TVIX#001", "ACHL#001", "ACGLP#001", "CCIV+#001"],
            "symbol": ["tvix", "ACHL", "ACGLP", "CCIV+"],
            "instrument_type": ["etn", "adr", "preferred_depositary", "spac_warrant"],
        }
    )
    rows = pl.DataFrame(
        {
            "symbol_era_id": ["TVIX#001", "ACHL#001"],
            "instrument_reason": ["VelocityShares ETN", "Achilles ADS"],
        }
    )
    candidates_path = tmp_path / "candidates.csv"
    rows_path = tmp_path / "rows.csv"
    candidates.write_csv(candidates_path)
    rows.write_csv(rows_path)
    seeds = build_seeds(candidates_path, rows_path)
    by_era = {row["symbol_era_id"]: row for row in seeds.to_dicts()}
    assert by_era["TVIX#001"]["symbol"] == "TVIX"
    assert by_era["TVIX#001"]["seed_instrument_type"] == "probable_fund_or_trust"
    assert by_era["TVIX#001"]["instrument_reason"] == "VelocityShares ETN"
    assert by_era["ACHL#001"]["seed_instrument_type"] == ""
    assert by_era["ACGLP#001"]["seed_instrument_type"] == "probable_preferred"
    assert by_era["CCIV+#001"]["seed_instrument_type"] == "probable_warrant"
