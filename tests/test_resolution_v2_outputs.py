from __future__ import annotations

import json

import pytest

from utils.resolution_v2_outputs import snapshot_cohort


def _rows() -> list[dict[str, str]]:
    return [
        {
            "symbol": "BBB",
            "symbol_era_id": "BBB#001",
            "first_day": "20161212",
            "last_day": "20200101",
            "trade_rows": "20",
            "source_classification": "delisted_or_acquired_candidate",
            "instrument_type": "probable_operating_company",
        },
        {
            "symbol": "AAA",
            "symbol_era_id": "AAA#001",
            "first_day": "20161212",
            "last_day": "20200101",
            "trade_rows": "10",
            "source_classification": "delisted_or_acquired_candidate",
            "instrument_type": "probable_operating_company",
        },
    ]


def test_snapshot_cohort_is_independent_of_input_order(tmp_path) -> None:
    digest, created = snapshot_cohort(tmp_path, _rows())
    assert created is True
    manifest = json.loads((tmp_path / "cohort_manifest.json").read_text(encoding="utf-8"))
    assert manifest == {"sha256": digest, "row_count": 2}
    cohort_lines = (tmp_path / "review_cohort.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["symbol_era_id"] for line in cohort_lines] == ["AAA#001", "BBB#001"]

    reordered, created_again = snapshot_cohort(tmp_path, list(reversed(_rows())))
    assert created_again is False
    assert reordered == digest


def test_snapshot_cohort_rejects_population_change(tmp_path) -> None:
    snapshot_cohort(tmp_path, _rows())
    changed = _rows()[:1]
    with pytest.raises(ValueError, match="review population changed"):
        snapshot_cohort(tmp_path, changed)
