"""Build curated instrument-lane classification seeds from the Dec 2026 lane curation CSVs.

The 116 routed instrument-lane rows carry NasdaqTrader security descriptions (ETN/ETF/CEF,
depositary preferred, SPAC warrant/unit, ADR, ...). Their lane bucket is derived by
`utils.instrument_lane_resolution.classify_lane_instrument`. This script converts the lane
bucket into the queue classifier's type vocabulary so `build_dead_ticker_review_queue.py` can
classify lane eras whose OpenFIGI identity fact is missing (TVIX, SPLG, UGAZ, GIM, ...)
instead of letting the symbol regex call them operating companies.

Output: `data/instrument_lane/lane_instrument_seeds.csv`
(`symbol_era_id`, `symbol`, `lane_instrument`, `seed_instrument_type`, `instrument_reason`).
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import polars as pl

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.instrument_classifier import lane_instrument_type

DEFAULT_CANDIDATES_PATH = Path(
    "reports/dead-ticker-review/instrument-lane-curation/instrument_lane_resolution_candidates.csv"
)
DEFAULT_ROWS_PATH = Path(
    "reports/dead-ticker-review/instrument-lane-curation/instrument_lane_rows.csv"
)
DEFAULT_OUTPUT_PATH = Path("data/instrument_lane/lane_instrument_seeds.csv")
OUTPUT_COLUMNS = [
    "symbol_era_id",
    "symbol",
    "lane_instrument",
    "seed_instrument_type",
    "instrument_reason",
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidates-path", default=str(DEFAULT_CANDIDATES_PATH))
    parser.add_argument("--rows-path", default=str(DEFAULT_ROWS_PATH))
    parser.add_argument("--output-path", default=str(DEFAULT_OUTPUT_PATH))
    args = parser.parse_args()
    seeds = build_seeds(Path(args.candidates_path), Path(args.rows_path))
    output_path = Path(args.output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    seeds.write_csv(output_path)
    print(f"wrote {seeds.height} lane instrument seeds to {output_path}")
    return 0


def build_seeds(candidates_path: Path, rows_path: Path) -> pl.DataFrame:
    candidates = pl.read_csv(candidates_path, infer_schema_length=0)
    require_columns(candidates, ["symbol_era_id", "symbol", "instrument_type"])
    reasons: dict[str, str] = {}
    if rows_path.exists():
        rows = pl.read_csv(rows_path, infer_schema_length=0)
        if {"symbol_era_id", "instrument_reason"} <= set(rows.columns):
            reasons = {
                str(row["symbol_era_id"]): str(row["instrument_reason"] or "")
                for row in rows.iter_rows(named=True)
            }
    records: list[dict[str, Any]] = []
    for row in candidates.iter_rows(named=True):
        lane = str(row["instrument_type"] or "")
        records.append(
            {
                "symbol_era_id": row["symbol_era_id"],
                "symbol": str(row["symbol"] or "").upper(),
                "lane_instrument": lane,
                "seed_instrument_type": lane_instrument_type(lane),
                "instrument_reason": reasons.get(row["symbol_era_id"], ""),
            }
        )
    seeds = pl.DataFrame(records, schema={column: pl.String for column in OUTPUT_COLUMNS})
    duplicates = seeds.group_by("symbol_era_id").len().filter(pl.col("len") > 1)
    if duplicates.height:
        raise ValueError(
            f"duplicate lane seed symbol_era_id values: {duplicates['symbol_era_id'].to_list()}"
        )
    return seeds.sort(["symbol_era_id"])


def require_columns(frame: pl.DataFrame, columns: list[str]) -> None:
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError(f"lane candidates missing required columns: {missing}")


if __name__ == "__main__":
    raise SystemExit(main())
