"""Augment curated name-evidence rows with fresh NasdaqTrader Wayback snapshots.

The three curated *_name_evidence_enriched.csv files were built from an earlier,
partial Wayback snapshot cache. This refresher rescans a directory of
``YYYYMMDDHHMMSS_(nasdaqlisted|otherlisted).txt`` captures with
``utils.nasdaq_symdir.match_symbol_era`` and fills rows that lacked an in-era
directory snapshot (``confidence`` of ``web_lead`` / ``directory_near_era`` and
``in_era_snapshot_count == 0``) when the expanded capture cache now has one.

Rows that already had in-era support keep their curated names and primary URL.
The output is a new CSV (default under
``reports/dead-ticker-review/top750-completion/name-curation-refresh/``) that can
be passed to ``utils/import_name_curation_identity_facts.py --evidence-path``.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.import_name_curation_identity_facts import names_match
from utils.nasdaq_symdir import (
    SnapshotHit,
    clean_name,
    discover_snapshots,
    match_symbol_era,
)

DEFAULT_EVIDENCE_PATHS = (
    Path("reports/dead-ticker-review/top250-curation/top250_name_evidence_enriched.csv"),
    Path("reports/dead-ticker-review/ranks251-500-curation/ranks251-500_name_evidence_enriched.csv"),
    Path("reports/dead-ticker-review/ranks501-750-curation/ranks501-750_name_evidence_enriched.csv"),
)
DEFAULT_SNAPSHOT_ROOT = Path.home() / ".hermes/cache/scratch/symdir_snapshots"
DEFAULT_OUTPUT_ROOT = Path("reports/dead-ticker-review/top750-completion/name-curation-refresh")
SOURCE_URLS = {
    "nasdaqlisted": "http://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
    "otherlisted": "http://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-path", action="append", dest="evidence_paths")
    parser.add_argument("--snapshot-root", default=str(DEFAULT_SNAPSHOT_ROOT))
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    args = parser.parse_args()
    paths = tuple(Path(p) for p in (args.evidence_paths or DEFAULT_EVIDENCE_PATHS))
    summary = refresh(paths, Path(args.snapshot_root), Path(args.output_root))
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def refresh(paths: tuple[Path, ...], snapshot_root: Path, output_root: Path) -> dict[str, Any]:
    output_root.mkdir(parents=True, exist_ok=True)
    frames = []
    for path in paths:
        batch = path.name.replace("_name_evidence_enriched.csv", "")
        frames.append(
            pl.read_csv(path, infer_schema_length=0).with_columns(pl.lit(batch).alias("curation_batch"))
        )
    evidence = pl.concat(frames, how="diagonal_relaxed").unique(
        subset=["symbol_era_id"], keep="first", maintain_order=True
    )
    snapshots = discover_snapshots(snapshot_root)
    rows: list[dict[str, Any]] = []
    filled: list[dict[str, Any]] = []
    still_missing: list[dict[str, Any]] = []
    updated_count_only = 0
    for row in evidence.iter_rows(named=True):
        old_count = _int(row.get("in_era_snapshot_count"))
        old_confidence = str(row.get("confidence") or "")
        first_day = str(row.get("first_day") or "")
        last_day = str(row.get("last_day") or "")
        in_era, near_era = match_symbol_era(
            str(row.get("symbol") or ""),
            _iso_date(first_day),
            _iso_date(last_day),
            snapshots,
        )
        if old_count > 0:
            if len(in_era) > old_count:
                row["in_era_snapshot_count"] = str(len(in_era))
                updated_count_only += 1
            rows.append(row)
            continue
        if not in_era:
            still_missing.append(
                {
                    "symbol_era_id": row.get("symbol_era_id"),
                    "symbol": row.get("symbol"),
                    "trade_rows": _int(row.get("trade_rows")),
                    "confidence": row.get("confidence"),
                    "near_snapshot_count": len(near_era),
                }
            )
            rows.append(row)
            continue
        raw_names = _unique([hit.raw_name for hit in in_era])
        cleaned_names = _unique([clean_name(name) for name in raw_names])
        primary = _pick_primary_hit(in_era, cleaned_names, str(row.get("resolved_issuer_name") or ""))
        row["directory_raw_names"] = " | ".join(raw_names)
        row["directory_cleaned_names"] = " | ".join(cleaned_names)
        row["in_era_snapshot_count"] = str(len(in_era))
        row["near_snapshot_count"] = str(len(near_era))
        row["snapshot_first_date"] = min(hit.date for hit in in_era)
        row["snapshot_last_date"] = max(hit.date for hit in in_era)
        row["snapshot_exchange"] = primary.exchange
        row["evidence_primary_url"] = _snapshot_url(primary)
        row["evidence_source"] = "nasdaqtrader_directory_wayback_snapshot"
        row["confidence"] = (
            "directory_renamed" if len(cleaned_names) > 1 else "directory_single_name"
        )
        row["review_flag"] = "directory_snapshot_refreshed"
        row["notes"] = _append_note(
            row.get("notes"),
            f"symdir refresh added {len(in_era)} in-era snapshots (primary {primary.date})",
        )
        rows.append(row)
        filled.append(
            {
                "symbol_era_id": row.get("symbol_era_id"),
                "symbol": row.get("symbol"),
                "trade_rows": _int(row.get("trade_rows")),
                "old_confidence": old_confidence,
                "confidence": row["confidence"],
                "in_era_snapshot_count": len(in_era),
                "primary_date": primary.date,
                "primary_url": row["evidence_primary_url"],
                "raw_names": row["directory_raw_names"],
            }
        )
    output_path = output_root / "name_evidence_refreshed.csv"
    pl.DataFrame(rows, infer_schema_length=None).write_csv(output_path)
    pl.DataFrame(filled).write_csv(output_root / "refreshed_rows.csv")
    pl.DataFrame(still_missing).write_csv(output_root / "still_without_in_era_snapshot.csv")
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "snapshot_root": str(snapshot_root),
        "snapshots": len(snapshots),
        "snapshots_by_directory": dict(sorted(Counter(s.which for s in snapshots).items())),
        "evidence_rows": len(rows),
        "filled_new_in_era": len(filled),
        "filled_trade_rows": sum(item["trade_rows"] for item in filled),
        "filled_ids": [item["symbol_era_id"] for item in filled],
        "updated_count_only": updated_count_only,
        "still_without_in_era": len(still_missing),
        "still_without_in_era_ids": [item["symbol_era_id"] for item in still_missing],
        "output_path": str(output_path),
    }
    (output_root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True))
    return summary


def _pick_primary_hit(
    in_era: list[SnapshotHit], cleaned_names: list[str], issuer: str
) -> SnapshotHit:
    ordered = sorted(in_era, key=lambda hit: hit.ts)
    if issuer:
        for hit in reversed(ordered):
            candidate = clean_name(hit.raw_name)
            matched, _ = names_match(candidate, issuer)
            if matched:
                return hit
    for name in cleaned_names:
        matched_hit = next((hit for hit in reversed(ordered) if clean_name(hit.raw_name) == name), None)
        if matched_hit is not None:
            return matched_hit
    return ordered[-1]


def _snapshot_url(hit: SnapshotHit) -> str:
    return f"https://web.archive.org/web/{hit.ts}/{SOURCE_URLS.get(hit.which, SOURCE_URLS['nasdaqlisted'])}"


def _iso_date(value: str) -> str:
    compact = re_compact_date(value)
    return f"{compact[:4]}-{compact[4:6]}-{compact[6:8]}"


def re_compact_date(value: str) -> str:
    text = value.strip().replace("-", "")
    if len(text) != 8 or not text.isdigit():
        raise ValueError(f"Unrecognized date: {value!r}")
    return text


def _unique(values: list[str]) -> list[str]:
    return list(dict.fromkeys(value for value in values if value))


def _int(value: Any) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _append_note(existing: Any, note: str) -> str:
    base = "" if existing is None else str(existing).strip()
    if not base or base.lower() == "none":
        return note
    return f"{base}; {note}"


if __name__ == "__main__":
    raise SystemExit(main())
