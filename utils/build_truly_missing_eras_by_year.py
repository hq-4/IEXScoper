"""Year-by-year breakdown of ticker eras with no usable canonical identity.

Answers "how much manual-resolution work is left, and in which years" directly from
the refreshed `dead_ticker_review_queue.parquet` (which now carries the OpenFIGI-tiered
canonical identity columns via `utils/canonical_identity_join.py`). An era counts as
"truly missing" when `canonical_identity_usable_default` is not `True` — i.e. no
verified/corroborated fact and no non-contested openfigi_asserted fact either, so it is
not just legacy-CSV-unresolved but has zero usable identity evidence anywhere in the
canonical store. [CDiP][KBT]
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.framework.logging import get_logger, setup_logging
from utils.dead_ticker_review_schema import DEFAULT_OUTPUT_ROOT

DEFAULT_REVIEW_QUEUE_PATH = DEFAULT_OUTPUT_ROOT / "dead_ticker_review_queue.parquet"
DEFAULT_IEX_SUMMARY_PATH = Path("reports/iex-entity-enrichment/summary.json")
DETAIL_COLUMNS = [
    "first_year",
    "research_route",
    "symbol",
    "symbol_era_id",
    "source_classification",
    "instrument_type",
    "recommended_evidence",
    "trade_rows",
    "first_day",
    "last_day",
]


@dataclass(frozen=True)
class TrulyMissingConfig:
    review_queue_path: Path
    output_root: Path
    iex_summary_path: Path | None = None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--review-queue-path", default=str(DEFAULT_REVIEW_QUEUE_PATH))
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    parser.add_argument("--iex-summary-path", default=str(DEFAULT_IEX_SUMMARY_PATH))
    args = parser.parse_args()
    config = TrulyMissingConfig(
        review_queue_path=Path(args.review_queue_path),
        output_root=Path(args.output_root),
        iex_summary_path=Path(args.iex_summary_path),
    )
    setup_logging(str(config.output_root / "truly_missing_eras_by_year.jsonl"))
    result = build_truly_missing_by_year(config)
    get_logger(__name__).info(
        "truly missing eras by year complete",
        extra={"event": "truly_missing_eras_by_year_complete", "detail": result["summary"]},
    )
    return 0


def build_truly_missing_by_year(config: TrulyMissingConfig) -> dict[str, Any]:
    if not config.review_queue_path.exists():
        raise FileNotFoundError(f"review queue does not exist: {config.review_queue_path}")
    config.output_root.mkdir(parents=True, exist_ok=True)
    queue = pl.read_parquet(config.review_queue_path)
    if "canonical_identity_usable_default" not in queue.columns:
        raise ValueError(
            "review queue is missing canonical_identity_usable_default; "
            "rerun utils/build_dead_ticker_review_queue.py first"
        )
    missing = queue.filter(
        ~pl.col("canonical_identity_usable_default").fill_null(False)
    ).with_columns(pl.col("first_day").str.slice(0, 4).alias("first_year"))
    by_year = year_summary(missing)
    clusters = cluster_summary(missing)
    iex_coverage = iex_coverage_summary(missing)
    iex_snapshot_meta = load_iex_snapshot_meta(config.iex_summary_path)
    summary = build_summary(missing, by_year, clusters, iex_coverage, iex_snapshot_meta)
    write_outputs(config.output_root, missing, by_year, clusters, summary)
    return {"summary": summary, "by_year": by_year.to_dicts(), "clusters": clusters.to_dicts()}


def iex_coverage_summary(missing: pl.DataFrame) -> dict[str, Any]:
    """Summarize IEX entity-snapshot availability among truly missing eras.

    IEX snapshots are listing evidence, not historical identity proof; these counts
    show how many missing eras can at least be tied to an observed IEX entity row.
    """
    if "iex_entity_confidence" not in missing.columns:
        return {"available": False}
    confidence = missing["iex_entity_confidence"].fill_null("")
    unmatched_label = "iex_snapshot_unmatched"
    counts = {
        row["iex_entity_confidence"]: row["len"]
        for row in missing.group_by("iex_entity_confidence").len().to_dicts()
    }
    unmatched = int(counts.get(unmatched_label, 0))
    matched = missing.height - unmatched
    result: dict[str, Any] = {
        "available": True,
        "eras_with_iex_entity_evidence": matched,
        "eras_without_iex_entity_evidence": unmatched,
        "share_with_iex_entity_evidence": round(matched / missing.height, 6)
        if missing.height
        else 0.0,
        "by_iex_entity_confidence": dict(sorted(counts.items())),
        "depends_on_confidence_column": str(confidence.dtype),
    }
    if "iex_seen_in_latest" in missing.columns:
        result["eras_seen_in_latest_snapshot"] = int(
            missing["iex_seen_in_latest"].fill_null(False).sum()
        )
    return result


def load_iex_snapshot_meta(path: Path | None) -> dict[str, Any] | None:
    if path is None or not path.exists():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    return {
        "report_path": str(path),
        "first_snapshot": data.get("first_snapshot"),
        "last_snapshot": data.get("last_snapshot"),
        "valid_snapshot_count": data.get("valid_snapshot_count"),
        "invalid_snapshot_count": data.get("invalid_snapshot_count"),
        "entity_symbol_count": data.get("entity_symbol_count"),
        "snapshot_row_count": data.get("snapshot_row_count"),
    }


def year_summary(missing: pl.DataFrame) -> pl.DataFrame:
    return (
        missing.group_by("first_year")
        .agg(
            pl.len().alias("eras"),
            pl.col("trade_rows").sum().alias("trade_rows"),
            (pl.col("instrument_type") == "probable_operating_company")
            .sum()
            .alias("probable_operating_company"),
            (pl.col("source_classification") == "delisted_or_acquired_candidate")
            .sum()
            .alias("delisted_or_acquired"),
        )
        .sort("first_year")
    )


def cluster_summary(missing: pl.DataFrame) -> pl.DataFrame:
    """Year x research_route breakdown. `research_route` is the same field the review
    queue already uses to point manual/SEC research at the right evidence type
    (operating-company SEC/event, fund/trust closure, preferred redemption, warrant/
    unit/right action, share-class action, or manual syntax review), so clustering on
    it groups eras by what kind of research the next step actually is. [CDiP]"""
    return (
        missing.group_by(["first_year", "research_route"])
        .agg(pl.len().alias("eras"), pl.col("trade_rows").sum().alias("trade_rows"))
        .sort(["first_year", "trade_rows"], descending=[False, True])
    )


def build_summary(
    missing: pl.DataFrame,
    by_year: pl.DataFrame,
    clusters: pl.DataFrame,
    iex_coverage: dict[str, Any] | None = None,
    iex_snapshot_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    floor_day = missing["first_day"].min()
    at_floor = missing.filter(pl.col("first_day") == floor_day).height
    route_totals = (
        missing.group_by("research_route")
        .agg(pl.len().alias("eras"), pl.col("trade_rows").sum().alias("trade_rows"))
        .sort("trade_rows", descending=True)
    )
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "method": "eras with no usable canonical identity fact, grouped by first_day year "
        "and by research_route cluster",
        "total_truly_missing_eras": missing.height,
        "total_trade_rows": int(missing["trade_rows"].sum() or 0),
        "years": by_year.to_dicts(),
        "research_route_totals": route_totals.to_dicts(),
        "clusters": clusters.to_dicts(),
        "iex_snapshot_availability": iex_coverage or {"available": False},
        "iex_snapshot_metadata": iex_snapshot_meta,
        "caveats": [
            "'truly missing' means canonical_identity_usable_default is not True: no "
            "verified/corroborated fact and no non-contested openfigi_asserted fact.",
            f"first_year is left-censored at the TOPS capture floor ({floor_day}); "
            f"{at_floor} of {missing.height} rows share that exact first_day, so the "
            "earliest year bucket overcounts true launches and undercounts tickers that "
            "were already trading before data collection began.",
            "IEX entity snapshots are current/listing evidence only; a snapshot match "
            "does not prove historical issuer identity, and local snapshots cover only "
            "a partial 2026 window.",
            "instrument_type/source_classification are first-pass heuristics, not proof.",
        ],
    }


def write_outputs(
    root: Path,
    missing: pl.DataFrame,
    by_year: pl.DataFrame,
    clusters: pl.DataFrame,
    summary: dict[str, Any],
) -> None:
    detail = missing.select(DETAIL_COLUMNS).sort(
        ["first_year", "research_route", "trade_rows"], descending=[False, False, True]
    )
    detail.write_csv(root / "truly_missing_eras_by_year.csv")
    clusters.write_csv(root / "truly_missing_eras_clusters.csv")
    (root / "truly_missing_eras_by_year_summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    write_markdown(root / "truly_missing_eras_by_year_report.md", detail, summary)


def write_markdown(path: Path, detail: pl.DataFrame, summary: dict[str, Any]) -> None:
    lines = [
        "# Truly Missing Ticker Eras, By Year",
        "",
        f"- Total eras with no usable canonical identity: `{summary['total_truly_missing_eras']}`",
        f"- Total trade rows: `{summary['total_trade_rows']}`",
        "",
        "## By Year",
        "",
        "| Year | Eras | Trade Rows | Probable Operating Co. | Delisted/Acquired |",
        "|---|---:|---:|---:|---:|",
    ]
    for row in summary["years"]:
        lines.append(
            "| {first_year} | {eras} | {trade_rows} | {probable_operating_company} | "
            "{delisted_or_acquired} |".format(**row)
        )
    lines.extend(["", "## By Research-Route Cluster (all years)", ""])
    lines.extend(["| Route | Eras | Trade Rows |", "|---|---:|---:|"])
    for row in summary["research_route_totals"]:
        lines.append("| {research_route} | {eras} | {trade_rows} |".format(**row))
    lines.extend(["", "## Year x Route Clusters", ""])
    lines.extend(["| Year | Route | Eras | Trade Rows |", "|---|---|---:|---:|"])
    for row in summary["clusters"]:
        lines.append("| {first_year} | {research_route} | {eras} | {trade_rows} |".format(**row))
    lines.extend(["", "## Top 10 By Year x Route (highest trade_rows)", ""])
    for row in summary["clusters"]:
        year, route = row["first_year"], row["research_route"]
        cluster_rows = detail.filter(
            (pl.col("first_year") == year) & (pl.col("research_route") == route)
        ).head(10)
        if cluster_rows.height == 0:
            continue
        lines.extend(
            [
                f"### {year} — {route}",
                "",
                "| Symbol | Era | Type | Trade Rows | First | Last |",
                "|---|---|---|---:|---|---|",
            ]
        )
        for detail_row in cluster_rows.to_dicts():
            lines.append(
                "| {symbol} | {symbol_era_id} | {instrument_type} | {trade_rows} | "
                "{first_day} | {last_day} |".format(**detail_row)
            )
        lines.append("")
    lines.extend(["", "## IEX Snapshot Availability", ""])
    iex_cov = summary.get("iex_snapshot_availability") or {}
    if iex_cov.get("available"):
        meta = summary.get("iex_snapshot_metadata") or {}
        if meta:
            lines.append(
                "- Snapshot corpus: `{first}` to `{last}`; valid `{valid}` / invalid `{invalid}`; "
                "`{entities}` entity symbols over `{rows}` snapshot rows".format(
                    first=meta.get("first_snapshot"),
                    last=meta.get("last_snapshot"),
                    valid=meta.get("valid_snapshot_count"),
                    invalid=meta.get("invalid_snapshot_count"),
                    entities=meta.get("entity_symbol_count"),
                    rows=meta.get("snapshot_row_count"),
                )
            )
        lines.append(
            "- Truly missing eras with an IEX entity match: `{matched}` / `{total}` "
            "({share:.1%})".format(
                matched=iex_cov.get("eras_with_iex_entity_evidence"),
                total=summary["total_truly_missing_eras"],
                share=float(iex_cov.get("share_with_iex_entity_evidence", 0.0)),
            )
        )
        lines.append(
            "- Truly missing eras without an IEX entity match: `{unmatched}`".format(
                unmatched=iex_cov.get("eras_without_iex_entity_evidence")
            )
        )
        if "eras_seen_in_latest_snapshot" in iex_cov:
            lines.append(
                "- Matched eras still present in the latest snapshot: `{}`".format(
                    iex_cov["eras_seen_in_latest_snapshot"]
                )
            )
        lines.extend(["", "| IEX Entity Confidence | Eras |", "|---|---:|"])
        for key, value in (iex_cov.get("by_iex_entity_confidence") or {}).items():
            lines.append(f"| {key} | {value} |")
    else:
        lines.append("- IEX entity confidence columns were not available in the review queue.")
    lines.extend(["", "## Caveats", ""])
    lines.extend(f"- {item}" for item in summary["caveats"])
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
