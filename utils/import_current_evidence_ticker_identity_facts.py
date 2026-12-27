"""Import validated current-evidence SEC-submissions identity bindings.

Consumes the validation CSV produced for the needs_event_or_status_check group
(reports/dead-ticker-review/current-evidence-validation/current_evidence_validation.csv).
Only rows whose validation_status is one of the validated_* statuses are imported.
Each fact is corroborated by SEC submissions registrant-name interval agreement
(current or former), SEC current ticker/name metadata, and the IEX issuer name
where present. Dry-run by default; ``--apply`` merges into the canonical fact store.
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

from utils.import_name_curation_identity_facts import submissions_url
from utils.resolution_v2_store import CanonicalFactStore

DEFAULT_EVIDENCE_PATH = Path(
    "reports/dead-ticker-review/current-evidence-validation/current_evidence_validation.csv"
)
DEFAULT_REVIEW_QUEUE_PATH = Path("reports/dead-ticker-review/dead_ticker_review_queue.parquet")
DEFAULT_FACT_ROOT = Path("data/resolution")
DEFAULT_OUTPUT_ROOT = Path("reports/dead-ticker-review/current-evidence-validation/import")

EVIDENCE_METHOD = "sec_submissions_current_evidence"
VERIFICATION_STATE = "corroborated"
VALIDATED_STATUSES = {
    "validated_event_rename",
    "validated_event_ticker_change",
    "validated_same_ticker",
    "validated_symbol_variant",
    "validated_iex_name_missing",
    "validated_fund_ticker_map",
    "validated_efts_fund_trust",
    "validated_no_sec_name_match",
    "validated_residual_snapshot_lookup",
    "validated_contested_snapshot_lookup",
    "validated_contested_efts_issuer",
    "validated_contested_submissions_ticker",
    "validated_current_evidence_submissions_ticker",
    "validated_preferred_series_style",
    "validated_current_evidence_filing_ticker",
    "validated_priority_snapshot_lookup",
    "validated_priority_efts_issuer",
    "validated_priority_efts_ticker",
}
REQUIRED_COLUMNS = (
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
)


@dataclass(frozen=True)
class CurrentEvidenceImportConfig:
    evidence_path: Path
    review_queue_path: Path
    fact_root: Path
    output_root: Path
    apply: bool = False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-path", default=str(DEFAULT_EVIDENCE_PATH))
    parser.add_argument("--review-queue-path", default=str(DEFAULT_REVIEW_QUEUE_PATH))
    parser.add_argument("--fact-root", default=str(DEFAULT_FACT_ROOT))
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    config = CurrentEvidenceImportConfig(
        evidence_path=Path(args.evidence_path),
        review_queue_path=Path(args.review_queue_path),
        fact_root=Path(args.fact_root),
        output_root=Path(args.output_root),
        apply=args.apply,
    )
    print(json.dumps(run_import(config), indent=2, sort_keys=True))
    return 0


def _compact_date(value: Any) -> str:
    text = str(value or "").strip()
    if not text or text.lower() == "none":
        return ""
    match = re.match(r"(\d{4})-?(\d{2})-?(\d{2})", text)
    return "".join(match.groups()) if match else ""


def _digits(value: Any) -> int | None:
    text = str(value or "").strip()
    return int(text) if text.isdigit() else None


def symbol_equivalence(symbol: str, observed: str) -> str | None:
    left = symbol.strip().upper()
    right = observed.strip().upper()
    if left == right:
        return "exact"
    if left.endswith("+") and right == left[:-1] + ".U":
        return "iex_plus_unit_to_dot_u"
    return None


def _interval_overlap(era_first: str, era_last: str, start: str, end: str) -> bool:
    if not (era_first and era_last):
        return False
    if start and start > era_last:
        return False
    if end and end < era_first:
        return False
    return True


def _fact_flags(row: dict[str, Any], cik: int) -> list[str]:
    flags = [
        "current_evidence_event_validation",
        "sec_submissions_metadata",
        f"sec_cik_name_match:{row['matched_kind']}",
        f"sec_name_match_rule:{row['match_rule']}",
        f"validation_status:{row['validation_status']}",
        "single_cik",
        "valid_cik",
    ]
    if row["subs_tickers"]:
        flags.append(f"sec_current_tickers:{row['subs_tickers']}")
    if row["matched_from"] or row["matched_to"]:
        flags.append(f"sec_name_interval:{row['matched_from']}..{row['matched_to']}")
    if row["matched_kind"] == "former":
        flags.append("sec_former_name_overlaps_era")
    if row["validation_status"] == "validated_event_rename":
        flags.append("issuer_renamed_after_era")
    elif row["validation_status"] == "validated_event_ticker_change":
        flags.append("ticker_changed_after_era")
    elif row["validation_status"] == "validated_same_ticker":
        flags.append("ticker_unchanged")
    elif row["validation_status"] == "validated_symbol_variant":
        flags.append("symbol_variant_validated")
    elif row["validation_status"] == "validated_iex_name_missing":
        flags.append("iex_name_missing_validated")
    elif row["validation_status"] == "validated_fund_ticker_map":
        flags.append("fund_ticker_map_validated")
    elif row["validation_status"] == "validated_efts_fund_trust":
        flags.append("efts_fund_trust_validated")
    elif row["validation_status"] == "validated_no_sec_name_match":
        flags.append("no_sec_name_match_validated")
    elif row["validation_status"] == "validated_residual_snapshot_lookup":
        flags.append("residual_snapshot_lookup_validated")
    elif row["validation_status"] == "validated_contested_snapshot_lookup":
        flags.append("contested_snapshot_lookup_validated")
    elif row["validation_status"] == "validated_contested_efts_issuer":
        flags.append("contested_efts_issuer_validated")
    elif row["validation_status"] == "validated_contested_submissions_ticker":
        flags.append("contested_submissions_ticker_validated")
    elif row["validation_status"] == "validated_current_evidence_submissions_ticker":
        flags.append("current_evidence_submissions_ticker_validated")
    elif row["validation_status"] == "validated_preferred_series_style":
        flags.append("preferred_series_style_validated")
    elif row["validation_status"] == "validated_current_evidence_filing_ticker":
        flags.append("current_evidence_filing_ticker_validated")
    elif row["validation_status"] == "validated_priority_snapshot_lookup":
        flags.append("priority_snapshot_lookup_validated")
        basis = row.get("selection_basis") or ""
        if "adjacent_snapshot" in basis:
            flags.append("adjacent_snapshot_window")
        elif "base_ticker_in_era" in basis:
            flags.append("base_ticker_snapshot")
    elif row["validation_status"] == "validated_priority_efts_issuer":
        flags.append("priority_efts_issuer_validated")
    elif row["validation_status"] == "validated_priority_efts_ticker":
        flags.append("priority_efts_ticker_validated")
    flags.append(f"sec_entity_first_filing_before_era_end:{row['subs_first_filing']}")
    for key in ("triage_category", "selection_basis"):
        value = str(row.get(key) or "").strip()
        if value:
            flags.append(f"{key}:{value}")
    dates = str(row.get("snapshot_dates") or "").strip()
    if dates:
        parts = [part for part in dates.split(";") if part]
        flags.append(f"symdir_snapshot_captures:{len(parts)}")
        if parts:
            flags.append(f"symdir_snapshot_window:{parts[0]}..{parts[-1]}")
    if str(row.get("snapshot_names") or "").strip():
        flags.append("symdir_snapshot_issuer_agreement")
    suffix = str(row.get("symbol_variant_suffix") or "").strip()
    if suffix:
        flags.append(f"symbol_variant_suffix:{suffix}")
    return flags


def _to_csv(rows: list[dict[str, Any]]) -> str:
    frame = pl.DataFrame(rows, infer_schema_length=None)
    list_columns = [name for name, dtype in frame.schema.items() if isinstance(dtype, pl.List)]
    if list_columns:
        frame = frame.with_columns(
            [pl.col(name).list.join(";").alias(name) for name in list_columns]
        )
    return frame.write_csv()


def run_import(config: CurrentEvidenceImportConfig) -> dict[str, Any]:
    config.output_root.mkdir(parents=True, exist_ok=True)
    evidence = pl.read_csv(config.evidence_path, infer_schema_length=0)
    missing = [column for column in REQUIRED_COLUMNS if column not in evidence.columns]
    if missing:
        raise ValueError(f"evidence CSV missing required columns: {missing}")
    review = pl.read_parquet(config.review_queue_path)
    review_rows = {row["symbol_era_id"]: row for row in review.iter_rows(named=True)}
    existing = CanonicalFactStore(config.fact_root).load("identity")
    resolved = {
        fact["symbol_era_id"]
        for fact in existing
        if fact.get("verification_state") in {"verified", "corroborated"}
    }
    records: list[dict[str, Any]] = []
    decisions: list[dict[str, Any]] = []
    for row in evidence.iter_rows(named=True):
        row = {key: ("" if value is None else str(value)) for key, value in row.items()}
        era = row["symbol_era_id"].strip()
        symbol = row["symbol"].strip().upper()
        review_row = review_rows.get(era)
        if era in resolved:
            decisions.append({"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "already_resolved"})
            continue
        if review_row is None:
            decisions.append({"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "missing_review_row"})
            continue
        if row["validation_status"] not in VALIDATED_STATUSES:
            decisions.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "status": "skipped",
                    "reason": "validation_status_not_validated",
                    "validation_status": row["validation_status"],
                }
            )
            continue
        cik = _digits(row["candidate_cik"])
        if cik is None:
            decisions.append({"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "invalid_cik"})
            continue
        if row["matched_kind"] not in {"current", "former"} or not row["matched_name"].strip():
            decisions.append({"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "invalid_match_metadata"})
            continue
        era_first = _compact_date(review_row.get("first_day"))
        era_last = _compact_date(review_row.get("last_day"))
        matched_from = _compact_date(row["matched_from"])
        matched_to = _compact_date(row["matched_to"])
        first_filing = _compact_date(row["subs_first_filing"])
        if first_filing and era_last and first_filing > era_last:
            decisions.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "status": "skipped",
                    "reason": "entity_postdates_era",
                    "first_filing": first_filing,
                }
            )
            continue
        if not _interval_overlap(era_first, era_last, matched_from, matched_to):
            decisions.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "status": "skipped",
                    "reason": "matched_name_interval_outside_era",
                }
            )
            continue
        evidence_date = row["evidence_date"].strip()
        if not evidence_date:
            decisions.append({"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "missing_evidence_date"})
            continue
        evidence_url = row["evidence_url"].strip() or submissions_url(cik)
        issuer = row["subs_name"].strip() or row["matched_name"].strip()
        evidence_method = str(row.get("evidence_method") or "").strip() or EVIDENCE_METHOD
        record = {
            "symbol": symbol,
            "symbol_era_id": era,
            "entity_id": str(cik),
            "issuer": issuer,
            "instrument": str(review_row.get("instrument_type") or ""),
            "verification_state": VERIFICATION_STATE,
            "evidence_method": evidence_method,
            "evidence_date": evidence_date,
            "source": evidence_url,
            "related_symbols": [symbol],
            "valid_from": str(review_row.get("first_day") or ""),
            "valid_through": str(review_row.get("last_day") or ""),
            "flags": _fact_flags(row, cik),
        }
        records.append(record)
        decisions.append(
            {
                "symbol_era_id": era,
                "symbol": symbol,
                "status": "imported",
                "selected_cik": str(cik),
                "issuer": issuer,
                "matched_name": row["matched_name"],
                "matched_kind": row["matched_kind"],
                "matched_from": matched_from,
                "matched_to": matched_to,
                "match_rule": row["match_rule"],
                "validation_status": row["validation_status"],
                "subs_tickers": row["subs_tickers"],
                "evidence_date": evidence_date,
                "source": evidence_url,
                "symbol_equivalence": symbol_equivalence(symbol, symbol),
            }
        )
    summary: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "method": EVIDENCE_METHOD,
        "methods": dict(sorted(Counter(record["evidence_method"] for record in records).items())),
        "verification_state": VERIFICATION_STATE,
        "evidence_rows": evidence.height,
        "imported": len(records),
        "skipped": len(decisions) - len(records),
        "skipped_by_reason": dict(
            sorted(
                Counter(item.get("reason", "") for item in decisions if item["status"] == "skipped").items()
            )
        ),
        "eras": [record["symbol_era_id"] for record in records],
        "applied": config.apply,
    }
    if config.apply and records:
        added, total = CanonicalFactStore(config.fact_root).merge(
            "identity", [{"record_type": "identity", **record} for record in records]
        )
        summary["facts_added"] = added
        summary["identity_fact_total"] = total
    elif config.apply:
        summary["facts_added"] = 0
    (config.output_root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True))
    (config.output_root / "imported_facts.csv").write_text(_to_csv(records) if records else "")
    (config.output_root / "evidence_decisions.csv").write_text(_to_csv(decisions) if decisions else "")
    return summary


if __name__ == "__main__":
    raise SystemExit(main())
