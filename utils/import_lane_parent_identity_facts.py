"""Import parent-issuer identity facts for curated instrument-lane eras from cached SEC evidence.

Input is the instrument-lane curation candidate table
(`reports/dead-ticker-review/instrument-lane-curation/instrument_lane_resolution_candidates.csv`),
which already resolved a parent CIK and cached SEC submissions metadata for each lane row
(see `utils/build_instrument_lane_resolution.py`). Only rows whose cached submissions metadata
shows a terminal filing (Form 25 / 25-NSE / 15-12* / N-8F) or an event filing near the child's
`last_day`, and whose era is still unresolved canonically, are imported.

Evidence recorded as a `corroborated` identity fact:
- `entity_id` = parent SEC CIK, `issuer` = parent issuer name
- `source` = the SEC submissions metadata URL (no filing document was inspected)
- `evidence_date` = nearest cached filing date
- flags: `instrument_lane_parent_binding`, `sec_cached_submission_metadata`,
  `parent_cik_source:<source>`, `evidence:<evidence_status>`, `filing:<form>:<date>`,
  `single_cik`, `valid_cik`

Dry-run by default; `--apply` appends the facts to the canonical identity store.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.resolution_v2_schema import prepare_fact
from utils.resolution_v2_store import CanonicalFactStore

DEFAULT_CANDIDATES_PATH = Path(
    "reports/dead-ticker-review/instrument-lane-curation/instrument_lane_resolution_candidates.csv"
)
DEFAULT_REVIEW_QUEUE_PATH = Path("reports/dead-ticker-review/dead_ticker_review_queue.parquet")
DEFAULT_FACT_ROOT = Path("data/resolution")
DEFAULT_OUTPUT_ROOT = Path("reports/dead-ticker-review/instrument-lane-curation/parent-import")

EVIDENCE_TERMINAL = "terminal_filing_available"
EVIDENCE_EVENT = "event_filing_available"
IMPORTABLE_EVIDENCE = (EVIDENCE_TERMINAL, EVIDENCE_EVENT)
VERIFICATION_STATE = "corroborated"
EVIDENCE_METHOD = "instrument_lane_parent_sec_metadata"


@dataclass(frozen=True)
class LaneImportConfig:
    candidates_path: Path
    review_queue_path: Path
    fact_root: Path
    output_root: Path
    apply: bool = False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidates-path", default=str(DEFAULT_CANDIDATES_PATH))
    parser.add_argument("--review-queue-path", default=str(DEFAULT_REVIEW_QUEUE_PATH))
    parser.add_argument("--fact-root", default=str(DEFAULT_FACT_ROOT))
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    parser.add_argument("--apply", action="store_true", help="Append facts to canonical store.")
    args = parser.parse_args()
    config = LaneImportConfig(
        candidates_path=Path(args.candidates_path),
        review_queue_path=Path(args.review_queue_path),
        fact_root=Path(args.fact_root),
        output_root=Path(args.output_root),
        apply=args.apply,
    )
    summary = run_import(config)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def run_import(config: LaneImportConfig) -> dict[str, Any]:
    config.output_root.mkdir(parents=True, exist_ok=True)
    candidates = pl.read_csv(config.candidates_path, infer_schema_length=0)
    review = pl.read_parquet(config.review_queue_path)
    review_rows = {row["symbol_era_id"]: row for row in review.iter_rows(named=True)}
    existing_facts = CanonicalFactStore(config.fact_root).load("identity")
    resolved_eras = {
        fact["symbol_era_id"]
        for fact in existing_facts
        if fact.get("verification_state") in {"verified", "corroborated"}
    }
    usable_openfigi_eras = {
        fact["symbol_era_id"]
        for fact in existing_facts
        if fact.get("verification_state") == "openfigi_asserted"
        and "contested" not in (fact.get("flags") or [])
    }

    records: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []
    for row in candidates.iter_rows(named=True):
        era = str(row.get("symbol_era_id") or "")
        evidence_status = str(row.get("evidence_status") or "")
        if evidence_status not in IMPORTABLE_EVIDENCE:
            skipped.append({"symbol_era_id": era, "reason": f"evidence_status:{evidence_status}"})
            continue
        if (
            not str(row.get("parent_cik") or "").strip()
            or not str(row.get("parent_issuer_name") or "").strip()
        ):
            skipped.append({"symbol_era_id": era, "reason": "missing_parent_cik_or_name"})
            continue
        if era in resolved_eras:
            skipped.append({"symbol_era_id": era, "reason": "already_resolved_fact"})
            continue
        if era in usable_openfigi_eras:
            skipped.append({"symbol_era_id": era, "reason": "existing_usable_openfigi_fact"})
            continue
        review_row = review_rows.get(era)
        if review_row is None:
            skipped.append({"symbol_era_id": era, "reason": "missing_review_queue_row"})
            continue
        filing = nearest_filing(row, str(review_row.get("last_day") or row.get("last_day") or ""))
        if filing is None:
            skipped.append({"symbol_era_id": era, "reason": "no_filing_in_cache"})
            continue
        records.append(build_identity_fact(row, review_row, filing))

    summary: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "method": EVIDENCE_METHOD,
        "verification_state": VERIFICATION_STATE,
        "candidate_rows": candidates.height,
        "imported": len(records),
        "imported_trade_rows": sum(
            int(review_rows[record["symbol_era_id"]].get("trade_rows") or 0) for record in records
        ),
        "skipped": len(skipped),
        "skipped_by_reason": _count_reasons(skipped),
        "eras": [record["symbol_era_id"] for record in records],
        "applied": config.apply,
    }
    if config.apply and records:
        added, total = CanonicalFactStore(config.fact_root).merge("identity", records)
        summary["facts_added"] = added
        summary["identity_fact_total"] = total
    elif config.apply:
        summary["facts_added"] = 0
    write_outputs(config.output_root, records, skipped, summary)
    return summary


def build_identity_fact(
    candidate: dict[str, Any],
    review_row: dict[str, Any],
    filing: tuple[str, str],
) -> dict[str, Any]:
    form, filing_date = filing
    era = str(candidate["symbol_era_id"])
    symbol = str(candidate.get("symbol") or review_row.get("symbol") or "").upper()
    parent_cik = str(candidate["parent_cik"]).strip()
    evidence_status = str(candidate["evidence_status"])
    flags = [
        "instrument_lane_parent_binding",
        "sec_cached_submission_metadata",
        f"parent_cik_source:{candidate.get('parent_cik_source') or 'unknown'}",
        f"evidence:{evidence_status}",
        f"filing:{form}:{filing_date}",
        "single_cik",
        "valid_cik",
    ]
    record = {
        "symbol": symbol,
        "symbol_era_id": era,
        "entity_id": parent_cik,
        "issuer": str(candidate["parent_issuer_name"]).strip(),
        "instrument": str(review_row.get("instrument_type") or ""),
        "verification_state": VERIFICATION_STATE,
        "evidence_method": EVIDENCE_METHOD,
        "evidence_date": filing_date,
        "source": submissions_url(parent_cik),
        "valid_from": str(review_row.get("first_day") or ""),
        "valid_through": str(review_row.get("last_day") or ""),
        "flags": flags,
        "related_symbols": [symbol],
    }
    return prepare_fact("identity", record)


def submissions_url(cik: str) -> str:
    return f"https://data.sec.gov/submissions/CIK{int(cik):010d}.json"


def nearest_filing(candidate: dict[str, Any], last_day: str) -> tuple[str, str] | None:
    anchor = parse_compact_date(last_day)
    best: tuple[int, str, str] | None = None
    for status, column in (
        (EVIDENCE_TERMINAL, "terminal_filings_near_last_day"),
        (EVIDENCE_EVENT, "event_filings_near_last_day"),
    ):
        if str(candidate.get("evidence_status") or "") != status:
            continue
        for form, filing_date in parse_filings(str(candidate.get(column) or "")):
            parsed = parse_compact_date(filing_date.replace("-", ""))
            distance = abs((parsed - anchor).days) if parsed and anchor else 10**6
            candidate_key = (distance, form, filing_date)
            if best is None or candidate_key < best:
                best = candidate_key
    if best is None:
        return None
    return best[1], best[2]


def parse_filings(value: str) -> list[tuple[str, str]]:
    filings: list[tuple[str, str]] = []
    for item in value.split(";"):
        item = item.strip()
        if not item or ":" not in item:
            continue
        form, _, filing_date = item.partition(":")
        if form.strip() and filing_date.strip():
            filings.append((form.strip(), filing_date.strip()))
    return filings


def parse_compact_date(value: str) -> date | None:
    value = value.strip()
    if not value:
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


def _count_reasons(skipped: list[dict[str, str]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in skipped:
        counts[row["reason"]] = counts.get(row["reason"], 0) + 1
    return dict(sorted(counts.items()))


def write_outputs(
    root: Path,
    records: list[dict[str, Any]],
    skipped: list[dict[str, str]],
    summary: dict[str, Any],
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            "symbol_era_id": record["symbol_era_id"],
            "symbol": record["symbol"],
            "entity_id": record["entity_id"],
            "issuer": record["issuer"],
            "instrument": record["instrument"],
            "evidence_date": record["evidence_date"],
            "flags": "|".join(record["flags"]),
            "source": record["source"],
        }
        for record in records
    ]
    if rows:
        pl.DataFrame(rows).write_csv(root / "imported_parent_identity_facts.csv")
    else:
        pl.DataFrame(
            schema={
                "symbol_era_id": pl.String,
                "symbol": pl.String,
                "entity_id": pl.String,
                "issuer": pl.String,
                "instrument": pl.String,
                "evidence_date": pl.String,
                "flags": pl.String,
                "source": pl.String,
            }
        ).write_csv(root / "imported_parent_identity_facts.csv")
    if skipped:
        pl.DataFrame(skipped).write_csv(root / "skipped_parent_identity_rows.csv")
    (root / "parent_identity_import_summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    lines = [
        "# Instrument Lane Parent-Issuer Identity Import",
        "",
        f"- Generated: `{summary['generated_at']}`",
        f"- Candidate rows: `{summary['candidate_rows']}`",
        f"- Imported (`{summary['verification_state']}`): `{summary['imported']}` eras / "
        f"`{summary['imported_trade_rows']:,}` trade rows",
        f"- Skipped: `{summary['skipped']}`",
        f"- Applied: `{summary['applied']}`",
        "",
        "## Skipped by Reason",
        "",
    ]
    for reason, count in summary["skipped_by_reason"].items():
        lines.append(f"- `{reason}`: `{count}`")
    (root / "parent_identity_import_report.md").write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    raise SystemExit(main())
