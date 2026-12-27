"""Import filing-backed ticker identity bindings for the last unresolved curated eras.

These are the exceptional rows where the curated directory evidence was absent or
outside the trading era, and the symbol→CIK link was established by reading the
issuer's SEC filing (10-K/10-Q cover page, Item 5, or an 8-K exhibit press release)
inside the era. Each input row must carry the primary filing URL, form, accession,
observed ticker, issuer name and CIK; the importer verifies the issuer against the
cached SEC submissions current/former names and writes a ``corroborated`` identity
fact. Dry-run by default; ``--apply`` merges into the canonical fact store.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.import_name_curation_identity_facts import (
    _compact_date,
    names_match,
    registrant_names,
    submissions_url,
)
from utils.resolution_v2_store import CanonicalFactStore

DEFAULT_EVIDENCE_PATH = Path(
    "reports/dead-ticker-review/top750-completion/final-ten-sec-filings/sec_filing_ticker_evidence.csv"
)
DEFAULT_REVIEW_QUEUE_PATH = Path("reports/dead-ticker-review/dead_ticker_review_queue.parquet")
DEFAULT_FACT_ROOT = Path("data/resolution")
DEFAULT_REGISTRY_DB = Path("data/resolution/evidence_registry.sqlite")
DEFAULT_OUTPUT_ROOT = Path("reports/dead-ticker-review/top750-completion/final-ten-sec-filings/import")

EVIDENCE_METHOD = "sec_filing_ticker_evidence"
VERIFICATION_STATE = "corroborated"
REQUIRED_COLUMNS = (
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
)


@dataclass(frozen=True)
class FilingTickerImportConfig:
    evidence_path: Path
    review_queue_path: Path
    fact_root: Path
    registry_db: Path
    submissions_cache: Path | None
    output_root: Path
    apply: bool = False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-path", default=str(DEFAULT_EVIDENCE_PATH))
    parser.add_argument("--review-queue-path", default=str(DEFAULT_REVIEW_QUEUE_PATH))
    parser.add_argument("--fact-root", default=str(DEFAULT_FACT_ROOT))
    parser.add_argument("--registry-db", default=str(DEFAULT_REGISTRY_DB))
    parser.add_argument("--submissions-cache", default="")
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    config = FilingTickerImportConfig(
        evidence_path=Path(args.evidence_path),
        review_queue_path=Path(args.review_queue_path),
        fact_root=Path(args.fact_root),
        registry_db=Path(args.registry_db),
        submissions_cache=Path(args.submissions_cache) if args.submissions_cache else None,
        output_root=Path(args.output_root),
        apply=args.apply,
    )
    print(json.dumps(run_import(config), indent=2, sort_keys=True))
    return 0


def run_import(config: FilingTickerImportConfig) -> dict[str, Any]:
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
    submissions = load_submissions(config.registry_db, config.submissions_cache)
    records: list[dict[str, Any]] = []
    decisions: list[dict[str, Any]] = []
    for row in evidence.iter_rows(named=True):
        era = str(row["symbol_era_id"]).strip()
        symbol = str(row["symbol"]).strip().upper()
        if era in resolved:
            decisions.append(
                {"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "already_resolved"}
            )
            continue
        review_row = review_rows.get(era)
        if review_row is None:
            decisions.append(
                {"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "missing_review_row"}
            )
            continue
        cik = _digits(row["selected_cik"])
        payload = submissions.get(cik) if cik else None
        if cik is None or payload is None:
            decisions.append(
                {"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "missing_submissions_payload"}
            )
            continue
        evidence_date = str(row["evidence_date"]).strip()
        compact_date = _compact_date(evidence_date)
        era_first = _compact_date(review_row.get("first_day"))
        era_last = _compact_date(review_row.get("last_day"))
        if not compact_date or not (era_first <= compact_date <= era_last):
            decisions.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "status": "skipped",
                    "reason": "evidence_date_outside_era",
                }
            )
            continue
        equivalence = symbol_equivalence(symbol, str(row["ticker_observed"]).strip())
        if equivalence is None:
            decisions.append(
                {"symbol_era_id": era, "symbol": symbol, "status": "skipped", "reason": "ticker_observed_mismatch"}
            )
            continue
        issuer = str(row["issuer_name"]).strip()
        match = match_issuer(issuer, payload, compact_date, era_first, era_last)
        if match is None:
            decisions.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "status": "skipped",
                    "reason": "sec_registrant_name_mismatch",
                    "issuer": issuer,
                    "sec_current_name": payload.get("name"),
                }
            )
            continue
        flag_extra = [] if equivalence == "exact" else [f"symbol_equivalence:{equivalence}"]
        flags = [
            "name_curation_sec_filing_resolution",
            "sec_primary_filing_reviewed",
            f"filing_form:{str(row['filing_form']).strip()}",
            f"filing_accession:{str(row['filing_accession']).strip()}",
            f"ticker_observed:{str(row['ticker_observed']).strip().upper()}",
            "sec_submissions_metadata",
            f"sec_cik_name_match:{match['match_kind']}",
            f"sec_name_match_rule:{match['match_rule']}",
            "single_cik",
            "valid_cik",
            *flag_extra,
        ]
        if match["interval_from"] or match["interval_to"]:
            flags.append(f"sec_former_name_interval:{match['interval_from']}..{match['interval_to']}")
        record = {
            "symbol": symbol,
            "symbol_era_id": era,
            "entity_id": str(cik),
            "issuer": issuer,
            "instrument": str(review_row.get("instrument_type") or ""),
            "verification_state": VERIFICATION_STATE,
            "evidence_method": EVIDENCE_METHOD,
            "evidence_date": evidence_date,
            "source": str(row["evidence_url"]).strip() or submissions_url(cik),
            "related_symbols": [symbol],
            "valid_from": str(review_row.get("first_day") or ""),
            "valid_through": str(review_row.get("last_day") or ""),
            "flags": flags,
        }
        records.append(record)
        decisions.append(
            {
                "symbol_era_id": era,
                "symbol": symbol,
                "status": "imported",
                "selected_cik": str(cik),
                "issuer": issuer,
                "ticker_observed": str(row["ticker_observed"]).strip().upper(),
                "symbol_equivalence": equivalence,
                "evidence_date": evidence_date,
                "source": record["source"],
                "filing_form": str(row["filing_form"]).strip(),
                "filing_accession": str(row["filing_accession"]).strip(),
                "evidence_note": str(row["evidence_note"]).strip(),
                "sec_current_name": payload.get("name"),
                **match,
            }
        )
    summary: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "method": EVIDENCE_METHOD,
        "verification_state": VERIFICATION_STATE,
        "evidence_rows": evidence.height,
        "imported": len(records),
        "skipped": len(decisions) - len(records),
        "skipped_by_reason": dict(
            sorted(
                Counter(
                    item.get("reason", "") for item in decisions if item["status"] == "skipped"
                ).items()
            )
        ),
        "eras": [record["symbol_era_id"] for record in records],
        "symbol_equivalences": dict(
            sorted(Counter(item["symbol_equivalence"] for item in decisions if item["status"] == "imported").items())
        ),
        "applied": config.apply,
    }
    if config.apply and records:
        added, total = CanonicalFactStore(config.fact_root).merge(
            "identity", [_public_fact(record) for record in records]
        )
        summary["facts_added"] = added
        summary["identity_fact_total"] = total
    elif config.apply:
        summary["facts_added"] = 0
    (config.output_root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True))
    (config.output_root / "imported_facts.csv").write_text(
        _to_csv([_public_fact(record) for record in records]) if records else ""
    )
    (config.output_root / "evidence_decisions.csv").write_text(_to_csv(decisions) if decisions else "")
    return summary


def load_submissions(registry_db: Path, submissions_cache: Path | None) -> dict[int, dict[str, Any]]:
    payloads: dict[int, dict[str, Any]] = {}
    if registry_db.exists():
        con = sqlite3.connect(registry_db)
        try:
            rows = con.execute(
                "select request_json, response_json from requests where source='sec_submissions'"
            ).fetchall()
        finally:
            con.close()
        for request_json, response_json in rows:
            try:
                url = json.loads(request_json)["url"]
                cik = int(re.search(r"CIK(\d+)\.json", url).group(1))
                payloads[cik] = json.loads(response_json)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                continue
    if submissions_cache and submissions_cache.exists():
        for path in sorted(submissions_cache.glob("*.json")):
            try:
                payloads[int(path.stem)] = json.loads(path.read_text())
            except (ValueError, json.JSONDecodeError):
                continue
    return payloads


def symbol_equivalence(symbol: str, observed: str) -> str | None:
    left = symbol.strip().upper()
    right = observed.strip().upper()
    if left == right:
        return "exact"
    if left.endswith("+") and right == left[:-1] + ".U":
        return "iex_plus_unit_to_dot_u"
    return None


def match_issuer(
    issuer: str, payload: dict[str, Any], evidence_compact: str, era_first: str, era_last: str
) -> dict[str, Any] | None:
    candidates: list[tuple[tuple[int, int, int], dict[str, Any]]] = []
    for registrant in registrant_names(payload):
        matched, rule = names_match(issuer, registrant["name"])
        if not matched:
            continue
        interval_from, interval_to = registrant["from"], registrant["to"]
        if registrant["kind"] == "former":
            if interval_from and interval_to:
                if not (interval_from <= evidence_compact <= interval_to):
                    continue
            elif not (era_first <= evidence_compact <= era_last):
                continue
        score = (
            1 if registrant["kind"] == "current" else 0,
            1 if rule != "distinct" else 0,
            len(registrant["name"]),
        )
        candidates.append(
            (
                score,
                {
                    "issuer_variant": issuer,
                    "match_kind": registrant["kind"],
                    "matched_name": registrant["name"],
                    "match_rule": rule,
                    "interval_from": interval_from,
                    "interval_to": interval_to,
                },
            )
        )
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates[0][1]


def _public_fact(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "record_type": "identity",
        **{key: value for key, value in record.items() if not key.startswith("_")},
    }


def _digits(value: Any) -> int | None:
    text = str(value or "").strip()
    return int(text) if text.isdigit() else None


def _to_csv(rows: list[dict[str, Any]]) -> str:
    frame = pl.DataFrame(rows, infer_schema_length=None)
    list_columns = [name for name, dtype in frame.schema.items() if isinstance(dtype, pl.List)]
    if list_columns:
        frame = frame.with_columns(
            [pl.col(name).list.join(";").alias(name) for name in list_columns]
        )
    return frame.write_csv()


if __name__ == "__main__":
    raise SystemExit(main())
