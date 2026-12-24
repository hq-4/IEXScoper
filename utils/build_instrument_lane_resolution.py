"""Batch driver: route the 116-row instrument/fund lane through parent-issuer + cached
submission-metadata evidence, and emit a routed candidates CSV plus a coverage report.

Reads:
  - reports/dead-ticker-review/instrument-lane-curation/instrument_lane_rows.csv  (116 rows)
  - /home/user/.hermes/cache/scratch/cik-lookup-data.txt   (SEC name -> CIK, exact match)
  - /home/user/.hermes/cache/scratch/sec_submissions/{cik}.json  (cached submissions metadata)

Writes (under reports/dead-ticker-review/instrument-lane-curation/):
  - instrument_lane_resolution_candidates.csv
  - instrument_lane_resolution_report.md

No network calls, no filing-document fetches, no mutation of overrides/queues/docs/git or
the input CSV. Evidence is only ever reported from what is actually cached; a filing is
never invented.
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

from utils.instrument_lane_resolution import (
    build_parent_name_indexes,
    candidate_parent_names,
    classify_lane_instrument,
    derive_parent_root,
    evidence_status,
    leading_issuer_name,
    match_parent_cik,
    next_action,
    research_route,
    terminal_filing_evidence,
)

DEFAULT_INPUT = Path("reports/dead-ticker-review/instrument-lane-curation/instrument_lane_rows.csv")
DEFAULT_OUTPUT_DIR = Path("reports/dead-ticker-review/instrument-lane-curation")
DEFAULT_NAME_LOOKUP = Path("/home/user/.hermes/cache/scratch/cik-lookup-data.txt")
DEFAULT_SUBMISSIONS = Path("/home/user/.hermes/cache/scratch/sec_submissions")

OUTPUT_COLUMNS = [
    "source_batch",
    "priority_rank",
    "volume_rank",
    "symbol",
    "symbol_era_id",
    "first_day",
    "last_day",
    "trade_rows",
    "instrument_type",
    "parent_root_symbol",
    "parent_issuer_hint",
    "parent_issuer_name",
    "parent_cik",
    "parent_cik_source",
    "cik_status",
    "cik_resolution_note",
    "submission_cache_available",
    "evidence_status",
    "terminal_filings_near_last_day",
    "event_filings_near_last_day",
    "research_route",
    "next_action",
]


def resolve_row(
    row: dict[str, str],
    name_index: dict[str, str],
    ambiguous_names: dict[str, frozenset[str]],
    submissions: Path,
) -> dict[str, str]:
    symbol = (row.get("symbol") or "").strip()
    instrument_reason = row.get("instrument_reason") or ""
    issuer_name = row.get("issuer_or_security_name") or ""
    hint = row.get("parent_issuer_hint") or ""

    instrument_type = classify_lane_instrument(symbol, instrument_reason, issuer_name)
    root = derive_parent_root(symbol, instrument_type, f"{issuer_name} {instrument_reason}")

    parent_cik, source, note = match_parent_cik(
        row.get("selected_cik") or "", candidate_parent_names(row), name_index, ambiguous_names
    )

    cache_file = submissions / f"{parent_cik}.json" if parent_cik else None
    payload = None
    if cache_file and cache_file.exists():
        try:
            payload = json.loads(cache_file.read_text())
        except (json.JSONDecodeError, OSError):
            payload = None

    evidence = terminal_filing_evidence(payload, row.get("last_day") or "")
    status = evidence_status(
        source, evidence["has_cache"], evidence["terminal_forms"], evidence["event_forms"]
    )

    parent_issuer_name = leading_issuer_name(hint or issuer_name) or (hint or issuer_name)

    return {
        "source_batch": row.get("source_batch", ""),
        "priority_rank": row.get("priority_rank", ""),
        "volume_rank": row.get("volume_rank", ""),
        "symbol": symbol,
        "symbol_era_id": row.get("symbol_era_id", ""),
        "first_day": row.get("first_day", ""),
        "last_day": row.get("last_day", ""),
        "trade_rows": row.get("trade_rows", ""),
        "instrument_type": instrument_type,
        "parent_root_symbol": root,
        "parent_issuer_hint": hint,
        "parent_issuer_name": parent_issuer_name,
        "parent_cik": parent_cik,
        "parent_cik_source": source,
        "cik_status": row.get("cik_status", ""),
        "cik_resolution_note": note,
        "submission_cache_available": "yes" if evidence["has_cache"] else "no",
        "evidence_status": status,
        "terminal_filings_near_last_day": ";".join(evidence["terminal_forms"]),
        "event_filings_near_last_day": ";".join(evidence["event_forms"]),
        "research_route": research_route(instrument_type),
        "next_action": next_action(status),
    }


def write_candidates(rows: list[dict[str, str]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=OUTPUT_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


def write_report(rows: list[dict[str, str]], path: Path) -> None:
    total = len(rows)
    with_cik = sum(1 for r in rows if r["parent_cik"])
    by_source = Counter(r["parent_cik_source"] for r in rows)
    by_type = Counter(r["instrument_type"] for r in rows)
    by_status = Counter(r["evidence_status"] for r in rows)
    by_action = Counter(r["next_action"] for r in rows)

    lines: list[str] = []
    lines.append("# Instrument / Fund Lane — Parent-Issuer Resolution Candidates")
    lines.append("")
    lines.append(
        f"Routed {total} instrument-lane rows through parent-issuer identity + cached "
        "submission-metadata evidence. No filing is invented: evidence is only ever reported "
        "from cached SEC submissions metadata (form type + date near the child's last day)."
    )
    lines.append("")
    lines.append("## Coverage")
    lines.append("")
    lines.append(f"- Parent CIK identified: **{with_cik}/{total}** ({100 * with_cik // total}%)")
    lines.append(f"- Parent CIK source: {dict(by_source)}")
    lines.append(f"- Instrument types: {dict(by_type)}")
    lines.append(f"- Evidence status: {dict(by_status)}")
    lines.append(f"- Next action: {dict(by_action)}")
    lines.append("")
    lines.append("## Next action per row")
    lines.append("")
    action_labels = {
        "inspect_terminal_filing_document": "Inspect terminal filing document",
        "inspect_event_filing_document": "Inspect event filing document",
        "fetch_sec_submissions": "Fetch SEC submissions (network)",
        "resolve_parent_cik": "Resolve parent CIK by name",
        "disambiguate_parent_cik": "Disambiguate parent CIK",
        "manual_research": "Manual research",
    }
    grouped: dict[str, list[dict[str, str]]] = {}
    for r in rows:
        grouped.setdefault(r["next_action"], []).append(r)
    for action in action_labels:
        bucket = grouped.get(action, [])
        if not bucket:
            continue
        lines.append(f"### {action_labels[action]} ({len(bucket)})")
        lines.append("")
        lines.append(
            "| symbol | instrument_type | parent_root | parent_cik | evidence_status | parent_issuer_name |"
        )
        lines.append("|---|---|---|---|---|---|")
        for r in sorted(bucket, key=lambda x: x["symbol"]):
            lines.append(
                f"| {r['symbol']} | {r['instrument_type']} | {r['parent_root_symbol'] or '—'} "
                f"| {r['parent_cik'] or '—'} | {r['evidence_status']} | {r['parent_issuer_name'] or '—'} |"
            )
        lines.append("")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--name-lookup", type=Path, default=DEFAULT_NAME_LOOKUP)
    parser.add_argument("--submissions", type=Path, default=DEFAULT_SUBMISSIONS)
    args = parser.parse_args()

    name_index, ambiguous_names = build_parent_name_indexes(
        args.name_lookup.read_text().splitlines()
    )
    with args.input.open(newline="") as handle:
        input_rows = list(csv.DictReader(handle))

    resolved = [
        resolve_row(row, name_index, ambiguous_names, args.submissions) for row in input_rows
    ]

    candidates_path = args.output_dir / "instrument_lane_resolution_candidates.csv"
    report_path = args.output_dir / "instrument_lane_resolution_report.md"
    write_candidates(resolved, candidates_path)
    write_report(resolved, report_path)
    print(f"rows={len(resolved)}")
    print(f"candidates={candidates_path}")
    print(f"report={report_path}")


if __name__ == "__main__":
    main()
