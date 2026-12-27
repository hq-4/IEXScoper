"""Import corroborated identity facts for curated top-volume ticker eras.

The three curated name-evidence CSV files resolved an issuer name and candidate SEC CIK
for every top-750 era. This importer promotes rows that have both:

- an in-era NasdaqTrader directory snapshot naming the era's issuer (the
  ``directory_single_name`` or ``directory_renamed`` confidence with an in-era capture), and
- SEC submissions metadata whose current or former registrant name agrees with that
  directory issuer and, for a former name, whose dated interval overlaps the era (or sits
  within a short grace window around it).

Those rows are recorded as ``corroborated`` identity facts — not ``verified`` overrides
and not event proof. ``source`` is the Wayback NasdaqTrader snapshot URL; the SEC
submissions check and matched name/interval are recorded in flags and in the output CSV.

Dry-run by default; ``--apply`` appends the facts to the canonical identity store.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from utils.issuer_name_agreement import issuer_names_agree
from utils.nasdaq_symdir_cik import normalize_sec_name
from utils.resolution_v2_store import CanonicalFactStore

DEFAULT_EVIDENCE_PATHS = (
    Path("reports/dead-ticker-review/top250-curation/top250_name_evidence_enriched.csv"),
    Path("reports/dead-ticker-review/ranks251-500-curation/ranks251-500_name_evidence_enriched.csv"),
    Path("reports/dead-ticker-review/ranks501-750-curation/ranks501-750_name_evidence_enriched.csv"),
)
DEFAULT_REVIEW_QUEUE_PATH = Path("reports/dead-ticker-review/dead_ticker_review_queue.parquet")
DEFAULT_FACT_ROOT = Path("data/resolution")
DEFAULT_REGISTRY_DB = Path("data/resolution/evidence_registry.sqlite")
DEFAULT_OUTPUT_ROOT = Path("reports/dead-ticker-review/top750-completion/name-curation-import")

EVIDENCE_METHOD = "name_curation_directory_sec_metadata"
WEB_LEAD_EVIDENCE_METHOD = "name_curation_web_lead_sec_metadata"
VERIFICATION_STATE = "corroborated"
IN_ERA_CONFIDENCES = frozenset({"directory_single_name", "directory_renamed"})
RENAME_GRACE_DAYS = 14

_TOKEN_EXPANSIONS = {
    "AMERN": "AMERICAN",
    "CO": "COMPANY",
    "CORP": "CORPORATION",
    "INC": "INCORPORATED",
    "INTL": "INTERNATIONAL",
    "LTD": "LIMITED",
    "MFG": "MANUFACTURING",
}


@dataclass(frozen=True)
class NameCurationImportConfig:
    evidence_paths: tuple[Path, ...]
    review_queue_path: Path
    fact_root: Path
    registry_db: Path
    submissions_cache: Path | None
    output_root: Path
    cik_resolution_path: Path | None = None
    include_web_lead: bool = False
    apply: bool = False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--evidence-path",
        action="append",
        dest="evidence_paths",
        help="Curated *_name_evidence_enriched.csv (repeatable).",
    )
    parser.add_argument("--review-queue-path", default=str(DEFAULT_REVIEW_QUEUE_PATH))
    parser.add_argument("--fact-root", default=str(DEFAULT_FACT_ROOT))
    parser.add_argument("--registry-db", default=str(DEFAULT_REGISTRY_DB))
    parser.add_argument(
        "--submissions-cache",
        default="",
        help="Optional directory of CIK##########/CIK.json SEC submissions payloads.",
    )
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    parser.add_argument(
        "--cik-resolution-path",
        default="",
        help="Optional CSV mapping symbol_era_id to selected_cik/issuer_name for the 51 CIK-less curated rows.",
    )
    parser.add_argument(
        "--include-web-lead",
        action="store_true",
        help="Allow curated web_lead rows with a non-empty primary evidence URL and matching SEC registrant name.",
    )
    parser.add_argument("--apply", action="store_true", help="Append facts to canonical store.")
    args = parser.parse_args()
    config = NameCurationImportConfig(
        evidence_paths=tuple(Path(p) for p in (args.evidence_paths or DEFAULT_EVIDENCE_PATHS)),
        review_queue_path=Path(args.review_queue_path),
        fact_root=Path(args.fact_root),
        registry_db=Path(args.registry_db),
        submissions_cache=Path(args.submissions_cache) if args.submissions_cache else None,
        output_root=Path(args.output_root),
        cik_resolution_path=Path(args.cik_resolution_path) if args.cik_resolution_path else None,
        include_web_lead=args.include_web_lead,
        apply=args.apply,
    )
    summary = run_import(config)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def run_import(config: NameCurationImportConfig) -> dict[str, Any]:
    config.output_root.mkdir(parents=True, exist_ok=True)
    evidence = load_evidence(config.evidence_paths)
    resolutions = load_cik_resolutions(config.cik_resolution_path)
    evidence_rows = apply_cik_resolutions(evidence, resolutions)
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
    submissions = load_submissions(config.registry_db, config.submissions_cache)

    records: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []
    decisions: list[dict[str, Any]] = []
    for row in evidence_rows:
        era = str(row.get("symbol_era_id") or "")
        symbol = str(row.get("symbol") or "").upper()
        resolution = resolutions.get(era)
        if era in resolved_eras or era in usable_openfigi_eras:
            skipped.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "reason": "already_resolved_or_usable_fact",
                }
            )
            continue
        cik = _digits(row.get("selected_cik"))
        if resolution is not None and resolution["selected_cik"]:
            cik = resolution["selected_cik"]
        if not cik:
            skipped.append({"symbol_era_id": era, "symbol": symbol, "reason": "missing_selected_cik"})
            continue
        confidence = str(row.get("confidence") or "")
        in_era_count = _int(row.get("in_era_snapshot_count"))
        evidence_url = str(row.get("evidence_primary_url") or "").strip()
        web_lead_mode = config.include_web_lead and confidence == "web_lead" and bool(evidence_url)
        if confidence not in IN_ERA_CONFIDENCES or in_era_count <= 0:
            if not web_lead_mode:
                reason = (
                    "web_lead_missing_evidence_url"
                    if confidence == "web_lead" and not evidence_url
                    else "no_in_era_directory_snapshot"
                )
                skipped.append(
                    {
                        "symbol_era_id": era,
                        "symbol": symbol,
                        "reason": reason,
                    }
                )
                continue
        review_row = review_rows.get(era)
        if review_row is None:
            skipped.append(
                {"symbol_era_id": era, "symbol": symbol, "reason": "missing_review_queue_row"}
            )
            continue
        if web_lead_mode:
            evidence_date = _era_date(row, review_row, "last_day")
            if evidence_date is None:
                skipped.append(
                    {
                        "symbol_era_id": era,
                        "symbol": symbol,
                        "reason": "missing_web_lead_era_date",
                    }
                )
                continue
        else:
            evidence_date = _directory_snapshot_date(row)
            if evidence_date is None:
                skipped.append(
                    {
                        "symbol_era_id": era,
                        "symbol": symbol,
                        "reason": "missing_in_era_snapshot_url",
                    }
                )
                continue
        payload = submissions.get(cik)
        if payload is None:
            skipped.append(
                {"symbol_era_id": era, "symbol": symbol, "reason": "submissions_cache_missing"}
            )
            continue
        match = match_registrant(row, payload, review_row, allow_web_lead=web_lead_mode)
        if match is None:
            skipped.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "reason": "sec_registrant_name_mismatch",
                }
            )
            decisions.append(
                {
                    "symbol_era_id": era,
                    "symbol": symbol,
                    "status": "skipped",
                    "reason": "sec_registrant_name_mismatch",
                    "selected_cik": cik,
                    "resolved_issuer_name": row.get("resolved_issuer_name"),
                    "sec_current_name": payload.get("name"),
                }
            )
            continue
        record = build_identity_fact(
            row, review_row, match, resolution, web_lead_mode=web_lead_mode, evidence_date=evidence_date
        )
        records.append(record)
        decisions.append(
            {
                **match,
                "symbol_era_id": era,
                "symbol": symbol,
                "status": "imported",
                "selected_cik": cik,
                "issuer": record["issuer"],
                "instrument": record["instrument"],
                "evidence_date": record["evidence_date"],
                "confidence": confidence,
                "in_era_snapshot_count": in_era_count,
                "source": record["source"],
                "sec_current_name": payload.get("name"),
                "directory_cleaned_names": row.get("directory_cleaned_names"),
                "resolved_issuer_name": row.get("resolved_issuer_name"),
                "cik_match_method": resolution["method"] if resolution else "",
                "cik_evidence_url": resolution["evidence_url"] if resolution else "",
                "cik_evidence_notes": resolution["notes"] if resolution else "",
            }
        )

    summary: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "method": EVIDENCE_METHOD,
        "methods": dict(
            sorted(Counter(record["evidence_method"] for record in records).items())
        ),
        "include_web_lead": config.include_web_lead,
        "verification_state": VERIFICATION_STATE,
        "evidence_rows": evidence.height,
        "imported": len(records),
        "imported_trade_rows": sum(int(record["_trade_rows"]) for record in records),
        "imported_by_confidence": dict(
            sorted(Counter(record["_confidence"] for record in records).items())
        ),
        "imported_by_sec_match": dict(
            sorted(Counter(record["_match_kind"] for record in records).items())
        ),
        "issuer_corrected": sum(
            1 for record in records if "issuer_corrected_from_directory_variant" in record["flags"]
        ),
        "cik_resolution_applied": sum(
            1 for record in records if any(f.startswith("cik_resolution_method:") for f in record["flags"])
        ),
        "skipped": len(skipped),
        "skipped_by_reason": _count_reasons(skipped),
        "eras": [record["symbol_era_id"] for record in records],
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
    write_outputs(config.output_root, records, skipped, decisions, summary)
    return summary


def load_evidence(paths: tuple[Path, ...]) -> pl.DataFrame:
    frames = []
    for path in paths:
        frame = pl.read_csv(path, infer_schema_length=0)
        batch = path.name.replace("_name_evidence_enriched.csv", "")
        frames.append(frame.with_columns(pl.lit(batch).alias("batch")))
    evidence = pl.concat(frames, how="diagonal_relaxed")
    return evidence.unique(subset=["symbol_era_id"], keep="first", maintain_order=True)


def load_cik_resolutions(path: Path | None) -> dict[str, dict[str, Any]]:
    if path is None or not path.exists():
        return {}
    frame = pl.read_csv(path, infer_schema_length=0)
    resolutions: dict[str, dict[str, Any]] = {}
    for row in frame.iter_rows(named=True):
        era = str(row.get("symbol_era_id") or "").strip()
        cik = _digits(row.get("selected_cik"))
        if not era or not cik:
            continue
        resolutions[era] = {
            "selected_cik": cik,
            "issuer_name": str(row.get("issuer_name") or "").strip(),
            "method": str(row.get("cik_match_method") or "").strip(),
            "evidence_url": str(row.get("cik_evidence_url") or "").strip(),
            "notes": str(row.get("cik_evidence_notes") or "").strip(),
        }
    return resolutions


def apply_cik_resolutions(
    evidence: pl.DataFrame, resolutions: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    rows = [dict(row) for row in evidence.iter_rows(named=True)]
    for row in rows:
        resolution = resolutions.get(str(row.get("symbol_era_id") or ""))
        if resolution is None:
            continue
        row["selected_cik"] = str(resolution["selected_cik"])
        row["_cik_resolution"] = resolution
        if resolution["issuer_name"]:
            row["_original_resolved_issuer_name"] = row.get("resolved_issuer_name")
            row["resolved_issuer_name"] = resolution["issuer_name"]
    return rows


def load_submissions(
    registry_db: Path, submissions_cache: Path | None
) -> dict[int, dict[str, Any]]:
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


def registrant_names(payload: dict[str, Any]) -> list[dict[str, Any]]:
    names: list[dict[str, Any]] = []
    if payload.get("name"):
        names.append({"kind": "current", "name": str(payload["name"]), "from": "", "to": ""})
    for former in payload.get("formerNames") or []:
        if isinstance(former, dict) and former.get("name"):
            names.append(
                {
                    "kind": "former",
                    "name": str(former["name"]),
                    "from": _compact_date(former.get("from")),
                    "to": _compact_date(former.get("to")),
                }
            )
    return names


def issuer_variants(row: dict[str, Any]) -> list[tuple[str, bool]]:
    variants: list[tuple[str, bool]] = []
    resolved = str(row.get("resolved_issuer_name") or "").strip()
    if resolved:
        variants.append((resolved, True))
    for name in str(row.get("directory_cleaned_names") or "").split("|"):
        cleaned = name.strip()
        if cleaned and cleaned != resolved:
            variants.append((cleaned, False))
    return variants


def names_match(left: str, right: str) -> tuple[bool, str]:
    matched, rule = issuer_names_agree(left, right)
    if matched:
        return True, rule
    left_norm = normalize_sec_name(left)
    right_norm = normalize_sec_name(right)
    if left_norm and left_norm == right_norm:
        return True, "normalize_sec_name_exact"
    left_expanded = _expand_tokens(left_norm)
    right_expanded = _expand_tokens(right_norm)
    if left_expanded and left_expanded == right_expanded:
        return True, "normalized_abbreviation_match"
    if re.sub(r"\s+", "", left_expanded) == re.sub(r"\s+", "", right_expanded) and left_expanded:
        return True, "normalized_tight_match"
    if _drop_corp_tokens(left_expanded) == right_expanded or left_expanded == _drop_corp_tokens(
        right_expanded
    ):
        return True, "normalized_corp_optional_match"
    return False, "distinct"


def match_registrant(
    row: dict[str, Any],
    payload: dict[str, Any],
    review_row: dict[str, Any],
    allow_web_lead: bool = False,
) -> dict[str, Any] | None:
    era_first = _compact_date(review_row.get("first_day") or row.get("first_day"))
    era_last = _compact_date(review_row.get("last_day") or row.get("last_day"))
    in_era_snapshot = (
        str(row.get("confidence") or "") in IN_ERA_CONFIDENCES
        and _int(row.get("in_era_snapshot_count")) > 0
    )
    era_evidence = in_era_snapshot or allow_web_lead
    candidates: list[tuple[tuple[int, int, int, int], dict[str, Any]]] = []
    for issuer, is_resolved in issuer_variants(row):
        for registrant in registrant_names(payload):
            matched, rule = names_match(issuer, registrant["name"])
            if not matched:
                continue
            interval_from, interval_to = registrant["from"], registrant["to"]
            overlap = _intervals_overlap(era_first, era_last, interval_from, interval_to)
            grace_days = 0
            if registrant["kind"] == "former" and interval_from and interval_to:
                if not overlap:
                    if not era_evidence:
                        continue
                    grace_days = _interval_gap_days(era_first, era_last, interval_from, interval_to)
                    if grace_days > RENAME_GRACE_DAYS:
                        continue
            elif registrant["kind"] == "former" and not (era_evidence and rule != "distinct"):
                continue
            if registrant["kind"] == "current" and not era_evidence:
                continue
            score = (
                1 if is_resolved else 0,
                1 if overlap else 0,
                1 if registrant["kind"] == "current" else 0,
                1 if in_era_snapshot else 0,
            )
            candidates.append(
                (
                    score,
                    {
                        "issuer_variant": issuer,
                        "issuer_corrected": not is_resolved,
                        "match_kind": registrant["kind"],
                        "matched_name": registrant["name"],
                        "match_rule": rule,
                        "interval_from": interval_from,
                        "interval_to": interval_to,
                        "overlap": overlap,
                        "grace_days": grace_days,
                    },
                )
            )
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates[0][1]


def build_identity_fact(
    row: dict[str, Any],
    review_row: dict[str, Any],
    match: dict[str, Any],
    resolution: dict[str, Any] | None = None,
    web_lead_mode: bool = False,
    evidence_date: str | None = None,
) -> dict[str, Any]:
    era = str(row["symbol_era_id"])
    symbol = str(row.get("symbol") or review_row.get("symbol") or "").upper()
    cik = _digits(row.get("selected_cik"))
    assert cik is not None
    if evidence_date is None:
        evidence_date = _directory_snapshot_date(row)
    assert evidence_date is not None
    evidence_method = WEB_LEAD_EVIDENCE_METHOD if web_lead_mode else EVIDENCE_METHOD
    if web_lead_mode:
        flags = [
            "name_curation_web_lead_binding",
            "web_lead_no_in_era_directory_snapshot",
            "web_lead_evidence_url_recorded",
            "web_lead_evidence_date_era_last_day",
            "sec_submissions_metadata",
            f"sec_cik_name_match:{match['match_kind']}",
            f"sec_name_match_rule:{match['match_rule']}",
            "single_cik",
            "valid_cik",
        ]
    else:
        flags = [
            "name_curation_directory_binding",
            "directory_snapshot_in_era",
            f"directory_confidence:{row.get('confidence')}",
            f"directory_evidence_date:{evidence_date}",
            f"in_era_snapshot_count:{_int(row.get('in_era_snapshot_count'))}",
            "sec_submissions_metadata",
            f"sec_cik_name_match:{match['match_kind']}",
            f"sec_name_match_rule:{match['match_rule']}",
            "single_cik",
            "valid_cik",
        ]
    if match["interval_from"] or match["interval_to"]:
        flags.append(f"sec_former_name_interval:{match['interval_from']}..{match['interval_to']}")
    if match["overlap"]:
        flags.append("sec_former_interval_overlaps_era")
    if match["grace_days"]:
        flags.append(f"sec_former_rename_grace_days:{match['grace_days']}")
    if match["issuer_corrected"]:
        flags.append("issuer_corrected_from_directory_variant")
    if resolution:
        if resolution["method"]:
            flags.append(f"cik_resolution_method:{resolution['method']}")
        if resolution["issuer_name"]:
            flags.append("issuer_name_from_cik_resolution")
        if resolution["evidence_url"]:
            flags.append("cik_resolution_evidence_url_recorded")
    record = {
        "symbol": symbol,
        "symbol_era_id": era,
        "entity_id": str(cik),
        "issuer": str(match["issuer_variant"]).strip(),
        "instrument": str(review_row.get("instrument_type") or row.get("instrument_type") or ""),
        "verification_state": VERIFICATION_STATE,
        "evidence_method": evidence_method,
        "evidence_date": evidence_date,
        "source": str(row.get("evidence_primary_url") or "").strip()
        or submissions_url(cik),
        "related_symbols": [symbol],
        "valid_from": str(review_row.get("first_day") or row.get("first_day") or ""),
        "valid_through": str(review_row.get("last_day") or row.get("last_day") or ""),
        "flags": flags,
        "_trade_rows": _int(review_row.get("trade_rows") or row.get("trade_rows")),
        "_confidence": str(row.get("confidence") or ""),
        "_match_kind": str(match["match_kind"]),
    }
    return record


def submissions_url(cik: int) -> str:
    return f"https://data.sec.gov/submissions/CIK{int(cik):010d}.json"


def _public_fact(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "record_type": "identity",
        **{key: value for key, value in record.items() if not key.startswith("_")},
    }


def _directory_snapshot_date(row: dict[str, Any]) -> str | None:
    era_first = _compact_date(row.get("first_day"))
    era_last = _compact_date(row.get("last_day"))
    match = re.search(r"/web/(\d{14})", str(row.get("evidence_primary_url") or ""))
    if match:
        stamp = match.group(1)[:8]
        if era_first <= stamp <= era_last:
            return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"
    for key in ("snapshot_last_date", "snapshot_first_date"):
        stamp = _compact_date(row.get(key))
        if stamp and era_first <= stamp <= era_last:
            return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"
    return None


def _era_date(row: dict[str, Any], review_row: dict[str, Any], key: str) -> str | None:
    stamp = _compact_date(review_row.get(key) or row.get(key))
    if not stamp:
        return None
    return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"


def _compact_date(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    match = re.match(r"(\d{4})-?(\d{2})-?(\d{2})", text)
    if match:
        return "".join(match.groups())
    return ""


def _intervals_overlap(
    era_first: str, era_last: str, interval_from: str, interval_to: str
) -> bool:
    if not (era_first and era_last and interval_from and interval_to):
        return False
    return max(era_first, interval_from) <= min(era_last, interval_to)


def _interval_gap_days(
    era_first: str, era_last: str, interval_from: str, interval_to: str
) -> int:
    try:
        era_start = _date(era_first)
        era_end = _date(era_last)
        start = _date(interval_from)
        end = _date(interval_to)
    except ValueError:
        return 10_000
    if end < era_start:
        return (era_start - end).days
    if start > era_end:
        return (start - era_end).days
    return 0


def _date(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def _digits(value: Any) -> int | None:
    text = str(value or "").strip()
    return int(text) if text.isdigit() else None


def _int(value: Any) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _count_reasons(skipped: list[dict[str, str]]) -> dict[str, int]:
    return dict(sorted(Counter(item["reason"] for item in skipped).items()))


def write_outputs(
    output_root: Path,
    records: list[dict[str, Any]],
    skipped: list[dict[str, str]],
    decisions: list[dict[str, Any]],
    summary: dict[str, Any],
) -> None:
    (output_root / "imported_facts.csv").write_text(
        _to_csv([_public_fact(record) for record in records]) if records else ""
    )
    (output_root / "skipped_rows.csv").write_text(_to_csv(skipped) if skipped else "")
    (output_root / "evidence_decisions.csv").write_text(_to_csv(decisions) if decisions else "")
    (output_root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True))


def _to_csv(rows: list[dict[str, Any]]) -> str:
    frame = pl.DataFrame(rows)
    list_columns = [name for name, dtype in frame.schema.items() if isinstance(dtype, pl.List)]
    if list_columns:
        frame = frame.with_columns(
            [pl.col(name).list.join(";").alias(name) for name in list_columns]
        )
    return frame.write_csv()


def _expand_tokens(normalized: str) -> str:
    return " ".join(_TOKEN_EXPANSIONS.get(token, token) for token in normalized.split())


def _drop_corp_tokens(normalized: str) -> str:
    return " ".join(
        token for token in normalized.split() if token not in {"CORPORATION", "COMPANY"}
    )


if __name__ == "__main__":
    raise SystemExit(main())
