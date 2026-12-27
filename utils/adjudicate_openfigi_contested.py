"""Adjudicate contested OpenFIGI identity facts against corrected name evidence.

Root cause of the contested bucket: the corroboration step compared OpenFIGI issuers to
Form 25 `catalog_name` (the security *description*, e.g. "Class A Common Stock, $0.001 par
value") when `catalog_issuer` was the issuer field, and used a weaker normalizer than
`utils.sec_name_cik_lookup.normalize_name` (so `/VA/` jurisdiction tags, `&`/`AND`, and
OpenFIGI's 28-char truncation all scored as "conflict").

This tool re-evaluates the best-tier `openfigi_asserted` facts currently flagged `contested`:

* name agrees with a usable Form 25 issuer / SEC name -> `corroborated`
  (flags `corroboration:<source>_agree`, `name_match:<rule>`, `contested` removed);
* the only "reference" was an unusable security description / parser artifact and no other
  reference name exists -> `uncorroborated` (openfigi_asserted, `contested` removed,
  `form25_reference_unusable` flagged);
* names genuinely disagree -> stays `contested`.

Dry-run by default; `--apply` rewrites only the affected fact records in the canonical store.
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

from utils.issuer_name_agreement import (
    build_form25_reference_names,
    build_sec_reference_names,
    issuer_names_agree,
)
from utils.resolution_v2_schema import prepare_fact
from utils.resolution_v2_store import CanonicalFactStore

DEFAULT_FACT_ROOT = Path("data/resolution")
DEFAULT_MATCHES_PATH = Path("reports/event-catalog-probe/matched_eras.parquet")
DEFAULT_SEC_ERAS_PATH = Path("reports/sec-ticker-cik/symbol_eras_sec_enriched.parquet")
DEFAULT_QUEUE_PATH = Path("reports/dead-ticker-review/dead_ticker_review_queue.parquet")
DEFAULT_OUTPUT_ROOT = Path("reports/dead-ticker-review/openfigi-contested-adjudication")

CORROBORATE = "corroborate"
CLEAR_UNCORROBORATED = "clear_uncorroborated"
KEEP_CONTESTED = "keep_contested"

TIER_RANK = {"verified": 0, "corroborated": 1, "openfigi_asserted": 2}


@dataclass(frozen=True)
class AdjudicationConfig:
    fact_root: Path
    matches_path: Path
    sec_eras_path: Path
    queue_path: Path
    output_root: Path
    apply: bool = False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fact-root", default=str(DEFAULT_FACT_ROOT))
    parser.add_argument("--matches-path", default=str(DEFAULT_MATCHES_PATH))
    parser.add_argument("--sec-eras-path", default=str(DEFAULT_SEC_ERAS_PATH))
    parser.add_argument("--queue-path", default=str(DEFAULT_QUEUE_PATH))
    parser.add_argument("--output-root", default=str(DEFAULT_OUTPUT_ROOT))
    parser.add_argument("--apply", action="store_true", help="Rewrite affected canonical facts.")
    args = parser.parse_args()
    config = AdjudicationConfig(
        fact_root=Path(args.fact_root),
        matches_path=Path(args.matches_path),
        sec_eras_path=Path(args.sec_eras_path),
        queue_path=Path(args.queue_path),
        output_root=Path(args.output_root),
        apply=args.apply,
    )
    result = run_adjudication(config)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


def run_adjudication(config: AdjudicationConfig) -> dict[str, Any]:
    config.output_root.mkdir(parents=True, exist_ok=True)
    facts = load_identity_facts(config.fact_root)
    matches = (
        pl.read_parquet(config.matches_path) if config.matches_path.exists() else pl.DataFrame()
    )
    sec_eras = pl.read_parquet(config.sec_eras_path) if config.sec_eras_path.exists() else None
    form25_refs = build_form25_reference_names(matches)
    sec_refs = build_sec_reference_names(sec_eras)

    best = best_facts_by_era(facts)
    contested = [
        fact
        for fact in best.values()
        if fact.get("verification_state") == "openfigi_asserted"
        and "contested" in (fact.get("flags") or [])
    ]
    contested_ids = {fact["fact_id"] for fact in contested}
    skipped_non_best = sum(
        1
        for fact in facts
        if "contested" in (fact.get("flags") or [])
        and fact.get("verification_state") == "openfigi_asserted"
        and fact["fact_id"] not in contested_ids
    )

    changes = [adjudicate_fact(fact, form25_refs, sec_refs) for fact in contested]
    trade_rows = load_trade_rows(config.queue_path)
    rows = build_rows(changes, trade_rows)
    summary = summarize(
        rows=rows,
        changes=changes,
        contested_total=len(contested),
        skipped_non_best=skipped_non_best,
        config=config,
    )

    if config.apply:
        updated = write_changes(config.fact_root, facts, changes)
        summary["applied"] = True
        summary["facts_written"] = updated
        facts_after = load_identity_facts(config.fact_root)
        summary["post_apply"] = post_apply_summary(facts_after, trade_rows)
    else:
        summary["applied"] = False
        summary["post_apply"] = None

    write_outputs(config.output_root, rows, summary)
    return summary


def load_identity_facts(fact_root: Path) -> list[dict[str, Any]]:
    path = fact_root / "identity_facts.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def best_facts_by_era(facts: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    best: dict[str, tuple[int, dict[str, Any]]] = {}
    for fact in facts:
        rank = TIER_RANK.get(str(fact.get("verification_state")), 9)
        era = fact.get("symbol_era_id")
        if era and (era not in best or rank < best[era][0]):
            best[era] = (rank, fact)
    return {era: fact for era, (_, fact) in best.items()}


def adjudicate_fact(
    fact: dict[str, Any],
    form25_refs: dict[str, str],
    sec_refs: dict[str, str],
) -> dict[str, Any]:
    """Return the adjudication decision for one contested best-tier fact."""
    era = fact["symbol_era_id"]
    # Mirror `openfigi_era_binding._corroboration_label` precedence: Form 25 first, then SEC.
    if era in form25_refs:
        reference, source = form25_refs[era], "form25"
    elif era in sec_refs:
        reference, source = sec_refs[era], "sec_name"
    else:
        reference, source = None, None
    prior = next(
        (
            flag.split(":", 1)[1]
            for flag in fact.get("flags") or []
            if flag.startswith("corroboration:")
        ),
        "",
    )
    if reference is None:
        return {
            "fact": fact,
            "fact_id": fact["fact_id"],
            "symbol_era_id": era,
            "symbol": fact.get("symbol"),
            "issuer": fact.get("issuer"),
            "reference_name": None,
            "reference_source": None,
            "match_rule": "no_reference",
            "prior_label": prior,
            "disposition": CLEAR_UNCORROBORATED,
        }
    agree, rule = issuer_names_agree(fact.get("issuer"), reference)
    return {
        "fact": fact,
        "fact_id": fact["fact_id"],
        "symbol_era_id": era,
        "symbol": fact.get("symbol"),
        "issuer": fact.get("issuer"),
        "reference_name": reference,
        "reference_source": source,
        "match_rule": rule,
        "prior_label": prior,
        "disposition": CORROBORATE if agree else KEEP_CONTESTED,
    }


def new_fact_record(change: dict[str, Any]) -> dict[str, Any]:
    fact = change["fact"]
    if change["disposition"] == KEEP_CONTESTED:
        return fact
    flags = [
        flag
        for flag in fact.get("flags") or []
        if flag != "contested" and not flag.startswith("corroboration:")
    ]
    if change["disposition"] == CORROBORATE:
        flags.extend(
            [
                f"corroboration:{change['reference_source']}_agree",
                f"name_match:{change['match_rule']}",
            ]
        )
        state = "corroborated"
    else:
        flags.append("corroboration:uncorroborated")
        if change["prior_label"].startswith("form25"):
            flags.append("form25_reference_unusable")
        state = "openfigi_asserted"
    record = {key: value for key, value in fact.items() if key != "fact_id"}
    return prepare_fact("identity", {**record, "verification_state": state, "flags": flags})


def write_changes(
    fact_root: Path, facts: list[dict[str, Any]], changes: list[dict[str, Any]]
) -> int:
    replacements = {
        change["fact_id"]: new_fact_record(change)
        for change in changes
        if change["disposition"] != KEEP_CONTESTED
    }
    if not replacements:
        return 0
    records: list[dict[str, Any]] = []
    matched = 0
    for fact in facts:
        if fact.get("fact_id") in replacements:
            records.append(replacements[fact["fact_id"]])
            matched += 1
        else:
            records.append(fact)
    if matched != len(replacements):
        raise ValueError(
            f"adjudication replacements matched {matched} of {len(replacements)} fact ids"
        )
    store = CanonicalFactStore(fact_root)
    store.replace("identity", records)
    return matched


def load_trade_rows(queue_path: Path) -> dict[str, int]:
    if not queue_path.exists():
        return {}
    frame = pl.read_parquet(queue_path).select(["symbol_era_id", "trade_rows"])
    return {row["symbol_era_id"]: int(row["trade_rows"]) for row in frame.iter_rows(named=True)}


def build_rows(changes: list[dict[str, Any]], trade_rows: dict[str, int]) -> pl.DataFrame:
    rows = [
        {
            "symbol_era_id": change["symbol_era_id"],
            "symbol": change["symbol"],
            "issuer": change["issuer"],
            "reference_name": change["reference_name"],
            "reference_source": change["reference_source"],
            "match_rule": change["match_rule"],
            "prior_label": change["prior_label"],
            "disposition": change["disposition"],
            "trade_rows": trade_rows.get(change["symbol_era_id"], 0),
        }
        for change in changes
    ]
    return (
        pl.DataFrame(rows).sort(
            ["disposition", "trade_rows", "symbol"], descending=[False, True, False]
        )
        if rows
        else pl.DataFrame(
            schema={
                "symbol_era_id": pl.String,
                "symbol": pl.String,
                "issuer": pl.String,
                "reference_name": pl.String,
                "reference_source": pl.String,
                "match_rule": pl.String,
                "prior_label": pl.String,
                "disposition": pl.String,
                "trade_rows": pl.Int64,
            }
        )
    )


def summarize(
    rows: pl.DataFrame,
    changes: list[dict[str, Any]],
    contested_total: int,
    skipped_non_best: int,
    config: AdjudicationConfig,
) -> dict[str, Any]:
    dispositions: dict[str, dict[str, int]] = {}
    for disposition in (CORROBORATE, CLEAR_UNCORROBORATED, KEEP_CONTESTED):
        subset = rows.filter(pl.col("disposition") == disposition) if rows.height else rows
        dispositions[disposition] = {
            "eras": subset.height,
            "trade_rows": int(subset["trade_rows"].sum()) if subset.height else 0,
        }
    rules = (
        {
            f"{row['disposition']}:{row['match_rule']}": row["len"]
            for row in rows.group_by(["disposition", "match_rule"]).len().iter_rows(named=True)
        }
        if rows.height
        else {}
    )
    sources = (
        {
            str(row["reference_source"]): row["len"]
            for row in rows.group_by("reference_source").len().iter_rows(named=True)
        }
        if rows.height
        else {}
    )
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "method": "openfigi_contested_name_adjudication",
        "fact_root": str(config.fact_root),
        "matches_path": str(config.matches_path),
        "sec_eras_path": str(config.sec_eras_path),
        "contested_best_facts": contested_total,
        "contested_non_best_facts_skipped": skipped_non_best,
        "dispositions": dispositions,
        "disposition_match_rules": rules,
        "reference_sources": sources,
    }


def post_apply_summary(facts: list[dict[str, Any]], trade_rows: dict[str, int]) -> dict[str, Any]:
    best = best_facts_by_era(facts)
    tiers: dict[str, int] = {}
    tier_rows: dict[str, int] = {}
    usable_eras = 0
    usable_rows = 0
    cohort_rows = sum(trade_rows.values())
    contested_rows = 0
    for era, fact in best.items():
        tier = str(fact.get("verification_state"))
        rows = trade_rows.get(era, 0)
        tiers[tier] = tiers.get(tier, 0) + 1
        tier_rows[tier] = tier_rows.get(tier, 0) + rows
        contested = "contested" in (fact.get("flags") or [])
        usable = tier in {"verified", "corroborated"} or (
            tier == "openfigi_asserted" and not contested
        )
        if usable:
            usable_eras += 1
            usable_rows += rows
        if contested:
            contested_rows += rows
    return {
        "best_tier_counts": dict(sorted(tiers.items())),
        "best_tier_trade_rows": dict(sorted(tier_rows.items())),
        "usable_default_eras": usable_eras,
        "usable_default_trade_rows": usable_rows,
        "contested_trade_rows": contested_rows,
        "cohort_trade_rows": cohort_rows,
        "usable_default_row_share": round(usable_rows / cohort_rows, 6) if cohort_rows else None,
    }


def write_outputs(root: Path, rows: pl.DataFrame, summary: dict[str, Any]) -> None:
    root.mkdir(parents=True, exist_ok=True)
    rows.write_csv(root / "adjudication_rows.csv")
    (root / "adjudication_summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    lines = [
        "# OpenFIGI Contested Adjudication",
        "",
        f"- Generated: `{summary['generated_at']}`",
        f"- Contested best-tier facts evaluated: `{summary['contested_best_facts']}`",
        f"- Non-best contested facts skipped: `{summary['contested_non_best_facts_skipped']}`",
        f"- Applied: `{summary['applied']}`",
        "",
        "## Dispositions",
        "",
    ]
    for disposition, stats in summary["dispositions"].items():
        lines.append(
            f"- `{disposition}`: `{stats['eras']}` eras / `{stats['trade_rows']:,}` trade rows"
        )
    lines.extend(["", "## Match Rules", ""])
    for key, value in sorted(summary["disposition_match_rules"].items()):
        lines.append(f"- `{key}`: `{value}`")
    lines.extend(["", "## Reference Sources", ""])
    for key, value in sorted(summary["reference_sources"].items()):
        lines.append(f"- `{key}`: `{value}`")
    post = summary.get("post_apply")
    if post:
        lines.extend(
            [
                "",
                "## Post Apply",
                "",
                f"- Best-tier counts: `{post['best_tier_counts']}`",
                f"- Usable default eras: `{post['usable_default_eras']}`",
                f"- Usable default trade rows: `{post['usable_default_trade_rows']:,}`",
                f"- Usable default row share: `{post['usable_default_row_share']}`",
            ]
        )
    (root / "adjudication_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
