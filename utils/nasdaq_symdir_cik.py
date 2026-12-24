"""SEC name normalization and CIK disambiguation for the snapshot curation pipeline.

Reproduces the SEC-side logic from ``build_top250_report.py``, ``enrich_cik_evidence.py``
and ``batch2_stage_b.py``: build a normalized name -> CIK index from the SEC
``cik-lookup-data.txt`` dump, then validate/disambiguate each candidate CIK against its
SEC submissions metadata (current name + dated ``formerNames`` intervals).

Two normalizers are used on purpose: ``normalize_cik_lookup_name`` (the lookup index) and
``normalize_sec_name`` (matching directory issuers against registrant current/former
names, where parentheticals, jurisdiction tags, ADR markers and abbreviation quirks must
be normalized away before an exact token comparison).

``disambiguate_cik`` turns validated candidates into a single status + selection using the
same precedence the scratch pipeline used. The era-filing tiebreak (which needs live SEC
filing history) is optional and injectable so the core stays network-free.

[CA][IV][CMV][KBT]
"""

from __future__ import annotations

import csv
import json
import re
import time
import unicodedata
import urllib.request
from collections import defaultdict
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

# Canonical evidence CSV column order (matches the reports' name-evidence shape).
EVIDENCE_FIELDS = [
    "priority_rank",
    "volume_rank",
    "symbol",
    "symbol_era_id",
    "first_day",
    "last_day",
    "trade_rows",
    "research_route",
    "resolved_issuer_name",
    "directory_raw_names",
    "directory_cleaned_names",
    "in_era_snapshot_count",
    "near_snapshot_count",
    "snapshot_first_date",
    "snapshot_last_date",
    "snapshot_exchange",
    "evidence_primary_url",
    "evidence_secondary_url",
    "evidence_source",
    "confidence",
    "review_flag",
    "sec_cik_candidates",
    "notes",
]

_LOOKUP_SUFFIXES = frozenset(
    {
        "INC",
        "INCORPORATED",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PLC",
        "NV",
        "SA",
        "AG",
        "LLC",
        "LP",
        "THE",
    }
)

# Descriptor noise to drop before the corporate-suffix strip.
_SEC_PRE_SUFFIXES = frozenset(
    {"THE", "NEW", "COMMON", "STOCK", "SHARES", "SHARE", "COMMOM", "STC0K", "STCK"}
)

_SEC_SUFFIXES = frozenset(
    {
        "INC",
        "INCORPORATED",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PLC",
        "NV",
        "SA",
        "AG",
        "LLC",
        "LP",
        "HOLDING",
        "HOLDINGS",
    }
)

DEFAULT_USER_AGENT = "IEXScoper research admin@example.com"
DEFAULT_TIMEOUT = 20
DEFAULT_RETRIES = 3
DEFAULT_BACKOFF = 1.5


def normalize_cik_lookup_name(value: str) -> str:
    """Normalize a name for the ``cik-lookup-data.txt`` index.

    ASCII-fold, uppercase, ``&`` -> `` AND ``, collapse non-alphanumerics, then strip a
    trailing ``THE`` and any trailing corporate suffix.
    """
    s = (
        unicodedata.normalize("NFKD", value)
        .encode("ascii", "ignore")
        .decode()
        .upper()
        .replace("&", " AND ")
    )
    s = re.sub(r"[^A-Z0-9]+", " ", s).strip()
    tokens = s.split()
    while tokens and tokens[-1] in _LOOKUP_SUFFIXES:
        tokens.pop()
    return " ".join(tokens)


def normalize_sec_name(value: str | None) -> str:
    """Normalize a directory issuer or SEC registrant name for exact comparison.

    Drops parentheticals, jurisdiction tags (``/DE``), ADR markers, the ``HLDGS``
    abbreviation and the ``PUBLIC LIMITED COMPANY`` expansion, then strips descriptor and
    corporate-suffix tokens from the tail and a leading ``THE``.
    """
    s = (
        unicodedata.normalize("NFKD", value or "")
        .encode("ascii", "ignore")
        .decode()
        .upper()
        .replace("&", " AND ")
    )
    s = re.sub(r"['’]", "", s)
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"/\s*ADR\s*/?", " ", s)
    s = re.sub(r"/\s*[A-Z]{2,4}\s*/?", " ", s)
    s = re.sub(r"\bHLDGS\b", "HOLDINGS", s)
    s = re.sub(r"\bPUBLIC LIMITED COMPANY\b|\bPUBLIC LTD CO\b", " PLC ", s)
    s = re.sub(r"[^A-Z0-9]+", " ", s).strip()
    tokens = s.split()
    while tokens and tokens[-1] in _SEC_PRE_SUFFIXES:
        tokens.pop()
    while tokens and tokens[-1] in _SEC_SUFFIXES:
        tokens.pop()
    if tokens and tokens[0] == "THE":
        tokens = tokens[1:]
    return " ".join(tokens)


def normalized_sec_names(names: Iterable[str | None]) -> set[str]:
    """Normalize a collection of directory issuer names into a comparison set."""
    return {normalize_sec_name(name) for name in names if name}


def build_cik_index(cik_lookup_path: Path) -> dict[str, set[str]]:
    """Build ``{normalized_name: {cik, ...}}`` from SEC's ``cik-lookup-data.txt``.

    Each non-empty-name line is ``NAME:CIK:``; names may themselves contain colons, so
    the split is taken from the right. Leading zeros on CIKs are stripped (``"0"`` kept).
    """
    index: dict[str, set[str]] = defaultdict(set)
    for line in cik_lookup_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith(":") or line.count(":") < 2:
            continue
        name, cik, _ = line.rsplit(":", 2)
        key = normalize_cik_lookup_name(name)
        if key:
            index[key].add(cik.strip().lstrip("0") or "0")
    return dict(index)


def load_submissions(cik: str, submissions_dir: Path) -> dict[str, Any] | None:
    """Load a cached SEC submissions payload for ``cik``; ``None`` if missing/corrupt."""
    path = submissions_dir / f"{cik}.json"
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text())
    except (json.JSONDecodeError, OSError, UnicodeDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def candidate_cik_info(
    cik: str,
    name_norms: set[str],
    win_start: str,
    win_end: str,
    load: Callable[[str], dict[str, Any] | None],
    *,
    normalize: Callable[[str], str] = normalize_sec_name,
) -> dict[str, Any] | None:
    """Validate one candidate CIK against its submissions metadata.

    A candidate is an *exact* match when its current name or any ``formerNames`` entry
    normalizes into ``name_norms``. ``period_cover`` is true when the current name is
    undated or a matching dated former-name interval overlaps ``[win_start, win_end]``.
    """
    payload = load(cik)
    if not payload:
        return None
    current = payload.get("name", "")
    formers = payload.get("formerNames") or []
    all_names: list[tuple[str, str | None, str | None]] = [(current, None, None)] + [
        (f.get("name", ""), (f.get("from") or "")[:10], (f.get("to") or "")[:10]) for f in formers
    ]
    exact: list[str] = []
    cover = False
    for name, from_, to_ in all_names:
        if normalize(name) in name_norms:
            exact.append(name)
            if from_ is None and to_ is None:
                cover = True
            elif (not to_ or to_ >= win_start) and (not from_ or from_ <= win_end):
                cover = True
    return {
        "cik": cik,
        "sec_name": current,
        "sec_tickers": payload.get("tickers") or [],
        "entity_type": payload.get("entityType"),
        "exact_names": sorted(set(exact)),
        "exact_match": bool(exact),
        "period_cover": cover,
        "former_names": [f.get("name", "") for f in formers][:6],
    }


def disambiguate_cik(
    infos: list[dict[str, Any]],
    *,
    era_filing_counts: Callable[[str], tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Pick a single CIK from validated candidates, returning ``{status, selected, note}``.

    ``infos`` is the list of ``candidate_cik_info`` results for one era; ``selected`` is an
    info dict or ``None``. Precedence: unique confirmed > unique (no era overlap) > single
    exact+dated > single exact > single current-ticker > era-filing tiebreak > ambiguous.
    ``era_filing_counts`` (``cik -> (total, operating)``), when supplied, resolves an
    otherwise-ambiguous multi-registrant era by filing activity.
    """
    if not infos:
        return _result("no_cik_candidate", None, _NO_MATCH_NOTE)
    exact = [info for info in infos if info["exact_match"]]
    covered = [info for info in exact if info["period_cover"]]
    if not exact:
        return _result("no_exact_cik_name_match", None, _NO_MATCH_NOTE)
    if len(infos) == 1 and covered:
        return _result("unique_cik_confirmed", exact[0], "")
    if len(infos) == 1:
        return _result("unique_cik_exact_no_era_overlap", exact[0], _NO_OVERLAP_NOTE)
    if len(covered) == 1:
        return _result("resolved_single_exact_and_dated", covered[0], _SINGLE_NOTE)
    if len(exact) == 1:
        return _result("resolved_single_exact_name_only", exact[0], _SINGLE_NOTE)
    with_tickers = [info for info in covered if info["sec_tickers"]]
    if len(with_tickers) == 1:
        return _result("resolved_provisional_by_current_ticker", with_tickers[0], _TICKER_NOTE)
    if era_filing_counts is not None:
        ranked = _rank_by_era_filings(covered, era_filing_counts)
        if ranked:
            top = ranked[0]
            rest = ", ".join(f"{i['cik']}={i['era_operating_filings']}" for i in ranked[1:])
            note = (
                f"Selected among {len(ranked)} same-name registrants by era filing "
                f"activity ({top['era_operating_filings']} operating filings vs {rest})."
            )
            return _result("resolved_by_era_filings", top, note)
    return _result("ambiguous_multiple_registrants", None, _AMBIGUOUS_NOTE)


def write_evidence_csv(
    path: Path,
    rows: list[dict[str, Any]],
    fieldnames: list[str] | None = None,
) -> None:
    """Write evidence rows to CSV in the canonical column order, creating parent dirs."""
    fields = fieldnames or EVIDENCE_FIELDS
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key, "") for key in fields})


def fetch_submissions(
    cik: str,
    submissions_dir: Path,
    *,
    user_agent: str = DEFAULT_USER_AGENT,
    timeout: int = DEFAULT_TIMEOUT,
    retries: int = DEFAULT_RETRIES,
    backoff: float = DEFAULT_BACKOFF,
) -> dict[str, Any] | None:
    """Fetch a CIK's submissions JSON into ``submissions_dir`` (cache-first).

    Network-only helper; never called by unit tests. Returns the parsed payload or
    ``None`` after exhausting retries.
    """
    dest = submissions_dir / f"{cik}.json"
    if dest.exists() and dest.stat().st_size > 0:
        try:
            return json.loads(dest.read_text())
        except (json.JSONDecodeError, OSError, UnicodeDecodeError):
            pass
    url = f"https://data.sec.gov/submissions/CIK{int(cik):010d}.json"
    for attempt in range(retries):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": user_agent})
            with urllib.request.urlopen(request, timeout=timeout) as response:
                data = response.read()
            if len(data) > 200:
                submissions_dir.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(data)
            return json.loads(data)
        except (OSError, json.JSONDecodeError):
            time.sleep(backoff * (attempt + 1))
    return None


def _rank_by_era_filings(
    infos: list[dict[str, Any]], era_filing_counts: Callable[[str], tuple[int, int]]
) -> list[dict[str, Any]]:
    """Rank same-name candidates by era filing activity, keeping only decisive leaders."""
    ranked = []
    for info in infos:
        total, operating = era_filing_counts(info["cik"])
        ranked.append({**info, "era_filings": total, "era_operating_filings": operating})
    ranked.sort(
        key=lambda item: (
            item["era_operating_filings"],
            item["era_filings"],
            len(item["sec_tickers"]),
        ),
        reverse=True,
    )
    if not ranked or ranked[0]["era_operating_filings"] <= 0:
        return []
    if len(ranked) == 1 or ranked[0]["era_operating_filings"] > ranked[1]["era_operating_filings"]:
        return ranked
    return []


def _result(status: str, selected: dict[str, Any] | None, note: str) -> dict[str, Any]:
    return {"status": status, "selected": selected, "note": note}


_NO_MATCH_NOTE = "No exact normalized-name match in SEC submissions or company-search candidates."
_NO_OVERLAP_NOTE = (
    "Unique exact normalized-name CIK match, but its SEC name interval does not overlap "
    "the snapshot window; verify before use."
)
_SINGLE_NOTE = "Single candidate among multiple with exact normalized name match; verify registrant preference."
_TICKER_NOTE = (
    "Selected among same-name registrants because only this candidate has active SEC "
    "tickers; verify before use."
)
_AMBIGUOUS_NOTE = "Multiple SEC registrants share the normalized name; CIK left for manual choice."
