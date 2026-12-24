"""Instrument-lane parent-issuer resolution helpers.

Pure, dependency-light logic that routes the 116 fund/ETN/preferred/ADRs/SPAC rows of
`reports/dead-ticker-review/instrument-lane-curation/instrument_lane_rows.csv` through the
same derivative/parent-identity concepts as `utils/derivative_identity_resolution.py`,
but *without* inventing any filing evidence. For each lane row we:

  1. derive a parent root symbol and a cleaned parent-issuer name,
  2. identify the parent issuer's CIK (the row's existing `selected_cik`, or an exact
     normalized-name match against the SEC name->CIK lookup cache), and
  3. flag whether parent/security-action evidence is *available* from the cached SEC
     submissions metadata (a terminal 25/15/N-8F filing near the child's last day) versus
     *missing* (no CIK, no cached submissions, or no filing in the window).

Nothing here performs a network call, reads a filing document body, or fabricates a filing.
The batch driver `utils/build_instrument_lane_resolution.py` owns all file I/O (input CSV,
SEC name lookup, cached submissions payloads) and keeps those concerns out of these
testable pure helpers.

Why the submissions cache's own `name`/`formerNames`/`tickers` fields are *not* used for
CIK resolution here: the cached `sec_submissions/{cik}.json` payloads are a strict subset
of the SEC name->CIK lookup cache (`cik-lookup-data.txt`, ~990k unambiguous normalized
names), and their `tickers` field reflects *current* listings only — dead parent tickers
(ETP, NS, FRC, VER, NRZ, …) never appear there, so a ticker match is impossible by
construction. The submissions cache is therefore used only for the evidence-availability
check in (c), which is what it is genuinely good for.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import timedelta
from typing import Any

from utils.derivative_identity_resolution import parent_root_symbol
from utils.sec_identity_evidence import parse_day
from utils.sec_name_cik_lookup import normalize_name, strip_security_descriptors

# --- CIK / name normalization ---------------------------------------------------------

# SEC's name cache writes compact legal abbreviations with a trailing period ("L.P.",
# "S.A.", "N.V."), which `normalize_name`'s DOTTED_ABBREVIATION already fuses. The lane
# CSV's `parent_issuer_hint` sometimes drops that trailing period ("Nustar Energy L.P"),
# which otherwise survives as two stray tokens "L P" and blocks an otherwise-exact match.
# Narrow by construction: only "X.Y" with *no* trailing period, never "X.Y." (already
# handled upstream), so a genuine multi-token phrase can't be over-fused.
_DOTTED_ABBREV_NO_TRAILING_DOT = re.compile(r"\b([A-Z])\.([A-Z])(?!\.)\b")


def parent_name_normalize(value: Any) -> str:
    """Normalize a parent-issuer name for exact matching: fuse a trailing-period-less
    dotted abbreviation ("L.P" -> "LP"), then delegate to `sec_name_cik_lookup`'s
    battle-tested `normalize_name` (jurisdiction tags, legal suffixes, joiner words)."""
    text = str(value or "").upper()
    text = _DOTTED_ABBREV_NO_TRAILING_DOT.sub(r"\1\2", text)
    return normalize_name(text)


# --- Parent root symbol --------------------------------------------------------------

_PREFERRED_NAME_HINT = re.compile(
    r"PREFERRED|DEPOSITARY|TRUST PREFERENCE|MANDATORY CONVERTIBLE", re.IGNORECASE
)
# Trailing single-letter share-class/preferred suffixes stripped from no-separator symbols
# whose security description is preferred/depositary-shaped. Ordered so "P"/"O" (preferred,
# old) win before the more generic share-class letters, and so NYMTM/NYMTN both collapse to
# NYMT and BDXB/BDXA both collapse to BDX. Gated on `_PREFERRED_NAME_HINT` so a 4-letter
# fund or ADR symbol is never accidentally truncated.
_PREFERRED_SUFFIX_LETTERS = ("P", "O", "M", "N", "X", "A", "B")
_SPAC_SUFFIXES = ("+", "=")  # warrant / unit


def derive_parent_root(symbol: str, instrument_type: str = "", name: str = "") -> str:
    """Best-effort parent ticker root for a derivative/instrument symbol.

    Falls through the existing `parent_root_symbol` (dash/dot separators and W/WT/WTS/RT
    warrant suffixes), then SPAC warrant/unit suffixes (+/=), then the trailing
    preferred-share letter on preferred/depositary-shaped symbols. Returns "" when no
    structural parent root exists (funds, ETNs, ADRs, plain common symbols).
    """
    value = (symbol or "").strip().upper()
    root = parent_root_symbol(value, instrument_type)
    if root:
        return root
    if value.endswith(_SPAC_SUFFIXES) and len(value) > 1:
        return value[:-1]
    # ADRs ("American Depositary Shares") are the listing themselves — they have no
    # separate parent ticker root, and their "Depositary" must not trip the
    # preferred-suffix strip below (e.g. DCM -> DC would be wrong).
    if "AMERICAN DEPOSITARY" in (name or "").upper():
        return ""
    if _PREFERRED_NAME_HINT.search(name or ""):
        for suffix in _PREFERRED_SUFFIX_LETTERS:
            if value.endswith(suffix) and len(value) - len(suffix) >= 2:
                return value[: -len(suffix)]
    return ""


# --- Parent-issuer name candidates ----------------------------------------------------

# A security description begins at the first of these tokens, so everything before it is the
# issuer's own name. Used as a *fallback* only after the full and descriptor-stripped name
# both fail an exact match, and the result is still required to exact-match a single CIK
# (ambiguous means no match, never a guess).
# Trailing `(?=\s|$)` (not `\b`) so a rate like "5.75%" — which ends in a non-word
# character — still terminates the descriptor.
_SECURITY_DESCRIPTOR_START = re.compile(
    r"\s+(?:DEPOSITARY|PREFERRED SHARES?|PREFERRED STOCK|PREFERRED UNITS|PERPETUAL"
    r"|FIXED-TO-FLOATING|FIXED-RATE|FLOATING RATE|MANDATORY CONVERTIBLE"
    r"|SERIES [A-Z]|\d+(?:\.\d+)?\s?%|NOTES DUE|GLOBAL NOTES|CLOSED END FUND"
    r"|TRUST PREFERENCE|COMMON STOCK|COMMON SHARES? OF BENEFICIAL INTEREST)(?=\s|$)",
    re.IGNORECASE,
)


def leading_issuer_name(value: Any) -> str:
    """Extract the issuer's own name from a security description, e.g.
    "SVB Financial Group - Depositary Shs ..." -> "SVB Financial Group -"."""
    text = strip_security_descriptors(str(value or ""))
    match = _SECURITY_DESCRIPTOR_START.search(text)
    if match:
        text = text[: match.start()]
    return text.strip(" -|,/").strip()


def candidate_parent_names(row: dict[str, Any]) -> list[str]:
    """Ordered parent-issuer name candidates for a lane row, cheapest/most-certain first:
    full hint, full security name, the full `instrument_reason` description, then each one's
    descriptor-stripped / leading-issuer extraction. A literal route string
    (`instrument_or_fund_review`, `ok`) in `instrument_reason` means the description was
    empty and is skipped. Finally, a leading "The " is dropped as a query-side fallback
    (SEC sorts "The X Corp" under "X" via a "/THE" tag), only ever against an unambiguous
    single-CIK match downstream."""
    hint = str(row.get("parent_issuer_hint") or "").strip()
    issuer = str(row.get("issuer_or_security_name") or "").strip()
    reason = str(row.get("instrument_reason") or "").strip()
    if reason in {"instrument_or_fund_review", "ok"}:
        reason = ""
    candidates: list[str] = []
    for value in (hint, issuer, reason):
        if not value:
            continue
        candidates.append(value)
        candidates.append(strip_security_descriptors(value))
        leading = leading_issuer_name(value)
        if leading and leading != value:
            candidates.append(leading)
    stripped_the = [
        item[4:] for item in candidates if item.upper().startswith("THE ") and len(item) > 4
    ]
    candidates.extend(stripped_the)
    seen: set[str] = set()
    return [item for item in candidates if not (item in seen or seen.add(item))]


# --- CIK name index -------------------------------------------------------------------


def build_parent_name_index(lines: Iterable[str]) -> dict[str, str]:
    """Parse the SEC `cik-lookup-data.txt` cache (`NAME:0000CIK:` lines) into an
    unambiguous normalized-name -> unpadded-CIK index. A name that normalizes to more than
    one distinct CIK is dropped entirely (ambiguous means no match), mirroring
    `sec_name_cik_lookup.build_name_cik_index`. See `build_parent_name_indexes` for the
    variant that also returns the dropped ambiguous groups."""
    return build_parent_name_indexes(lines)[0]


def build_parent_name_indexes(
    lines: Iterable[str],
) -> tuple[dict[str, str], dict[str, frozenset[str]]]:
    """Parse the SEC `cik-lookup-data.txt` cache into (unambiguous, ambiguous) indexes.

    `unambiguous` maps normalized-name -> unpadded CIK for names that resolve to exactly
    one registrant. `ambiguous` maps normalized-name -> the set of CIKs it resolves to
    (>= 2), so a caller can surface "this name is ambiguous" distinctly from "no match"
    instead of silently dropping it."""
    index: dict[str, str] = {}
    ambiguous: dict[str, set[str]] = {}
    for line in lines:
        content = line.strip()
        if content.endswith(":"):
            content = content[:-1]
        if ":" not in content:
            continue
        name, cik = content.rsplit(":", 1)
        normalized = parent_name_normalize(name)
        if not normalized or not cik:
            continue
        unpadded = cik.lstrip("0")
        if normalized in ambiguous:
            ambiguous[normalized].add(unpadded)
        elif normalized in index:
            if index[normalized] != unpadded:
                ambiguous[normalized] = {index.pop(normalized), unpadded}
        else:
            index[normalized] = unpadded
    return index, {key: frozenset(value) for key, value in ambiguous.items()}


def match_parent_cik(
    selected_cik: str,
    candidates: Iterable[str],
    name_index: dict[str, str],
    ambiguous_names: dict[str, frozenset[str]] | None = None,
) -> tuple[str, str, str]:
    """Resolve a parent CIK. Returns `(cik, source, reason)` where source is one of
    `selected_cik`, `name_lookup_exact`, `ambiguous`, or `none`.

    The existing `selected_cik` always wins. Otherwise every candidate name is
    normalized and matched in order; the first *unambiguous* exact match wins, while a
    candidate that is ambiguous is remembered. Only if no candidate yields an unambiguous
    match but at least one was ambiguous is `ambiguous` returned (with the candidate CIKs in
    `reason`), so a row with a truncated/ambiguous short name can still fall through to a
    longer, unambiguous name (e.g. "People's" -> ambiguous, but "People's United Financial"
    -> unambiguous)."""
    existing = re.sub(r"\D", "", str(selected_cik or "")).lstrip("0")
    if existing:
        return existing, "selected_cik", ""
    ambiguous_hits: set[str] = set()
    for candidate in candidates:
        normalized = parent_name_normalize(candidate)
        if not normalized:
            continue
        if normalized in name_index:
            return name_index[normalized], "name_lookup_exact", normalized
        if ambiguous_names and normalized in ambiguous_names:
            ambiguous_hits.update(ambiguous_names[normalized])
    if ambiguous_hits:
        return "", "ambiguous", ",".join(sorted(ambiguous_hits))
    return "", "none", ""


# --- Evidence availability from cached submissions metadata ---------------------------

# Regulatory/delisting/deregistration forms (a filing whose *presence* near the child's
# last day means the parent's own submissions metadata already points at a terminal
# security action). Fund closures additionally file N-8F / N-23C3A.
TERMINAL_FORMS = frozenset({"25", "25-NSE", "15", "15-12B", "15-12G", "15-15D", "N-8F", "N-23C3A"})
# Material-event / deal forms that may *carry* a redemption/conversion/delisting notice but
# do not by themselves prove a terminal action.
EVENT_FORMS = frozenset({"8-K", "6-K", "425", "DEFM14A", "S-4", "S-4/A", "SC 13E3", "SC 13E3/A"})
WINDOW_BEFORE_DAYS = 180
WINDOW_AFTER_DAYS = 90


def submission_filing_rows(payload: dict[str, Any]) -> list[dict[str, str]]:
    """Flatten a cached `sec_submissions/{cik}.json` payload's `filings.recent` columns
    into per-filing dicts (form, filing_date, accession). Returns [] for a malformed or
    filing-less payload."""
    recent = (payload or {}).get("filings", {}).get("recent", {})
    if not isinstance(recent, dict):
        return []
    columns = {key: value for key, value in recent.items() if isinstance(value, list)}
    if not columns:
        return []
    count = min(len(value) for value in columns.values())
    rows: list[dict[str, str]] = []
    for index in range(count):
        rows.append(
            {
                "form": str(
                    columns.get("form", [""])[index] if index < len(columns.get("form", [])) else ""
                ),
                "filing_date": str(
                    columns.get("filingDate", [""])[index]
                    if index < len(columns.get("filingDate", []))
                    else ""
                ),
                "accession": str(
                    columns.get("accessionNumber", [""])[index]
                    if index < len(columns.get("accessionNumber", []))
                    else ""
                ),
            }
        )
    return rows


def terminal_filing_evidence(payload: dict[str, Any] | None, last_day: str) -> dict[str, Any]:
    """Flag evidence availability from cached submissions *metadata* (never document text).
    Returns counts and near-window form lists so the caller can route the row without
    inventing a filing."""
    boundary = parse_day(last_day)
    rows = submission_filing_rows(payload) if payload else []
    terminal: list[str] = []
    event: list[str] = []
    for row in rows:
        filed = parse_day(row["filing_date"])
        if not (
            filed
            and boundary
            and boundary - timedelta(days=WINDOW_BEFORE_DAYS)
            <= filed
            <= boundary + timedelta(days=WINDOW_AFTER_DAYS)
        ):
            continue
        form = row["form"].upper()
        if form in TERMINAL_FORMS:
            terminal.append(f"{form}:{row['filing_date']}")
        elif form in EVENT_FORMS:
            event.append(f"{form}:{row['filing_date']}")
    return {
        "has_cache": payload is not None,
        "filing_count": len(rows),
        "terminal_forms": terminal,
        "event_forms": event,
    }


EVIDENCE_TERMINAL_AVAILABLE = "terminal_filing_available"
EVIDENCE_EVENT_AVAILABLE = "event_filing_available"
EVIDENCE_CACHE_MISSING = "submission_cache_missing"
EVIDENCE_PARENT_CIK_MISSING = "parent_cik_missing"
EVIDENCE_PARENT_CIK_AMBIGUOUS = "parent_cik_ambiguous"
EVIDENCE_NO_RELEVANT_FILING = "no_relevant_filing"

NEXT_ACTION = {
    EVIDENCE_TERMINAL_AVAILABLE: "inspect_terminal_filing_document",
    EVIDENCE_EVENT_AVAILABLE: "inspect_event_filing_document",
    EVIDENCE_CACHE_MISSING: "fetch_sec_submissions",
    EVIDENCE_PARENT_CIK_MISSING: "resolve_parent_cik",
    EVIDENCE_PARENT_CIK_AMBIGUOUS: "disambiguate_parent_cik",
    EVIDENCE_NO_RELEVANT_FILING: "manual_research",
}


def evidence_status(
    parent_cik_source: str, has_cache: bool, terminal_forms: list[str], event_forms: list[str]
) -> str:
    if parent_cik_source == "ambiguous":
        return EVIDENCE_PARENT_CIK_AMBIGUOUS
    if parent_cik_source == "none":
        return EVIDENCE_PARENT_CIK_MISSING
    if not has_cache:
        return EVIDENCE_CACHE_MISSING
    if terminal_forms:
        return EVIDENCE_TERMINAL_AVAILABLE
    if event_forms:
        return EVIDENCE_EVENT_AVAILABLE
    return EVIDENCE_NO_RELEVANT_FILING


def next_action(status: str) -> str:
    return NEXT_ACTION[status]


# --- Instrument type ------------------------------------------------------------------


def classify_lane_instrument(
    symbol: str, instrument_reason: str = "", issuer_name: str = ""
) -> str:
    """Classify a lane row into one of the instrument buckets the derivative/parent lane
    actually needs to route: `etn`, `etf`, `closed_end_fund`, `preferred_depositary`,
    `adr`, `spac_warrant`, `spac_unit`, `corporate_debt`, `reit`, or `operating_company`."""
    value = (symbol or "").strip().upper()
    # `instrument_reason` carries the full security description for most rows; a literal
    # route string means the description was empty, so fall back to the issuer name.
    route_strings = {"instrument_or_fund_review", "ok", ""}
    description = (
        instrument_reason if (instrument_reason or "").strip() not in route_strings else ""
    )
    text = f"{issuer_name} {description}".upper()

    if value.endswith(_SPAC_SUFFIXES) and len(value) > 1:
        return "spac_warrant" if value.endswith("+") else "spac_unit"
    if "AMERICAN DEPOSITARY" in text:
        return "adr"
    if "DEPOSITARY" in text or "TRUST PREFERENCE" in text:
        return "preferred_depositary"
    if (
        "PREFERRED" in text
        and "COMMON SHARES OF BENEFICIAL INTEREST" not in text
        and "COMMON STOCK" not in text
    ):
        return "preferred_depositary"
    if "REIT" in issuer_name.upper():
        return "reit"
    if re.search(r"\bETN\b", text):
        return "etn"
    if re.search(r"\bETF\b", text) or "SPDR PORTFOLIO" in text or "ISHARES" in text:
        return "etf"
    if "ACQUISITION CORP" in text or "TONTINE" in text:
        return "spac_warrant" if value.endswith("+") else "spac_unit"
    if re.search(r"NOTES DUE|GLOBAL NOTES", text):
        return "corporate_debt"
    if re.search(r"\bFUND\b|\bTRUST\b|\bINCOME\b|BENEFICIAL INTEREST", text):
        return "closed_end_fund"
    return "operating_company"


INSTRUMENT_ROUTE = {
    "etn": "fund_or_trust_closure",
    "etf": "fund_or_trust_closure",
    "closed_end_fund": "fund_or_trust_closure",
    "preferred_depositary": "preferred_redemption_or_delisting",
    "adr": "share_class_corporate_action",
    "spac_warrant": "warrant_unit_right_security_action",
    "spac_unit": "warrant_unit_right_security_action",
    "corporate_debt": "preferred_redemption_or_delisting",
    "reit": "operating_company_sec_event",
    "operating_company": "operating_company_sec_event",
}


def research_route(instrument_type: str) -> str:
    return INSTRUMENT_ROUTE.get(instrument_type, "manual_syntax_review")
