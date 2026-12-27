"""Issuer-name agreement for OpenFIGI vs SEC/Form-25 corroboration.

The original corroboration check compared `normalize_issuer_name(...)` strings for exact
equality, which (a) used a weaker normalizer than `utils.sec_name_cik_lookup.normalize_name`
(no `/VA/` jurisdiction tags, no dotted abbreviations, no `&`/`AND` joiner equivalence), and
(b) read the Form 25 security *description* column (`catalog_name`) as if it were the issuer
name. Both produced false `*_conflict` flags on eras whose issuer actually agreed with the SEC
reference.

This module centralizes the fixed comparison:

* `usable_reference_name` filters out values that are security descriptions (`Common Stock,
  par value ...`), state tags (`TEXAS` — a Form 25 parser artifact), or bare junk, so they never
  become a conflict reference.
* `issuer_names_agree` compares through `normalize_name` / `strip_security_descriptors` and a
  guarded word-prefix relation (covers OpenFIGI's 28-character truncation and un-expanded
  abbreviations like `ACQ`/`PL`), refusing prefix matches whose extra tokens look like SPAC
  sequel numbering (`II`, `III`, `4`) so two different acquisition vehicles are never merged.
"""

from __future__ import annotations

import re
from typing import Any

import polars as pl

from utils.sec_name_cik_lookup import (
    _is_prefix_relation,
    normalize_name,
    strip_security_descriptors,
)

# Phrases that mark a value as a security description rather than an issuer name. Form 25
# catalog rows carry both fields separately; earlier code fed `catalog_name` (the
# description) into the issuer-name comparison.
_SECURITY_DESCRIPTION_PATTERN = re.compile(
    r"(?i)\b("
    r"common stock|common shares|ordinary shares|preferred stock|preferred shares|"
    r"depositary shares?|depositary receipts?|american depositary|global depositary|"
    r"par value|nominal value|no par value|notes? due|debentures?|warrants?|rights?|"
    r"units?|beneficial interest|limited partnership units?|series [a-z]|class [a-z]|"
    r"closed[- ]end fund|to strike the class|upon to strike"
    r")\b"
)

# Form 25 display names sometimes append the ticker and CIK in parentheses
# ("Anebulo Pharmaceuticals, Inc.  (ANEB)  (CIK 0001815974)"); those annotations are not
# part of the issuer name and would otherwise block word-prefix comparison.
_DISPLAY_ANNOTATION = re.compile(
    r"\s*\([A-Z]{1,6}\)\s*\(CIK\s*\d+\)\s*$|\s*\(CIK\s*\d+\)\s*$", re.IGNORECASE
)

# Form 25 parser frequently leaves the state of incorporation, a document phrase, or other
# stray tag in one of the name fields. Those are never issuer names; rejecting them keeps the
# era on the `uncorroborated` path instead of manufacturing a name conflict.
_JUNK_REFERENCE_NAMES = frozenset(
    {
        "ALABAMA",
        "ALASKA",
        "ARIZONA",
        "ARKANSAS",
        "CALIFORNIA",
        "COLORADO",
        "CONNECTICUT",
        "DELAWARE",
        "FLORIDA",
        "GEORGIA",
        "HAWAII",
        "IDAHO",
        "ILLINOIS",
        "INDIANA",
        "IOWA",
        "KANSAS",
        "KENTUCKY",
        "LOUISIANA",
        "MAINE",
        "MARYLAND",
        "MASSACHUSETTS",
        "MICHIGAN",
        "MINNESOTA",
        "MISSISSIPPI",
        "MISSOURI",
        "MONTANA",
        "NEBRASKA",
        "NEVADA",
        "NEW HAMPSHIRE",
        "NEW JERSEY",
        "NEW MEXICO",
        "NEW YORK",
        "NORTH CAROLINA",
        "NORTH DAKOTA",
        "OHIO",
        "OKLAHOMA",
        "OREGON",
        "PENNSYLVANIA",
        "RHODE ISLAND",
        "SOUTH CAROLINA",
        "SOUTH DAKOTA",
        "TENNESSEE",
        "TEXAS",
        "UTAH",
        "VERMONT",
        "VIRGINIA",
        "WASHINGTON",
        "WEST VIRGINIA",
        "WISCONSIN",
        "WYOMING",
        "GRAND CAYMAN",
        "CAYMAN ISLANDS",
        "UNITED STATES",
        "AMERICAN",
        "CAPITAL MARKET",
        "EXCHANGE",
        "EXCHANGE LLC",
        "LLC)",
        "THE STOCK MARKET",
        "CLOSED END FUND",
        "THE",
        "PLEASE",
        "PLEASE PLACE",
        "VALUE",
    }
)

# Whole-token prefix extras that indicate a different entity in a numbered series (SPAC
# sequels: "XYZ Acquisition Corp II" vs "...III"; or numeric series) rather than truncation.
_SEQUEL_TOKEN = re.compile(r"^(?:I{1,3}|IV|V|VI{1,3}|IX|X{1,3}|\d+)$")


def usable_reference_name(value: Any) -> str | None:
    """Return the trimmed name when `value` plausibly denotes an issuer, else None."""
    text = _DISPLAY_ANNOTATION.sub("", str(value or "")).strip()
    if len(text) < 3 or ";" in text or ":" in text:
        return None
    if _SECURITY_DESCRIPTION_PATTERN.search(text):
        return None
    normalized = normalize_name(text)
    if not normalized:
        return None
    if normalized in _JUNK_REFERENCE_NAMES:
        return None
    return text


def issuer_names_agree(first: Any, second: Any) -> tuple[bool, str]:
    """Return `(agree, rule)` comparing two issuer names.

    Rules, in priority order: `exact` (normalized equality), `descriptor_exact` (after
    stripping trailing OpenFIGI security descriptors), `prefix` (same-position final-token
    truncation or extra trailing tokens, both guarded), else `distinct`.
    """
    if not first or not second:
        return False, "missing"
    first_norm, second_norm = normalize_name(first), normalize_name(second)
    if first_norm and first_norm == second_norm:
        return True, "exact"
    first_stripped = normalize_name(strip_security_descriptors(str(first)))
    second_stripped = normalize_name(strip_security_descriptors(str(second)))
    if first_stripped and first_stripped == second_stripped:
        return True, "descriptor_exact"
    if _safe_prefix_relation(tuple(first_stripped.split()), tuple(second_stripped.split())):
        return True, "prefix"
    return False, "distinct"


def _safe_prefix_relation(first: tuple[str, ...], second: tuple[str, ...]) -> bool:
    if not (first and second):
        return False
    if not _is_prefix_relation(first, second):
        return False
    shorter, longer = (first, second) if len(first) <= len(second) else (second, first)
    extra = longer[len(shorter) :]
    return not any(_SEQUEL_TOKEN.match(token) for token in extra)


def build_form25_reference_names(matches: pl.DataFrame) -> dict[str, str]:
    """One usable issuer name per era from Form 25 catalog rows.

    Prefers `catalog_issuer` (the issuer field); falls back to `catalog_name` only when it
    passes `usable_reference_name` (some catalog rows carry the issuer in `catalog_name`
    with `catalog_issuer` empty)."""
    names: dict[str, str] = {}
    if matches.is_empty():
        return names
    columns = set(matches.columns)
    for row in matches.iter_rows(named=True):
        if row.get("source") != "sec_form25" or row["symbol_era_id"] in names:
            continue
        candidate = None
        for column in ("catalog_issuer", "catalog_name"):
            if column in columns:
                candidate = usable_reference_name(row.get(column))
                if candidate:
                    break
        if candidate:
            names[row["symbol_era_id"]] = candidate
    return names


def build_sec_reference_names(sec_enriched: pl.DataFrame | None) -> dict[str, str]:
    if sec_enriched is None or "sec_name" not in sec_enriched.columns:
        return {}
    names: dict[str, str] = {}
    for row in sec_enriched.select(["symbol_era_id", "sec_name"]).iter_rows(named=True):
        if row["sec_name"]:
            names[row["symbol_era_id"]] = str(row["sec_name"])
    return names
