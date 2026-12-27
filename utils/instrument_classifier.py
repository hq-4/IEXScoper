from __future__ import annotations

import re
from dataclasses import dataclass

import polars as pl

FUND_PRODUCT_HINTS = ("etf", "etn", "fund_or_trust")

# IEX entity hints describe the issuer of the symbol only when the snapshot match sits in the
# era window. `iex_current_symbol_only` (and other out-of-window confidences) snapshots come
# from a later reuse of the ticker (e.g. a 2026 ETF reusing a delisted operating company's
# symbol) and must not classify the era.
IEX_ERA_HINT_CONFIDENCES = (
    "iex_snapshot_overlap",
    "iex_snapshot_changed_during_window",
    "iex_snapshot_removed_before_latest",
)

TYPE_FUND_OR_TRUST = "probable_fund_or_trust"
TYPE_WARRANT = "probable_warrant"
TYPE_UNIT = "probable_unit"
TYPE_RIGHT = "probable_right"
TYPE_PREFERRED = "probable_preferred"
TYPE_SHARE_CLASS = "probable_share_class"
TYPE_OPERATING_COMPANY = "probable_operating_company"
TYPE_UNKNOWN = "unknown_instrument"

HINT_PREFERRED = "possible_preferred"
HINT_OPERATING_OR_OTHER = "probable_operating_or_other"

REASON_IEX_PRODUCT_HINT = "iex_product_hint_fund_or_trust"
REASON_ISSUER_FUND_HINT = "issuer_name_fund_or_trust"
REASON_WARRANT_SUFFIX = "symbol_warrant_suffix"
REASON_UNIT_SUFFIX = "symbol_unit_suffix"
REASON_RIGHT_SUFFIX = "symbol_right_suffix"
REASON_PREFERRED_SUFFIX = "symbol_preferred_suffix"
REASON_DOT_SHARE_CLASS = "dot_share_class_suffix"
REASON_COMMON_SYMBOL = "common_stock_symbol"
REASON_AMBIGUOUS_SYMBOL = "ambiguous_symbol_pattern"
REASON_CANONICAL_INSTRUMENT = "canonical_openfigi_instrument"
REASON_LANE_DESCRIPTION = "lane_security_description"

# OpenFIGI's authoritative per-era instrument class (`canonical_identity_instrument`, joined
# from the usable canonical identity fact) overrides the symbol regex heuristic. Only classes
# that map onto one of the classifier's types are listed; equity/ADR/REIT classes leave the
# heuristic's operating-company answer untouched.
CANONICAL_INSTRUMENT_TYPES = {
    "fund_etf": TYPE_FUND_OR_TRUST,
    "warrant": TYPE_WARRANT,
    "unit": TYPE_UNIT,
    "right": TYPE_RIGHT,
    "probable_share_class": TYPE_SHARE_CLASS,
    "probable_preferred": TYPE_PREFERRED,
    "preferred": TYPE_PREFERRED,
}

# Curated instrument-lane security descriptions (`data/instrument_lane/lane_instrument_seeds.csv`)
# map lane buckets onto the same types for eras that have no OpenFIGI identity fact at all
# (e.g. TVIX, SPLG, UGAZ — delisted ETNs/ETFs that the 2026 IEX snapshot no longer lists).
LANE_INSTRUMENT_TYPES = {
    "etn": TYPE_FUND_OR_TRUST,
    "etf": TYPE_FUND_OR_TRUST,
    "closed_end_fund": TYPE_FUND_OR_TRUST,
    "spac_warrant": TYPE_WARRANT,
    "spac_unit": TYPE_UNIT,
    "preferred_depositary": TYPE_PREFERRED,
}

VALID_INSTRUMENT_TYPES = frozenset(
    {
        TYPE_FUND_OR_TRUST,
        TYPE_WARRANT,
        TYPE_UNIT,
        TYPE_RIGHT,
        TYPE_PREFERRED,
        TYPE_SHARE_CLASS,
        TYPE_OPERATING_COMPANY,
        TYPE_UNKNOWN,
    }
)

_FUND_ISSUER_PATTERN = r"(?i)\b(etf|etn|fund|trust|portfolio|index|pref)\b"
_PREFERRED_SUFFIX_PATTERN = (
    r"(^[A-Z]{1,5}[- ]PR[A-Z]$)|"
    r"(^[A-Z]{1,5}\.PR[A-Z]$)|"
    r"(^[A-Z]{1,5}[- ][A-Z]$)|"
    r"(^[A-Z]{2,5}PR[A-Z]$)"
)
_DOT_SHARE_CLASS_PATTERN = r"^[A-Z]{1,5}\.[A-Z]$"
_COMMON_SYMBOL_PATTERN = r"^[A-Z]{1,5}$"


@dataclass(frozen=True)
class InstrumentClassification:
    instrument_type: str
    instrument_hint: str
    instrument_reason: str


def classify_instrument(
    symbol: str | None,
    iex_product_hint: str | None = None,
    iex_latest_issuer: str | None = None,
    iex_entity_confidence: str | None = None,
    canonical_instrument: str | None = None,
    canonical_usable: bool = True,
    lane_instrument_type: str | None = None,
) -> InstrumentClassification:
    canonical_type = (
        canonical_instrument_type(canonical_instrument) if canonical_usable else ""
    )
    if canonical_type:
        return _classification(canonical_type, REASON_CANONICAL_INSTRUMENT)
    lane_type = lane_instrument_type if lane_instrument_type in LANE_INSTRUMENT_TYPES.values() else ""
    if lane_type:
        return _classification(lane_type, REASON_LANE_DESCRIPTION)
    if iex_entity_confidence is not None and iex_entity_confidence not in IEX_ERA_HINT_CONFIDENCES:
        iex_product_hint = None
        iex_latest_issuer = None
    product_hint = (iex_product_hint or "").lower()
    normalized_symbol = _normalize_symbol(symbol)
    issuer = iex_latest_issuer or ""

    if product_hint in FUND_PRODUCT_HINTS:
        return _classification(TYPE_FUND_OR_TRUST, REASON_IEX_PRODUCT_HINT)
    if _is_warrant(normalized_symbol):
        return _classification(TYPE_WARRANT, REASON_WARRANT_SUFFIX)
    if _is_unit(normalized_symbol):
        return _classification(TYPE_UNIT, REASON_UNIT_SUFFIX)
    if _is_right(normalized_symbol):
        return _classification(TYPE_RIGHT, REASON_RIGHT_SUFFIX)
    if _is_preferred(normalized_symbol):
        return _classification(TYPE_PREFERRED, REASON_PREFERRED_SUFFIX)
    if _is_share_class(normalized_symbol):
        return _classification(TYPE_SHARE_CLASS, REASON_DOT_SHARE_CLASS)
    if _issuer_has_fund_hint(issuer):
        return _classification(TYPE_FUND_OR_TRUST, REASON_ISSUER_FUND_HINT)
    if _is_common_symbol(normalized_symbol):
        return _classification(TYPE_OPERATING_COMPANY, REASON_COMMON_SYMBOL)
    return _classification(TYPE_UNKNOWN, REASON_AMBIGUOUS_SYMBOL)


def canonical_instrument_type(canonical_instrument: str | None) -> str:
    """Map an OpenFIGI canonical instrument class onto the classifier's type vocabulary."""
    return CANONICAL_INSTRUMENT_TYPES.get(str(canonical_instrument or ""), "")


def lane_instrument_type(lane_bucket: str | None) -> str:
    """Map an instrument-lane bucket (`etn`, `spac_warrant`, ...) onto a classifier type."""
    return LANE_INSTRUMENT_TYPES.get(str(lane_bucket or ""), "")


def instrument_type_expr(use_canonical: bool = False, use_lane: bool = False) -> pl.Expr:
    return _instrument_expr("type", use_canonical=use_canonical, use_lane=use_lane)


def instrument_hint_expr(use_canonical: bool = False, use_lane: bool = False) -> pl.Expr:
    return _instrument_expr("hint", use_canonical=use_canonical, use_lane=use_lane)


def instrument_reason_expr(use_canonical: bool = False, use_lane: bool = False) -> pl.Expr:
    return _instrument_expr("reason", use_canonical=use_canonical, use_lane=use_lane)


def _instrument_expr(field: str, use_canonical: bool = False, use_lane: bool = False) -> pl.Expr:
    conditions = _symbol_condition_exprs()
    values = _field_values(field)
    issuer_fund_value = values["issuer_fund"] if field == "reason" else values["fund"]

    expr = (
        pl.when(conditions["fund"])
        .then(pl.lit(values["fund"]))
        .when(conditions["warrant"])
        .then(pl.lit(values["warrant"]))
        .when(conditions["unit"])
        .then(pl.lit(values["unit"]))
        .when(conditions["right"])
        .then(pl.lit(values["right"]))
        .when(conditions["preferred"])
        .then(pl.lit(values["preferred"]))
        .when(conditions["share_class"])
        .then(pl.lit(values["share_class"]))
        .when(conditions["issuer_fund"])
        .then(pl.lit(issuer_fund_value))
        .when(conditions["common"])
        .then(pl.lit(values["operating"]))
        .otherwise(pl.lit(values["unknown"]))
    )
    if use_lane:
        lane_type = pl.col("seed_instrument_type").fill_null("")
        lane_active = lane_type.is_in(list(LANE_INSTRUMENT_TYPES.values()))
        expr = (
            pl.when(lane_active)
            .then(_type_value_expr(field, lane_type, REASON_LANE_DESCRIPTION))
            .otherwise(expr)
        )
    if use_canonical:
        canonical_type = _canonical_type_expr()
        canonical_active = _usable_canonical_expr() & (canonical_type != "")
        expr = (
            pl.when(canonical_active)
            .then(_type_value_expr(field, canonical_type, REASON_CANONICAL_INSTRUMENT))
            .otherwise(expr)
        )
    return expr


def _canonical_type_expr() -> pl.Expr:
    raw = pl.col("canonical_identity_instrument").fill_null("")
    return raw.replace_strict(CANONICAL_INSTRUMENT_TYPES, default="", return_dtype=pl.String)


def _usable_canonical_expr() -> pl.Expr:
    tier = pl.col("canonical_identity_tier").fill_null("")
    contested = pl.col("canonical_identity_contested").fill_null(False)
    return tier.is_in(["verified", "corroborated"]) | (
        (tier == "openfigi_asserted") & ~contested
    )


def _type_value_expr(field: str, instrument_type: pl.Expr, reason: str) -> pl.Expr:
    if field == "type":
        return instrument_type
    if field == "reason":
        return pl.lit(reason)
    # `hint` derives from the resolved instrument type.
    return (
        pl.when(instrument_type == TYPE_PREFERRED)
        .then(pl.lit(HINT_PREFERRED))
        .when(instrument_type.is_in([TYPE_FUND_OR_TRUST, TYPE_WARRANT, TYPE_UNIT, TYPE_RIGHT]))
        .then(instrument_type)
        .otherwise(pl.lit(HINT_OPERATING_OR_OTHER))
    )


def _symbol_condition_exprs() -> dict[str, pl.Expr]:
    symbol = pl.col("symbol").fill_null("").str.to_uppercase()
    symbol_without_star = symbol.str.replace(r"\*$", "")
    symbol_len = symbol.str.len_chars()
    iex_hint_in_era = pl.col("iex_entity_confidence").is_in(IEX_ERA_HINT_CONFIDENCES)
    return {
        "fund": pl.col("iex_product_hint").is_in(FUND_PRODUCT_HINTS) & iex_hint_in_era,
        "issuer_fund": (
            pl.col("iex_latest_issuer").fill_null("").str.contains(_FUND_ISSUER_PATTERN)
            & iex_hint_in_era
        ),
        "warrant": _warrant_expr(symbol, symbol_len),
        "unit": symbol.str.contains(r"(^|[-. ])U$")
        | ((symbol_len >= 5) & symbol.str.ends_with("U"))
        | symbol.str.ends_with("="),
        "right": symbol.str.contains(r"(^|[-. ])RTS?$") | symbol.str.ends_with("^"),
        "preferred": symbol.str.contains(_PREFERRED_SUFFIX_PATTERN)
        | symbol_without_star.str.contains(_PREFERRED_SUFFIX_PATTERN),
        "share_class": symbol.str.contains(_DOT_SHARE_CLASS_PATTERN),
        "common": symbol.str.contains(_COMMON_SYMBOL_PATTERN),
    }


def _warrant_expr(symbol: pl.Expr, symbol_len: pl.Expr) -> pl.Expr:
    return (
        ((symbol_len >= 5) & symbol.str.ends_with("WS"))
        | ((symbol_len >= 5) & symbol.str.ends_with("WT"))
        | symbol.str.ends_with("WTS")
        | symbol.str.contains(r"(^|[-. ])WTS?$")
        | symbol.str.contains(r"(^|[-. ])WARRANTS?$")
        | symbol.str.contains(r"\+[A-Z]?$")
        | ((symbol_len >= 5) & symbol.str.ends_with("W"))
    )


def _field_values(field: str) -> dict[str, str]:
    if field == "type":
        return _type_values()
    if field == "hint":
        return _hint_values()
    return _reason_values()


def _type_values() -> dict[str, str]:
    return {
        "fund": TYPE_FUND_OR_TRUST,
        "warrant": TYPE_WARRANT,
        "unit": TYPE_UNIT,
        "right": TYPE_RIGHT,
        "preferred": TYPE_PREFERRED,
        "share_class": TYPE_SHARE_CLASS,
        "operating": TYPE_OPERATING_COMPANY,
        "unknown": TYPE_UNKNOWN,
    }


def _hint_values() -> dict[str, str]:
    return {
        "fund": TYPE_FUND_OR_TRUST,
        "warrant": TYPE_WARRANT,
        "unit": TYPE_UNIT,
        "right": TYPE_RIGHT,
        "preferred": HINT_PREFERRED,
        "share_class": HINT_OPERATING_OR_OTHER,
        "operating": HINT_OPERATING_OR_OTHER,
        "unknown": HINT_OPERATING_OR_OTHER,
    }


def _reason_values() -> dict[str, str]:
    return {
        "fund": REASON_IEX_PRODUCT_HINT,
        "issuer_fund": REASON_ISSUER_FUND_HINT,
        "warrant": REASON_WARRANT_SUFFIX,
        "unit": REASON_UNIT_SUFFIX,
        "right": REASON_RIGHT_SUFFIX,
        "preferred": REASON_PREFERRED_SUFFIX,
        "share_class": REASON_DOT_SHARE_CLASS,
        "operating": REASON_COMMON_SYMBOL,
        "unknown": REASON_AMBIGUOUS_SYMBOL,
    }


def _classification(instrument_type: str, reason: str) -> InstrumentClassification:
    return InstrumentClassification(
        instrument_type=instrument_type,
        instrument_hint=_legacy_hint(instrument_type),
        instrument_reason=reason,
    )


def _legacy_hint(instrument_type: str) -> str:
    if instrument_type == TYPE_PREFERRED:
        return HINT_PREFERRED
    if instrument_type in {TYPE_FUND_OR_TRUST, TYPE_WARRANT, TYPE_UNIT, TYPE_RIGHT}:
        return instrument_type
    return HINT_OPERATING_OR_OTHER


def _normalize_symbol(symbol: str | None) -> str:
    return (symbol or "").strip().upper()


def _is_warrant(symbol: str) -> bool:
    return (
        (len(symbol) >= 5 and symbol.endswith(("WS", "WT", "W")))
        or symbol.endswith("WTS")
        or symbol.endswith(("-W", ".W", " W", "-WS", ".WS", " WS", "-WT", ".WT", " WT"))
        or symbol.endswith(("WARRANT", "WARRANTS"))
        or bool(re.search(r"\+[A-Z]?$", symbol))
    )


def _is_unit(symbol: str) -> bool:
    return symbol.endswith(("=", "-U", ".U", " U")) or (len(symbol) >= 5 and symbol.endswith("U"))


def _is_right(symbol: str) -> bool:
    return symbol.endswith(("^", "-RT", ".RT", " RT", "-RTS", ".RTS", " RTS"))


def _is_preferred(symbol: str) -> bool:
    return bool(re.search(_PREFERRED_SUFFIX_PATTERN, symbol.removesuffix("*")))


def _is_share_class(symbol: str) -> bool:
    return bool(re.search(_DOT_SHARE_CLASS_PATTERN, symbol))


def _is_common_symbol(symbol: str) -> bool:
    return bool(re.search(_COMMON_SYMBOL_PATTERN, symbol))


def _issuer_has_fund_hint(issuer: str) -> bool:
    return bool(re.search(_FUND_ISSUER_PATTERN, issuer))
