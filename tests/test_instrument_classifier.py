from __future__ import annotations

import polars as pl

from utils.instrument_classifier import (
    TYPE_FUND_OR_TRUST,
    TYPE_PREFERRED,
    TYPE_RIGHT,
    TYPE_SHARE_CLASS,
    TYPE_UNIT,
    TYPE_UNKNOWN,
    TYPE_WARRANT,
    classify_instrument,
    instrument_hint_expr,
    instrument_reason_expr,
    instrument_type_expr,
)


def test_preferred_patterns() -> None:
    for symbol in ["WFC-X", "SLG-I", "AHL-D", "TNP-B", "BAC-PRA", "ABC-PRC", "BACPRC"]:
        assert classify_instrument(symbol).instrument_type == TYPE_PREFERRED


def test_single_letter_base_pr_strings_are_not_preferred() -> None:
    for symbol in ["RPRX", "APRN", "TPRE", "FPRX", "SPRB"]:
        assert classify_instrument(symbol).instrument_type != TYPE_PREFERRED


def test_share_class_patterns_are_not_preferred() -> None:
    for symbol in ["RDS.A", "LGF.A", "BRK.B"]:
        assert classify_instrument(symbol).instrument_type == TYPE_SHARE_CLASS


def test_warrant_unit_and_right_patterns() -> None:
    expected = {
        "AACIW": TYPE_WARRANT,
        "AACIU": TYPE_UNIT,
        "XYZWS": TYPE_WARRANT,
        "XYZWT": TYPE_WARRANT,
        "ABC RT": TYPE_RIGHT,
        "CCIV+": TYPE_WARRANT,
        "BAC+A": TYPE_WARRANT,
        "CVII=": TYPE_UNIT,
        "BMY^": TYPE_RIGHT,
        "RQI^": TYPE_RIGHT,
        "BAC-I*": TYPE_PREFERRED,
    }
    for symbol, instrument_type in expected.items():
        assert classify_instrument(symbol).instrument_type == instrument_type


def test_ambiguous_feed_markers_stay_unknown() -> None:
    for symbol in ["KVUE#", "DOW#", "T$", "CEQP-", "ISF*"]:
        assert classify_instrument(symbol).instrument_type == TYPE_UNKNOWN


def test_short_common_symbols_are_not_warrants_or_rights() -> None:
    for symbol in ["CART", "VXRT", "SMRT", "UWT", "DWT", "CLWT", "LAWS", "CTWS"]:
        classification = classify_instrument(symbol)
        assert classification.instrument_type not in {TYPE_RIGHT, TYPE_WARRANT}


def test_iex_product_hint_precedence() -> None:
    classification = classify_instrument("AACIW", iex_product_hint="etf")
    assert classification.instrument_type == TYPE_FUND_OR_TRUST


def test_iex_hint_ignored_outside_era_window() -> None:
    # A 2026 ETF reusing a delisted operating company's ticker must not classify the old era.
    classification = classify_instrument(
        "SIX",
        iex_product_hint="etf",
        iex_latest_issuer="GLOBAL X MAGNIFICENT SIX ETF",
        iex_entity_confidence="iex_current_symbol_only",
    )
    assert classification.instrument_type == "probable_operating_company"
    in_era = classify_instrument(
        "SIX",
        iex_product_hint="etf",
        iex_latest_issuer="GLOBAL X MAGNIFICENT SIX ETF",
        iex_entity_confidence="iex_snapshot_overlap",
    )
    assert in_era.instrument_type == TYPE_FUND_OR_TRUST
    assert in_era.instrument_reason == "iex_product_hint_fund_or_trust"


def test_polars_expression_matches_scalar_precedence() -> None:
    frame = pl.DataFrame(
        {
            "symbol": ["AACIW", "WFC-X", "RDS.A", "ABC", "SIX", "SIX"],
            "iex_product_hint": ["etf", None, None, None, "etf", "etf"],
            "iex_latest_issuer": [None] * 6,
            "iex_entity_confidence": [
                "iex_snapshot_overlap",
                "iex_snapshot_overlap",
                "iex_snapshot_overlap",
                "iex_snapshot_overlap",
                "iex_current_symbol_only",
                "iex_snapshot_removed_before_latest",
            ],
        }
    )
    rows = frame.with_columns(instrument_type_expr().alias("instrument_type")).to_dicts()
    assert [row["instrument_type"] for row in rows] == [
        TYPE_FUND_OR_TRUST,
        TYPE_PREFERRED,
        TYPE_SHARE_CLASS,
        "probable_operating_company",
        "probable_operating_company",
        TYPE_FUND_OR_TRUST,
    ]


def test_canonical_openfigi_instrument_overrides_common_symbol() -> None:
    classification = classify_instrument(
        "TVIX", canonical_instrument="fund_etf", canonical_usable=True
    )
    assert classification.instrument_type == TYPE_FUND_OR_TRUST
    assert classification.instrument_reason == "canonical_openfigi_instrument"
    ignored = classify_instrument(
        "TVIX", canonical_instrument="fund_etf", canonical_usable=False
    )
    assert ignored.instrument_type == "probable_operating_company"


def test_lane_instrument_type_overrides_heuristic() -> None:
    classification = classify_instrument(
        "TVIX", lane_instrument_type=TYPE_FUND_OR_TRUST
    )
    assert classification.instrument_type == TYPE_FUND_OR_TRUST
    assert classification.instrument_reason == "lane_security_description"
    # Non-type lane values (ADR, REIT, corporate debt) never override the heuristic.
    assert classify_instrument("ACHL", lane_instrument_type="").instrument_type == (
        "probable_operating_company"
    )


def test_canonical_and_lane_polars_expressions() -> None:
    frame = pl.DataFrame(
        {
            "symbol": ["TVIX", "SPLG", "AAA", "BBB", "CCC", "DDD"],
            "iex_product_hint": [None] * 6,
            "iex_latest_issuer": [None] * 6,
            "iex_entity_confidence": ["iex_snapshot_overlap"] * 6,
            "canonical_identity_instrument": [
                None,
                None,
                "fund_etf",
                "fund_etf",
                "fund_etf",
                "warrant",
            ],
            "canonical_identity_tier": [
                None,
                None,
                "corroborated",
                "openfigi_asserted",
                "openfigi_asserted",
                "corroborated",
            ],
            "canonical_identity_contested": [None, None, None, True, False, None],
            "seed_instrument_type": [TYPE_FUND_OR_TRUST, "", "", "", "", ""],
        }
    )
    rows = frame.with_columns(
        instrument_type_expr(use_canonical=True, use_lane=True).alias("instrument_type"),
        instrument_reason_expr(use_canonical=True, use_lane=True).alias("instrument_reason"),
        instrument_hint_expr(use_canonical=True, use_lane=True).alias("instrument_hint"),
    ).to_dicts()
    assert [row["instrument_type"] for row in rows] == [
        TYPE_FUND_OR_TRUST,  # lane seed
        "probable_operating_company",  # empty seed
        TYPE_FUND_OR_TRUST,  # corroborated canonical
        "probable_operating_company",  # contested canonical ignored
        TYPE_FUND_OR_TRUST,  # non-contested openfigi_asserted canonical
        TYPE_WARRANT,  # canonical warrant
    ]
    assert rows[0]["instrument_reason"] == "lane_security_description"
    assert rows[2]["instrument_reason"] == "canonical_openfigi_instrument"
    assert rows[5]["instrument_hint"] == TYPE_WARRANT
