from __future__ import annotations

import polars as pl

from utils.issuer_name_agreement import (
    build_form25_reference_names,
    build_sec_reference_names,
    issuer_names_agree,
    usable_reference_name,
)


def test_usable_reference_name_rejects_descriptions_and_state_tags() -> None:
    assert usable_reference_name("Class A Common Stock, $0.001 par value") is None
    assert usable_reference_name("Ordinary shares, nominal value £0.001 per share") is None
    assert usable_reference_name("Common Stock") is None
    assert usable_reference_name("TEXAS") is None
    assert usable_reference_name("Please place") is None
    assert usable_reference_name("Closed End Fund") is None
    assert usable_reference_name("Exchange: American") is None
    assert usable_reference_name("") is None
    assert usable_reference_name(None) is None
    assert (
        usable_reference_name("Associated Capital Group, Inc.") == "Associated Capital Group, Inc."
    )
    assert usable_reference_name("Achilles Therapeutics plc") == "Achilles Therapeutics plc"
    assert (
        usable_reference_name("Anebulo Pharmaceuticals, Inc.  (ANEB)  (CIK 0001815974)")
        == "Anebulo Pharmaceuticals, Inc."
    )


def test_issuer_names_agree_exact_and_jurisdiction_variants() -> None:
    assert issuer_names_agree("BARRICK MINING CORP", "BARRICK MINING CORP") == (True, "exact")
    assert issuer_names_agree("ACCENDRA HEALTH INC", "ACCENDRA HEALTH INC/VA/") == (True, "exact")
    assert issuer_names_agree("ALIGHT INC - CLASS A", "Alight, Inc. / Delaware")[0] is True
    assert (
        issuer_names_agree("PETCO HEALTH AND WELLNESS CO", "Petco Health & Wellness Company, Inc.")[
            0
        ]
        is True
    )


def test_issuer_names_agree_descriptor_stripping() -> None:
    assert issuer_names_agree("AKARI THERAPEUTICS PLC-ADR", "Akari Therapeutics Plc") == (
        True,
        "descriptor_exact",
    )


def test_issuer_names_agree_truncation_and_abbreviation_prefix() -> None:
    agree, rule = issuer_names_agree(
        "AMERICAN COASTAL INSURANCE C", "AMERICAN COASTAL INSURANCE Corp"
    )
    assert (agree, rule) == (True, "prefix")
    assert issuer_names_agree(
        "ALPHA METALLURGICAL RESOURCE", "Alpha Metallurgical Resources, Inc."
    )[0]
    assert issuer_names_agree("ACHILLES THERAPEUTICS PL-ADR", "Achilles Therapeutics plc")[0]


def test_issuer_names_agree_blocks_distinct_issuers_and_spac_sequels() -> None:
    assert issuer_names_agree("ATLANTIC COAST ACQ -CW23", "Abpro Holdings, Inc.")[0] is False
    assert (
        issuer_names_agree(
            "ACASIA TECHNOLOGY INC- A", "NP Life Sciences Health Industry Group Inc."
        )[0]
        is False
    )
    assert issuer_names_agree("CHURCHILL CAPITAL", "Churchill Capital Corp IV")[0] is False
    assert issuer_names_agree("SKYE ACQUISITION CORP II", "Skye Acquisition Corp III")[0] is False
    assert issuer_names_agree("", "Alpha Corp") == (False, "missing")


def test_build_form25_reference_names_prefers_catalog_issuer() -> None:
    matches = pl.DataFrame(
        {
            "symbol_era_id": ["AAA#001", "BBB#001", "CCC#001", "DDD#001"],
            "source": ["sec_form25", "sec_form25", "sec_form25", "sec_form25"],
            "catalog_name": [
                "Class A Common Stock, $0.001 par value",
                "Common Stock",
                "Beta Two",
                "Common Stock",
            ],
            "catalog_issuer": ["Associated Capital Group, Inc.", "TEXAS", None, "Beta Two Inc"],
        }
    )
    names = build_form25_reference_names(matches)
    assert names == {
        "AAA#001": "Associated Capital Group, Inc.",
        "CCC#001": "Beta Two",
        "DDD#001": "Beta Two Inc",
    }


def test_build_sec_reference_names() -> None:
    frame = pl.DataFrame(
        {"symbol_era_id": ["AAA#001", "BBB#001"], "sec_name": ["Alpha Corp", None]}
    )
    assert build_sec_reference_names(frame) == {"AAA#001": "Alpha Corp"}
    assert build_sec_reference_names(None) == {}
