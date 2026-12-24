from __future__ import annotations

from utils.instrument_lane_resolution import (
    EVIDENCE_CACHE_MISSING,
    EVIDENCE_EVENT_AVAILABLE,
    EVIDENCE_NO_RELEVANT_FILING,
    EVIDENCE_PARENT_CIK_AMBIGUOUS,
    EVIDENCE_PARENT_CIK_MISSING,
    EVIDENCE_TERMINAL_AVAILABLE,
    build_parent_name_index,
    build_parent_name_indexes,
    candidate_parent_names,
    classify_lane_instrument,
    derive_parent_root,
    evidence_status,
    leading_issuer_name,
    match_parent_cik,
    parent_name_normalize,
    research_route,
    terminal_filing_evidence,
)


def test_parent_name_normalize_fuses_trailing_period_less_abbreviation() -> None:
    assert parent_name_normalize("Nustar Energy L.P") == "NUSTAR ENERGY"
    assert parent_name_normalize("Energy Transfer Operating, L.P.") == "ENERGY TRANSFER OPERATING"


def test_derive_parent_root_preferred_suffix() -> None:
    assert derive_parent_root("PACWP", "probable_preferred", "PacWest Bancorp preferred") == "PACW"
    assert derive_parent_root("HBANO", "", "Huntington Bancshares Depositary Shares") == "HBAN"
    assert derive_parent_root("NYMTM", "", "New York Mortgage Trust preferred") == "NYMT"
    assert derive_parent_root("BDXB", "", "Becton Dickinson preferred") == "BDX"


def test_derive_parent_root_spac_and_separator() -> None:
    assert derive_parent_root("CCIV+", "", "Churchill Capital Corp IV") == "CCIV"
    assert derive_parent_root("CVII=", "", "Churchill Capital Corp VII") == "CVII"
    assert derive_parent_root("NYCB-A", "", "New York Community Bancorp") == "NYCB"


def test_derive_parent_root_leaves_plain_symbol_alone() -> None:
    assert derive_parent_root("TVIX", "", "VelocityShares ETN") == ""
    assert derive_parent_root("LIZI", "", "LIZHI INC ADR") == ""


def test_derive_parent_root_adr_has_no_preferred_strip() -> None:
    # "Depositary" inside "American Depositary Shares" must not trigger the preferred
    # trailing-letter strip (DCM -> DC would be wrong).
    assert derive_parent_root("DCM", "", "NTT DOCOMO Inc American Depositary Shares") == ""
    assert derive_parent_root("EXTO", "", "Almacenes Exito S.A. American Depositary Share") == ""


def test_leading_issuer_name_strips_security_descriptor() -> None:
    assert (
        leading_issuer_name("SVB Financial Group - Depositary Shs each representing a 1/40th")
        == "SVB Financial Group"
    )
    assert (
        leading_issuer_name("Synovus Financial Corp. Fixed-to-Floating Rate Non-Cumulative")
        == "Synovus Financial Corp."
    )
    assert (
        leading_issuer_name(
            "Paramount Global - 5.75% Series A Mandatory Convertible Preferred Stock"
        )
        == "Paramount Global"
    )


def test_candidate_parent_names_orders_full_then_leading() -> None:
    row = {
        "parent_issuer_hint": "SVB Financial Group - Depositary Shs each representing a 1/40th",
        "issuer_or_security_name": "SVB Financial Group - Depositary Shs each representing a 1/40th",
    }
    names = candidate_parent_names(row)
    assert names[0].startswith("SVB Financial Group - Depositary Shs")
    assert "SVB Financial Group" in names


def test_candidate_parent_names_uses_instrument_reason() -> None:
    row = {
        "parent_issuer_hint": "People's",
        "issuer_or_security_name": "People's",
        "instrument_reason": "People's United Financial, Inc. - Perpetual Preferred Series A",
    }
    names = candidate_parent_names(row)
    assert "People's United Financial, Inc." in names


def test_candidate_parent_names_drops_leading_the() -> None:
    row = {
        "parent_issuer_hint": "The Necessity Retail REIT, Inc",
        "issuer_or_security_name": "The Necessity Retail REIT, Inc.",
        "instrument_reason": "instrument_or_fund_review",
    }
    names = candidate_parent_names(row)
    assert "Necessity Retail REIT, Inc." in names


def test_build_parent_name_index_drops_ambiguous_names() -> None:
    lines = [
        "ACME CORP:0000000001:",
        "ACME CORP /DE/:0000000002:",
        "UNIQUE HOLDINGS INC:0000000003:",
    ]
    index = build_parent_name_index(lines)
    assert "ACME CORP" not in index  # two CIKs normalize identically -> dropped
    # "UNIQUE HOLDINGS INC" -> "UNIQUE" (both HOLDINGS and INC are legal suffixes)
    assert index["UNIQUE"] == "3"


def test_build_parent_name_indexes_keeps_ambiguous_groups() -> None:
    lines = [
        "ACME CORP:0000000001:",
        "ACME CORP /DE/:0000000002:",
        "UNIQUE HOLDINGS INC:0000000003:",
    ]
    index, ambiguous = build_parent_name_indexes(lines)
    assert index["UNIQUE"] == "3"
    assert "ACME" not in index
    assert ambiguous["ACME"] == frozenset({"1", "2"})


def test_match_parent_cik_prefers_selected_cik() -> None:
    cik, source, _ = match_parent_cik("0000000007", ["Acme Corp"], {"ACME": "9"})
    assert cik == "7"
    assert source == "selected_cik"


def test_match_parent_cik_exact_and_ambiguous() -> None:
    index = {"ACME": "9"}
    assert match_parent_cik("", ["Acme Corp"], index) == ("9", "name_lookup_exact", "ACME")
    assert match_parent_cik("", ["Nope Corp"], index) == ("", "none", "")
    ambiguous = {"ACME": frozenset({"1", "2"})}
    # "Acme Corp" is absent from the unambiguous index but present as ambiguous.
    assert match_parent_cik("", ["Acme Corp"], {}, ambiguous) == ("", "ambiguous", "1,2")


def test_match_parent_cik_falls_through_ambiguous_to_longer_name() -> None:
    index = {"PEOPLES UNITED FINANCIAL": "1378946"}
    ambiguous = {"PEOPLES": frozenset({"1", "2", "3"})}
    assert match_parent_cik(
        "", ["People's", "People's United Financial, Inc."], index, ambiguous
    ) == (
        "1378946",
        "name_lookup_exact",
        "PEOPLES UNITED FINANCIAL",
    )


def test_terminal_filing_evidence_filters_window_and_forms() -> None:
    payload = {
        "filings": {
            "recent": {
                "form": ["25-NSE", "8-K", "10-K"],
                "filingDate": ["2023-05-01", "2023-05-02", "2023-05-03"],
                "accessionNumber": ["a", "b", "c"],
            }
        }
    }
    evidence = terminal_filing_evidence(payload, "2023-05-02")
    assert evidence["has_cache"] is True
    assert evidence["terminal_forms"] == ["25-NSE:2023-05-01"]
    assert evidence["event_forms"] == ["8-K:2023-05-02"]


def test_terminal_filing_evidence_none_payload() -> None:
    evidence = terminal_filing_evidence(None, "2023-05-02")
    assert evidence["has_cache"] is False
    assert evidence["terminal_forms"] == []
    assert evidence["event_forms"] == []


def test_evidence_status_priority() -> None:
    assert evidence_status("ambiguous", True, [], []) == EVIDENCE_PARENT_CIK_AMBIGUOUS
    assert evidence_status("none", False, [], []) == EVIDENCE_PARENT_CIK_MISSING
    assert evidence_status("selected_cik", False, [], []) == EVIDENCE_CACHE_MISSING
    assert (
        evidence_status("selected_cik", True, ["25-NSE:2023-05-01"], [])
        == EVIDENCE_TERMINAL_AVAILABLE
    )
    assert evidence_status("selected_cik", True, [], ["8-K:2023-05-01"]) == EVIDENCE_EVENT_AVAILABLE
    assert evidence_status("selected_cik", True, [], []) == EVIDENCE_NO_RELEVANT_FILING


def test_classify_lane_instrument_buckets() -> None:
    assert (
        classify_lane_instrument("TVIX", "Credit Suisse ... VelocityShares ETN", "VelocityShares")
        == "etn"
    )
    assert classify_lane_instrument("SPLG", "SPDR Portfolio S&P 500 ETF", "SPDR") == "etf"
    assert (
        classify_lane_instrument("LIZI", "LIZHI INC. - American Depositary Shares", "LIZHI INC")
        == "adr"
    )
    assert (
        classify_lane_instrument(
            "FRC-N", "First Republic Bank Depositary Shares ... Preferred", "First Republic Bank"
        )
        == "preferred_depositary"
    )
    assert (
        classify_lane_instrument("CCIV+", "instrument_or_fund_review", "Churchill Capital Corp IV")
        == "spac_warrant"
    )
    assert (
        classify_lane_instrument("CVII=", "instrument_or_fund_review", "Churchill Capital Corp VII")
        == "spac_unit"
    )
    assert (
        classify_lane_instrument(
            "GIM", "Templeton Global Income Fund, Inc. Common Stock", "Templeton Global Income Fund"
        )
        == "closed_end_fund"
    )
    assert (
        classify_lane_instrument("TBC", "AT&T Inc. 5.625% Global Notes due 2067", "AT&T Inc")
        == "corporate_debt"
    )
    assert (
        classify_lane_instrument(
            "RTL",
            "Pacer ... ETF | The Necessity Retail REIT, Inc.",
            "The Necessity Retail REIT, Inc.",
        )
        == "reit"
    )


def test_classify_fund_named_preferred_is_not_preferred() -> None:
    # "Nuveen Preferred and Income Term Fund" trades common shares of beneficial interest;
    # the word "Preferred" is the fund's strategy, not a preferred security.
    assert (
        classify_lane_instrument(
            "JPI",
            "Nuveen Preferred and Income Term Fund Common Shares of Beneficial Interest",
            "Nuveen",
        )
        == "closed_end_fund"
    )


def test_research_route_maps_instrument_type() -> None:
    assert research_route("etf") == "fund_or_trust_closure"
    assert research_route("preferred_depositary") == "preferred_redemption_or_delisting"
    assert research_route("spac_warrant") == "warrant_unit_right_security_action"
    assert research_route("adr") == "share_class_corporate_action"
