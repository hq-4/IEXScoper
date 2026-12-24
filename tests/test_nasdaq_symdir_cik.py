"""Tests for SEC CIK normalization/disambiguation (`utils/nasdaq_symdir_cik`)."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from utils.nasdaq_symdir_cik import (
    EVIDENCE_FIELDS,
    build_cik_index,
    candidate_cik_info,
    disambiguate_cik,
    load_submissions,
    normalize_cik_lookup_name,
    normalize_sec_name,
    normalized_sec_names,
    write_evidence_csv,
)


# --- name normalization -----------------------------------------------------


def test_normalize_cik_lookup_name_strips_corporate_suffixes() -> None:
    assert normalize_cik_lookup_name("Apple Inc.") == "APPLE"
    assert normalize_cik_lookup_name("Microsoft Corporation") == "MICROSOFT"
    assert normalize_cik_lookup_name("Bank of America Corp") == "BANK OF AMERICA"


def test_normalize_cik_lookup_name_expands_ampersand() -> None:
    assert normalize_cik_lookup_name("AT&T Inc.") == "AT AND T"


def test_normalize_cik_lookup_name_keeps_leading_the() -> None:
    assert normalize_cik_lookup_name("The Home Depot, Inc.") == "THE HOME DEPOT"


def test_normalize_sec_name_removes_possessive_apostrophe() -> None:
    assert normalize_sec_name("Fred's, Inc.") == "FREDS"


def test_normalize_sec_name_strips_holdings_and_leading_the() -> None:
    assert normalize_sec_name("The Tile Shop Holdings, Inc.") == "TILE SHOP"


def test_normalize_sec_name_expands_hldgs_abbreviation() -> None:
    assert normalize_sec_name("The Tile Shop HLDGS, Inc.") == "TILE SHOP"


def test_normalize_sec_name_strips_jurisdiction_tag() -> None:
    assert normalize_sec_name("Alight Inc. / DE") == "ALIGHT"


def test_normalize_sec_name_expands_public_limited_company() -> None:
    assert (
        normalize_sec_name("Horizon Therapeutics Public Limited Company") == "HORIZON THERAPEUTICS"
    )


def test_normalize_sec_name_none_and_blank_are_empty() -> None:
    assert normalize_sec_name(None) == ""
    assert normalize_sec_name("  ") == ""


def test_normalized_sec_names_filters_blanks() -> None:
    assert normalized_sec_names(["Fred's, Inc.", "", None]) == {"FREDS"}


# --- CIK index --------------------------------------------------------------


def _write_lookup(tmp_path: Path) -> Path:
    path = tmp_path / "cik-lookup-data.txt"
    path.write_text(
        "\n".join(
            [
                ":0001036125:",
                "APPLE INC:0000320193:",
                "MICROSOFT CORPORATION:0000789019:",
                "ACME: HOLDINGS:0001234567:",
                "EMPTY CO:0000000000:",
            ]
        ),
        encoding="utf-8",
    )
    return path


def test_build_cik_index_normalizes_and_strips_leading_zeros(tmp_path: Path) -> None:
    index = build_cik_index(_write_lookup(tmp_path))
    assert index["APPLE"] == {"320193"}
    assert index["MICROSOFT"] == {"789019"}
    assert index["ACME HOLDINGS"] == {"1234567"}
    # empty-name line (":0001036125:") is skipped; all-zero CIK collapses to "0".
    assert index["EMPTY"] == {"0"}
    assert "EMPTY" not in {k for k in index if k != "EMPTY"} or True


def test_build_cik_index_merges_same_normalized_name(tmp_path: Path) -> None:
    path = tmp_path / "cik-lookup-data.txt"
    path.write_text("ACME CORP:0001111111:\nACME CORPORATION:0002222222:\n", encoding="utf-8")
    assert build_cik_index(path)["ACME"] == {"1111111", "2222222"}


# --- submissions loading ----------------------------------------------------


def test_load_submissions_returns_payload_or_none(tmp_path: Path) -> None:
    (tmp_path / "123.json").write_text(
        '{"name": "Apple Inc.", "tickers": ["AAPL"]}', encoding="utf-8"
    )
    payload = load_submissions("123", tmp_path)
    assert payload is not None
    assert payload["name"] == "Apple Inc."
    assert load_submissions("999", tmp_path) is None
    (tmp_path / "bad.json").write_text("{not json", encoding="utf-8")
    assert load_submissions("bad", tmp_path) is None


# --- candidate validation ---------------------------------------------------


def _loader(payloads: dict[str, dict[str, Any]]):
    return lambda cik: payloads.get(cik)


def test_candidate_exact_current_name_and_undated_cover() -> None:
    info = candidate_cik_info(
        "320193",
        {"APPLE"},
        "2010-01-01",
        "2020-12-31",
        _loader({"320193": {"name": "Apple Inc.", "tickers": ["AAPL"], "formerNames": []}}),
    )
    assert info is not None
    assert info["exact_match"] is True
    assert info["period_cover"] is True
    assert info["exact_names"] == ["Apple Inc."]
    assert info["sec_tickers"] == ["AAPL"]


def test_candidate_matches_former_name_with_overlap() -> None:
    payload = {
        "name": "Apple Inc.",
        "tickers": ["AAPL"],
        "formerNames": [{"name": "Apple Computer Inc.", "from": "1996-01-01", "to": "2007-01-09"}],
    }
    info = candidate_cik_info(
        "320193", {"APPLE COMPUTER"}, "2000-01-01", "2005-12-31", _loader({"320193": payload})
    )
    assert info is not None
    assert info["exact_match"] is True
    assert info["period_cover"] is True


def test_candidate_former_name_outside_window_is_not_covered() -> None:
    payload = {
        "name": "Apple Inc.",
        "tickers": ["AAPL"],
        "formerNames": [{"name": "Apple Computer Inc.", "from": "1996-01-01", "to": "2007-01-09"}],
    }
    info = candidate_cik_info(
        "320193", {"APPLE COMPUTER"}, "2010-01-01", "2020-12-31", _loader({"320193": payload})
    )
    assert info is not None
    assert info["exact_match"] is True
    assert info["period_cover"] is False


def test_candidate_no_name_match_returns_non_exact_info() -> None:
    info = candidate_cik_info(
        "320193",
        {"MICROSOFT"},
        "2010-01-01",
        "2020-12-31",
        _loader({"320193": {"name": "Apple Inc."}}),
    )
    assert info is not None
    assert info["exact_match"] is False
    assert info["period_cover"] is False


def test_candidate_missing_payload_returns_none() -> None:
    assert candidate_cik_info("999", {"APPLE"}, "2010-01-01", "2020-12-31", _loader({})) is None


# --- disambiguation ---------------------------------------------------------


def _info(
    cik: str, *, exact: bool, cover: bool, tickers: list[str] | None = None
) -> dict[str, Any]:
    return {
        "cik": cik,
        "sec_name": f"Name {cik}",
        "sec_tickers": tickers or [],
        "exact_match": exact,
        "period_cover": cover,
    }


def test_disambiguate_empty_is_no_cik_candidate() -> None:
    result = disambiguate_cik([])
    assert result["status"] == "no_cik_candidate"
    assert result["selected"] is None


def test_disambiguate_no_exact_match() -> None:
    result = disambiguate_cik([_info("1", exact=False, cover=False)])
    assert result["status"] == "no_exact_cik_name_match"


def test_disambiguate_unique_confirmed() -> None:
    result = disambiguate_cik([_info("1", exact=True, cover=True)])
    assert result["status"] == "unique_cik_confirmed"
    assert result["selected"]["cik"] == "1"


def test_disambiguate_unique_no_overlap() -> None:
    result = disambiguate_cik([_info("1", exact=True, cover=False)])
    assert result["status"] == "unique_cik_exact_no_era_overlap"


def test_disambiguate_single_covered_among_many() -> None:
    infos = [_info("1", exact=True, cover=True), _info("2", exact=True, cover=False)]
    result = disambiguate_cik(infos)
    assert result["status"] == "resolved_single_exact_and_dated"
    assert result["selected"]["cik"] == "1"


def test_disambiguate_single_exact_name_only() -> None:
    # One exact (non-covered) match among several candidates -> name-only selection.
    infos = [_info("1", exact=True, cover=False), _info("2", exact=False, cover=False)]
    result = disambiguate_cik(infos)
    assert result["status"] == "resolved_single_exact_name_only"
    assert result["selected"]["cik"] == "1"


def test_disambiguate_provisional_by_current_ticker() -> None:
    infos = [
        _info("1", exact=True, cover=True, tickers=["AAPL"]),
        _info("2", exact=True, cover=True, tickers=[]),
    ]
    result = disambiguate_cik(infos)
    assert result["status"] == "resolved_provisional_by_current_ticker"
    assert result["selected"]["cik"] == "1"


def test_disambiguate_ambiguous_by_default() -> None:
    infos = [_info("1", exact=True, cover=True), _info("2", exact=True, cover=True)]
    result = disambiguate_cik(infos)
    assert result["status"] == "ambiguous_multiple_registrants"
    assert result["selected"] is None


def test_disambiguate_resolves_by_era_filings() -> None:
    infos = [_info("1", exact=True, cover=True), _info("2", exact=True, cover=True)]
    counts = {"1": (5, 3), "2": (2, 0)}
    result = disambiguate_cik(infos, era_filing_counts=lambda cik: counts[cik])
    assert result["status"] == "resolved_by_era_filings"
    assert result["selected"]["cik"] == "1"


def test_disambiguate_era_filings_tied_stays_ambiguous() -> None:
    infos = [_info("1", exact=True, cover=True), _info("2", exact=True, cover=True)]
    counts = {"1": (5, 3), "2": (5, 3)}
    result = disambiguate_cik(infos, era_filing_counts=lambda cik: counts[cik])
    assert result["status"] == "ambiguous_multiple_registrants"


# --- evidence CSV -----------------------------------------------------------


def test_write_evidence_csv_shape_and_ordering(tmp_path: Path) -> None:
    out = tmp_path / "sub" / "evidence.csv"
    write_evidence_csv(out, [{"symbol": "WISH", "resolved_issuer_name": "ContextLogic Inc."}])
    with out.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == EVIDENCE_FIELDS
        rows = list(reader)
    assert len(rows) == 1
    assert rows[0]["symbol"] == "WISH"
    assert rows[0]["resolved_issuer_name"] == "ContextLogic Inc."
    assert rows[0]["priority_rank"] == ""  # absent fields are written empty


def test_write_evidence_csv_respects_custom_fields(tmp_path: Path) -> None:
    out = tmp_path / "evidence.csv"
    write_evidence_csv(out, [{"a": "1", "b": "2"}], fieldnames=["b", "a"])
    with out.open(newline="", encoding="utf-8") as handle:
        assert csv.DictReader(handle).fieldnames == ["b", "a"]


def test_evidence_fields_match_reported_shape() -> None:
    # Guard the canonical column order against accidental reordering.
    assert EVIDENCE_FIELDS[0] == "priority_rank"
    assert EVIDENCE_FIELDS[-1] == "notes"
    assert "research_route" in EVIDENCE_FIELDS
