"""Tests for the NasdaqTrader snapshot curation primitives (`utils/nasdaq_symdir`)."""

from __future__ import annotations

from pathlib import Path

from utils.nasdaq_symdir import (
    Snapshot,
    clean_name,
    discover_snapshots,
    flag_instrument,
    match_symbol_era,
    parse_snapshot,
    snapshot_metadata,
    symbol_variants,
)


def _snapshot(date: str, ts: str, which: str, data: dict[str, list[str]]) -> Snapshot:
    return Snapshot(ts=ts, date=date, which=which, path=Path(f"/tmp/{ts}_{which}.txt"), data=data)


def _write_snapshot(path: Path, lines: list[str]) -> Path:
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


# --- name cleaning ----------------------------------------------------------


def test_clean_name_strips_common_stock_descriptor() -> None:
    assert (
        clean_name("American Airlines Group, Inc. - Common Stock")
        == "American Airlines Group, Inc."
    )


def test_clean_name_strips_adr_descriptor() -> None:
    assert (
        clean_name("Advanced Accelerator Applications S.A. - American Depositary Shares")
        == "Advanced Accelerator Applications S.A."
    )


def test_clean_name_strips_class_descriptor() -> None:
    assert clean_name("ContextLogic Inc. - Class A Common Stock") == "ContextLogic Inc."


def test_clean_name_handles_otherlisted_spacing_and_trailing_space() -> None:
    assert clean_name("Alcoa Corporation Common Stock ") == "Alcoa Corporation"


def test_clean_name_collapses_doubled_issuer_phrase() -> None:
    assert (
        clean_name("Energy Transfer Equity, L.P. Energy Transfer Equity, L.P.")
        == "Energy Transfer Equity, L.P."
    )


def test_clean_name_leaves_plain_issuer_untouched() -> None:
    assert clean_name("Apple Inc.") == "Apple Inc."


# --- symbol variants --------------------------------------------------------


def test_symbol_variants_dot_class() -> None:
    assert symbol_variants("BRK.B") == ["BRK.B", "BRK/B", "BRK-B", "BRK.B"]


def test_symbol_variants_hyphen_class_maps_to_dollar() -> None:
    assert symbol_variants("WFC-X") == ["WFC-X", "WFC-X", "WFC-X", "WFC$X"]


def test_symbol_variants_uppercases_input() -> None:
    assert symbol_variants("brk.b")[0] == "BRK.B"


def test_symbol_variants_plus_preferred_maps_to_dollar() -> None:
    assert symbol_variants("BAC+A") == ["BAC+A", "BAC+A", "BAC+A", "BAC+A", "BAC$A"]


# --- snapshot parsing -------------------------------------------------------


def test_parse_snapshot_builds_symbol_table(tmp_path: Path) -> None:
    path = _write_snapshot(
        tmp_path / "x.txt",
        [
            "File Creation Time: 2020-01-01 00:00:00",
            "Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size",
            "AAAP|Advanced Accelerator Applications S.A. - American Depositary Shares|Q|N|N|100",
            "AAL|American Airlines Group, Inc. - Common Stock|Q|N|N|100",
        ],
    )
    rows = parse_snapshot(path)
    assert rows["AAAP"] == [
        "Advanced Accelerator Applications S.A. - American Depositary Shares",
        "Q",
    ]
    assert rows["AAL"][1] == "Q"
    assert "Symbol" not in rows


def test_parse_snapshot_otherlisted_header(tmp_path: Path) -> None:
    path = _write_snapshot(
        tmp_path / "x.txt",
        [
            "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol",
            "A|Agilent Technologies, Inc. Common Stock|N|A|N|100|N|A",
        ],
    )
    rows = parse_snapshot(path)
    assert rows["A"] == ["Agilent Technologies, Inc. Common Stock", "N"]


def test_discover_snapshots_parses_dates_and_skips_non_matching(tmp_path: Path) -> None:
    (tmp_path / "20160111191448_nasdaqlisted.txt").write_text(
        "Symbol|Security Name\nAAL|American Airlines Group, Inc. - Common Stock\n",
        encoding="utf-8",
    )
    (tmp_path / "20170608044327_otherlisted.txt").write_text(
        "ACT Symbol|Security Name|Exchange\nA|Agilent Technologies, Inc. Common Stock|N\n",
        encoding="utf-8",
    )
    (tmp_path / "notes.txt").write_text("not a snapshot", encoding="utf-8")

    snapshots = discover_snapshots(tmp_path)
    assert len(snapshots) == 2
    by_which = {s.which: s for s in snapshots}
    assert by_which["nasdaqlisted"].date == "2016-01-11"
    assert by_which["otherlisted"].date == "2017-06-08"
    assert "AAL" in by_which["nasdaqlisted"].data


def test_snapshot_metadata_rejects_non_snapshot_name(tmp_path: Path) -> None:
    assert snapshot_metadata(tmp_path / "README.md") is None
    assert snapshot_metadata(tmp_path / "20160111191448_nasdaqlisted.txt") == {
        "ts": "20160111191448",
        "date": "2016-01-11",
        "which": "nasdaqlisted",
    }


# --- in-era vs near-era matching -------------------------------------------


def _era_snapshots() -> list[Snapshot]:
    return [
        _snapshot("2020-06-15", "20200615100000", "nasdaqlisted", {"ABC": ["In-Era Co.", "Q"]}),
        _snapshot("2019-11-01", "20191101100000", "nasdaqlisted", {"ABC": ["Pre-Era Co.", "Q"]}),
        _snapshot("2021-02-01", "20210201100000", "nasdaqlisted", {"ABC": ["Post-Era Co.", "Q"]}),
        _snapshot("2018-06-01", "20180601100000", "nasdaqlisted", {"ABC": ["Too-Early Co.", "Q"]}),
        _snapshot("2021-06-01", "20210601100000", "nasdaqlisted", {"ABC": ["Too-Late Co.", "Q"]}),
        _snapshot("2020-03-15", "20200315100000", "otherlisted", {"XYZ": ["Other Co.", "N"]}),
    ]


def test_match_symbol_era_splits_in_era_and_near() -> None:
    in_era, near = match_symbol_era("ABC", "2020-01-01", "2020-12-31", _era_snapshots())
    assert [h.raw_name for h in in_era] == ["In-Era Co."]
    assert [h.raw_name for h in near] == ["Pre-Era Co.", "Post-Era Co."]


def test_match_symbol_era_respects_windows() -> None:
    # 2018-06-01 is 580 days before era start (> before_days=400); 2021-06-01 is
    # 152 days after era end (> after_days=60), so both are excluded entirely.
    in_era, near = match_symbol_era("ABC", "2020-01-01", "2020-12-31", _era_snapshots())
    names = {h.raw_name for h in in_era + near}
    assert "Too-Early Co." not in names
    assert "Too-Late Co." not in names


def test_match_symbol_era_uses_symbol_variants() -> None:
    snapshots = [
        _snapshot(
            "2020-06-15", "20200615100000", "nasdaqlisted", {"WFC$X": ["Wells Fargo Pfd", "Q"]}
        ),
    ]
    in_era, near = match_symbol_era("WFC-X", "2020-01-01", "2020-12-31", snapshots)
    assert len(in_era) == 1
    assert in_era[0].raw_name == "Wells Fargo Pfd"
    assert not near


def test_match_symbol_era_returns_no_hits_for_unknown_symbol() -> None:
    in_era, near = match_symbol_era("ZZZZ", "2020-01-01", "2020-12-31", _era_snapshots())
    assert in_era == [] and near == []


# --- instrument flagging ----------------------------------------------------


def test_flag_instrument_detects_fund_etf_etn() -> None:
    assert flag_instrument(["iShares Core S&P 500 ETF"])
    assert flag_instrument("VelocityShares 3x Long Natural Gas ETN")
    assert flag_instrument(["SPDR Gold Trust"])
    assert flag_instrument(["Chimera Investment Corp 8.00% Series A Preferred Stock"])


def test_flag_instrument_ignores_operating_company() -> None:
    assert not flag_instrument(["Apple Inc. - Common Stock"])
    assert not flag_instrument(["Alcoa Corporation Common Stock"])
