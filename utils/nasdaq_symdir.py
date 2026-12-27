"""NasdaqTrader symbol-directory snapshot curation primitives.

Reproduces the parsing/matching/cleaning logic from the one-off scratch scripts
(``probe_symdir2.py``, ``batch2_stage_a.py``) that curated dead-ticker eras against
cached Wayback Machine snapshots of ``nasdaqlisted.txt`` / ``otherlisted.txt``.

Snapshots are pipe-delimited files laid out as::

    Symbol|Security Name|Market Category|...          (nasdaqlisted)
    ACT Symbol|Security Name|Exchange|CQS Symbol|...  (otherlisted)

``parse_snapshot`` reduces each file to ``{SYMBOL: [security_name, market_or_exchange]}``;
``discover_snapshots`` walks a directory of ``YYYYMMDDHHMMSS_nasdaqlisted|otherlisted.txt``
files and attaches the capture date parsed from the filename. ``match_symbol_era`` then
splits a symbol-era's captures into *in-era* (snapshot date inside the era window) and
*near-era* (within ``before_days`` before the era start or ``after_days`` after its end)
hits, trying the symbol-variant spellings NasdaqTrader uses for dot/hyphen share classes.

Note: the scratch scripts' near-era check was a single ``or`` of the two window clauses,
which is ``True`` for *any* pre/post-era snapshot (one delta is always negative), so the
windows never actually excluded anything. ``match_symbol_era`` applies the intended
semantics — each clause is guarded to its own side of the era — so a snapshot hundreds of
days before an era (a different company after ticker reuse) is no longer pulled in as
near-era evidence.

All functions are pure (filesystem paths passed in); none performs network I/O.

[CA][IV][CMV]
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

SNAPSHOT_FILENAME_RE = re.compile(r"(\d{14})_(nasdaqlisted|otherlisted)\.txt$")

# Security-descriptor phrases that trail the real issuer name in directory rows.
# `clean_name` strips from the first such descriptor to the end of the row, leaving
# the issuer candidate (e.g. "American Airlines Group, Inc." from
# "American Airlines Group, Inc. - Common Stock").
DESCRIPTOR_RE = re.compile(
    r"""
    (?:[\s,\-–—])\s*            # separator: space/comma/hyphen before the descriptor
    (?:
        common\s+st[a-z]*k
      | common\s+shares?
      | ordinary\s+shares?
      | american\s+depositary\s+shares?
      | ads | adrs?
      | shares?\s+of\s+beneficial\s+interest
      | (?:common\s+)?units?
      | limited\s+partner(?:ship)?\s+interests?
      | class\s+[a-z]\b
      | common\b
      | warrants? | rights? | preferred
      | etn\b | etfs?\b | notes?\b
      | depositary\s+shares?
    )
    .*$                         # consume the rest of the row
    """,
    re.IGNORECASE | re.VERBOSE,
)

# Names shaped like funds/ETNs/ETFs/preferred/depositary instruments (not ordinary
# operating-company common stock) that should route through the instrument lane.
INSTRUMENT_RE = re.compile(
    r"(?i)(fund|etf|etn|ishares|spdr|velocityshares|pacer|closed-end|preferred|depositary)"
)


@dataclass(frozen=True)
class Snapshot:
    """One loaded snapshot file, with its parsed symbol table."""

    ts: str  # 14-digit Wayback capture timestamp, e.g. "20160111191448"
    date: str  # ISO capture date "YYYY-MM-DD" derived from `ts`
    which: str  # "nasdaqlisted" | "otherlisted"
    path: Path
    data: dict[str, list[str]] = field(compare=False, repr=False)  # symbol -> [name, exch]


@dataclass(frozen=True)
class SnapshotHit:
    """A single symbol match inside one snapshot."""

    date: str
    ts: str
    which: str
    raw_name: str
    exchange: str


def parse_snapshot(path: Path) -> dict[str, list[str]]:
    """Parse one snapshot into ``{SYMBOL: [security_name, market_or_exchange]}``."""
    rows: dict[str, list[str]] = {}
    for line in path.read_text(errors="replace").splitlines():
        if not line or line.startswith("File Creation Time"):
            continue
        parts = line.split("|")
        if len(parts) < 2 or parts[0] in {"Symbol", "ACT Symbol"}:
            continue
        symbol = parts[0].strip().upper()
        if not symbol:
            continue
        name = parts[1].strip()
        exchange = parts[2].strip() if len(parts) > 2 else ""
        rows.setdefault(symbol, [name, exchange])
    return rows


def snapshot_metadata(path: Path) -> dict[str, str] | None:
    """Return ``{ts, date, which}`` for a snapshot filename, or ``None`` if it doesn't match."""
    match = SNAPSHOT_FILENAME_RE.match(path.name)
    if not match:
        return None
    ts, which = match.groups()
    return {"ts": ts, "date": f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}", "which": which}


def discover_snapshots(root: Path) -> list[Snapshot]:
    """Load every ``YYYYMMDDHHMMSS_(nasdaqlisted|otherlisted).txt`` file under ``root``."""
    snapshots: list[Snapshot] = []
    for path in sorted(root.glob("*_*.txt")):
        meta = snapshot_metadata(path)
        if meta is None:
            continue
        snapshots.append(
            Snapshot(
                ts=meta["ts"],
                date=meta["date"],
                which=meta["which"],
                path=path,
                data=parse_snapshot(path),
            )
        )
    return snapshots


def symbol_variants(symbol: str) -> list[str]:
    """Candidate spellings a symbol may take in directory snapshots.

    NasdaqTrader encodes dot share-classes as ``BRK.B`` and hyphen classes as ``-``/\n    ``$``; preferred classes that IEX writes as ``+`` (``BAC+A``) appear in NYSE
    otherlisted rows as ``BAC$A``. Try each documented spelling rather than guessing.
    """
    sym = symbol.strip().upper()
    variants = [sym, sym.replace(".", "/"), sym.replace(".", "-"), sym.replace("-", "$")]
    if "+" in sym:
        variants.append(sym.replace("+", "$"))
    return variants


def match_symbol_era(
    symbol: str,
    first_day: str,
    last_day: str,
    snapshots: Iterable[Snapshot],
    *,
    before_days: int = 400,
    after_days: int = 60,
) -> tuple[list[SnapshotHit], list[SnapshotHit]]:
    """Split a symbol-era's snapshot captures into ``(in_era, near_era)`` hits.

    ``first_day``/``last_day`` are ISO dates bounding the era. A hit is *in-era* when
    its snapshot date falls inside ``[first_day, last_day]``; otherwise it is *near-era*
    when within ``before_days`` days before the era start or ``after_days`` days after
    the era end.
    """
    variants = symbol_variants(symbol)
    first = _as_date(first_day)
    last = _as_date(last_day)
    in_era: list[SnapshotHit] = []
    near_era: list[SnapshotHit] = []
    for snap in snapshots:
        info: list[str] | None = None
        for variant in variants:
            if variant in snap.data:
                info = snap.data[variant]
                break
        if info is None:
            continue
        hit = SnapshotHit(
            date=snap.date, ts=snap.ts, which=snap.which, raw_name=info[0], exchange=info[1]
        )
        snap_date = _as_date(snap.date)
        if first <= snap_date <= last:
            in_era.append(hit)
        elif snap_date < first and (first - snap_date).days <= before_days:
            near_era.append(hit)
        elif snap_date > last and (snap_date - last).days <= after_days:
            near_era.append(hit)
    return in_era, near_era


def clean_name(raw: str) -> str:
    """Reduce a directory security name to an issuer candidate.

    Strips trailing security descriptors (``- Common Stock``, ``- American Depositary
    Shares``, ``- Class A``, …), collapses whitespace/dashes, and deduplicates a doubled
    issuer phrase (e.g. ``Energy Transfer Equity, L.P. Energy Transfer Equity, L.P.``).
    """
    s = raw.strip()
    match = DESCRIPTOR_RE.search(s)
    if match:
        s = s[: match.start()].strip(" -–—,") or raw.strip()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"\s*[-–—]\s*$", "", s)
    parts = s.split(". ")
    if len(parts) == 2 and parts[0].strip().lower() == parts[1].strip().lower():
        s = parts[0].strip()
    tokens = s.split()
    for width in range(1, len(tokens) // 2 + 1):
        head = [tok.lower().strip(".,") for tok in tokens[:width]]
        tail = [tok.lower().strip(".,") for tok in tokens[-width:]]
        if head == tail:
            s = " ".join(tokens[:-width])
            break
    return s.strip(" ,;")


def flag_instrument(names: str | Iterable[str]) -> bool:
    """True when directory names look like a fund/ETN/ETF/preferred instrument row."""
    text = " | ".join(names) if not isinstance(names, str) else names
    return bool(INSTRUMENT_RE.search(text))


def _as_date(value: str) -> date:
    return date.fromisoformat(value)
