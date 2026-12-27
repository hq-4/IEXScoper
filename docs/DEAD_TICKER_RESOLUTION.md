# Dead Ticker Resolution Workflow

## Evidence-Delta V3 Program

The canonical workflow is now fact-oriented and dry-run first. It snapshots the complete
`25,622`-era review population and stores identity, event, observation, resolver-attempt,
and research-decision records independently under `data/resolution/`. A research closure
never implies a verified identity or event, and no single resolved flag can hide a gap.

Run the network-capable dry run, then apply the exact completed stage without issuing new
requests:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/run_dead_ticker_resolution_program.py

SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/run_dead_ticker_resolution_program.py --apply
```

For migration, cached rescoring, queue generation, and reconciliation without public-source
requests, use `--local-only`; its matching apply command is `--apply --local-only`. Local and
network stages are deliberately distinct, so a completed local audit never suppresses a later
network dry run. The default network budget is `25,000`, timeout is ten seconds, delay is
`0.25s`, and retry/circuit behavior is bounded.

Canonical files:

- `identity_facts.jsonl`: date-scoped issuer/entity/instrument identity evidence.
- `event_facts.jsonl`: verified events and explicitly separate `event_candidate` leads.
- `observation_facts.jsonl`: local-feed boundaries, continuity, and gap explanations.
- `research_decisions.jsonl`: independent identity, instrument, event, observation, and
  research statuses.
- `resolver_attempts.jsonl`: harvested V1 closures plus resolver/evidence fingerprints.
- `historical_ticker_identities_projection.csv`: backward-compatible rows only when both
  identity and event facts are verified.

The quarantined-era migration preserves all `364` historical identities, splits their events
into `127` verified facts and `237` candidates, promotes `454` SEC-verified identity-only
holds, keeps `5,246` terminal workflow dispositions separate from proof, and harvests `5,507`
lifecycle attempts. Under the stricter V3 language gates, cached semantic rescoring admits
`7` additional event facts; the remaining known identities stay unresolved.

Evidence authority is deliberately bounded: exact date-scoped SEC `display_names` or
Inline XBRL `dei:TradingSymbol`, FINRA Daily List, NasdaqTrader, NYSE notices, and issuer-hosted
or SEC-attached releases. SEC ticker selection is discovery only. Syndicated releases,
text-only mentions, multiple CIKs, interval conflicts, and prospective symbol-change language
without post-effective same-CIK confirmation remain held.

The resolver searches annual SEC slices near the observed boundaries with pagination and a
shared negative cache. Historical negatives remain immutable until the resolver version
changes; recent eras may refresh after 30 days and the current directory after 24 hours.
An unchanged `(symbol_era_id, resolver, resolver_version, evidence_fingerprint)` is never run
twice. A strategy stops only after the minimum sample and two consecutive batches fall below
both one verified fact per 1,000 requests and `0.01%` incremental lane trade impact.

Reports under `reports/dead-ticker-review/resolution-v2/` include independent identity,
event, instrument, observation, and research-action queues plus a reconciliation summary.
Legacy closures are omitted from the research-action queue but remain visible in fact-gap
queues. Local reconciliation currently forms `126` parent-CIK/action-window derivative groups
but imports no child without exact ticker/security-class evidence. If bounded public-primary
coverage later plateaus, a licensed historical security master remains the explicit
higher-coverage alternative. [CA][REH][SFT][PA][KBT][AS]

Current state (after the 2026-12-26 top-750 completion; see the section below): best-tier
identity facts are `1,159` `verified`, `2,599` `corroborated`, `13,515`
`openfigi_asserted` (`523` flagged `contested` and excluded from default joins), with
`8,349` cohort eras still without any fact; default-usable identities cover `16,750` of
`25,622` eras and `990.52M` of `1,034.33M` trade rows (`95.76%`); `8,872` eras /
`43.81M` rows have no usable identity (no fact plus contested). The OpenFIGI tiers remain
coverage aids, not SEC-grade proof: measured entity agreement against verified ground truth
is ~74% exact/high with hard errors concentrated in reused tickers, so downstream queries
must select their assurance tier explicitly. Details: `docs/EVENT_CATALOG_RESOLUTION_PLAN.md`.
V3's last local audit contains `371` event records with `131` latest verified event
decisions. Eleven canonical V2 event records are not reproduced by V3; they require
evidence review or explicit supersession before the canonical store can be called
V3-clean. [REH][RM][KBT]

## OpenFIGI Contested Adjudication, Instrument Classifier, Parent-Lane Import (2026-12-25)

Local, reversible identity cleanup; no network research waves or subagents.

```bash
PYTHONPATH=. .venv/bin/python utils/adjudicate_openfigi_contested.py            # dry run
PYTHONPATH=. .venv/bin/python utils/adjudicate_openfigi_contested.py --apply
PYTHONPATH=. .venv/bin/python utils/build_lane_instrument_seeds.py
uv run python -m utils.build_dead_ticker_review_queue
uv run python -m utils.build_dead_ticker_priority_queue
PYTHONPATH=. .venv/bin/python utils/import_lane_parent_identity_facts.py        # dry run
PYTHONPATH=. .venv/bin/python utils/import_lane_parent_identity_facts.py --apply
```

1. **Contested OpenFIGI adjudication** (`utils/issuer_name_agreement.py`,
   `utils/adjudicate_openfigi_contested.py`). Corroboration now prefers Form 25
   `catalog_issuer`, discards security descriptions / state tags / `(TICKER) (CIK …)`
   display annotations, and compares through `normalize_name` + descriptor stripping +
   a guarded word-prefix rule (blocks SPAC sequels such as `Corp IV` vs `III`). Dry-run
   and apply results: 1,315 contested best-tier facts → 656 `corroborated` (75.42M trade
   rows), 136 uncorroborated `openfigi_asserted` (40.87M rows; the prior conflict came from
   an unusable Form 25 reference), 523 still contested (9.38M rows). Outputs under
   `reports/dead-ticker-review/openfigi-contested-adjudication/`.
2. **Instrument classifier** (`utils/instrument_classifier.py`,
   `utils/build_lane_instrument_seeds.py`). Precedence is now usable canonical OpenFIGI
   class (`CANONICAL_INSTRUMENT_TYPES`) → curated lane seed
   (`data/instrument_lane/lane_instrument_seeds.csv`, 116 rows, 59 typed seeds) → legacy
   IEX hint / symbol suffix / issuer hint / common. Review-cohort fund_or_trust 588 → 7,250
   and operating 17,839 → 10,920; ETN/ETF/CEF leakage out of the operating head (TVIX,
   SPLG, UGAZ, DGAZ, GIM, PMX) is gone.
3. **Parent-issuer lane import** (`utils/import_lane_parent_identity_facts.py`). 77 lane
   candidates have terminal/event filing evidence in cached SEC submissions metadata;
   51 were still unresolved canonically and were imported as `corroborated` identity facts
   (parent CIK + issuer, `evidence_method=instrument_lane_parent_sec_metadata`,
   `source=https://data.sec.gov/submissions/CIK##########.json`, nearest-filing date and
   form flags). 782,064 trade rows cleared. Outputs under
   `reports/dead-ticker-review/instrument-lane-curation/parent-import/`.

Post-change snapshot (before the 2026-12-26 top-750 completion): usable-default
16,438/25,622 eras and 983.9M/1,034.3M trade rows (`95.1%`); priority queue 4,429 eras /
9.10M rows (was 4,567 / 10.63M); truly-missing-eras report 9,184 eras / 50.45M rows.
Cohort manifest refreshed (digest `20d17093…`) and V3 local/apply stage
`4b57bfd60961277511f6`.

## Top-750 Curated Cohort Completion (2026-12-26)

Local, deterministic completion of the `312` curated top-750 eras left open after the
2026-12-25 cleanup; no research waves, no subagents, only cached SEC submissions and
primary filing text.

- **Directory evidence refresh** (`utils/refresh_name_curation_directory_evidence.py`):
  rescan the `119` Wayback NasdaqTrader captures and fill curated rows that lacked an
  in-era match. `utils/nasdaq_symdir.py` now also maps an IEX preferred `+` suffix to
  the NYSE `$` form (`BAC+A` → `BAC$A`). Refresher filled `20` rows / `585,860` trade rows.
- **Name-curation imports** (`utils/import_name_curation_identity_facts.py`, new
  `--cik-resolution-path`): `name-curation-import-2` imported `50` eras / `1,954,033`
  rows; `name-curation-import-3` with `--include-web-lead` imported `24` eras /
  `407,941` rows (`23` web-lead rows with a recorded primary URL + `1` refreshed
  directory row). Web-lead evidence uses `evidence_method=name_curation_web_lead_sec_metadata`,
  `evidence_date=era last_day`, and records the original URL; it never presents a
  directory snapshot as in-era proof.
- **SEC filing ticker evidence** (`utils/import_sec_filing_ticker_identity_facts.py`):
  the final `10` eras were resolved by reading in-era primary filings (10-K cover/Item 5
  or 8-K exhibit press release): `PACE#002`, `CLA#004`, `NSH#002`, `TVIA#001`,
  `FNBC#001`, `LBIO#001`, `CERU#001`, `TASR#001`, `URRE#001`, `BFT+#001` (`101,049`
  rows). The pass corrected three symbol-reuse CIK errors in prior near-era curation:
  PACE `1644509` → TPG Pace Tech Opportunities Corp. `1819404`; CLA `1571329` →
  Colonnade Acquisition Corp. `1816581`; NSH `1223786` → NavSight Holdings, Inc.
  `1816017`. `BFT+` is recorded via the documented IEX `+` unit mapping to NYSE `BFT.U`
  (`symbol_equivalence:iex_plus_unit_to_dot_u`) with the Form 25 removal accession
  recorded. Evidence CSV and import outputs live in
  `reports/dead-ticker-review/top750-completion/final-ten-sec-filings/`.
- **Lane parent re-run**: `reports/dead-ticker-review/instrument-lane-curation/parent-import-2/`
  added `13` eras / `117,064` rows from cached SEC submissions metadata.

Result: the curated top-750 cohort is `750/750` usable (`84.71M` rows; `342` verified,
`372` corroborated, `36` openfigi_asserted). Rebuilt queues: usable-default
`16,750/25,622` eras and `990.52M/1,034.33M` trade rows (`95.76%`); priority queue
`4,121` eras / `2.90M` rows (was `4,429 / 9.10M`); truly-missing report `8,872` eras /
`43.81M` rows (was `9,184 / 50.45M`). Identity facts total `18,105`; full test suite
`695` passed.

## OpenFIGI Identity Pillar + Event Catalog (done, applied 2026-08-04)

As of 2026-08-03 the narrative-first SEC lanes were assessed as plateaued at ~1% yield.
The approved next stage (full plan and phase-by-phase status: `docs/EVENT_CATALOG_RESOLUTION_PLAN.md`)
added two pillars that fed the V3 staging flow as review-only candidates and have since
been tiered-applied into the canonical store:

1. **OpenFIGI keyed enrichment** (done): dead FIGIs remain queryable, so a keyed
   full-universe `/v3/mapping` pass (`includeUnlistedEquities=true`) over all `~13k`
   cohort symbols matched `67.5%` and produced an authoritative instrument
   reclassification — `fund_etf` is `29.35%` of eras, ~4.5× the prior regex estimate.
   OpenFIGI has no validity dates, so it identifies *what* a ticker was, not *when*.
2. **Evidence-first event catalog** (done): the full SEC Form 25 corpus (9,691
   filings, 2016–2026) was fetched and ticker-bound, yielding 356 era matches (1.9% of
   the unresolved baseline) — high precision but structurally small, since most
   unresolved eras are intermittent/thin symbols rather than delistings.
3. **Tiered apply** (done, zero manual review per user decision): `identity_facts.jsonl`
   is now confidence-tiered — `verified` `818` (SEC-grade, unchanged), `corroborated`
   `1,580` (OpenFIGI agrees with Form 25 or SEC current name), `openfigi_asserted`
   `14,179` (`1,323` flagged `contested`, excluded from default joins) — plus `600`
   event facts (`145` verified, `455` `event_candidate`). Ground-truth measurement vs
   the 818 SEC-verified identities showed 68% exact / 74% high-similarity entity
   agreement, so the tiers are coverage aids, not SEC-grade proof; downstream queries
   must select their assurance tier explicitly. Apply tool:
   `utils/apply_openfigi_identity_candidates.py` (dry-run default, idempotent, skips
   eras with verified identity).

### Era×Identity Enriched Product (done 2026-08-04)

`utils/build_era_identity_enriched.py` joins the best-tier identity (verified >
corroborated > openfigi_asserted, `contested` excluded from the default-usable view)
and best event fact onto **all** `36,866` symbol eras (stable and non-stable), and
derives `era_span_days` from `first_day`/`last_day`. This is the first single table
that answers "what was this ticker era and when did it exist" without joining the
raw fact stores by hand.

```bash
uv run python utils/build_era_identity_enriched.py
```

Output: `reports/era-identity/eras_identity_enriched.parquet` (+ `summary.json`).
Coverage: `15,254` default-usable eras / `790.2M` trade rows; `20,289` eras remain
identity-less (mostly stable candidates outside the resolution cohort). First payoff
stat: `fund_etf` median era span is **34 days**, making the launch→spin-down ETF
cohort directly queryable for the first time.

This workflow turns the unresolved ticker-era queue into auditable manual identity overrides.

## Identity-Verified Event Queue

V3 stage IDs include a fingerprint of all migrated fact IDs, so a changed workplan or
legacy evidence snapshot creates a fresh stage even when the cohort membership is unchanged.
This prevents a completed stage from silently serving stale attempt or decision facts.

Build the event-only cohort after a local V3 dry run:

```bash
uv run python utils/run_dead_ticker_resolution_program.py --local-only
uv run python utils/build_identity_verified_event_queue.py \
  --event-gap-path reports/dead-ticker-review/resolution-v2/dry-run/event_gap_queue.csv
```

The queue requires V3 identity status `verified`, non-verified event status, and active
research. It joins the latest verified canonical identity fact plus era dates and rejects
missing or symbol-mismatched joins. The 2026-07-29 queue contains `676` eras / `267,638,847`
trade rows; its top 200 covers `229,208,099` trade rows.

Resolve this cohort through the CIK-aware V3 composition root, not the older symbol-only
terminal batch. Start with a bounded dry run:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/run_dead_ticker_resolution_program.py \
  --network-budget 2000 \
  --batch-size 100
```

Do not add `--apply` until generated event facts pass review and the canonical-only V2 facts
have an explicit supersession path.

The first V2 CIK event dry run on 2026-07-29 used a 2,000-request budget, attempted 360
eras, and proposed 26 events covering 15,265,414 trade rows. Manual inspection rejected
that stage for apply because generic `became effective` clauses, prospective delisting
language, and unconfirmed ticker transitions could pass the terminal gate. Resolver
`evidence_delta_v3` narrows terminal language, requires same-clause ticker/date proof, and
prevents detected but unconfirmed symbol changes from falling through as delistings. The
stage key includes the resolver version, so the rejected V2 stage cannot be reused by V3.

## Goal

Resolve high-impact `historical_identity_unresolved` rows by proving the historical issuer and terminal event for a specific `symbol_era_id`.

Manual overrides must stay keyed by `symbol_era_id`, not raw ticker text. Reused tickers can represent unrelated issuers across time.

## Generate The Worklist

Refresh the unresolved priority queue:

```bash
uv run python utils/build_dead_ticker_priority_queue.py
```

Create a fillable research template from the top priority rows:

```bash
uv run python utils/build_dead_ticker_resolution_template.py --limit 100
```

This writes:

- `reports/dead-ticker-review/manual_resolution_template.csv`

The template carries rank, symbol-era metadata, current SEC/IEX hints, and blank proposed override fields.

## Instrument Heuristic Audit

The dead-ticker review queue also writes a local-only first-pass instrument audit:

- `reports/dead-ticker-review/instrument_heuristic_audit.csv`
- `reports/dead-ticker-review/instrument_heuristic_audit_summary.json`

The audit keeps the backward-compatible `instrument_hint` column and adds `instrument_type`
plus `instrument_reason`. The richer type separates likely preferreds, warrants, units,
rights, dot-suffix share classes, funds/trusts, operating companies, and ambiguous
patterns before downstream SEC research chooses an evidence path.

These labels are heuristics from ticker syntax, IEX product hints, and issuer-name hints.
They do not prove issuer identity or final disposition.

The review queue and manual template also carry routing fields:

- `research_route`
- `recommended_evidence`
- `routing_reason`

Current route meanings:

- `operating_company_sec_event`: use operating-company SEC/event evidence such as 8-K, merger proxy/S-4, 25-NSE, 15-12B, or issuer/acquirer release.
- `fund_or_trust_closure`: use fund liquidation, closure, merger, trust termination, or sponsor notice evidence.
- `preferred_redemption_or_delisting`: use preferred redemption, exchange, delisting, prospectus, or issuer notice evidence.
- `warrant_unit_right_security_action`: use warrant/unit/right redemption, separation, expiration, or SPAC action evidence.
- `share_class_corporate_action`: use share-class rename, ADR/common share conversion, merger, or delisting evidence.
- `manual_syntax_review`: inspect the symbol syntax before choosing a research path.

## EDGAR Lookup Lead

**Everything from here through the resolution ledger/workplan/terminal-window sections below
is the narrative-first SEC lane, archived to `utils/legacy/` on 2026-08-05** (see
`utils/legacy/README.md`). It still runs exactly as documented — only the path changed — but
it plateaued at ~1% yield per era attempted and is no longer the primary path; the OpenFIGI
identity pillar above (`OpenFIGI Identity Pillar + Event Catalog`) covers ~89% of the
unresolved baseline in one pass instead. This lane remains the source of all `818` SEC-grade
`verified` identity facts, so it is still worth running for cases that need SEC-grade proof
rather than OpenFIGI's coverage-first tiers.

Use EDGAR as a lead source, not as final proof. The SEC ticker directory is current-biased, so it can miss dead tickers or point at a reused ticker.

Run a current ticker/CIK lookup for the template symbols:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/lookup_edgar_tickers.py
```

To include recent filing metadata for current CIK matches:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/lookup_edgar_tickers.py --fetch-submissions
```

Outputs:

- `reports/dead-ticker-review/edgar-lookup/edgar_ticker_lookup.csv`
- `reports/dead-ticker-review/edgar-lookup/edgar_ticker_lookup.parquet`
- `reports/dead-ticker-review/edgar-lookup/edgar_ticker_lookup_summary.json`

The script requires `--user-agent` or `SEC_USER_AGENT` before any SEC request. Do not use a fake contact string.

If the current ticker directory misses the batch, run the broader EDGAR full-text lead search:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/search_edgar_full_text.py
```

This writes:

- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_leads.csv`
- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_leads.parquet`
- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_raw.jsonl`
- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_summary.json`
- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_search.jsonl`

Full-text hits are noisy leads, especially for short tickers. Verify the CIK, issuer, filing date, and event before importing an override.

The search log is fresh per run by default so stale `ERROR` rows from older failed attempts do not pollute status checks. Pass `--append-log` only when cumulative JSONL history is intentional.

The full-text helper mirrors the stable SEC search page request shape: event terms in `q`, ticker text in `entityName`, `dateRange=custom` with era date bounds, and no custom `size` parameter. By default it does not send a `forms` filter because SEC EFTS has repeatedly returned 500s for form-filtered ticker/date searches. Pass `--use-form-filter` only for targeted probes where the narrower filing set is worth the extra SEC failure risk. The helper retries transient SEC 5xx responses and transport failures at debug level, then tries less brittle request variants: without forms, without date bounds, issuer aliases from `data/manual_overrides/edgar_full_text_aliases.csv`, ticker `AND` event terms directly in `q`, and finally quoted ticker text directly in `q`. Zero-hit responses also advance to the next variant so historical tickers like `XLNX` can resolve through issuer aliases like `Xilinx`. If all request shapes fail, the row is retained as `search_error`, the console logs a warning instead of a traceback, and the batch continues.

The default full-text pass uses `q=merger` only. Avoid broad `OR` queries across many event terms; SEC EFTS has returned repeated 500s for that shape. Run separate passes when needed, for example:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/search_edgar_full_text.py --event-terms acquisition --output-root reports/dead-ticker-review/edgar-full-text-acquisition
```

After full-text collection, reduce the noisy raw hit set into a compact local triage file:

```bash
uv run python utils/legacy/edgar_full_text_triage.py
```

This writes:

- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_triage.csv`
- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_triage.parquet`
- `reports/dead-ticker-review/edgar-full-text/edgar_full_text_triage_summary.json`

The triage reducer is local-only. It ranks hit rows by filing form strength, filing date relation to the ticker era, issuer/entity text match, and original SEC hit rank. Buckets are `high_confidence_lead`, `medium_confidence_lead`, and `manual_review_lead`; they are prioritization labels only, not verified identity evidence. Short symbols still need manual issuer and CIK review because ticker text can match unrelated filings.

For separate event-term runs, pass explicit paths:

```bash
uv run python utils/legacy/edgar_full_text_triage.py \
  --leads-path reports/dead-ticker-review/edgar-full-text-acquisition/edgar_full_text_leads.parquet \
  --output-csv reports/dead-ticker-review/edgar-full-text-acquisition/edgar_full_text_triage.csv \
  --output-parquet reports/dead-ticker-review/edgar-full-text-acquisition/edgar_full_text_triage.parquet \
  --summary-path reports/dead-ticker-review/edgar-full-text-acquisition/edgar_full_text_triage_summary.json
```

To turn top-ranked triage rows into a review-ready override candidate file:

```bash
uv run python utils/legacy/build_dead_ticker_override_candidates.py
```

This writes `reports/dead-ticker-review/sec_override_candidates.csv`. Rows are intentionally marked `research_status=candidate_needs_review`, not `verified`, so `utils/import_dead_ticker_manual_overrides.py` will not append them until the SEC filing has been reviewed and the row has been completed. The candidate file pre-fills issuer, event-lead type, event date, SEC archive URL, and the triage reason so review can focus on confirming issuer/CIK, final event, successor, and delisting or closing evidence.

Run a dry import before changing the manual override file:

```bash
uv run python utils/import_dead_ticker_manual_overrides.py \
  --template-path reports/dead-ticker-review/sec_override_candidates.csv \
  --dry-run
```

To fetch each candidate filing and score stronger text evidence without importing anything:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/verify_sec_override_candidates.py
```

This writes:

- `reports/dead-ticker-review/sec_override_candidates_verified_triage.csv`
- `reports/dead-ticker-review/sec_override_candidates_verified_triage_summary.json`

The verifier fetches the SEC archive index, chooses a filing HTML document, and scores issuer-name, symbol, event-language, completion-language, delisting-language, and going-private-form signals. Output buckets are `strong_review_candidate`, `moderate_review_candidate`, `weak_review_candidate`, and `fetch_error`. It does not mark rows `verified`; rows still require filing review before import.

Build a focused review batch from the verifier output:

```bash
uv run python utils/legacy/build_sec_verified_review_batch.py
```

This writes `reports/dead-ticker-review/sec_strong_review_batch.csv`, containing only `strong_review_candidate` rows sorted by verifier score and priority rank. Use `--min-bucket moderate_review_candidate --output-path reports/dead-ticker-review/sec_strong_plus_moderate_review_batch.csv` when the strong batch is exhausted. Batch rows retain `research_status=candidate_needs_review`; dry-run import should report zero verified rows until a reviewer updates completed rows.

## Resolution Ledger

The full unresolved count is larger than the manual identity queue because it includes
preferreds, warrants, units, rights, share classes, sparse intermittent feed eras, and
operating-company terminal events. Use the resolution ledger for workflow dispositions
that should leave the remaining-work queue without asserting a verified historical issuer.

Ledger file:

- `data/manual_overrides/ticker_era_resolution_ledger.csv`

Build route-specific lane files and backlog profiles:

```bash
uv run python utils/legacy/build_dead_ticker_resolution_lanes.py
```

This writes:

- `reports/dead-ticker-review/resolution-lanes/resolution_lanes.csv`
- `reports/dead-ticker-review/resolution-lanes/backlog_profile.csv`
- one CSV per `resolution_lane`
- `reports/dead-ticker-review/resolution-lanes/resolution_lanes_summary.json`

Build the impact-weighted workplan from the lane file:

```bash
uv run python utils/legacy/build_dead_ticker_resolution_workplan.py
```

This writes:

- `reports/dead-ticker-review/resolution-workplan/workplan_summary.json`
- `reports/dead-ticker-review/resolution-workplan/workplan_high_impact_operating.csv`
- `reports/dead-ticker-review/resolution-workplan/workplan_operating_lifecycle_search.csv`
- `reports/dead-ticker-review/resolution-workplan/workplan_derivative_parent_resolution.csv`
- `reports/dead-ticker-review/resolution-workplan/workplan_low_materiality_bulk_disposition.csv`
- `reports/dead-ticker-review/resolution-workplan/workplan_manual_review_hold.csv`
- `reports/dead-ticker-review/resolution-workplan/workplan_low_materiality_ledger_candidates.csv`
- `reports/dead-ticker-review/resolution-workplan/workplan_sec_document_graph.csv`

The workplan ranks rows by descending `trade_rows`, adds cumulative impact fields,
and routes work into high-impact operating SEC review, operating lifecycle search,
parent/root security disposition, low-materiality bulk disposition, or manual hold.
The latest local run, refreshed on 2026-07-29 after the quarantined-era V2 remap,
covered `12,431` unresolved priority eras. The high-impact operating bucket has `1,991`
eras / `536,972,325` trade rows, and the low-materiality candidate file has `135`
dry-run-only ledger candidates.

Low-materiality rows are workflow dispositions, not issuer identity overrides. Review
and import them through the ledger importer only after dry-run validation:

```bash
uv run python utils/legacy/import_ticker_era_resolution_ledger.py \
  --candidates-path reports/dead-ticker-review/resolution-workplan/workplan_low_materiality_ledger_candidates.csv \
  --summary-path reports/dead-ticker-review/resolution-workplan/workplan_low_materiality_ledger_import_dry_run_summary.json \
  --dry-run
```

The optional SEC document graph scoring pass consumes local verifier output when it
exists, keeps up to five document rows per `symbol_era_id`, and scores issuer/symbol,
event, completion, delisting, and terminal-date proximity signals. It does not fetch
SEC data and does not auto-import rows.

Build local parent/root security disposition candidates for preferreds, warrants, units,
rights, and share classes:

```bash
uv run python utils/legacy/build_parent_security_resolution_candidates.py
```

This writes:

- `reports/dead-ticker-review/resolution-lanes/parent_security_resolution_candidates.csv`
- `reports/dead-ticker-review/resolution-lanes/parent_security_resolution_summary.json`

Dry-run and import ledger candidates:

```bash
uv run python utils/legacy/import_ticker_era_resolution_ledger.py --dry-run
uv run python utils/legacy/import_ticker_era_resolution_ledger.py
```

Then regenerate review artifacts:

```bash
uv run python utils/build_dead_ticker_review_queue.py
uv run python utils/build_dead_ticker_priority_queue.py
uv run python utils/build_dead_ticker_resolution_template.py --limit 100
```

Ledger rows with terminal statuses move out of the unresolved priority queue through
`resolution_workflow_status=ledger_terminal_disposition`. They do not become
`manual_verified_historical_identity`; only verified identity override rows do that.

## Terminal Event Search Windows

For `operating_terminal_event` rows, avoid searching the full ticker era when the era
spans many years. Full-era searches can match old mergers for reused or ambiguous
symbols. Build a terminal-window search batch around `last_day` instead:

```bash
uv run python utils/legacy/build_terminal_event_search_batch.py \
  --input-path reports/dead-ticker-review/resolution-lanes/operating_terminal_event.csv \
  --output-path reports/dead-ticker-review/resolution-lanes/operating_terminal_event_top250_terminal_window.csv \
  --summary-path reports/dead-ticker-review/resolution-lanes/operating_terminal_event_top250_terminal_window_summary.json \
  --limit 250
```

Run SEC full-text with strict date bounds so every fallback keeps the terminal window:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/search_edgar_full_text.py \
  --template-path reports/dead-ticker-review/resolution-lanes/operating_terminal_event_top250_terminal_window.csv \
  --output-root reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window \
  --event-terms merger \
  --strict-date-bounds
```

After triage, candidate building, and SEC verifier scoring, run strict terminal review:

```bash
uv run python utils/legacy/build_strict_terminal_review.py \
  --verifier-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/sec_override_candidates_verified_triage.csv \
  --output-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/strict_terminal_review.csv \
  --auto-verified-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/strict_terminal_auto_verified.csv \
  --summary-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/strict_terminal_review_summary.json
```

The strict auto-verified output is intentionally narrow. It requires terminal-close
quality evidence such as a terminal exit form or completion language filed very close
to `original_last_day`. Strong text matches without close timing stay in review buckets.

For strong rows that still need close/completion review, build a focused queue:

```bash
uv run python - <<'PY'
import csv
from pathlib import Path

p = Path("reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/strict_terminal_review.csv")
out = Path("reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/strong_needs_close_review.csv")
with p.open(newline="") as f:
    rows = [
        r for r in csv.DictReader(f)
        if r.get("strict_terminal_bucket") == "strong_needs_close_or_completion_review"
    ]
rows.sort(key=lambda r: (
    abs(int(r.get("days_filed_to_original_last") or 999999)),
    -int(float(r.get("trade_rows") or 0)),
))
with out.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)
PY
```

Then run the close-evidence second pass:

```bash
uv run python utils/legacy/build_close_evidence_review.py \
  --input-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/strong_needs_close_review.csv \
  --output-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/close_evidence_review.csv \
  --auto-verified-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/close_evidence_auto_verified.csv \
  --summary-path reports/dead-ticker-review/edgar-operating-terminal-top250-terminal-window/close_evidence_review_summary.json
```

This pass is narrower than manual review but broader than terminal exit forms. It
auto-verifies only strong `8-K` or `425` rows filed within five calendar days of
`original_last_day`, without parenthetical ticker collisions, and with issuer,
event, and completion or delisting language in the fetched SEC document.

For proxy, S-4, 425, and other high-impact terminal candidates where the filing
date or form alone is too weak, extract short terminal-event text evidence from
the exact SEC document URL captured by the verifier:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/build_sec_terminal_text_evidence.py \
  --verifier-path reports/dead-ticker-review/edgar-high-impact-terminal-window-top250-closing/sec_override_candidates_verified_triage.csv \
  --output-dir reports/dead-ticker-review/edgar-high-impact-terminal-window-top250-closing
```

This writes `terminal_text_evidence_review.csv`,
`terminal_text_auto_verified.csv`, and `terminal_text_evidence_summary.json`.
It stores only bounded snippets, never full filing text. Auto-ready rows require
credible issuer/ticker identity, no parenthetical ticker collision, same-snippet
completion or delisting language, and an explicit terminal date within 14
calendar days of `original_last_day`. The output is a candidate feed only; ledger
or manual-override import remains a separate dry-run/apply step.

If terminal text is strong but the exact verifier document lacks a nearby explicit
date, run the CIK-based follow-up pass. This hits SEC submissions for each
questionable row, fetches candidate `8-K`, `25-NSE`, `15-12B`, `425`, proxy, and
S-4 documents around `original_last_day`, and rescans the fetched documents for
auto-ready terminal text/date evidence:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/build_sec_terminal_followup_evidence.py \
  --input-path reports/dead-ticker-review/edgar-high-impact-terminal-window-top250-closing/terminal_text_high_signal_missing_date_review.csv \
  --output-dir reports/dead-ticker-review/edgar-high-impact-terminal-window-top250-closing
```

This writes `terminal_followup_evidence_review.csv`,
`terminal_followup_auto_verified.csv`, and
`terminal_followup_evidence_summary.json`. It still does not import anything.

For larger batches, use the end-to-end batch runner instead of hand-running each
stage. It builds a terminal-window input from the unresolved priority queue,
runs SEC full-text search, triage, candidate verification, strict/close/text
evidence passes, CIK follow-up, conservative import-candidate generation, and a
manual override import dry-run:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/run_sec_terminal_resolution_batch.py \
  --limit 500 \
  --output-root reports/dead-ticker-review/sec-terminal-batch/top500
```

The runner is dry-run by default. It writes `terminal_import_candidates.csv` and
`terminal_import_summary.json` under the output root. Add `--apply-import` only
after the dry-run summary shows the intended `symbol_era_id` additions.

To keep moving without reprocessing the same unresolved top names, run the
iterative wrapper. It skips rows attempted earlier in the run, invokes the full
batch runner for each slice, applies only conservative candidates when
`--apply-import` is present, and regenerates the review/priority queues after
successful imports:

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/run_sec_terminal_resolution_iterations.py \
  --batch-size 500 \
  --max-iterations 10 \
  --output-root reports/dead-ticker-review/sec-terminal-iterations/run-001 \
  --apply-import
```

For a non-mutating probe, omit `--apply-import`. The wrapper writes
`sec_terminal_iterations_summary.json` with attempted, candidate, and verified
counts per iteration.

## Operating Lifecycle Search

After the terminal lane has low yield, switch to `operating_lifecycle_search`
instead of widening the terminal gate. This lane searches both ends of each
operating era: a first-day window for trading commencement/name/ticker lifecycle
evidence and a last-day window for terminal or delisting evidence.

```bash
SEC_USER_AGENT="IEXScoper research your-email@example.com" \
uv run python utils/legacy/run_sec_lifecycle_resolution_iterations.py \
  --batch-size 250 \
  --max-iterations 10 \
  --output-root reports/dead-ticker-review/sec-lifecycle-iterations/run-001 \
  --apply-import
```

For a non-mutating probe, omit `--apply-import`. The runner writes per-iteration
SEC search, triage, verifier, lifecycle text review, auto-ready, import summary,
and `sec_lifecycle_iterations_summary.json` outputs.

Lifecycle auto-ready rows require issuer or direct ticker identity, no
parenthetical ticker conflict, an explicit date within 14 calendar days of the
searched anchor, and anchor-specific language. First-day auto-ready evidence
requires direct ticker context such as trading under the era symbol. Last-day
auto-ready evidence requires terminal language such as completed merger,
ceased trading, delisting, suspension, Form 25, or registration termination.
Only bounded snippets are stored; full SEC filing text is not persisted.

The lifecycle runner also runs a CIK/submissions follow-up pass after direct text
review. It targets missing-date, date-mismatch, first/last-day review,
prospective-language, and symbol-collision buckets, fetches candidate filings
around the relevant `original_first_day` or `original_last_day`, and rescans
those documents with the same conservative lifecycle text gate.

Follow-up outputs are written beside the direct lifecycle text outputs:

- `lifecycle_followup_evidence_review.csv`
- `lifecycle_followup_auto_verified.csv`
- `lifecycle_followup_evidence_summary.json`

The runner combines direct and follow-up auto-ready rows into
`lifecycle_import_candidates.csv` before invoking the manual override importer.

## Identity-First High-Impact SEC Resolution

The high-impact operating lane now has one resumable command:

```bash
SEC_USER_AGENT="IEXScoper research admin@example.com" \
uv run python utils/legacy/run_sec_high_impact_identity_resolution_iterations.py
```

The default is a dry run. Add `--apply-import` only after reviewing
`high_impact_import_candidates.csv`. The runner snapshots the input CSV and its
SHA-256, scans every existing `edgar_full_text_raw.jsonl` before making a
request, and resumes from `run_state.json` when the input hash and workflow
version match. `--force-reprocess` deliberately starts a new state within the
selected output root.

Identity and event proof are separate gates. An identity is ready only when the
era ticker appears in the SEC filer's parenthetical ticker list, the evidence
date is within the configured era window, and every date-scoped direct match
has one CIK. Multiple names on that CIK are aliases; multiple CIKs are a hard
collision hold. Text mentions in another filer's document never establish the
target's identity.

Resolution buckets have these meanings:

- `terminal_verified_ready`: anchored-CIK filing proves an actual terminal
  event with a date within 14 days of the observed last day.
- `symbol_change_verified_ready`: the same CIK explicitly proves an old-to-new
  ticker transition and near date; this takes precedence over generic cessation
  language.
- `active_or_data_gap_hold`: submissions metadata and the SEC ticker directory
  both still match, with filing activity after the observed last day.
- `identity_only_hold`: historical identity is proved but no conservative event
  disposition is proved.
- `no_identity_found`: no unique, date-scoped filer identity was established.
- `fetch_error_hold`: bounded retries were exhausted.

Only the first two buckets enter the manual historical-identity importer.
Existing override IDs are removed from the candidate file and reported as
`already_imported`; the importer itself continues to reject duplicates. On an
apply run, import occurs once after all batches, followed by one regeneration
of the review queue, priority queue, resolution lanes, and workplan.

The workplan's `automation_status` is operational state, not historical truth.
`automation_exhausted` means this workflow consumed its bounded evidence and
attempt budget; it does not mean the issuer or event was resolved. SEC transport
outages open a resumable circuit breaker and return non-zero rather than
silently accepting a partial run. Full filing text is never written; only SEC
metadata and bounded evidence snippets are retained.

The same engine can process the manual-hold, lifecycle, and unknown-instrument
CSVs using `--input-path` and a distinct `--output-root`. Do not replay the old
event-first lifecycle runner. Derivative securities use
`utils/derivative_identity_resolution.py`: parent syntax alone is always held,
and verified results target the resolution ledger rather than historical
identity overrides.

## Evidence Standard

Prefer primary or near-primary sources:

- SEC filings: merger 8-K, going-private filings, S-4, 425, 25-NSE, 15-12B.
- Company or acquirer press releases.
- Exchange delisting notices.
- Reputable wire/news only when primary filings are unavailable or hard to map.

Record at least one strong source URL in `primary_source_url`. Use `secondary_source_url` for corroboration.

## Import Verified Overrides

After research, mark completed rows in the template:

- `research_status`: `verified`
- `proposed_historical_identity_status`: for example `manual_verified_acquired_delisted`
- `proposed_historical_issuer_name`: historical issuer name
- `proposed_historical_event_type`: for example `acquired_delisted`, `taken_private_delisted`, `bankruptcy_delisted`
- `proposed_historical_event_date`: event date in `YYYY-MM-DD`
- `proposed_historical_successor`: acquirer/successor when applicable; leave blank if none
- `primary_source_url`: strongest source URL
- `research_note`: concise rationale

Validate the completed template without mutating the override file:

```bash
uv run python utils/import_dead_ticker_manual_overrides.py --dry-run
```

Append verified rows into:

- `data/manual_overrides/historical_ticker_identities.csv`

```bash
uv run python utils/import_dead_ticker_manual_overrides.py
```

Required override fields:

- `symbol`
- `symbol_era_id`
- `historical_identity_status`
- `historical_issuer_name`
- `historical_event_type`
- `historical_event_date`
- `historical_successor`
- `source_url`
- `source_note`

The importer only accepts rows with `research_status=verified`, rejects missing required evidence, and refuses duplicate `symbol_era_id` values already present in the manual override file.

Then regenerate review artifacts:

```bash
uv run python utils/build_dead_ticker_review_queue.py
uv run python utils/build_dead_ticker_priority_queue.py
uv run python utils/build_dead_ticker_resolution_template.py --limit 100
```

Resolved rows should move from `historical_identity_unresolved` to `manual_verified_historical_identity`.

## Current-evidence triage and validation

Current-listing evidence (`current_iex_only_evidence`, `current_sec_only_evidence`,
`current_sec_and_iex_evidence`) is not proof that an old era belonged to the current
issuer. The excluded current-evidence bucket is triaged separately from the priority
queue.

Dry-run triage (no fact writes):

- Output: `reports/dead-ticker-review/current-evidence-triage/` (`current_evidence_triage.csv`,
  `summary.json`, `summary.md`).
- Scope: `1,757` eras / `30,495,037` rows that are `needs_resolution`, not usable, not
  contested, and excluded from `unresolved_priority_queue.parquet`.
- Categories: `current_sec_name_match_symbol_changed`, `rename_or_ticker_change_candidate`,
  `current_map_absent_candidate`, `historical_cik_match_unique`,
  `historical_cik_match_multiple`, `symbol_variant_needs_mapping`, `ready_current_name_match`,
  `sec_confirmed_no_iex_name`, `no_sec_name_match`, `iex_name_missing`, and ambiguous/same-symbol
  subsets. Categories are candidates for validation, not proof.

Validation of the `needs_event_or_status_check` group (`86` eras / `15,667,053` rows):

- Fetch cached SEC submissions for the `53` candidate CIKs and check current/former registrant
  name intervals, current ticker list, and earliest SEC filing date against the era window.
- Output: `reports/dead-ticker-review/current-evidence-validation/current_evidence_validation.csv`
  plus `summary.json` / `summary.md`.
- **Reject symbol reuse when the candidate entity's earliest SEC filing postdates the era.**
  The first validation pass rejected 10 eras this way (ECR, JONE, NANO, BACQ, SVACU#001,
  PELI, MLAC#001, MLACU#001, FGMCU#001, BREZU#001) and one era (`SQLLW#001`) for a name
  interval outside the era. `75` eras / `15,478,321` rows validated
  (`validated_event_ticker_change` 53, `validated_event_rename` 21,
  `validated_same_ticker` 1).
- Import validated rows as `corroborated` facts with `evidence_method=sec_submissions_current_evidence`:

```bash
uv run python utils/import_current_evidence_ticker_identity_facts.py            # dry run
uv run python utils/import_current_evidence_ticker_identity_facts.py --apply    # merge
```

The importer re-checks validation status, era overlap, and postdating-entity rejection,
then writes `reports/dead-ticker-review/current-evidence-validation/import/`. The 2026-12-26
apply added `75` facts (`identity_fact_total` `18,105` → `18,180`).

After applying, rebuild queues and reports in this order:

```bash
uv run python utils/build_dead_ticker_review_queue.py
uv run python utils/build_dead_ticker_priority_queue.py
uv run python utils/build_truly_missing_eras_by_year.py
```

Post-apply totals: usable default `16,825 / 25,622` eras (`65.67%`) and
`1,006,001,935 / 1,034,332,915` trade rows (`97.26%`); corroborated `2,674`;
remaining current-evidence bucket `1,682` eras / `15,016,716` rows; priority queue unchanged
`4,121` eras / `2,898,943` rows; truly-missing `8,797` eras / `28,330,980` rows.

## Historical-CIK and symdir-corroborated current-evidence passes

Following the event/status pass, two more local validation passes closed most of the
remaining current-evidence bucket.

### Historical CIK candidates (`historical_cik_match_unique` + `historical_cik_match_multiple`)

- Scope: `48` unique-CIK eras / `7,669,628` rows and `18` multi-CIK eras / `4,752,414` rows.
- For multi-CIK eras, rank eligible CIKs by in-era SEC filing activity; select only when the
  top candidate has at least 2× the runner-up's in-era filing count, otherwise leave manual.
- Reject a candidate whose earliest SEC filing postdates the era; reject names matching only a
  non-overlapping registrant interval.
- Guard truncated-prefix matching against SPAC/class sequels (`II` vs `III`, `IV` vs `V`), and
  compare compact names at token level after collapsing single-letter initials (state-suffix
  prefix only), so `FG MERGER II` cannot match `FG MERGER III` and `MS-A` is not read as `MSA`.
- Result: `61` eras / `12,409,507` rows validated (`46` rename, `15` ticker change), `3` GIG
  eras / `9,197` rows rejected (postdating), `KCAC=#002` (3,338 rows) left manual,
  `FGXCU#001` (0 rows) rejected on interval mismatch.
- Outputs: `reports/dead-ticker-review/current-evidence-validation-cik/`; imported via
  `import_current_evidence_ticker_identity_facts.py --evidence-path .../current_evidence_cik_validation.csv`
  with `evidence_method=sec_submissions_current_evidence`.

### SEC-matched eras lacking an IEX issuer name

- Scope: `sec_confirmed_no_iex_name` (268), `ready_current_name_match` (8),
  `current_sec_name_match_same_symbol` (6) — `282` eras / `469,365` rows.
- Evidence: in-era NasdaqTrader `nasdaqlisted`/`otherlisted` snapshots (including gzip
  captures; `symbol_variants` maps `-`→`$`, `+`→`$`, `.`→`/` or `-`) compared with SEC
  submissions current/former registrant names and earliest filing date.
- Reject ticker reuse when an in-era snapshot names a different issuer (`STRC#001` was Sarcos
  Technology, not Strategy; `DTK#001` was a Deutsche Bank trust, not DTE Energy); reject when
  the candidate entity's first SEC filing postdates the era (`AAC`, `FTW`).
- Result: `72` eras / `280,039` rows validated (`validated_same_ticker`), `13` eras /
  `80,360` rows rejected (postdating), `26` eras / `105,338` rows rejected (snapshot issuer
  mismatch), `171` eras / `3,628` rows manual (no in-era snapshot/name evidence).
- Outputs: `reports/dead-ticker-review/current-evidence-validation-symconf/`; imported with
  `evidence_method=sec_submissions_symdir_snapshot`. The importer accepts a per-row
  `evidence_method` column and adds `symdir_snapshot_captures` / `symdir_snapshot_issuer_agreement`
  flags.

Cumulative state after both passes: `identity_fact_total` `18,313`; usable default
`16,958 / 25,622` eras (`66.19%`) / `1,018,691,481 / 1,034,332,915` rows (`98.49%`);
corroborated `2,807`; remaining current-evidence bucket `1,549` eras / `2,327,170` rows;
priority queue unchanged `4,121` / `2,898,943`; truly-missing `8,664` eras / `15,641,434` rows.

## Symbol-variant validation (`symbol_variant_needs_mapping`)

Scope: `811` eras / `915,071` rows with IEX suffix variants (`^` rights/when-issued,
`#` when-issued, `+` warrants, `-` preferreds, `=` units, plus class/no-suffix symbols).

- Exact in-era NasdaqTrader snapshots are matched on both the ACT symbol column and the
  NASDAQ Symbol column (e.g. `MS-A` appears as NASDAQ Symbol on the `MS$A` row; `AIG+` on the
  `AIG.W` row). The snapshot security name is compared with SEC submissions current/former
  registrant names using token-level matching with corporate-suffix equivalence, state-suffix
  stripping and plural normalization.
- When the triage's stripped-base candidate is wrong, the snapshot issuer name is looked up in
  the SEC name index (`cik-lookup-data.txt` + `company_tickers.json`) and validated against
  submissions (first filing ≤ era end, name agreement, in-era filing activity). Resolved
  examples: `MS-A` → Morgan Stanley (not MSA Safety), `GS-K` → Goldman Sachs Group (not GSK
  plc), `NS-A`/`NS-C` → NuStar Energy (not National Storage / Norfolk Southern), `ET-D` →
  Energy Transfer (not Ethan Allen), `BAC-C` → Bank of America (not Blue Acquisition),
  `AAC=` → Ares Acquisition Corp (not Ares Acquisition Corp III), `MTAL+` → Metals
  Acquisition Corp (not Metals Acquisition II).
- Base-ticker fallback is limited to `^`/`#`/`+` and requires a near-era base-ticker snapshot
  (within 365 days) plus an exact current SEC ticker match. This prevents ticker-reuse errors
  such as `ACIC+` (Atlas Crest Investment Corp in 2020-21 vs American Coastal Insurance from
  2023). Preferreds (`-`) and units (`=`) require exact snapshots; no base fallback.
- Result: `636` eras / `886,556` rows validated (`validated_symbol_variant`; 96.88% of rows,
  78.42% of eras); `47` eras / `5,546` rows rejected because the candidate entity postdates
  the era; `6` eras / `7,309` rows rejected on snapshot issuer mismatch; `122` eras /
  `15,660` rows left manual.
- Outputs: `reports/dead-ticker-review/current-evidence-validation-symbol-variant/`; imported
  with `evidence_method=sec_submissions_symdir_symbol_variant` and `symbol_variant_suffix`
  flags.

Cumulative state after this pass: `identity_fact_total` `18,949`; usable default
`17,594 / 25,622` eras (`68.67%`) / `1,019,578,037 / 1,034,332,915` rows (`98.57%`);
corroborated `3,443`; remaining current-evidence bucket `913` eras / `1,440,614` rows;
priority queue unchanged `4,121` / `2,898,943`; truly-missing `8,028` eras / `14,754,878` rows.

## IEX-name-missing validation (`iex_name_missing`)

Scope: `444` eras / `496,430` rows with no IEX issuer name and no SEC current-map candidate
(355 preferred `-`, 77 no-suffix notes/preferreds, 6 `+`, 6 `.`).

- In-era NasdaqTrader snapshot security names are used to extract the issuer prefix (cut at
  coupon `%`, `Depositary`, `Preferred`, `Notes`, `Warrants`, etc.) and look it up in the SEC
  name index (`cik-lookup-data.txt` + `company_tickers.json`).
- Candidates are validated against SEC submissions: earliest filing ≤ era end, current/former
  name agreement, in-era filing activity, with strict/core/compact token matching and a
  preference for ticker-bearing entities over shells/branches. Resolved examples: `CTBB`/`CTDD`
  → Qwest Corp (68622), `JPM-D` → JPMorgan Chase & Co (19617), `USB-H`/`USB-A` → U.S. Bancorp
  (36104, not the no-ticker duplicate 919092), `QVCC`/`QVCD` → QVC Group (1254699), `QVCGP` →
  Old QVC Group (1355096), `SCE-G` → SCE Trust II (1122392), `APO-A#001` → Apollo Asset
  Management (1411494), `APO-A#002` → Apollo Global Management (1858681), `RILYK` → BRC Group
  Holdings (1464790), `AHH-A` → AH Realty Trust (1569187), `MITT-B` → TPG Mortgage Investment
  Trust (1514281).
- Result: `161` eras / `484,645` rows validated (`validated_iex_name_missing`; 97.63% of rows,
  36.26% of eras); `259` eras / `6,735` rows left manual with no in-era snapshot; `24` eras /
  `5,050` rows left manual with no SEC issuer match.
- Outputs: `reports/dead-ticker-review/current-evidence-validation-iex-name-missing/`;
  imported with `evidence_method=sec_submissions_symdir_iex_name_missing`.

Cumulative state after this pass: `identity_fact_total` `19,110`; usable default
`17,755 / 25,622` eras (`69.30%`) / `1,020,062,682 / 1,034,332,915` rows (`98.62%`);
corroborated `3,604`; remaining current-evidence bucket `752` eras / `955,969` rows;
priority queue unchanged `4,121` / `2,898,943`; truly-missing `7,867` eras / `14,270,233` rows.

## No-SEC-name-match validation (`no_sec_name_match`)

Scope: `68` eras / `525,076` rows where the current-evidence triage found no SEC
current-map or historical name match (mostly ETFs/funds plus ticker-reuse operating
companies).

- Resolution priority per era:
  1. In-era NasdaqTrader snapshot issuer-name lookup. This catches ticker reuse where the
     IEX "latest issuer" is a later fund: `CA#001` is CA Inc (356028) during 2016-2018, not the
     later Xtrackers ETF; `IMRA#001` is IMARA Inc / Enliven Therapeutics (1672619);
     `SNPX#001` is Synaptogenix / TAO Synergies (1571934); `SMAP#001` is SportsMap Tech
     Acquisition / MultiSensor AI (1863990); `PORT#001` is Southport Acquisition / Angel
     Studios (1865200); `BCOM#007` is B Communications (1402606). Fund-like snapshot names
     must resolve to a trust-like entity, preventing sponsor matches such as Invesco Ltd.
  2. SEC mutual-fund ticker map (`company_tickers_mf.json`) trust binding.
  3. EDGAR full-text search on the exact ticker and snapshot fund name, filtered by sponsor
     tokens; sponsor-less ticker fallbacks are skipped to avoid holdings-word false positives
     (Stone Ridge Trust V for `KRMA`/`GDFN`, Starboard Investment Trust for `BJK`).
- Result: `51` eras / `524,492` rows validated (99.89% of rows, 75% of eras): 22 eras /
  396,647 rows snapshot lookup, 20 eras / 124,088 rows EFTS fund trust, 9 eras / 3,757 rows
  fund ticker map; `17` eras / `584` rows left manual.
- Resolved ETF trusts include: `PHB`/`SPVU`/`KBWR`/`GBLD` → Invesco ETF Trust II (1378872),
  `PIN` → Invesco India ETF Trust (1419139), `IHYF`/`HIYS` → Invesco Actively Managed ETF
  Trust (1418144), `KRMA` → Global X Funds (1432353), `BJK` → VanEck ETF Trust (1137360),
  `SIXG` → ETF Series Solutions (1540305), `MBCC` → Northern Lights Fund Trust IV
  (1644419), `STRV`/`STXI` → EA Series Trust (1592900), `WPAY` → Roundhill ETF Trust
  (1976517), `JPMO`/`DISO` → Tidal Trust II (1924868), `GDFN` → Tema ETF Trust (1944285),
  `MSOO`/`COIO` → Themes ETF Trust (1976322), `ESIX` → SSGA Active Trust (1516212), `ESK` →
  ETF Opportunities Trust (1771146), `HYRM`/`CA#002` → DBX ETF Trust (1503123).
- Outputs: `reports/dead-ticker-review/current-evidence-validation-no-sec-name-match/`.

Cumulative state after this pass: `identity_fact_total` `19,161`; usable default
`17,806 / 25,622` eras (`69.49%`) / `1,020,587,174 / 1,034,332,915` rows (`98.67%`);
corroborated `3,655`; remaining current-evidence bucket `701` eras / `431,477` rows;
priority queue unchanged `4,121` / `2,898,943`; truly-missing `7,816` eras / `13,745,741` rows.

## Residual current-evidence validation (`current-evidence-validation-residual`)

Scope: the `701` eras / `431,477` rows remaining after the symbol-variant,
iex_name_missing and no_sec_name_match passes.

- Resolution: in-era NasdaqTrader snapshot issuer-name lookup → SEC name index →
  submissions metadata (first filing ≤ era end, name agreement, in-era filing activity).
  This catches ticker reuse where the triage candidate is the later/current issuer:
  `STRC#001` → Sarcos Technology and Robotics / Palladyne AI (1826681), not Strategy;
  `ECR#001` → Eclipse Resources / Montage Resources (1600470), not Encore; `JONE#001` →
  Jones Energy (1573166), not Jones Ventures; `NANO#001` → Nanometrics / Onto Innovation
  (704532), not ATII; `OP#001` → OceanPal / SVRN (1869467), not OpenPayd; `AAC#001` → AAC
  Holdings (1606180), not Ares III; `AAC#002` → Ares Acquisition Corp (1829432), not Ares
  III; `BACQ#001` → Bleichroeder / Inflection Point Acquisition IV / Merlin (2028707);
  `SVACU#001` → Starboard Value Acquisition / Cyxtera (1794905); `CTY#002` → Qwest Corp
  (68622); `PELI#001` → Pelican Acquisition Corp (2037431); `GIG#003` → GigCapital4 /
  BigBear.ai (1836981); `MLAC#001`/`MLACU#001` → Malacca Straits Acquisition (1807594);
  `HYAC=#001` → Haymaker Acquisition Corp 4 (1970509). Fund-like snapshot names require a
  real trust-like entity (First Trust Corp excluded).
- Result: `23` eras / `372,069` rows validated (86.24% of the residual rows); `624` eras /
  `41,612` rows remain manual with no snapshot; `54` eras / `17,796` rows remain manual with
  no SEC issuer match.
- Outputs: `reports/dead-ticker-review/current-evidence-validation-residual/`; imported with
  `evidence_method=sec_submissions_symdir_residual_lookup`.

Cumulative state after this pass: `identity_fact_total` `19,184`; usable default
`17,829 / 25,622` eras (`69.58%`) / `1,020,959,243 / 1,034,332,915` rows (`98.71%`);
corroborated `3,678`; remaining current-evidence bucket `678` eras / `59,408` rows;
priority queue unchanged `4,121` / `2,898,943`; truly-missing `7,793` eras / `13,373,672` rows.

### Residual pass 2: debt trusts and preferred series

Follow-up on the remaining current-evidence bucket (`678` eras / `59,408` rows) added:

- Abbreviation normalization (`BK`→BANK, `TR`→TRUST, `CAP`→CAPITAL, `CP`→CORP,
  `STRUCTURES`→STRUCTURED, `REOURCES`→RESOURCES) and a compact-name fallback for dotted
  initialisms (`CRESUD S.A.C.I.F. y A.`).
- Only snapshot names containing `ETF`/`FUND`/`PORTFOLIO` are treated as fund descriptions;
  trust-debt descriptions (`STRATS Trust`, `CorTS`, `Trust Certificates`) resolve to their
  parent/depositor or series trust.
- Triage candidates are reinstated when they share ≥2 specific snapshot tokens, so series
  trusts whose security description starts with the parent name resolve to the series entity:
  `KTN` → Structured Products Corp CorTS Trust for Aon (1283337, not parent 894356);
  `IPB` → Merrill Lynch Depositor IndexPlus Trust Series 2003-1 (1267332, not parent 65100);
  `GJS` → STRATS(SM) Trust for Goldman Sachs Group Securities (1356284, not parent 886982);
  `KTH` → CorTS Trust for Peco Energy Capital Trust II (1283464).
- Other resolved: `DTK`/`DTK*` → Deutsche Bank Contingent Capital Trust III (1425965);
  `CRESW` → Cresud (1034962); `GGN-B` → GAMCO Global Gold Natural Resources & Income Trust
  (1313510); `PYT` → PPLUS Trust Series GSC-2 (1294808); `GJO`/`GJP`/`GJR` STRATS series
  trusts (1340909/1343491/1353226), `GJT` parent Synthetic Fixed-Income Securities (1140396).
- Result: `23` eras / `7,142` rows imported; remaining current-evidence bucket `655` eras /
  `52,266` rows (`624` / `41,612` no snapshot, `31` / `10,654` no SEC issuer).
- Cumulative: `identity_fact_total` `19,207`; usable `17,852 / 25,622` eras (`69.67%`) /
  `1,020,966,385 / 1,034,332,915` rows (`98.71%`); corroborated `3,701`; truly-missing
  `7,770` eras / `13,366,530` rows.

## Contested OpenFIGI validation (`contested-openfigi-validation`)

Scope: `523` eras / `9,377,169` rows with `openfigi_asserted` facts flagged contested
(approved plan step 2).

- Method: in-era NasdaqTrader snapshot issuer lookup → SEC name index → submissions metadata,
  importing corroborated facts that outrank the contested OpenFIGI facts. Also reinstated
  triage/current SEC candidates when they share ≥2 specific snapshot tokens, so trust series
  resolve to the series entity rather than the parent depositor.
- Result: `268` eras / `4,538,265` rows validated and imported (48.4% of contested rows).
- This corrected many OpenFIGI ticker-reuse and legal-issuer mismatches:
  `BITA#001` → Bitauto (1499781), not the later iShares Bitcoin ETF; `ETH#001` → Ethan Allen
  (896156), not Grayscale Ethereum; `BTX#001` → Lineage Cell Therapeutics/BioTime (876343)
  and `BTX#002` → Ernexa/Brooklyn ImmunoTherapeutics (748592), not BlackRock Tech & Private
  Equity; `NCI#001` → Navigant Consulting (1019737); `RAIN#001` → Rain Oncology (1724979);
  `ALUR#001` → Allurion Technologies (1964979); `JAN#001` → JanOne / AI Financial (862861)
  vs `JAN#002` → Janus Living (2100805); `SEAH#001` → Sports Entertainment Acquisition
  (1820852); `GV#002` → Visionary Holdings (1892274); `DOO#002` → BRP Inc (1748797);
  `FNGU#002` → Bank of Montreal (927971); `SIVR#002` → abrdn Silver ETF Trust (1450922);
  `BTC#002` → Grayscale Bitcoin Mini Trust ETF (2015034); `ETH#002` → Grayscale Ethereum
  Staking Mini ETF (2020455); `CPER#006` → United States Commodity Index Funds Trust
  (1479247); `CPN#001` → Calpine Corp (916457); `CONE#001` → CyrusOne Holdco (1553023);
  `ITG#001` → Virtu ITG Holdings (920424).
- Remaining contested `255` eras / `4,838,904` rows: `48` eras / `4,628,008` rows have
  snapshots but no SEC issuer match (mostly Barclays/BMO/UBS ETNs and Teucrium/ProShares fund
  trusts: VXX, FNGU#001, WEAT, OILD, NRGU, OILU, NRGD, BNKU, SOYB, CANE, etc.); `204` eras /
  `24,342` rows have no snapshot; `3` eras / `186,554` rows resolve to multiple issuers.
- Outputs: `reports/dead-ticker-review/contested-openfigi-validation/`; imported with
  `evidence_method=sec_submissions_symdir_contested_lookup`.

Cumulative state after this pass: `identity_fact_total` `19,475`; usable default
`18,120 / 25,622` eras (`70.72%`) / `1,025,504,650 / 1,034,332,915` rows (`99.15%`);
corroborated `3,969`; contested `255`; remaining current-evidence bucket unchanged `655` eras /
`52,266` rows; priority queue unchanged `4,121` / `2,898,943`; truly-missing `7,502` eras /
`8,828,265` rows.

## Contested ETN/fund issuer validation (`contested-openfigi-validation-efts`)

Scope: `255` contested eras / `4,838,904` rows left after snapshot re-adjudication.

- Method: EDGAR full-text search on product names / tickers / cleaned snapshot issuer names,
  with form routing: ETN notes `424B2`/`424B3`/`424B5`; funds `NPORT-P`/`497`/`10-K`/`40-APP`;
  ETV commodity trusts `424B3` first; operating-company names `6-K`/`20-F`/`10-K`/`8-K`/`424B3`.
  Sponsor-token filters and dominance checks reject holdings-word false positives; brand and
  ticker fallbacks are restricted to ETN/fund rows (prevents `METALS` → Citigroup Funding,
  `CANE`/`TAGS` → Citigroup entities, and `Teucrium` → Listed Funds Trust matches).
- Result: `51` eras / `4,814,562` rows validated and imported (49 EFTS / 4,804,569 rows;
  2 snapshot / 9,993 rows). `204` contested eras / `24,342` rows remain with no snapshot.
- Legal-issuer bindings include:
  - `VXX#002`/`#001`, `VXZ#002`/`#001`, `GRN#007`/`#006` → Barclays Bank PLC (312070)
  - `FNGU#001` and MicroSectors `OILD#003`, `NRGU#001`, `NRGD#001`, `OILU#002`, `BNKU#001`,
    `BNKD#001` → Bank of Montreal (927971)
  - `WEAT#003`/`#002`, `SOYB#008`, `CANE#004`/`#003`, `TAGS#004`/`#003` → Teucrium Commodity
    Trust (1471824)
  - `USOI#002`, `MLPB`, `WTIU`, `WTID`, `AMUB`, `BDCZ`, `UCIB` → UBS AG (1114446)
  - `DZZ`/`DGZ` → Deutsche Bank AG (1159508); `GLDI#004` → Credit Suisse AG (1053092)
  - `OILU#001`, `OILD#002`, `YCL`, `ULE` → ProShares Trust II (1415311)
  - `RCD#006` → Invesco Exchange-Traded Fund Trust (1209466); `GBUG#002` → Sprott Funds Trust
    (1728683); `DOO#001` → WisdomTree Trust (1350487); `MTAL#001` → MAC Copper Ltd (1950246);
    `BBDO#007`/`#006` → Banco Bradesco SA /ADR/ (1035683); `CNDA` → NYLIM ETF Trust (1415995).
- Outputs: `reports/dead-ticker-review/contested-openfigi-validation-efts/`; imported with
  `evidence_method=sec_submissions_efts_contested_issuer` (49) and
  `sec_submissions_symdir_contested_lookup` (2).

Cumulative state after this pass: `identity_fact_total` `19,526`; usable default
`18,171 / 25,622` eras (`70.92%`) / `1,030,319,212 / 1,034,332,915` rows (`99.61%`);
corroborated `4,020`; contested `204` (24,342 rows, all no-snapshot); remaining current-evidence
bucket unchanged `655` eras / `52,266` rows; priority queue unchanged `4,121` / `2,898,943`;
truly-missing `7,451` eras / `4,013,703` rows.

## Priority-queue snapshot validation (`priority-snapshot-validation`)

Scope: top `1,000` rows of `unresolved_priority_queue.parquet` (`2,426,748` rows), the
no-current-evidence priority cohort (approved plan step 3, bounded batch).

- Method: same in-era snapshot issuer lookup as the current-evidence passes; no ticker or
  EFTS fallback in this pass. Imported as corroborated facts with
  `evidence_method=sec_submissions_symdir_priority_lookup`.
- Result: `801` eras / `1,944,567` rows validated (`80.1%` of both eras and rows).
- Manual remainder: `154` eras / `357,092` rows with no in-era snapshot; `45` eras /
  `125,089` rows with snapshot but no SEC issuer match — dominated by SPDR/iShares/Invesco/
  WisdomTree ETFs, Guggenheim/Invesco equal-weight funds, ETN/preferred trusts, and a few
  ADRs (Gafisa, Aegon, ING).
- Notable bindings: `DALN#001` → DallasNews (1413898); `FRC-H#001` → First Republic Bank
  (1132979); `DFHT#001` → CareMax (1813914); `ITUS#004` → Anixa Biosciences (715446);
  `AHAC#001` → Humacyte (1818382); `AUS=#001` → Austerlitz Acquisition Corp I (1838207);
  `FFHL#003` → Baijiayun (1381074); `CYTX#001` → Cerenome (1095981); `ETP-C#001` → Energy
  Transfer Operating (1161154); `CFVIW#001` → RUM Group (1830081); `OPES#001` → BurgerFi
  (1723580); `PSV#001` → Hermitage Offshore (1597659); `CGA#004` → Enlightify (857949);
  `SOJB#001` → Southern Co (92122); `CCCL#004` → Antelope Enterprise (1470683); `AURC#001` →
  Better Home & Finance (1835856); `MPLN+#001` → Claritev (1793229); `ACTT#001` → Whole Earth
  Brands (1753706); `KAHC=#001` → KKR Acquisition Holdings I (1843212); `LEV+#001` → Lion
  Electric (1834974); `OPINL#001` → Office Properties Income Trust (1456772); `NADL#001` →
  North Atlantic Drilling (1560186); `FLKS#001` → Decoy Therapeutics (1615219); `MYOS#002` →
  MedAvail (1402479); `VIACP#001` → Paramount Global (813828); `PKD#002` → Parker Drilling
  (76321); `DCP-B#001` → DCP Midstream (1338065); `IMMY#001` → Harrow (1360214); `PSTH+#001` →
  Pershing Square Tontine (1811882); `RBZ#001` → Reebonz (1752108); `PGH#001` → Pengrowth
  Energy (1088166); `RILYM#001` → BRC Group Holdings / former B. Riley Financial (1464790);
  `TPGE#002` → Magnolia Oil & Gas (1698990); `WSBCP#001` → WesBanco (203596); `PNFPP#001` →
  Pinnacle Financial (1115055); `AOI#001` → Pyxus International (939930); `FAM#003` → First
  Trust/abrdn Global Opportunity Income Fund (1302624); `MCMJ#001` → Leafly (1785592);
  `PSB-Z#001` → PS Business Parks (866368).
- Outputs: `reports/dead-ticker-review/priority-snapshot-validation/`.

Cumulative state after this pass: `identity_fact_total` `20,327`; usable default
`18,972 / 25,622` eras (`74.05%`) / `1,032,263,779 / 1,034,332,915` rows (`99.80%`);
corroborated `4,821`; priority queue `3,320 / 954,376`; contested unchanged `204 / 24,342`;
remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `6,650` eras /
`2,069,136` rows.

## Priority-queue snapshot validation, batch 2 (`priority-snapshot-validation-2`)

Scope: top next `1,000` rows of the remaining priority queue (`855,913` rows).

- Result: `626` eras / `293,955` rows validated via in-era snapshots.
- Manual remainder: `285` eras / `417,973` rows no snapshot; `87` eras / `142,955` rows
  snapshot present but no SEC issuer match; `2` eras / `1,030` rows multiple issuers
  (`ZB-G`, `HSPX`).
- The no-SEC-issuer bucket is dominated by fund/trust products (SPDR, iShares, Invesco
  equal-weight, WisdomTree, ETFMG, VanEck, AXS, ALPS, Fidelity, Global X, Timothy Plan) and
  foreign issuers (Aegon, ING, Gafisa), plus the Deutsche Bank contingent-capital trust
  preferred `DKT#001`.
- Notable bindings: `TACA=#001` → Trepont Acquisition Corp I (1826991); `OCFCP#001` →
  OceanFirst Financial (1004702); `SDR#002` → SandRidge Mississippian Trust II (1538267);
  `NWGI#001` → Elys BMG Group (1080319); `BACA#001` → Berenson Acquisition Corp I
  (1869673); `PLYM-A#001` → Plymouth Industrial REIT (1515816); `LCAHU#010` → Golden Nugget
  Online Gaming (1768012); `RRAC=#001` → Rigel Resource Acquisition (1860879); `RCLFW#001` →
  Spectral AI (1833498); `KYO#001` → Kyocera (57083); `BRG-D#008` → Bluerock Residential
  Growth REIT (1442626); `XPDB#001` → AirJoule Technologies (1855474); `ACAB#001` → Abpro
  Holdings (1893219); `GSLD#001` → Global Ship Lease (1430725); `CISN+#001` → Cision
  (1701040); `BRMK+#001` → Broadmark Realty Capital (1784797); `ABLLL#001` → Abacus Global
  Management (1814287); `PSPC#001` → Post Holdings Partnering (1843716); `GOGN=#001` →
  GoGreen Investments (1852940); `VLAT#001` → Valor Latitude Acquisition (1843091);
  `RXN-A#006` → Zurn Elkay Water Solutions (1439288); `ACACU#001` → PLAYSTUDIOS (1823878);
  `EOCW+#001` → Elliott Opportunity II (1843862); `GOAC+#001` → GO Acquisition (1816176);
  `OPA+#001` → Magnum Opus Acquisition (1843121); `OXAC#001` → Jet.AI (1861622);
  `NM-H#006` → Navios Maritime Holdings (1853691); `LTSL#001` → Ladenburg Thalmann
  (1029730); `CNDB#001` → GCT Semiconductor (1851961); `ML+#001` → MoneyLion (1807846);
  `TCOA#001` → Zalatoris Acquisition (1846750); `RBCP#001` → RBC Bearings (1324948);
  `YGE#001` → Yingli Green Energy (1394029); `OXUS#001` → Borealis Foods (1852973);
  `HWCPL#001` → Hancock Whitney (750577); `YORKW#001` → Yorkville Acquisition (2064658);
  `ANDA#009` → Stryve Foods (1691936); `BHAC#009` → Focus Impact BH3 Acquisition (1851612);
  `ESM#001` → ESM Acquisition (1841420); `DMS+#001` → Digital Media Solutions (1725134).
- Outputs: `reports/dead-ticker-review/priority-snapshot-validation-2/`.

Cumulative state after this pass: `identity_fact_total` `20,953`; usable default
`19,598 / 25,622` eras (`76.49%`) / `1,032,557,734 / 1,034,332,915` rows (`99.83%`);
corroborated `5,447`; priority queue `2,694 / 660,421`; contested unchanged `204 / 24,342`;
remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `6,024` eras /
`1,775,181` rows.

## Priority-queue EFTS validation (`priority-efts-validation`)

Scope: `89` manual eras / `143,985` rows from priority snapshot batch 2 (87 no-SEC-issuer +
2 multiple).

- Method: EFTS product-name queries -> legal fund/trust/operating issuer, with sponsor and
  dominance filters. Result: `64` eras / `99,605` rows validated; `24` eras / `43,759` rows
  remain no-SEC-issuer; `1` era / `621` rows remains multiple (`ZB-G`).
- Fund/trust bindings: SPDR Series Trust (1064642) for `SCPB#001`, `ITE#001`, `IPE#001`,
  `MBG#001`, `TLO#001`, `LWC#001`, `CJNK#006`; SPDR Index Shares Funds (1168164) for
  `FEU#001`, `GWL#001`, `ACIM#004`; ETF Managers Trust (1467831) for `MJX#001`; VanEck ETF
  Trust (1137360) for `SCIF#001`, `YMLP#002`, `GEX#002`; Invesco Exchange-Traded Fund Trust
  (1209466) for `RHS#001`/`#002`, `RGI#001`/`#002`, `RTM#004`, `RYU#002`, `RYJ#008`,
  `PXMG#007`, `PXSG#007`, `PXLG#006`, `PXSV#005`; Rydex ETF Trust (1208211) for `RYE#001`,
  `RYF#001`, `EWMC#004`; Invesco Trust II (1378872) for `DWIN#004`; ETF Series Solutions
  (1540305) for `DVP#007`, `PSY#001`, `BEMO#005`; iShares Trust (1100663) for `ACWF#004`,
  `IDAT#001`, `KLD#001`; WisdomTree Trust (1350487) for `EUSC#001`, `EXT#008`, `EMCG#007`;
  ING Groep NV (1039765) for `ISG#001`; Fidelity Covington Trust (945908) for `FGRO#001`;
  Global X Funds (1432353) for `RAYS#001`, `QQQC#005`; Collaborative Investment Series Trust
  (1719812) for `SOGU#001`; OSI ETF Trust (1672826) for `OEUR#003`; Timothy Plan (916490) for
  `TPHE#001`; GraniteShares ETF Trust (1689873) for `XOUT#001`; UGI Corp (884614) for
  `UGIC#001`; J.P. Morgan Exchange-Traded Fund Trust (1485894) for `JPGB#002`; Janus Detroit
  Street Trust (1500604) for `SSPX#001`; Exchange Listed Funds Trust (1547950) for
  `CLSC#001`; Goldman Sachs ETF Trust (1479026) for `GBUY#002`; Hartford Funds Exchange-Traded
  Trust (1501825) for `HCOM#002`; Horizons ETF Trust I (1551030) for `HSPX#007`; Listed Funds
  Trust (1683471) for `BYTE#001`, `MVP#001`; Innovator ETFs Trust II (1595106) for `LVHB#007`;
  Tidal Trust II (1924868) for `TRES#001`, `AMDU#001`, `HOOI#001`; DBX ETF Trust (1503123)
  for `SMLE#001`; Legg Mason ETF Investment Trust (1645194) for `INFR#002`; Merrill Lynch
  Depositor PreferredPlus Trust (1157987) for `PIY#005`.
- Pre-import rejections (EFTS false positives): `AESC#001` (AES Red Oak LLC vs AES Corp),
  `CLY#001` (Anchor Series Trust holdings vs iShares Trust), `WDTI#001` (Stone Ridge Trust V
  vs WisdomTree), `GDV-G#005` (GAMCO adviser vs Gabelli Dividend trust), `FINU#003` (Virtu
  KCG vs ProShares Trust), `ZB-G#004` (Precision Drilling vs Zions Bancorporation).
- Outputs: `reports/dead-ticker-review/priority-efts-validation/`.

Cumulative state after this pass: `identity_fact_total` `21,017`; usable default
`19,662 / 25,622` eras (`76.74%`) / `1,032,657,339 / 1,034,332,915` rows (`99.84%`);
corroborated `5,511`; priority queue `2,630 / 560,816`; contested unchanged `204 / 24,342`;
remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,960` eras /
`1,675,576` rows.

## Priority-queue snapshot validation, batch 3 (`priority-snapshot-validation-3`)

Scope: top next `1,000` priority eras / `541,956` rows.

- Method: in-era snapshots first; if none, nearest adjacent snapshot within `120` days
  before era start or `90` days after era end (the NasdaqTrader capture has a 2016-10-30 to
  2017-06-08 gap and sparse 2020-2021 captures), plus base-ticker snapshot fallback for
  variant symbols (`+`, `#`, `=`, `.`).
- Result: `611` eras / `148,889` rows validated: `375` in-era and `236` adjacent-window
  (113 at 2016-10-30, 80 at 2017-06-08, 39 at 2017-09-12, 2 at 2017-09-22, 1 at 2018-06-10,
  1 at 2021-04-17).
- Notable bindings: `UNXL#001` → Uni-Pixel (1171012); `RGSE#001` → Real Goods Solar
  (1425565); `SSH#001` → Nuwellis / Sunshine Heart (1506492); `CSAL#001` → Uniti Group
  (1620280); `BDE#001` → Clarus (913277); `TSRA#001` → Tessera Technologies (1261694);
  `ATUS##001` → Optimum Communications / Altice USA (1702780); `MYOS#001` → MedAvail
  (1402479); `ISLE#001` → Isle of Capri Casinos (863015); `NAKD#002` → Naked Brand Group
  (1383097); `PANA#001` → Panacea Acquisition Corp II (1828989); `TKAI#001` → Eledon / Tokai
  (1404281); `DRWI#001` → DragonWave (1178946); `VNR#001` → Grizzly Energy (1384072);
  `RXII#001` → Phio (1533040); `SWHC#001` → Smith & Wesson Brands (1092796);
  `LMCA#001`/`LMCK#001` → Starz Acquisition / former Liberty Media Corp (1507934);
  `THLD#001` → Molecular Templates (1183765); `AMDA#001` → Sintx (1269026); `NVLS#001` →
  Alpine Immune (1626199); `MPET#001` → Tellurian (61398); `TPGH=#001` → Accel Entertainment
  (1698991); `TPGE=#001` → Magnolia Oil & Gas (1698990); `GM+B#001` → General Motors
  (1467858); `BAC+B#001` → Bank of America (70858); `EAE#001` → Entergy Arkansas (7323);
  `DNAI#001` → Sierra Oncology (1290149); `NEOT#001` → Evofem (1618835); `OPXA#001` → Acer
  Therapeutics (1069308); `OGXI#001` → Achieve Life Sciences (949858); `DPRX#001` → PLx
  Pharma (1497504); `PRAN#001` → Alterity Therapeutics (1131343); `ROIAK#001` → Urban One
  (1041657); `CTHR#001` → Charles & Colvard (1015155); `SGNL#001` → Viridian Therapeutics
  (1590750); `ORPN#001` → Enlivex (1596812); `WILN#001` → Quarterhill (1518419); `SPU#001` →
  Future FinTech (1066923); `KTOV#002` → Purple Biotech (1614744); `FXCM#001` → Global
  Brokerage (1499912); `SGOC#006` → Troops (1412095); `MIRN#001` → Synlogic (1527599).
- Manual remainder from this batch: `298` eras / `341,447` rows no snapshot/adjacent
  snapshot; `89` eras / `50,803` rows snapshot but no SEC issuer match; `2` eras / `817` rows
  multiple issuers.
- Outputs: `reports/dead-ticker-review/priority-snapshot-validation-3/`.

Cumulative state after this pass: `identity_fact_total` `21,628`; usable default
`20,273 / 25,622` eras (`79.12%`) / `1,032,806,228 / 1,034,332,915` rows (`99.85%`);
corroborated `6,122`; priority queue `2,019 / 411,927`; contested unchanged `204 / 24,342`;
remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,349` eras /
`1,526,687` rows.

## Priority-queue EFTS ticker validation (`priority-ticker-efts-validation`)

Scope: the `298` no-snapshot eras / `341,447` rows left by priority snapshot batch 3.

- Method: query EFTS for the base ticker (`IPOC+` -> `IPOC`) on primary filing documents
  only (`8-K`, `424B3`, `10-K`, `20-F`, `6-K`; filter query hits to `file_type == form`,
  excluding exhibits, which otherwise produce false matches from agreements and law firms).
  Require candidate `first filing <= era last_day`, at least one primary hit within ±90 days
  of the era, and either payload-ticker direct match or a >=2x dominant CIK with >=3 hits.
  Fund forms (`497`, `NPORT-P`, `40-APP`) must not be used for ticker validation: one 497
  filing lists many unrelated ETF/fund tickers and produced false matches (`ATAC=`, `DM+`,
  `PACE+`, `EMG`, `RCF=`, `DRAG`).
- Result: `147` eras / `247,139` rows validated via `sec_submissions_efts_ticker_priority`
  (mostly SPAC units/warrants/rights bound to the SPAC CIK and post-merger successor; plus
  `CCCM` -> Columbus Circle, `CVLB` -> LifeMD, `DWDP#` -> DuPont, `BFX` -> Bowflex,
  `VSCO#` -> Victoria's Secret, `UTX#` -> RTX, `RRTS^` -> Roadrunner, `BFX` -> Bowflex).
- Pre-import rejections: `CBR#001` (ThermoGenesis rather than Ciber), `CHX##001` (Allstate
  rather than ChampionX), `GEB*#001` (Siebert Financial), `CTX*#001` (CRISPR Therapeutics),
  `VERT=#001` (Canopy Growth); plus the fund-form false matches listed above.
- Manual remainder: `151` eras / `94,308` rows (no snapshot and no acceptable ticker match);
  top rows `HVBT#001`, `LFL#001`, `GSAH+#002`, `FSR+#001`, `SOLSV#001`, `GSAH=#002`,
  `SPP#001`, `SBGL^#001`, `NSH+#001`, `NTT#001`, `AONE=#001`, `PDAC+#001`, `STPK=#001`,
  `PDAC=#001`, `WCST#001`, `CBAH+#001`, `ENIA^#001`, `RICE+#001`, `OBSV#001`, `CAP=#001`,
  `OIBR^#001`, `NTCO##001`, `AAPGV#001`, `ADF#001`, `NGA=#001`, `BIVVV#001`, `AONE+#001`,
  `APY##001`, `ATCO-G#001`, `SNDKV#001`, `HGG#001`, `CBAH=#001`, `NSH=#002`, `TGNA##001`,
  `VAPEW#001`, `TGD#001`, `CAP+#001`, `GLBKV#001`, `ATCO-E#001`, `IMN#001`.
- Outputs: `reports/dead-ticker-review/priority-ticker-efts-validation/`.

Cumulative state after this pass: `identity_fact_total` `21,775`; usable default
`20,420 / 25,622` eras (`79.7%`) / `1,033,053,367 / 1,034,332,915` rows (`99.88%`);
corroborated `6,269`; priority queue `1,872 / 164,788`; contested unchanged `204 / 24,342`;
remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,202` eras /
`1,279,548` rows.

## Priority-queue EFTS issuer-name validation, batch 3 (`priority-efts-validation-3-combined`)

Scope: `91` eras / `51,620` rows left manual after priority snapshot batch 3 (`89`
no-SEC-issuer / `50,803` + `2` multiple / `817`).

- Method: EFTS product-name matching (as in the priority batch 2 pass) plus targeted EFTS
  issuer-name queries built from the in-era snapshot issuer name. The prior name index
  uses `company_tickers.json` (current tickers only), so many old preferred/ADR/fund names
  (AEGON NV, CBS Corp, Arconic Inc., ReneSola, Concha y Toro, Gabelli Dividend Trust) are
  absent; EFTS issuer-name queries resolved them. Require snapshot-issuer/display-name
  agreement and reject sponsor/adviser/holdings false positives.
- Result: `66` eras / `38,884` rows validated via `sec_submissions_efts_priority_issuer`:
  `29` targeted issuer-name eras / `34,502` rows + `37` EFTS product-name eras / `4,382`
  rows.
- Targeted bindings: `AESC#001` → AES Corp (874761); `ITR#001` → SPDR Series Trust
  (1064642); `CLY#001` → iShares Trust (1100663); `GFA#001` → Gafisa S.A. (1389207);
  `AEH#001`/`AEB#001`/`AEH*#001`/`AED*#001` → Aegon Ltd / former Aegon NV (769218);
  `ISF#002`/`ISF*#001`/`ISF#001` → ING Groep NV (1039765); `CNCO#001` → Cencosud S.A.
  (1544856); `ARNC-B#001`/`ARNC-#007` → Howmet Aerospace / former Arconic Inc. (4281);
  `SOL#001` → Emeren Group / former ReneSola (1417892); `ZB-G#004`/`ZB-A#007` → Zions
  Bancorporation N.A. (109380); `PEK#003` → VanEck ETF Trust (1137360); `UCI#006`/`UCI#005`
  → UBS AG (1114446); `WDTI#001` → WisdomTree Trust (1350487); `CBS.A#008`/`CBS.A#006` →
  Paramount Global / former CBS Corp (813828); `GDV-G#005` → Gabelli Dividend & Income Trust
  (1260729); `FINU#001`/`FINU#002`/`FINU#003` → ProShares Trust (1174610); `MTK#001` → SPDR
  Series Trust (1064642); `VCO#005`/`VCO#003` → Concha y Toro Winery (930543).
- EFTS product-name bindings: `GBUY#001` → Goldman Sachs ETF Trust (1479026); `DVEM#009` →
  WisdomTree Trust (1350487); `CBND#007` → SPDR Series Trust (1064642); `OEUR#002` → OSI
  ETF Trust (1672826); `TTFS#007` → AdvisorShares Trust (1408970); `KEM#002` → Krane
  Shares Trust (1547576); `CLNR#001` → NYLIM ETF Trust (1415995); `OLEM#004` → Barclays
  Bank PLC (312070); `MPCT#008` → iShares Trust (1100663); `PXUS#002` → Principal
  Exchange-Traded Funds (1572661); `EPRE#001` → First Trust Exchange-Traded Fund VIII
  (1667919); `THRK#004` → SPDR Series Trust (1064642); `XFIX#001` → RBB Fund (831114);
  `PXMV#006` → Invesco Exchange-Traded Fund Trust (1209466); `RTM#003` → Invesco
  Exchange-Traded Fund Trust (1209466); `QINC#008` → First Trust Exchange-Traded Fund VI
  (1552740); `EQUL#001` → NYLIM ETF Trust (1415995); `REC#001` → Emles Trust (1755351);
  `PXLV#006` → Invesco Exchange-Traded Fund Trust (1209466); `FONE#008` → First Trust
  Exchange-Traded Fund II (1364608); `ROGS#008` → Lattice Strategies Trust (1605803);
  `VR#002` → Global X Funds (1432353); `FOMO#001` → Collaborative Investment Series Trust
  (1719812); `TLTM#001` → Investment Managers Series Trust II (1587982); `ADRA#005` →
  Invesco BLDRS Index Funds Trust (1169717); `TAXR#001` → Listed Funds Trust (1683471);
  `BJO#001` → Barclays Bank PLC (312070); `PIY#003` → Merrill Lynch Depositor
  PreferredPlus Trust (1157987); `EQWM#005` → Invesco Exchange-Traded Fund Trust
  (1209466); `HYXE#002` → iShares Trust (1100663); `CETF#001` → DriveWealth ETF Trust
  (1954014); `UGCE#001` → Uncommon Investment Funds Trust (1785243); `FIVR#001` → Strategy
  Shares (1506213); `HYIH#002` → DBX ETF Trust (1503123); `DYY#007` → Deutsche Bank AG
  (1159508).
- Pre-import rejections: `DAG#007` (Swedish Export Credit Corp vs Deutsche Bank), `YDIV#009`
  (Stone Ridge Trust V vs First Trust), `ONEK#003` (PIMCO vs SPDR), `GDVD#002` (Principal
  Variable Contracts vs Principal Exchange-Traded Funds); `FINU#002` overridden from Virtu
  KCG to ProShares Trust. `DTLA-#005` left manual (EFTS matched MPG Office Trust/Maguire,
  not Brookfield DTLA); `DKT#001`/`DKT*#001`, `KTP#001`, `POL+#001` and 21 smaller rows
  remain manual (`25` eras / `12,736` rows).
- Outputs: `reports/dead-ticker-review/priority-efts-validation-3-combined/`,
  `reports/dead-ticker-review/priority-efts-validation-3/`.

Cumulative state after this pass: `identity_fact_total` `21,841`; usable default
`20,486 / 25,622` eras (`79.95%`) / `1,033,092,251 / 1,034,332,915` rows (`99.88%`);
corroborated `6,335`; priority queue `1,806 / 125,904`; contested unchanged `204 / 24,342`;
remaining current-evidence bucket unchanged `655 / 52,266`; truly-missing `5,136` eras /
`1,240,664` rows.

## Priority snapshot batch 4 + EFTS ticker fallback refinement

Snapshot batch 4 scope: top 1,000 remaining priority eras / `123,960` rows → `99` eras /
`2,080` rows validated via `sec_submissions_symdir_priority_lookup` (in-era and bounded
adjacent snapshots). Bindings are preferreds/notes/small common: `KODK+A#004` → Eastman
Kodak (31235); `PBB#004` → Prospect Capital (1287032); `AEK*#001` → Aegon Ltd (769218);
`DTQ#006` → DTE Energy (936340); `SLMAP#002` → SLM Corp (1032033); `ISP*#001` → ING Groep
(1039765); `KMPA#002` → Kemper (860748); `LBYAV#002` → Liberty Global (1570585);
`FORD#005` → Forward Industries (38264); `BPOPN#003` → Popular (763901); `JW.B#003` → John
Wiley & Sons (107140); `OSBCP#001` → Old Second Bancorp (357173); `AOUTV#001` → American
Outdoor Brands (1808997); `TNP-B#012` → Tsakos Energy Navigation (1166663); `CCV*#001` →
Comcast (1166691); `MFINL#002` → Medallion Financial (1000209); `BGCA#008`/`BGCA#007` →
BGC Group (1094831); `SBLKL#004` → Star Bulk Carriers (1386716); `HBANN#007` → Huntington
Bancshares (49196); `SGZA#003` → Selective Insurance (230557); `IRDMB#006` → Iridium
Communications (1418819); `WMW#002` → Deutsche Bank AG (1159508); `PSA-C#005` → Public
Storage (1393311).

EFTS ticker refinement over the 151 no-snapshot eras / `94,308` rows remaining after the
first ticker pass: aggregate EFTS hits by CIK instead of display name; query
`forms=8-K,424B3,20-F,6-K,10-K` in one request; fall through forms instead of stopping at
the first form with hits; strip `^`/`*` symbol suffixes; require in-era dominance
(`inwin >= 2`, `inwin >= 2x` runner-up). Raw matches `20` eras / `20,827` rows; rejected
`SMTA##001` (Spirit Realty Capital vs Spirit MTA REIT), `GEH*#001` (Midway Gold), and
auto-rejected `NBA+#001`/`NBA=#001` (MSG Knickerbockers/MSG Sports; ticker word collision).
Final `18` eras / `20,566` rows validated via `sec_submissions_efts_ticker_priority`:
`GSAH+#002`/`GSAH=#002` → Mirion Technologies / GS Acquisition Holdings II (1809987);
`FSR+#001` → Fisker (1720990); `NTT#001` → Nippon Telegraph & Telephone (769594);
`AONE=#001`/`AONE+#001` → Markforged (1816613); `STPK=#001` → STEM (1758766);
`CBAH+#001`/`CBAH=#001` → Altus Power (1828723); `MFGP##001` → Micro Focus International
(1359711); `PANA=#001`/`PANA+#001` → Nuvation Bio / Panacea Acquisition (1811063);
`RBS-S*#001` → NatWest Group / former Royal Bank of Scotland (844150); `ETRN##001` →
Equitrans Midstream (1747009); `OPXAW#003` → Acer Therapeutics / Opexa (1069308);
`KLRE#003` → Rosehill Resources / KLR Energy (1659122); `SPHAR#001`/`SPHAU#001` →
Pantages Capital Acquisition / Shepherd Ave Capital (2030829).

Cumulative after both: `identity_fact_total` `21,958`; usable default `20,603 / 25,622`
eras (`80.41%`) / `1,033,114,897 / 1,034,332,915` rows (`99.88%`); corroborated `6,452`;
priority `1,689 / 103,258`; contested `204 / 24,342`; current-evidence bucket `655 / 52,266`;
truly-missing `5,019` eras / `1,218,018` rows. Outputs:
`reports/dead-ticker-review/priority-snapshot-validation-4/`,
`reports/dead-ticker-review/priority-ticker-efts-validation-2/`.

## EDGAR company-name issuer validation (priority manual + current-evidence residual)

Method: EDGAR company-name search (`browse-edgar` atom) plus cached submissions payload
verification; accept when the EDGAR company name/trust matches the in-era snapshot issuer
name and the candidate's first filing is not after the era end. This resolved old trust
preferreds, ADRs, and fund trusts that are absent from `company_tickers.json` and were not
dominant in EFTS ticker/full-text queries.

Priority manual scope (25 eras / `12,736` rows): `18` eras / `12,157` rows validated via
`sec_submissions_edgar_company_search`: `DKT#001`/`DKT*#001` → Deutsche Bank Contingent
Capital Trust V (1433609); `DTLA-#005` → Brookfield DTLA Fund Office Trust Investor Inc.
(1575311); `KTP#001` → Structured Products Corp. CorTS Trust for J.C. Penney Debentures
(1283602); `POL+#001` → Polished.com Inc. (1810140); `DAG#007` → Deutsche Bank AG
(1159508); `ACIM#001` → SPDR Index Shares Funds (1168164); `PXMV#002`/`RTM#002` → Invesco
Exchange-Traded Fund Trust (1209466); `ONEK#003` → SPDR Series Trust (1064642);
`FINU#002` → ProShares Trust (1174610); `AYT#001` → Barclays Bank PLC (312070);
`HSPX#002` → Horizons ETF Trust I (1551030); `YMLP#001` → VanEck ETF Trust (1137360);
`PSB-V#007` → PS Business Parks, Inc. (866368); `DWIN#002` → PowerShares Exchange-Traded
Fund Trust II (1378872); `AFC#001` → Allied Capital Corp (3906); `GDVD#002` → Principal
Exchange-Traded Funds (1572661). Left manual: `YDIV#009`, `ALR-B#002`, `ALR-B#003`,
`JSYN#005`, `JSYNW#004`, `DVP#002`, `NW-C#005` (7 eras / 579 rows).

Current-evidence residual no-SEC-issuer scope (31 eras / `10,654` rows): `7` eras /
`7,646` rows validated: `CIG.C#008` → Companhia Energetica de Minas Gerais (1157557);
`AKO.A#009` → Andina Bottling Co Inc / Embotelladora Andina (925261); `PFH#003`/`PFH#001`
→ CABCO Trust for J.C. Penney Debentures (1269980); `EP-C#002`/`EP-C#004` → El Paso
Corp/DE (1066107); `FTW#006` → First Trust Exchange-Traded AlphaDEX Fund II (1510337).
`24` eras / `3,008` rows remain manual (mostly test stocks, `SPYB`, `PPLC`, `ZYN`).

Cumulative state: `identity_fact_total` `21,983`; usable default `20,628 / 25,622` eras
(`80.51%`) / `1,033,134,700 / 1,034,332,915` rows (`99.88%`); corroborated `6,477`;
priority `1,671 / 91,101`; contested `204 / 24,342`; current-evidence bucket `648 / 44,620`;
truly-missing `4,994` eras / `1,198,215` rows. Outputs:
`reports/dead-ticker-review/priority-manual-issuer-validation/`,
`reports/dead-ticker-review/current-evidence-residual-manual-issuer/`.

## Date-bounded EFTS ticker validation (priority no-snapshot leftovers)

Scope: 133 eras / `73,742` rows remaining after the unbounded EFTS ticker pass. Using
EFTS `dateRange=custom` with `startdt = first_day - 90` and `enddt = last_day + 90`, combined
`forms=8-K,424B3,20-F,6-K,10-K`, CIK aggregation, `hits >= 2` and `2x` dominance resolved
`26` eras / `30,444` rows (`validated_priority_efts_ticker`):
`LFL#001` → LATAM Airlines Group S.A. (1047716); `ATAC=#001`/`ATAC+#001` → Blue Owl
Capital / Altimar Acquisition (1823945); `SPP#001` → Evolve Transition Infrastructure /
Sanchez Production Partners (1362705); `SBGL^#001`/`SBGL^##001` → Sibanye Gold Ltd
(1561694); `DM+#001` → Desktop Metal (1754820); `NSH+#001`/`NSH=#002` → Spire Global /
NavSight Holdings (1816017); `PDAC+#001`/`PDAC=#001` → Peridot Acquisition Corp (1821317);
`PACE+#001`/`PACE=#001` → Nerdy / TPG Pace Tech Opportunities (1819404); `OBSV#001` →
ObsEva SA (1685316); `NTCO##001` → Natura & Co Holding S.A. (1776967); `ADF#001`/
`ADF=#002`/`ADF+#001` → Hagerty / Aldel Financial (1840776); `NGA=#001` → Northern
Genesis Acquisition Corp (1815495); `VAPEW#001` → BNB Standard Corp / CEA Industries
(1482541); `INXB#001` → Inhibrx Biosciences (2007919); `NBA+#001`/`NBA=#001` → New
Beginnings Acquisition Corp / Airspan (1823882); `SRC##001` → SRC Energy (1413507);
`BIOP#001` → Riot Platforms / Bioptix (1167419); `MTBCP#004` → CareCloud / Medical
Transcription Billing (1582982).

Rejected false positives before import: `BSN=#001` and `DW#001` (LendingClub), `LEI#001`
(GSK legal-entity identifier), `CHX##001` (Allstate), `RIF^#001` (CAF), `CTU*#001`
(Vodafone), `ALN#001` (Akoustis), `C+A#001` (America First), `SBNA#002` (Banco Santander).
`107` eras / `43,298` rows remain manual after this pass.

Cumulative: `identity_fact_total` `22,009`; usable default `20,654 / 25,622` eras (`80.61%`)
/ `1,033,165,144 / 1,034,332,915` rows (`99.89%`); corroborated `6,503`; priority
`1,645 / 60,657`; contested `204 / 24,342`; current-evidence bucket `648 / 44,620`;
truly-missing `4,968` eras / `1,167,771` rows. Output:
`reports/dead-ticker-review/priority-ticker-efts-validation-3/`.

## Audited issuer-exhibit ticker mentions (priority no-snapshot leftovers)

Primary-form EFTS filtering excludes exhibits (`EX-99.*`), which hid issuer press releases that
explicitly state the ticker. A date-bounded EFTS query including exhibits, followed by
document-text audit of the issuer's own exhibit, resolved `10` eras / `13,531` rows via
`sec_submissions_efts_ticker_priority` (`selection_basis=efts_ticker_mention_audited`):
`HVBT#001` → HIVE Blockchain Technologies / HIVE Digital Technologies (1720424; 6-K exhibit
says `NASDAQ: HVBT`); `HGG#001` → hhgregg, Inc. (1396279; `NYSE: HGG`); `WCST#001` → Wecast
Network / Ideanomics (837852; announcement of new ticker `WCST`); `OIBR^#001` → OI S.A.
(1160846; OIBR US$); `ENIA^#001` → Enel Americas S.A. (912505; `NYSE: ENIA`);
`RICE+#001`/`RICE=#001` → Rice Acquisition Corp. / Archaea Energy (1823766; XBRL mentions
`RICE:Warrants` and RICE units); `BSN+#001`/`BSN=#001` → Broadstone Acquisition Corp.
(1815805; `NYSE: BSN, BSN-UN and BSN-WT`); `TGNA##001` → TEGNA Inc. (39899; `NYSE: TGNA`).
Exhibits must be audited because law firms/counterparties in exhibits caused false ticker hits
in the earlier primary-document pass; only accept when the exhibit is the issuer's own and
explicitly states the ticker/exchange.

Cumulative: `identity_fact_total` `22,019`; usable default `20,664 / 25,622` eras (`80.65%`)
/ `1,033,178,675 / 1,034,332,915` rows (`99.89%`); corroborated `6,513`; priority
`1,635 / 47,126`; contested `204 / 24,342`; current-evidence bucket `648 / 44,620`;
truly-missing `4,958` eras / `1,154,240` rows. Output:
`reports/dead-ticker-review/priority-ticker-mention-validation/`.

## Curated SEC filing/exhibit ticker validation (priority no-snapshot, pass 2)

Scope: 14 high-row manual eras / `16,478` rows. Resolved `13` eras / `15,136` rows from
audited SEC filing covers/exhibits and issuer/spinoff announcements:
`SOLSV#001` → Solstice Advanced Materials Inc. (2064953; Honeywell 8-K exhibit states
when-issued `SOLSV`); `CBR#001` → Ciber Inc. / CMTSU Liquidation, Inc. (918581; NYSE `CBR`);
`EMG#001` → Emergent Capital, Inc. (1494448; NYSE `EMG`); `CAP=#001`/`CAP+#001` → Capitol
Investment Corp. V / Doma Holdings (1722438; NYSE `CAP.U`); `RCF=#001` → RCF Acquisition
Corp. / Perception Capital Corp. IV (1870143; NYSE `RCFA`/`RCFA.U`); `AAPGV#001` → Ascentage
Pharma Group International ADR (2051116); `BIVVV#001` → Bioverativ Inc. (1681689; when-issued
`BIVVV`); `APY##001` → Apergy Corp. / ChampionX Corp. (1723089); `SZC^#002` → Cushing
Renaissance Fund (1506488); `PLM^#002` → PolyMet Mining Corp. (866028); `TGD#001` → Timmins
Gold Corp. / Alio Gold Inc. (1502154; NYSE MKT `TGD`); `SNDKV#001` → Sandisk Corp. (2023554;
8-K states when-issued `SNDKV`). Left manual: `ATCO-G#001`/`ATCO-E#001` (1,342 rows).

Key CIK corrections from web/SEC lookups: Ciber is 918581 (not 1040818), Bioverativ
1681689, Cushing Renaissance Fund 1506488, PolyMet 866028, Solstice Advanced Materials
2064953, Ascentage ADR 2051116. Counters are useful search leads but CIKs must be confirmed
against EDGAR payloads; renamed filers show up under current names (CMTSU Liquidation =
Ciber; Doma = Capitol Investment V; Perception Capital IV = RCF Acquisition; ChampionX =
Apergy; Alio Gold = Timmins Gold).

Cumulative: `identity_fact_total` `22,032`; usable default `20,677 / 25,622` eras (`80.70%`)
/ `1,033,193,811 / 1,034,332,915` rows (`99.89%`); corroborated `6,526`; priority
`1,622 / 31,990`; contested `204 / 24,342`; current-evidence bucket `648 / 44,620`;
truly-missing `4,945` eras / `1,139,104` rows. Output:
`reports/dead-ticker-review/priority-ticker-mention-validation-2/`.

## Current-evidence residual ticker validation (SPAC/unit/warrant and spin-off eras)

Scope: top 12 residual no-snapshot eras / `29,255` rows. All 12 resolved from audited SEC
filing covers/exhibits and parent spin-off exhibits:
`GIG#001` → GigPeak, Inc. (1432150; NYSE MKT GIG; not GigCapital — triage candidate
2023730 was wrong); `DFNS+#001` → LGL Systems Acquisition Corp. / IronNet, Inc. (1777946;
Nasdaq DFNSU units/DFNS+ warrants; triage candidate T3 Defense 1787518 was wrong);
`FUSE+#001`/`FUSE=#001` → Fusion Acquisition Corp. / MoneyLion Inc. (1807846; NYSE FUSE.U);
`KCAC=#002`/`KCAC+#002` → Kensington Capital Acquisition Corp. II (1841304);
`KCAC+#001` → Kensington Capital Acquisition Corp. / QuantumScape Corp. (1811414);
`HYLN+#001` → Hyliion Holdings Corp. (1759631); `ACIC+#001`/`ACIC=#001` → Atlas Crest
Investment Corp. / Archer Aviation Inc. (1824502; NYSE ACIC.U); `CARR##001` → Carrier Global
Corp. (1783180; UTX when-issued exhibit); `OTIS##001` → Otis Worldwide Corp. (1781335).

Cumulative: `identity_fact_total` `22,044`; usable default `20,689 / 25,622` eras (`80.75%`)
/ `1,033,223,066 / 1,034,332,915` rows (`99.89%`); corroborated `6,538`; priority
`1,622 / 31,990`; contested `204 / 24,342`; current-evidence bucket 648 / 44,620 ->
`636 / 15,365`; truly-missing `4,933` eras / `1,109,849` rows. Output:
`reports/dead-ticker-review/current-evidence-residual-ticker-validation/`.

## Contested OpenFIGI no-snapshot adjudication (SEC submissions ticker + name agreement)

Scope: 204 contested eras / `24,342` rows. Resolved `133` eras / `23,291` rows via
`validated_contested_submissions_ticker` (`sec_submissions_contested_ticker`). Acceptance
required all three: SEC submissions payload ticker includes the era symbol (exact or
dash/dot-normalized), issuer first filing <= era end, AND SEC name (or former name) shares
tokens with the canonical/OpenFIGI issuer. Largest: `UHALB#001` → U-Haul Holding Co /NV/
(4457; UHAL-B; former AMERCO); `PSIX#001` → Power Solutions International (1137091);
`BITA#002` → iShares Bitcoin Premium Income ETF (2089969); many closed-end funds/ETFs.
Curated exception: `ACAT#001` → Arctic Cat Inc. (719866; contested candidate 1781726 NP
Life Sciences first filing is after the era).

Rejected for no name overlap (71 eras / `1,051` rows remain manual): GLDI (UBS ETN vs
Credit Suisse), DGZ (product ETN vs Deutsche Bank), BNJ (BlackRock NJ Muni vs Brookfield),
RCD (Invesco ETF vs Ready Capital), OPP (abbreviated fund name), and WTID/WTIU/GRN/DULL/
TAPR/OILD/USOI ETNs. Do not accept payload-ticker matches when the issuer names share no
tokens — that is the signature of a ticker collision.

Cumulative: `identity_fact_total` `22,177`; usable default `20,822 / 25,622` eras (`81.27%`)
/ `1,033,246,357 / 1,034,332,915` rows (`99.89%`); corroborated `6,671`; contested
`71 / 1,051`; priority `1,622 / 31,990`; current-evidence bucket `636 / 15,365`;
truly-missing `4,800` eras / `1,086,558` rows. Output:
`reports/dead-ticker-review/contested-openfigi-validation-submissions/`.

## Current-evidence residual SEC submissions payload ticker validation

Scope: 612 residual no-snapshot eras / `12,357` rows. Resolved `187` eras / `3,688` rows via
`validated_current_evidence_submissions_ticker` (`sec_submissions_current_evidence_ticker`):
strict base-symbol match in SEC submissions payload tickers (strip only `+`/`#`/`=`/`*`/`^`
when-issued suffixes; **do not strip a hyphen**), first filing <= era end, and issuer-name
token agreement with the IEX/triage issuer. Includes `PRH#001` → Prudential Financial
(1137774), `CHSCO`/`CHSCP` → CHS Inc. (823277), `AGNCP#001` → AGNC Investment Corp.
(1423689), `HOVNP#001`, `WHLRD#004`/`WHLRP#002`, spin-off when-issued `BEPC##001`,
`VTS##001`, `CXT##001`, `CURB##001`, `TIMB##001`, `SEG##001`, `VNT##001`, `PRG##001`.
Curated: `DFNS=#001` → LGL Systems Acquisition Corp. / IronNet (1777946; same issuer as
`DFNS+`; triage candidate T3 Defense only began using DFNS in 2026).

Hyphen is significant: rejected `ALL-E` (Allegion ALLE), `MS-A` (MSA Safety), `SHO-E`
(Shoe Carnival), `C-C` (Chemours), `C-L*` (Colgate), `HT-D` (John Hancock fund).
Remaining current-evidence residual: 425 eras / `8,669` rows (top unaddressed preferreds:
`AXS-E#001`, `JPM-D#002`, `KBWR#001`, `STT-G#001`, `BAC-E#001`, `CIM-A#001`, `AHT-G#001`,
`SLG-I#001`, `BML-J#001`).

Cumulative: `identity_fact_total` `22,364`; usable default `21,009 / 25,622` eras (`82.00%`)
/ `1,033,250,045 / 1,034,332,915` rows (`99.90%`); corroborated `6,858`; contested
`71 / 1,051`; priority `1,622 / 31,990`; current-evidence bucket `449 / 11,677`;
truly-missing `4,613` eras / `1,082,870` rows. Output:
`reports/dead-ticker-review/current-evidence-residual-submissions-ticker/`.

## Priority curated ticker validation (funds, spin-off when-issued, delisted issuers)

Scope: 84 remaining priority manual no-snapshot eras / `14,631` rows. Resolved `13` eras /
`5,414` rows via curated filing/issuer-notice evidence (`sec_submissions_curated_ticker_priority`):
- `DRAG#001` → Roundhill ETF Trust / Roundhill China Dragons ETF (1976517; 497K cover Cboe DRAG)
- `GLBKV#001` → GCI Liberty, Inc. / Liberty Capital Corp/NV (2057463; Nasdaq ECA #2025-338 when-issued Series C GLBKV → GLIBK)
- `IMN#001` → Imation Corp. / GlassBridge Enterprises (1014111)
- `NHF-A#001` → NexPoint Strategic Opportunities Fund / NexPoint Diversified Real Estate Trust (1356115)
- `MHG#001` → Marine Harvest ASA (1578526)
- `FIPWV#001` → FTAI Infrastructure Inc. (1899883; parent FTAI release when-issued FIPWV)
- `STV#001` → China Digital TV Holding Co., Ltd. (1405503)
- `ILLM#001` → illumin Holdings / AcuityAds (1861233; ticker change exhibit)
- `CHX##001` → ChampionX Corp. (1723089)
- `DW#001` → Drew Industries / LCI Industries (763744)
- `WBDWV#001` → Warner Bros. Discovery, Inc. (1437107; AT&T 8-K WBDWV when-issued)
- `EXCU#001` → Exelon Corp (1109357; convertible unit)
- `IEQ#001` → Lazard Active ETF Trust (2051630; N-1A lists IEQ)

Remaining priority no-snapshot: 71 eras / `9,217` rows. Cumulative: `identity_fact_total`
`22,377`; usable default `21,022 / 25,622` eras (`82.05%`) / `1,033,255,459 /
1,034,332,915` rows (`99.90%`); corroborated `6,871`; priority `1,609 / 26,576`; contested
`71 / 1,051`; current-evidence bucket `449 / 11,677`; truly-missing `4,600` eras /
`1,077,456` rows. Output: `reports/dead-ticker-review/priority-ticker-curated-validation/`.

## Preferred-series ticker style mapping and fund filing ticker validation

Scope: 425 residual no-snapshot eras / `8,669` rows. Resolved `21` eras / `4,005` rows.
`20` preferred eras / `3,655` rows via `validated_preferred_series_style`
(`sec_submissions_preferred_series_style`): map the 2016-17 hyphen style `BASE-SERIES` to
the SEC submissions payload's current `BASE-P<series>` ticker for the same parent issuer and
require first filing <= era end. Examples: `AXS-E` → AXS-PE (1214816), `JPM-D` → JPM-PD
(19617), `MS-A` → MS-PA (895421), `STT-G` → STT-PG (93751), `BAC-E` → BAC-PE (70858),
`CIM-A` → CIM-PA (1409493), `SLG-I` → SLG-PI (1040971), `BML-J`/`BML-H` → BML-PJ/BML-PH
(70858), `PBI-B` → PBI-PB (78814), `CMRE-C` → CMRE-PC (1503584), `CODI-A` → CODI-PA
(1345126), `PMT-B` → PMT-PB (1464423), `CDR-B` → CDR-PB (761648), `AHT-G`/`AHT-F` →
AHT-PG/AHT-PF (1232582), `AHL-D` → AHL-PD (1267395). Curated `ALL-E#001` → Allstate Corp
(899051; Series E redeemed 2019). `KBWR#001` → PowerShares Exchange-Traded Fund Trust II
(1378872; 497K cover KBWR) via `validated_current_evidence_filing_ticker`.

Remaining current-evidence residual: 404 eras / `4,664` rows (top `SHO-E`, `BAC-C`, `DYN+`,
`AMT-B`, `CTY`, `HT-D`, `C-L*`, `KCAC+`, `HH`, `CTW*`). Cumulative:
`identity_fact_total` `22,398`; usable default `21,043 / 25,622` eras (`82.13%`) /
`1,033,259,464 / 1,034,332,915` rows (`99.90%`); corroborated `6,892`; priority
`1,609 / 26,576`; contested `71 / 1,051`; current-evidence bucket `428 / 7,672`;
truly-missing `4,579` eras / `1,073,451` rows. Output:
`reports/dead-ticker-review/current-evidence-preferred-series/`.

## Priority curated preferred-series validation

Scope: 71 priority manual no-snapshot eras / `9,217` rows plus `ALR-B#003` from the
manual-issuer leftover. Resolved `10` eras / `2,424` rows via curated preferred-issuer/series
evidence (`sec_submissions_curated_preferred_priority`):
- `ATCO-G#001`/`ATCO-E#001` → Atlas Corp. 8.20% Series G / 8.25% Series E preferred
  (1794846; **not ATCO Ltd**; redeemed 2021-07-01; 1,342 rows)
- `FRC-D#001`/`FRC-C#001` → First Republic Bank Series D/C preferred (1132979; not First
  Republic Preferred Capital Corp 1143834)
- `GXP-B#001` → Great Plains Energy 7.00% Series B mandatory convertible preferred (1143068)
- `HCN-J*#001` → Welltower Inc. Series J preferred (766704; former HCN)
- `AGN-A#001` → AGNC Investment Corp. / American Capital Agency Series A preferred (1423689)
- `CFC-B#001` → Countrywide Capital V 7.00% Capital Securities (1162717)
- `ALR-B#002`/`ALR-B#003` → Alere Inc. Series B convertible preferred (1145460)

Remaining priority no-snapshot: 61 eras / `6,793` rows. Cumulative: `identity_fact_total`
`22,408`; usable default `21,053 / 25,622` eras (`82.17%`) / `1,033,261,888 /
1,034,332,915` rows (`99.90%`); corroborated `6,902`; priority `1,599 / 24,152`; contested
`71 / 1,051`; current-evidence bucket `428 / 7,672`; truly-missing `4,569` eras /
`1,071,027` rows. Output: `reports/dead-ticker-review/priority-pref-curated-validation/`.

## Current-evidence preferred/warrant curated validation

Resolved `7` eras / `893` rows via `validated_current_evidence_filing_ticker`
(`sec_submissions_current_evidence_filing_ticker`): `SHO-E#001`/`SHO-E#002` → Sunstone
Hotel Investors Series E preferred (1295810; 424B5); `HT-D#001` → Hersha Hospitality Trust
6.50% Series D preferred (1063344; 424B5); `BAC-C#001` → Bank of America 6.20% Series CC
depositary shares (70858; series CC, not C); `AMT-B#003` → American Tower 5.50% Mandatory
Convertible Series B depositary shares (1053507); `DYN+#003` → Dynegy Inc. warrants
(1379895); `KCAC+#003` → Kensington Capital Acquisition Corp. IV Class 1 warrants (1899287;
10-Q). Remaining current-evidence bucket: `421` eras / `6,779` rows.

Cumulative: `identity_fact_total` `22,415`; usable default `21,060 / 25,622` eras (`82.19%`)
/ `1,033,262,781 / 1,034,332,915` rows (`99.90%`); corroborated `6,909`; priority
`1,599 / 24,152`; contested `71 / 1,051`; truly-missing `4,562` eras / `1,070,134` rows.
Output: `reports/dead-ticker-review/current-evidence-preferred-warrant-curated/`.

## Priority curated small-cap, warrant, debt and ETF validation

Resolved `11` eras / `2,186` rows via curated issuer/security evidence
(`sec_submissions_curated_ticker_priority`; status `validated_priority_efts_ticker`):
`LEI#001` → Lucas Energy, Inc. (1309082; renamed Camber Energy Jan 2017); `VSR#001` →
Versar, Inc. (803647; NYSE delisted 2017, OTC VSRI); `INZ#001` → ING Groep N.V. 7.20% ING
Perpetual Debt Securities (1039765); `ELU#001` → Entergy Louisiana, LLC First Mortgage Bond
(1348952); `CJNK#001` → SPDR Series Trust / SPDR ICE BofAML Crossover Corporate Bond ETF
(1064642; 497K); `SRSC#003` → Sears Canada Inc. (1550910); `CNTF#002` → China TechFaith
Wireless Communication Technology Ltd. (1316317); `FMCIW#001` → Forum Merger Corporation
warrants, now ConvergeOne (1697152; 8-K); `HRMNW#004` → Harmony Merger Corp. warrants, now
NextDecade (1612720; Nasdaq ETA 2017-169); `VREXV#001` → Varex Imaging when-issued, Varian
spin-off (1681622; Nasdaq ETA 2017-12); `YDIV#009` → First Trust Exchange-Traded Fund VI
International Multi-Asset Diversified Income Index Fund (1552740).

Remaining priority no-snapshot: 50 eras / `4,607` rows. Cumulative: `identity_fact_total`
`22,426`; usable default `21,071 / 25,622` eras (`82.24%`) / `1,033,264,967 /
1,034,332,915` rows (`99.90%`); corroborated `6,920`; priority `1,588 / 21,966`; contested
`71 / 1,051`; current-evidence bucket `421 / 6,779`; truly-missing `4,551` eras /
`1,067,948` rows. Output:
`reports/dead-ticker-review/priority-curated-smallname-validation/`.

## Priority/current curated debt, rights, spin-off and small-cap validation

Priority: resolved `9` eras / `1,408` rows (`sec_submissions_curated_ticker_priority`):
`RIF^#001` → RMR Real Estate Income Fund subscription rights (1452477; now Seven Hills
Realty Trust; 497ad); `CTX*#001`/`CTU*#001`/`CTU#001` → Qwest Corp notes CTX/CTU (68622;
CIK not 1001807); `VSNTV#001` → Versant Media Group when-issued, Comcast spin-off
(2067876; Nasdaq ECA2025-683); `SMTA##001` → Spirit MTA REIT, Spirit Realty spin-off
(1722992; now SMTA Liquidating Trust); `RJD*#001` → Raymond James Financial subordinated
notes (720005); `GEH*#001`/`GEB*#001` → General Electric Capital Corp notes, General
Electric Co. filer/guarantor (40545). Current-evidence: `CTW*#001` → Qwest Corp 7.50%
Notes due 2051 (68622; 66 rows) via `validated_current_evidence_filing_ticker`. SCE
Trust IV has no separate SEC CIK (filings under Southern California Edison 92103), so
`SCE-J#001` stays unassigned by trust convention.

Remaining priority no-snapshot: `41 / 3,199`; current-evidence bucket `420 / 6,713`.
Cumulative: `identity_fact_total` `22,436`; usable default `21,081 / 25,622` eras
(`82.28%`) / `1,033,266,441 / 1,034,332,915` rows (`99.90%`); corroborated `6,930`;
priority `1,579 / 20,558`; contested `71 / 1,051`; truly-missing `4,541` eras /
`1,066,474` rows. Outputs: `priority-curated-debt-rights-validation/`,
`current-evidence-qwest-ctw/`.

## Current-evidence preferred-series mapping and SPAC-unit validation (batch 3)

Resolved `9` eras / `623` rows: `4` preferred eras via `validated_preferred_series_style`:
`GS-C#001` → Goldman Sachs GS-PC (886982), `PSA-S#001` → Public Storage PSA-PS (1393311),
`DSX-B#001` → Diana Shipping DSX-PB (1318885), `SB-C#002` → Safe Bulkers SB-PC (1434754).
Curated via `validated_current_evidence_filing_ticker`: `C-C#001`/`C-C#002`/`C-C#003` and
`C-L*#001` → Citigroup Inc. preferred depositary shares (831001; redeemed series absent
from current submissions tickers; QuantumOnline); `HCAC=#001` → Hennessy Capital
Acquisition Corp. III units (1703038; NYSE MKT HCAC.U / HCAC=; IPO June 2017; now NRC
Group Holdings). Remaining current-evidence bucket: `411` eras / `6,090` rows.

Cumulative: `identity_fact_total` `22,445`; usable default `21,090 / 25,622` eras
(`82.31%`) / `1,033,267,064 / 1,034,332,915` rows (`99.90%`); corroborated `6,939`;
priority `1,579 / 20,558`; contested `71 / 1,051`; truly-missing `4,532` eras /
`1,065,851` rows. Output:
`reports/dead-ticker-review/current-evidence-preferred-hcac-validation/`.

## Current-evidence bulk preferred-series mapping

Resolved `231` eras / `1,930` rows in one pass. `161` eras via
`validated_preferred_series_style` (`sec_submissions_preferred_series_style`): match each
era `ROOT-SERIES` to the SEC submissions payload `ROOT-P<series>` ticker for the same
issuer. Roots include MITT, EPR, GAB, DLNG, CMRE, USB, GUT, GS, GAM, TY, GGN, BCV, MFA,
SPG, SB, PSA, CIM, PBI, DSX, PW, GSL, SLG, PMT, HL, GLU, BAC, JPM, CODI, CDR, SCE, AHT,
BML. Curated `70` eras via `validated_current_evidence_filing_ticker`:
- `PCG-*` → PG&E Corp first preferred (1004980; 46 eras/161 rows)
- `C-P`/`C-L` → Citigroup (831001; 8/68)
- `CMS-B` → Consumers Energy Co. 4.50% Series B (201533; 6/61)
- `EP-C` → El Paso Energy Capital Trust I 4.75% trust preferred (1051363; 2/78)
- `NM-G` → Navios Maritime Holdings preferred Series G (1333172; 5/51)
- `ALL-E` → Allstate (899051; 1/44)
- `AMT-B` → American Tower (1053507; 2/30)

Remaining current-evidence bucket: `180` eras / `4,160` rows. Cumulative:
`identity_fact_total` `22,676`; usable default `21,321 / 25,622` eras (`83.21%`) /
`1,033,268,994 / 1,034,332,915` rows (`99.90%`); corroborated `7,170`; priority
`1,579 / 20,558`; contested `71 / 1,051`; truly-missing `4,301` eras / `1,063,921` rows.
Output: `reports/dead-ticker-review/current-evidence-preferred-bulk/`.

## Current-evidence preferred, share-class and warrant validation (more)

Resolved `46` eras / `276` rows. Payload/style: `LXP-C` eras (6/27) → LXP Industrial
Trust LXP-PC (910108) via `validated_preferred_series_style`; share classes `CIG.C`
(6/26) → payload `CIG-C` (1157557) and `AKO.A` (8/42) → payload `AKO-A` (925261) via
`validated_current_evidence_filing_ticker`. Curated: `DYN+#001` → Dynegy warrants
(1379895; 23); `HT-D#002` → Hersha Series D (1063344; 12); `BIOA+#001` → BioAmber
warrants (1534287; 35; Dec 2016 424B5); `RC-D#001` → Ready Capital 7.625% Series D
(1527590; payload ticker RCD; 13); `AGM-B` eras (9/47) → Farmer Mac Series B preferred
(845877); `ZB-H` eras (6/26) → Zions Series H preferred (109380; 2013 424B2); `GAINN`
eras (7/25) → Gladstone Investment 6.25% Notes due 2028 (1321741). Remaining
current-evidence bucket: `134` eras / `3,884` rows.

Cumulative: `identity_fact_total` `22,722`; usable default `21,367 / 25,622` eras
(`83.39%`) / `1,033,269,270 / 1,034,332,915` rows (`99.90%`); corroborated `7,216`;
priority `1,579 / 20,558`; contested `71 / 1,051`; truly-missing `4,255` eras /
`1,063,645` rows. Output:
`reports/dead-ticker-review/current-evidence-preferred-shareclass-more/`.

## Current-evidence micro-cap, foreign-listed and when-issued validation

Resolved `6` eras / `229` rows via `validated_current_evidence_filing_ticker`:
- `HH#002`/`HH#003` → Hooper Holmes Inc. (741815; NYSE MKT: HH; 2017 merger 8-K; 122 rows)
- `BCOM#001`/`BCOM#002`/`BCOM#005` → B Communications Ltd. (1402606; Nasdaq: BCOM; 6-K; 53)
- `XRX##001` → old Xerox Corp. (108772; when-issued `XRX#` Dec 2016, pre-Conduent spin-off 8-K; 54)

Remaining current-evidence bucket: `128` eras / `3,655` rows, dominated by synthetic/test
symbols (`ZXZZT` 2,250 rows, `NTEST` 603, `ZTEST` 49), plus unresolved `CTY` 130, `SPYB` 69,
`PUK-` 43, `T$` 43, `PPLC` 37.

Cumulative: `identity_fact_total` `22,728`; usable default `21,373 / 25,622` eras
(`83.42%`) / `1,033,269,499 / 1,034,332,915` rows (`99.90%`); corroborated `7,222`;
priority `1,579 / 20,558`; contested `71 / 1,051`; truly-missing `4,249` eras /
`1,063,416` rows. Output:
`reports/dead-ticker-review/current-evidence-hooper-bcom-xrx/`.

## Priority-queue preferred-root issuer curation (batch 1)

Resolved `124` eras / `1,768` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_preferred_series`), binding old preferred roots to issuer CIKs:
- `CLNS` (38/518) → Colony NorthStar / DigitalBridge Group (1679688)
- `PSB` (18/340) → PS Business Parks (866368)
- `RBS` (14/205) → Royal Bank of Scotland / NatWest Group (844150)
- `FRC` (15/175) → First Republic Bank (1132979)
- `DFS` (4/173) → Discover Financial Services (1393612)
- `HT` (11/165) → Hersha Hospitality Trust (1063344)
- `ZB` (11/90) → Zions Bancorporation (109380; old ZB preferred series)
- `ANH` (13/102) → Anworth Mortgage Asset Corp (1047884)

Priority queue: `1,455` eras / `18,790` rows. Cumulative: `identity_fact_total`
`22,852`; usable default `21,497 / 25,622` eras (`83.90%`) / `1,033,271,267 /
1,034,332,915` rows (`99.90%`); corroborated `7,346`; contested `71 / 1,051`;
truly-missing `4,125` eras / `1,061,648` rows. Output:
`reports/dead-ticker-review/priority-preferred-roots-batch1/`.

## Priority-queue preferred-root issuer curation (batch 2)

Resolved `280` eras / `2,775` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_preferred_series`) across 22 roots:
- `STAR` 35/306 → iStar Inc. 1095651; `LHO` 15/242 → LaSalle Hotel Properties 1053532
- `PEI` 14/191 → Pennsylvania REIT 77281; `AFSI` 13/162 → AmTrust 1365555
- `TCO` 13/152 → Taubman Centers 890319; `CYS` 13/145 → CYS Investments 1396446
- `RPAI` 9/145 → Retail Properties of America 1222840; `CLNY` 5/132 → Colony Capital / DigitalBridge 1679688
- `TCF` 10/131 → TCF Financial 814184; `DS` 24/120 → Drive Shack 1175483
- `RAS` 11/117 → RAIT Financial Trust 1045425; `RSO` 15/113 → Resource Capital / ACRES 1332551
- `WPG` 11/111 → Washington Prime Group 1594686; `RXN` 4/102 → Rexnord 1439288
- `TMK` 13/84 → Torchmark / Globe Life 320335; `DDR` 17/82 → DDR / SITE Centers 894315
- `BGE` 9/81 → Baltimore Gas & Electric 9466; `BRG` 21/81 → Bluerock Residential Growth REIT 1442626
- `AF` 6/78 → Astoria Financial 910322; `UBP` 17/68 → Urstadt Biddle 1029800
- `GST` 3/67 → Gastar Exploration 1431372; `GXP` 2/65 → Great Plains Energy 1143068

Priority queue: `1,175` eras / `16,015` rows. Cumulative: `identity_fact_total` `23,132`;
usable default `21,777 / 25,622` eras (`84.99%`) / `1,033,274,042 / 1,034,332,915`
rows (`99.90%`); corroborated `7,626`; contested `71 / 1,051`; truly-missing `3,845`
eras / `1,058,873` rows. Output:
`reports/dead-ticker-review/priority-preferred-roots-batch2/`.

## Priority-queue preferred-root issuer curation (batch 3)

Resolved `122` eras / `1,189` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_preferred_series`) across 26 roots:
- `TOO` 4/93 → Teekay Offshore Partners 1382298; `SSW` 6/78 → Seaspan 1332639
- `CHSP` 7/60 → Chesapeake Lodging Trust 1473078; `OFC` 4/55 → Corporate Office Properties Trust 860546
- `SPLP` 5/55 → Steel Partners Holdings 1452857; `EQC` 5/54 → Equity Commonwealth 803649
- `NM` 3/53 → Navios Maritime Holdings 1333172; `KFN` 2/52 → KKR Financial Holdings 1386926
- `OAKS` 5/52 → Oaktree Strategic Income 1577791; `NRF` 6/51 → NorthStar Realty Finance 1273801
- `CBB` 6/50 → Cincinnati Bell 716133; `CHK` 2/49 → Chesapeake Energy 895126
- `GGP` 4/48 → GGP Inc. 1496048; `TNP` 23/47 → Tsakos Energy Navigation 1166663
- `ENH` 1/46 → Endurance Specialty Holdings 1179755; `CORR` 4/42 → CorEnergy Infrastructure 1347652
- `ALR` 3/41 → Alere 1145460; `NILE` 1/34 → Blue Nile 1091171; `CIO` 4/33 → City Office REIT 1593222
- `NGLS` 1/30 → Targa Resources Partners 1379661; `NAV` 4/29 → Navistar 808450
- `CPE` 7/29 → Callon Petroleum 928022; `SNV` 2/27 → Synovus 18349
- `JE` 2/27 → Just Energy 1538789; `GLOG` 4/27 → GasLog Ltd 1534126; `MTL` 7/27 → Mechel 1302362

Priority queue: `1,053` eras / `14,826` rows; remaining preferred roots 31 / 1,209 rows
(`SCE` trust preferreds 452 left by convention). Cumulative: `identity_fact_total` `23,254`;
usable default `21,899 / 25,622` eras (`85.47%`) / `1,033,275,231 / 1,034,332,915` rows
(`99.90%`); corroborated `7,748`; contested `71 / 1,051`; truly-missing `3,723` eras /
`1,057,684` rows. Output: `reports/dead-ticker-review/priority-preferred-roots-batch3/`.

## Priority-queue preferred-root issuer curation (batch 4)

Resolved `64` eras / `552` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_preferred_series`) across 18 roots:
- `NW` 9/95 → National Westminster Bank plc preference shares 702162
- `DTLA` 4/86 → Brookfield DTLA Fund Office Trust Investor 1575311
- `ADK` 4/58 → Regional Health Properties / AdCare Health 1004724
- `LTS` 3/55 → Ladenburg Thalmann 1029730; `TCB` 9/39 → Texas Capital Bancshares 1077428
- `HLM` 7/38 → Hillman Companies 1029831; `ARH` 4/33 → Arch Capital Group 947484
- `KSU` 7/27 → Kansas City Southern 54480; `CMO` 2/24 → Capstead Mortgage 766701
- `HCN` 3/24 → Welltower 766704; `NYCB` 3/22 → New York Community Bancorp 910073
- `BML` 2/16 → Bank of America 70858; `TGP` 1/10 → Teekay LNG Partners 1308106
- `RF` 1/7 → Regions Financial 1281761; `FHN` 1/6 → First Horizon 36966
- `NEE` 1/6 → NextEra Energy 753308; `INN` 1/3 → Summit Hotel Properties 1497645
- `AHP` 2/3 → Ashford Hospitality Prime / Braemar 1574085

Priority queue: `989` eras / `14,274` rows. Cumulative: `identity_fact_total` `23,318`;
usable default `21,963 / 25,622` eras (`85.72%`) / `1,033,275,783 / 1,034,332,915` rows
(`99.90%`); corroborated `7,812`; contested `71 / 1,051`; truly-missing `3,659` eras /
`1,057,132` rows. Output: `reports/dead-ticker-review/priority-preferred-roots-batch4/`.

## Priority-queue curated SPAC, warrant and micro-cap validation (batch 4)

Resolved `4` eras / `362` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `QPACW#002` (93) → Quinpario Acquisition Corp. 2 warrants 1620179 (now Xponential Fitness XELA)
- `CPAAU#003` (86) → Conyers Park Acquisition Corp. units 1672985 (now Advantage Solutions ADV)
- `SRUN#001` (78) → Silver Run Acquisition Corp II 1690769 (IPO Apr 2017; later Alta Mesa Resources)
- `EZY#001` (105) → Ezy Cloud Holding Inc. 1497251 (OTC)

Priority queue: `985` eras / `13,912` rows. Cumulative: `identity_fact_total` `23,322`;
usable default `21,967 / 25,622` eras (`85.73%`) / `1,033,276,145 / 1,034,332,915` rows
(`99.90%`); corroborated `7,816`; contested `71 / 1,051`; truly-missing `3,655` eras /
`1,056,770` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated4/`.

## Priority-queue curated debt, when-issued and micro-cap validation (batch 5)

Resolved `9` eras / `811` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `ALN#001` 97 → American Lorain Corp. 1117057 (now Planet Green Holdings PLAG)
- `CTZ#001` 84 → Qwest Corp. 7.00% Notes due 2052 68622
- `DTQ#001` 65 → DTE Energy 5.25% Junior Subordinated Debentures 936340
- `ISG*#001` 133 → Information Services Group Inc. 1371489
- `VZA*#001` 101 → Verizon Communications 5.90% Notes due 2054 732712
- `VTRB#001` 133 → Ventas Realty LP / Ventas Capital Corp. 5.45% Senior Notes due 2043 740260
- `CISSV#001` 60 → C3is Inc. spin-off when-issued 1951067 (Nasdaq ECA2023-342)
- `SGDVV#001` 65 → Safe & Green Development Corp. when-issued 1959023 (ECA2023-478)
- `INZ*#001` 73 → ING Groep N.V. 7.20% Perpetual Debt Securities 1039765

Priority queue: `976` eras / `13,101` rows. Cumulative: `identity_fact_total` `23,331`;
usable default `21,976 / 25,622` eras (`85.77%`) / `1,033,276,956 / 1,034,332,915` rows
(`99.90%`); corroborated `7,825`; contested `71 / 1,051`; truly-missing `3,646` eras /
`1,055,959` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated5/`.

## Priority-queue curated spin-off, warrant, trust-preferred and micro-cap validation (batch 6)

Resolved `10` eras / `762` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CCSIV#001` 116 → Consensus Cloud Solutions when-issued spin-off from j2 Global 1866633 (ECA2021-205)
- `JSYNW#004` 102 + `JSYN#005` 58 → Jensyn Acquisition Corp. 1634447 (now ISUN)
- `DXB*#001` 86 → Deutsche Bank Contingent Capital Trust II 1399584
- `OHGI#003` 68 → One Horizon Group 225211 (now Touchpoint Group Holdings)
- `YZC#002` 64 → Yanzhou Coal Mining ADR 1048098 (now Yankuang Energy)
- `C+A#002` 70 → Citigroup Inc. Class A warrants 831001
- `ELON#002` 80 → Tidal Trust III Battleshares TSLA vs F ETF 1722388
- `PZRX#002` 58 → PhaseRx, Inc. 1429386
- `UZA#001` 60 → United States Cellular Corp. preferred/fixed income 821130 (now Array Digital)

Priority queue: `966` eras / `12,339` rows. Cumulative: `identity_fact_total` `23,341`;
usable default `21,986 / 25,622` eras (`85.81%`) / `1,033,277,718 / 1,034,332,915` rows
(`99.90%`); corroborated `7,835`; contested `71 / 1,051`; truly-missing `3,636` eras /
`1,055,197` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated6/`.

## Priority-queue curated warrant, spin-off and preferred validation (batch 7)

Resolved `10` eras / `471` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CPAAU#004` 64 → Conyers Park Acquisition Corp. units 1672985
- `C+A#001` 50 → Citigroup Inc. Class A warrants 831001
- `ONSIW#005` 46 + `ONSIW#006` 45 → Leap Therapeutics, Inc. warrants 1509745
- `RXIIW#009` 46 → RXi Pharmaceuticals warrants 1533040 (now Phio PHIO)
- `PECKW#001` 44 → PECK Co Holdings warrants 1634447 (now ISUN)
- `FTDRV#001` 44 → frontdoor, inc. when-issued spin-off from ServiceMaster 1727263
- `EHAB##001` 43 → Enhabit, Inc. when-issued spin-off from Encompass Health 1803737
- `SBRAP#001` 44 → Sabra Health Care REIT preferred 1492298
- `MTBCP#006` 45 → Medical Transcription Billing preferred 1582982 (now CareCloud CCLDP)

Priority queue: `956` eras / `11,868` rows. Cumulative: `identity_fact_total` `23,351`;
usable default `21,996 / 25,622` eras (`85.85%`) / `1,033,278,189 / 1,034,332,915` rows
(`99.90%`); corroborated `7,845`; contested `71 / 1,051`; truly-missing `3,626` eras /
`1,054,726` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated7/`.

## Priority-queue curated SPAC, ETF, debt and micro-cap validation (batch 8)

Resolved `12` eras / `591` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `VERT=#001` 61 → Vertiv Holdings Co units 1674101 (now VRT)
- `MPACU#001` 46 → Matlin & Partners Acquisition Corp. units 1670349 (now U.S. Well Services)
- `NETE#002` 45 → Net Element 1499961 (now Bollinger Innovations BINI)
- `PVTD#001` 54 → PrivateBancorp preferred/depositary shares 889936
- `TCCA#008` 44 → Triangle Capital 6.375% Notes due 2022 1379785 (now Barings BDC)
- `NEWTZ#008` 43 → Newtek Business Services notes 1587987 (now NewtekOne)
- `BIQI#001` 44 → Renmin Tianli Group 1486299
- `ARU#001` 58 → Ares Capital 4.375% Notes due 2023 1287750
- `DYY#001` 56 → Deutsche Bank PowerShares DB Commodity Double Long ETN 1159508
- `DVP#002` 54 → Deep Value ETF 1540305
- `SSN#001` 53 → Samson Oil & Gas ADR 1404079
- `INFR#003` 43 → ClearBridge Sustainable Infrastructure ETF 1655589

Priority queue: `944` eras / `11,277` rows. Cumulative: `identity_fact_total` `23,363`;
usable default `22,008 / 25,622` eras (`85.89%`) / `1,033,278,780 / 1,034,332,915` rows
(`99.90%`); corroborated `7,857`; contested `71 / 1,051`; truly-missing `3,614` eras /
`1,054,135` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated8/`.

## Priority-queue curated warrant, preferred, ETF and ADR validation (batch 9)

Resolved `11` eras / `461` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `GAQ+#001` 46 → Generation Asia I Acquisition warrants 1852061
- `MACQW#002` 43 → M I Acquisitions warrants 1653558 (now Priority Technology PRTH)
- `STI+B#004` 43 → SunTrust Banks Class B warrants 750556
- `LMRKP#007` 42 → Landmark Infrastructure Partners 8.00% Series A preferred units 1615346
- `PIH#004` 42 → 1347 Property Insurance Holdings 1591890 (now FG Communities FGC)
- `WUSA#004` 42 → Simplify Wolfe US Equity 150/50 ETF 1810747
- `BKHU#005` 41 → Black Hills Corp. equity units 1130464
- `MDSY#002` 41 → ModSys International 1029581
- `RESI#002` 41 → Kelly Residential & Apartment REIT ETF 1873280
- `FFHL#002` 40 → Fuwei Films 1381074 (now Baijiayun)
- `VCO#002` 40 → Viña Concha y Toro ADR 930543

Priority queue: `933` eras / `10,816` rows. Cumulative: `identity_fact_total` `23,374`;
usable default `22,019 / 25,622` eras (`85.94%`) / `1,033,279,241 / 1,034,332,915` rows
(`99.90%`); corroborated `7,868`; contested `71 / 1,051`; truly-missing `3,603` eras /
`1,053,674` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated9/`.

## Priority-queue curated ETF, trust-preferred, note and micro-cap validation (batch 10)

Resolved `12` eras / `554` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CBND#001` 52 → SPDR Bloomberg Barclays Issuer Scored Corporate Bond ETF 1064642
- `SMD#001` 50 → SPDR S&P 1000 ETF 1064642
- `RFTA#001` 48 → RAIT Financial Trust preferred/fixed income 1045425
- `SBNA#002` 47 → Scorpio Tankers senior notes 1483934
- `HSPX#001` 46 → Horizons S&P 500 Covered Call ETF 1547950 (Exchange Listed Funds Trust)
- `IGIH#007` 46 → Xtrackers Investment Grade Bond Interest Rate Hedged ETF 1503123
- `PXLV#004` 46 → Invesco S&P 500 Value with Momentum ETF 1209466
- `TTFS#004` 46 → AdvisorShares Wilshire Buyback ETF 1408970
- `AFST#001` 44 → AmTrust Financial Services preferred/notes 1365555
- `CCCL#002` 43 → China Ceramics 1470683 (now Antelope Enterprise AEHL)
- `CFCO#004` 43 → CF Corporation 1668428 (now FGL Holdings FG)
- `VRML#001` 43 → Vermillion, Inc. 926617

Priority queue: `921` eras / `10,262` rows. Cumulative: `identity_fact_total` `23,386`;
usable default `22,031 / 25,622` eras (`85.98%`) / `1,033,279,795 / 1,034,332,915` rows
(`99.90%`); corroborated `7,880`; contested `71 / 1,051`; truly-missing `3,591` eras /
`1,053,120` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated10/`.

## Priority-queue curated SPAC, warrant, share-class and micro-cap validation (batch 11)

Resolved `14` eras / `542` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `APN+#001` 40 → Apeiron Capital Investment warrants 1849011
- `SAMAU#001` 40 → Schultze Special Purpose Acquisition units 1754824
- `WRLSW#001` 40 → Pensare Acquisition warrants 1704760 (now American Virtual Cloud)
- `IAMXW#002` 39 → I-AM Capital Acquisition warrants 1708410 (now Simplicity Esports)
- `LHC=#001` 39 → Leo Holdings units 1725134 (now Digital Media Solutions)
- `LSACU#001` 39 → LifeSci Acquisition units 1796129 (now Vincerx Pharma)
- `CJJD#001` 38 → China Jo-Jo Drugstores 1413263
- `PLLL#001` 38 → Piedmont Lithium Ltd. 1728205 (ticker changed to PLL Dec 2018)
- `PHII#004` 37 → PHI, Inc. 350403
- `MRDB+#001` 38 → MariaDB plc warrants 1929589
- `BHFWV#001` 41 → Brighthouse Financial when-issued spin-off 1685040
- `MPACU#002` 37 → Matlin & Partners Acquisition units 1670349
- `PXSV#002` 38 → Invesco PXSV ETF 1209466
- `CBS.A#003` 38 → CBS Corporation Class A shares 813828

Priority queue: `907` eras / `9,720` rows. Cumulative: `identity_fact_total` `23,400`;
usable default `22,045 / 25,622` eras (`86.04%`) / `1,033,280,337 / 1,034,332,915` rows
(`99.90%`); corroborated `7,894`; contested `71 / 1,051`; truly-missing `3,577` eras /
`1,052,578` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated11/`.

## Priority-queue curated ETF, trust certificate, note and micro-cap validation (batch 12)

Resolved `14` eras / `517` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `SAVN#001` 40 → LifeGoal Conservative Wealth Builder ETF 1518042 (Northern Lights Fund Trust II)
- `XKE#003` 40 → Lehman ABS Corp. 7.75% Toys R Us Debenture-Backed Trust Certificates 2001-31 1267753
- `FSCE#003` 38 → Fifth Street Finance Corp. 1414932 (now Oaktree Specialty Lending OCSL)
- `JIB#001` 38 → Janus Henderson Sustainable & Impact Core Bond ETF 1500604
- `TIK#002` 38 → Tel-Instrument Electronics 96885
- `CAW#004` 37 → CCA Industries 721447
- `TCCB#009` 37 → Triangle Capital 6.375% Notes due 2022 1379785 (now Barings BDC)
- `TCCA*#001` 36 → Triangle Capital notes 1379785
- `GLACR#002` 36 → Global Lights Acquisition rights 1897971
- `JRJR#003` 36 → JRjr33 1403085
- `TWOK#001` 36 → SPDR Russell 2000 ETF 1064642
- `PXLV#005` 35 → Invesco PXLV ETF 1209466
- `PYDS#001` 35 → Payment Data Systems 1088034 (now Usio USIO)
- `USATP#007` 35 → USA Truck preferred/notes 883945

Priority queue: `893` eras / `9,203` rows. Cumulative: `identity_fact_total` `23,414`;
usable default `22,059 / 25,622` eras (`86.09%`) / `1,033,280,854 / 1,034,332,915` rows
(`99.90%`); corroborated `7,908`; contested `71 / 1,051`; truly-missing `3,563` eras /
`1,052,061` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated12/`.

## Priority-queue curated warrant, note, ETF and micro-cap validation (batch 13)

Resolved `12` eras / `423` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `FPAY#006` 40 → FlexShopper 1397047
- `JBR#002` 37 → J.C. Penney Debenture-Backed Series 2006-1 Trust 1379404
- `FNTEW#001` 36 + `FNTEW#007` 35 → FinTech Acquisition Corp. II 1683695 (now IMXI)
- `ISM#005` 35 → Navient medium-term notes 1593538
- `OASM#002` 35 → Oasmia Pharmaceutical ADR 1607245
- `XNY#001` 35 → China Xiniya Fashion 1499494 (now Eason Technology DXF)
- `WENAW#001` 35 → Redwoods Acquisition / ANEW Medical warrants 1907223 (ECA2024-298)
- `PXMG#006` 34 → Invesco S&P MidCap Momentum ETF 1209466
- `HRMNW#002` 34 → Harmony Merger warrants 1612720 (now NextDecade NEXT)
- `TPGE=#002` 34 → TPG Pace Energy Holdings units 1698990
- `PXLG#002` 33 → Invesco PXLG ETF 1209466

Priority queue: `881` eras / `8,780` rows. Cumulative: `identity_fact_total` `23,426`;
usable default `22,071 / 25,622` eras (`86.14%`) / `1,033,281,277 / 1,034,332,915` rows
(`99.90%`); corroborated `7,920`; contested `71 / 1,051`; truly-missing `3,551` eras /
`1,051,638` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated13/`.

## Priority-queue curated trust-preferred, ETF, ETN and warrant validation (batch 14)

Resolved `10` eras / `362` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `PYS#001` 45 → PPLUS Trust Series RRD-1 1354371 (Merrill Lynch Depositor trust preferred)
- `DHCP+A#001` 36 → Ditech Holding Series A warrants 1040719 (formerly Walter Investment)
- `ABHY#001` 33 → Abacus Tactical High Yield ETF 1604813 (Abacus FCF ETF Trust)
- `DBAP#008` 33 → Xtrackers MSCI Asia Pacific ex Japan Hedged Equity ETF 1503123
- `EWMC#002` 33 → Guggenheim/Invesco S&P MidCap 400 Equal Weight ETF 1208211
- `KSEA#001` 33 → KraneShares Rockefeller Ocean Engagement ETF 1547576
- `PLXP#002` 33 → PLx Pharma 1497504
- `MNTL#001` 46 → Tema Neuroscience and Mental Health ETF 1944285
- `DOD#002` 35 → Deutsche Bank ELEMENTS Dogs of the Dow ETN 1159508
- `GCE#002` 35 → Goldman Sachs Claymore CEF GS Connect ETN 886982

Priority queue: `871` eras / `8,418` rows. Cumulative: `identity_fact_total` `23,436`;
usable default `22,081 / 25,622` eras (`86.18%`) / `1,033,281,639 / 1,034,332,915` rows
(`99.90%`); corroborated `7,930`; contested `71 / 1,051`; truly-missing `3,541` eras /
`1,051,276` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated14/`.

## Priority-queue curated SPAC, ETF, ETN and micro-cap validation (batch 15)

Resolved `14` eras / `444` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CHAQ=#001` 32 → Chardan Healthcare Acquisition units 1799850 (now Renovacor RCOR)
- `KAACW#004` 32 → Kayne Anderson Acquisition warrants 1692787 (now Kinetik KNTK)
- `ADRT+#001` 31 → Ault Disruptive Technologies units/warrants 1864032
- `AEHAW#001` 31 → Aesther Healthcare Acquisition warrants 1869974 (now Ocean Biomedical OCEA)
- `RMG=#001` 31 → RMG Acquisition Corp. units 1757932 (now Romeo Power)
- `MSON#001` 32 → Misonix 880432
- `ONP#003` 32 → Orient Paper 1358190
- `SSNT#005` 31 → SilverSun Technologies 1236275 (now QXO)
- `WPXP#001` 31 → WPX Energy Series A mandatory convertible preferred 1569095
- `SUBS#001` 32 → Fount Subscription Economy ETF 1452937
- `ZX#006` 33 → China Zenix Auto International ADR 1506756
- `DOD#003` 32 → Deutsche Bank ELEMENTS Dogs of the Dow ETN 1159508
- `EWMC#001` 32 → Guggenheim/Invesco S&P MidCap 400 Equal Weight ETF 1208211
- `TPGE=#004` 32 → TPG Pace Energy Holdings units 1698990

Priority queue: `857` eras / `7,974` rows. Cumulative: `identity_fact_total` `23,450`;
usable default `22,095 / 25,622` eras (`86.23%`) / `1,033,282,083 / 1,034,332,915` rows
(`99.90%`); corroborated `7,944`; contested `71 / 1,051`; truly-missing `3,527` eras /
`1,050,832` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated15/`.

## Priority-queue curated ETF, ETN, trust, preferred and micro-cap validation (batch 16)

Resolved `17` eras / `512` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `PEK#001` 32 → VanEck ChinaAMC CSI 300 ETF 1137360 (VanEck ETF Trust)
- `WEAR#005` 33 → The WEAR ETF 1547950 (Exchange Listed Funds Trust)
- `ACWF#002` 32 → iShares Edge MSCI Multifactor Global ETF 1100663
- `AIC#002` 31 → Arlington Asset Investment 6.75% Senior Notes 1209028
- `NYMTH#001` 31 → New York Mortgage Trust preferred 1273685 (now Adamas Trust)
- `BORN#001` 30 → China New Borun ADR 1490366
- `ROCI#001` 30 → ROC ETF 1592900 (EA Series Trust)
- `SINV#001` 30 → ETFMG Prime 2x Daily Inverse Junior Silver Miners ETF 1467831
- `RWGE+#001` 30 → Regalwood Global Energy warrants 1717961
- `MDLX#002` 29 → Medley LLC 7.00% notes 1536577
- `OILB#002` 29 → Barclays iPath Series B S&P GSCI Crude Oil ETN 312070
- `MSON#002` 29 → Misonix 880432
- `PXLG#001` 29 → Invesco PXLG ETF 1209466
- `RJD#001` 29 → Raymond James Financial 720005
- `SSN#004` 30 → Samson Oil & Gas ADR 1404079
- `ALN#004` 29 → American Lorain 1117057 (now Planet Green PLAG)
- `NYMTO#002` 29 → New York Mortgage Trust Series C preferred 1273685

Priority queue: `840` eras / `7,462` rows. Cumulative: `identity_fact_total` `23,467`;
usable default `22,112 / 25,622` eras (`86.30%`) / `1,033,282,595 / 1,034,332,915` rows
(`99.90%`); corroborated `7,961`; contested `71 / 1,051`; truly-missing `3,510` eras /
`1,050,320` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated16/`.

## Priority-queue curated warrant, preferred, ADR and micro-cap validation (batch 17)

Resolved `16` eras / `452` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `AST+#004` 29 → Asterias Biotherapeutics warrants 1572552
- `GSHTW#001` 29 → Gores Holdings II warrants 1682745 (now Verra Mobility VRRM)
- `CGG#005` 28 → CGG SA ADR 1037961 (now Viridien)
- `CTHR#003` 28 → Charles & Colvard 1015155
- `ISIG#001` 28 → iSign Solutions 727634
- `NGHCZ#005` 28 → National General Holdings 7.50% Series D depository shares 1578735
- `CPTAG#002` 27 → Capitala Finance 5.75% convertible notes 1571329
- `GETR+#001` 28 → Getaround warrants 1839608
- `PMGMU#002` 28 → Priveterra Acquisition Corp II units 1837607 (now AEON Biopharma)
- `TWOK#004` 29 → SPDR Russell 2000 ETF 1064642
- `PIH#002` 28 → 1347 Property Insurance Holdings 1591890 (now FGC)
- `TTFS#001` 28 → AdvisorShares Wilshire Buyback ETF 1408970
- `CPAAU#001` 29 → Conyers Park Acquisition units 1672985 (now ADV)
- `MPACU#003` 28 → Matlin & Partners Acquisition units 1670349
- `RWGE=#001` 28 → Regalwood Global Energy units 1717961
- `DHCP+B#001` 29 → Ditech Holding Series B warrants 1040719

Priority queue: `824` eras / `7,010` rows. Cumulative: `identity_fact_total` `23,483`;
usable default `22,128 / 25,622` eras (`86.36%`) / `1,033,283,047 / 1,034,332,915` rows
(`99.90%`); corroborated `7,977`; contested `71 / 1,051`; truly-missing `3,494` eras /
`1,049,868` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated17/`.

## Priority-queue curated SPAC, warrant, ETF and bank/insurance micro-cap validation (batch 18)

Resolved `14` eras / `372` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `LCAHU#009` 27 → Landcadia Holdings units 1653247
- `IMUC+#005` 27 → ImmunoCellular Therapeutics warrants 822411
- `GPIAU#001` 27 → GP Investments Acquisition units 1635282
- `OHGI#001` 27 → One Horizon Group 225211 (now Touchpoint)
- `BWINA#011` 26 → Baldwin & Lyons Class A 9346 (now Protective Insurance)
- `PBIB#003` 27 → Porter Bancorp 1358356
- `WMLP#002` 27 → Westmoreland Resource Partners 1412347
- `JMU#003` 26 → JMU Limited 1527762 (now Chaince Digital)
- `LIFWZ#001` 27 → MSP Recovery warrants 1802450
- `QJPN#005` 26 → SPDR MSCI Japan StrategicFactors ETF 1168164
- `TPGH=#002` 26 → TPG Pace Holdings units 1698991 (now Accel Entertainment ACEL)
- `DYN+A#004` 26 → Dynegy Series A warrants 1379895
- `MPACU#006` 27 → Matlin & Partners units 1670349
- `CPAAU#002` 26 → Conyers Park units 1672985

Priority queue: `810` eras / `6,638` rows. Cumulative: `identity_fact_total` `23,497`;
usable default `22,142 / 25,622` eras (`86.42%`) / `1,033,283,419 / 1,034,332,915` rows
(`99.90%`); corroborated `7,991`; contested `71 / 1,051`; truly-missing `3,480` eras /
`1,049,496` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated18/`.

## Priority-queue curated ETF, ETN, notes and micro-cap validation (batch 19)

Resolved `12` eras / `296` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CSH#001` 25 → Morgan Creek-Exos Active SPAC Arbitrage ETF 1683471
- `CUBN#002` 25 → Commerce Union Bancshares 1606440 (now Reliant Bancorp)
- `GBLIL#001` 25 → Global Indemnity 7.875% Subordinated Notes due 2047 1494904
- `KFI#001` 25 → KKR Financial Holdings 7.5% Senior Notes due 2042 1403528
- `PGHD#001` 25 → Pacer Global High Dividend ETF 1616668
- `OACQW#004` 25 → Origo Acquisition warrants 1619551
- `KBSF#004` 25 → KBS Fashion Group 1546383 (now JX Luxventure JXG)
- `GFNSL#002` 24 → General Finance 8.125% Senior Notes due 2021 1342287
- `ETPA#001` 24 → Ecofin Digital Payments Infrastructure Fund 1511699 (former TPAY)
- `BWV#004` 24 → Barclays iPath CBOE S&P 500 BuyWrite ETN 312070
- `EMCG#002` 24 → WisdomTree Emerging Markets Consumer Growth Fund 1350487
- `GSHT#005` 25 → Gores Holdings II Class A shares 1682745 (now Verra Mobility VRRM)

Priority queue: `798` eras / `6,342` rows. Cumulative: `identity_fact_total` `23,509`;
usable default `22,154 / 25,622` eras (`86.46%`) / `1,033,283,715 / 1,034,332,915` rows
(`99.90%`); corroborated `8,003`; contested `71 / 1,051`; truly-missing `3,468` eras /
`1,049,200` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated19/`.

## Priority-queue curated ETF, preferred, warrant and micro-cap validation (batch 20)

Resolved `16` eras / `440` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `MGH#001` 33 → Minco Gold 1020825
- `SPI#002` 32 → SPI Energy 1210618
- `AFC#002` 30 → Allied Capital 3906
- `KCAPL#001` 30 → KCAP Financial 1372807 (now BCP Investment BCIC)
- `SBSA#001` 29 → Spanish Broadcasting System 927720
- `TENG#001` 29 → Direxion Daily 5G Communications Bull 2X Shares 1424958
- `BGCA#001` 28 → BGC Partners preferred/fixed income 1094831
- `PTEC#001` 31 → Global X PropTech ETF 1432353
- `OKTX#001` 28 → Tradr 2X Long OKTA Daily ETF 1587982
- `VDNI#001` 26 → V-Shares US Leadership Diversity ETF 1511699
- `BCACW#004` 24 → Bison Capital Acquisition warrants 1697805
- `MTGEP#011` 24 → MTGE Investment 8.125% Series A preferred 1516973
- `IFLY#002` 24 → ETFMG Drone Economy Strategy ETF 1467831
- `ONP#002` 24 → Orient Paper 1358190
- `TWOK#005` 24 → SPDR Russell 2000 ETF 1064642
- `KAACW#001` 24 → Kayne Anderson Acquisition warrants 1692787

Priority queue: `782` eras / `5,902` rows. Cumulative: `identity_fact_total` `23,525`;
usable default `22,170 / 25,622` eras (`86.53%`) / `1,033,284,155 / 1,034,332,915` rows
(`99.90%`); corroborated `8,019`; contested `71 / 1,051`; truly-missing `3,452` eras /
`1,048,760` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated20/`.

## Priority-queue curated ETF, ETN, SPAC and micro-cap validation (batch 21)

Resolved `17` eras / `390` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `BEMO#004` 23 → Aptus Behavioral Momentum ETF 1540305 (ETF Series Solutions)
- `LTN+#001` 24 → Union Acquisition Corp. warrants 1725206
- `SPHA#001` 23 → Shepherd Ave Capital Acquisition 2030829 (now Pantages Capital PGAC)
- `GRIF#002` 22 → Griffin Industrial Realty 1037390
- `CIFS#001` 22 → China Internet Nationwide Financial Services 1687542 (now Freight Technologies FRGT)
- `DAG#001` 23 → Deutsche Bank DB Agriculture Double Long ETN 1159508
- `SBOT#003` 24 → Stellar Biotechnologies 1540159 (now Edesa Biotech EDSA)
- `GSH#001` 24 → Guangshen Railway ADR 1012139
- `COWNL#009` 22 → Cowen Inc. notes/preferred 1466538
- `AMBCW#001` 23 → Ambac Financial warrants 874501 (now Octave Specialty Group OSG)
- Repeats: `CJJD#002` 23 → 1413263; `EMCG#006` 23 → 1350487; `ISIG#005` 23 → 727634; `ISM#002` 23 → 1593538; `ZX#004` 23 → 1506756; `LCAHU#006` 23 → 1653247; `CGG#001` 22 → 1037961

Priority queue: `765` eras / `5,512` rows. Cumulative: `identity_fact_total` `23,542`;
usable default `22,187 / 25,622` eras (`86.59%`) / `1,033,284,545 / 1,034,332,915` rows
(`99.90%`); corroborated `8,036`; contested `71 / 1,051`; truly-missing `3,435` eras /
`1,048,370` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated21/`.

## Priority-queue curated closed-end fund, ETF, ETN, SPAC and micro-cap validation (batch 22)

Resolved `18` eras / `385` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `MMV#004` 22 + `MMV#003` 21 → Eaton Vance Massachusetts Municipal Income Trust 1074690
- `SLTB#002` 22 → Scorpio Bulkers 1587264
- `THRK#003` 22 → SPDR Russell 3000 ETF 1064642
- `IFON#002` 21 → InfoSonics 1274032 (now Simply Inc.)
- `KPFS#001` 21 → Pepper Food Service 1740303
- `TCRZ#004` 21 → THL Credit 6.75% Notes due 2022 1464963
- `UCI#002` 21 → UBS AG ETRACS CMCI Total Return ETN 1114446
- `CIC=#003` 21 → Capitol Investment Corp. IV units 1709682 (now CTOS)
- `BOFIL#002` 21 → BofI Holding 6.25% Subordinated Notes 1299709 (now Axos AX)
- `CWC#001` 21 → Clockwise Capital Innovation ETF 1587551
- `AREA#001` 21 → Harbor AlphaEdge Next Generation REITs ETF 1860434
- `HBHCL#001` 22 → Hancock Holding 5.95% Subordinated Notes 750577 (now HWC)
- `LMRKP#006` 22 → 1615346; `GPIAW#003` 22 → 1635282; `LCAHU#002` 22 → 1653247; `AIC#001` 21 → 1209028; `CFCOW#001` 21 → 1668428

Priority queue: `747` eras / `5,127` rows. Cumulative: `identity_fact_total` `23,560`;
usable default `22,205 / 25,622` eras (`86.66%`) / `1,033,284,930 / 1,034,332,915` rows
(`99.90%`); corroborated `8,054`; contested `71 / 1,051`; truly-missing `3,417` eras /
`1,047,985` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated22/`.

## Priority-queue curated preferred, ETF, ETN, SPAC and micro-cap validation (batch 23)

Resolved `18` eras / `353` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `AGNCB#002` 20 → AGNC Investment 7.75% Series B preferred 1423689
- `AJXA#001` 20 → Great Ajax 7.25% Notes due 2024 1614806
- `BPFHP#002` 20 → Boston Private 6.95% Series D preferred 821127
- `DWIN#003` 20 → PowerShares DWA Tactical Multi-Asset Income Portfolio 1378872
- `EMIH#005` 20 → Deutsche X-trackers Emerging Markets Bond - Interest Rate Hedged ETF 1503123
- `HEBT#002` 20 → Hebron Technology 1603993
- `LARE#010` 20 → Tierra XP Latin America Real Estate ETF 1467831
- `ZBK#005` 20 → Zions Bancorporation notes/preferred 109380
- `LTN=#001` 20 → Union Acquisition units 1725206
- `OACQW#005` 20 → Origo Acquisition warrants 1619551
- `TCCB*#001` 20 → Triangle Capital 1379785
- `CCCR#002` 19 → China Commercial Credit 1556266
- `CLDC#007` 19 → China Lending 1611852
- `CADC#005` 19 → China Advanced Construction Materials Group 1392363
- `BKWO#001` 19 → BNY Mellon Innovators ETF 1493580
- `AYT#007` 19 → Barclays iPath GEMS Asia 8 ETN 312070
- `CYTXZ#001` 19 → Cytori Therapeutics 1095981 (now Cerenome)
- `JRJR#001` 19 → JRjr33 1403085

Priority queue: `729` eras / `4,774` rows. Cumulative: `identity_fact_total` `23,578`;
usable default `22,223 / 25,622` eras (`86.73%`) / `1,033,285,283 / 1,034,332,915` rows
(`99.90%`); corroborated `8,072`; contested `71 / 1,051`; truly-missing `3,399` eras /
`1,047,632` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated23/`.

## Priority-queue curated ETF, preferred, notes, warrant and micro-cap validation (batch 24)

Resolved `19` eras / `352` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `LLIT#004` 19 → Lianluo Smart 1474627 (now Newegg NEGG)
- `MDLQ#004` 19 → Medley Management 1611110
- `ORPN#002` 19 → BioBlast Pharma 1596812 (now Enlivex ENLV)
- `PHMD#002` 19 → PhotoMedex 711665 (now Gadsden Properties)
- `PXMV#004` 19 → Invesco Exchange-Traded Fund Trust 1209466
- `SIVBO#003` 19 → SVB Financial Group senior notes 719739
- `VCO#001` 19 → Vina Concha y Toro ADR 930543
- `ZBK#004` 19 → Zions notes/preferred 109380
- `CIC=#002` 19 → Capitol Investment Corp. IV units 1709682
- `STI+A#002` 19 → SunTrust Banks Series A warrants 750556
- `MBLX#001` 18 → Metabolix 1121702 (now Yield10 Bioscience)
- `AIFE#001` 18 → Aifeex Nexus Acquisition 2030829
- `BXRXV#001` 18 → Baudax Bio when-issued 1780097
- `CNFR#005` 18 → Conifer Holdings 1502292 (now Presurance PRHI)
- `CNFRZ#001` 18 → Conifer warrants/preferred 1502292 (now PRHIZ)
- `CPTAL#002` 18 → Capitala Finance preferred 1571329
- `HEBT#001` 18 → Hebron Technology 1603993
- `HGSH#001` 18 → China HGS Real Estate 1158420 (now Green Giant)
- `IBKCO#001` 18 → IBERIABANK senior notes 933141 (now First Horizon)

Priority queue: `710` eras / `4,422` rows. Cumulative: `identity_fact_total` `23,597`;
usable default `22,242 / 25,622` eras (`86.81%`) / `1,033,285,635 / 1,034,332,915` rows
(`99.90%`); corroborated `8,091`; contested `71 / 1,051`; truly-missing `3,380` eras /
`1,047,280` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated24/`.

## Priority-queue curated preferred, ETF, ETN, notes and micro-cap validation (batch 25)

Resolved `19` eras / `335` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `PPHMP#003` 18 → Peregrine Pharmaceuticals 10.50% Series E preferred 704562
- `SBRAP#006` 18 → Sabra Health Care REIT senior notes 1492298
- `SCRD#001` 18 → Janus Henderson Sustainable Corporate Bond ETF 1500604
- `SGGB#001` 18 → Barclays iPath Series B Bloomberg Sugar ETN 312070
- `SSNT#002` 18 → SilverSun Technologies 1236275
- `TANNL#002` 18 → TravelCenters of America 8.00% Senior Notes 1378453
- `TCBIL#004` 18 → Texas Capital Bancshares 1077428
- `PLM^##002` 18 → PolyMet Mining 866028
- `JMPC#005` 17 → JMP Group 7.25% Senior Notes 1302350
- `MTP#004` 17 → Midatech Pharma ADR 1643918
- `DYNT#004` 17 → Dynatronics 720875
- `ONEK#002` 18 → SPDR Russell 1000 ETF 1064642
- `PXSV#001` 18 → Invesco Exchange-Traded Fund Trust 1209466
- `GSHTW#003` 18 → Gores Holdings II warrants 1682745
- `MPACU#005` 18 → Matlin & Partners units 1670349
- `NGHCZ#001` 17 → National General 7.50% Series D preferred 1578735
- `MDLX#006` 17 → Medley Capital 1536577
- `RYJ#003` 17 → Rydex ETF Trust 1208211
- `BDD#009` 17 → Deutsche Bank DB Base Metals Double Long ETN 1159508

Priority queue: `691` eras / `4,087` rows. Cumulative: `identity_fact_total` `23,616`;
usable default `22,261 / 25,622` eras (`86.88%`) / `1,033,285,970 / 1,034,332,915` rows
(`99.90%`); corroborated `8,110`; contested `71 / 1,051`; truly-missing `3,361` eras /
`1,046,945` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated25/`.

## Priority-queue curated trust, ETF, notes, warrant and micro-cap validation (batch 26)

Resolved `22` eras / `348` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `GYB#003` 15 → CABCO Series 2004-101 Trust (Goldman Sachs Capital I) 1289838
- `CSI#001` 16 → Cutwater Select Income Fund 30125 (now Insight Select Income Fund INSI)
- `ABAC#003` 16 → Renmin Tianli Group 1486299 (formerly Aoxin Tianli)
- `AZRX#001` 16 → AzurRx BioPharma 1604191
- `EVAR#005` 16 → Lombard Medical 1597426
- `KMPA#001` 16 → Kemper Corporation 5.4% Subordinated Notes 860748
- `NFEC#009` 16 → NF Energy Saving 1213660
- `ZGEN#001` 16 → The Gen Z ETF 1592900 (Alpha Architect/EA Series Trust)
- `AHPAW#003` 16 → Avista Healthcare Public Acquisition Corp. warrants 1661181 (now Organogenesis ORGO)
- `DDEZ#005` 15 → WisdomTree Dynamic Currency Hedged Europe Equity Fund 1350487
- `CTIB#001` 15 → CTI BioPharma 891293
- Repeats: `ZBK#001` → 109380; `BPFHP#008` → 821127; `CUBN#003` → 1606440; `DWIN#001` → 1378872; `ISIG#004` → 727634; `LLIT#001` → 1474627; `NGHCZ#003` → 1578735; `TCCB#004` → 1379785; `YDIV#004` → 1552740; `AYT#004` → 312070; `GSHT#003` → 1682745

Priority queue: `669` eras / `3,739` rows. Cumulative: `identity_fact_total` `23,638`;
usable default `22,283 / 25,622` eras (`86.97%`) / `1,033,286,318 / 1,034,332,915` rows
(`99.90%`); corroborated `8,132`; contested `71 / 1,051`; truly-missing `3,339` eras /
`1,046,597` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated26/`.

## Priority-queue curated ETF, trust, notes, warrant and micro-cap validation (batch 27)

Resolved `22` eras / `320` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `LVHB#006` 15 → Innovator Lunt Low Vol/High Beta Tactical ETF 1595106
- `NGHCP#006` 15 → National General Holdings preferred 1578735
- `NXTV#001` 15 → Simplify NEXT Intangible Value Index ETF 1810747
- `TSNU#001` 15 → Tyson Foods 6.5% Tangible Equity Units 100493
- `BHACW#006` 15 → Barington/Hilco Acquisition Corp. warrants 1622175
- `OPXAW#002` 15 → Opexa Therapeutics warrants 1069308
- `ABRN#003` 14 → Arbor Realty Trust 7.375% Senior Notes 1253986
- `ECCB#001` 14 → Eagle Point Credit Company 1604174 (now ECC)
- `EXT#005` 14 → WisdomTree U.S. Total Earnings Fund 1350487
- `FORD#003` 14 → Forward Industries 38264
- `ITUS#001` 14 → ITUS Corporation 715446
- `MORE#002` 14 → ASYMmetric Smart Income ETF 1833032
- `OMAA#002` 14 → OM Asset Management Class A 1611702 (now BrightSphere)
- Repeats: `ISIG#003` → 727634; `PBIB#004` → 1358356; `SBRAP#003` → 1492298; `AHPAW#002` → 1661181; `HRMNW#003` + `HRMNW#005` → 1612720; `CTHR#006` → 1015155; `MDLX#003` → 1536577; `PXSG#004` → 1209466

Priority queue: `647` eras / `3,419` rows. Cumulative: `identity_fact_total` `23,660`;
usable default `22,305 / 25,622` eras (`87.05%`) / `1,033,286,638 / 1,034,332,915` rows
(`99.90%`); corroborated `8,154`; contested `71 / 1,051`; truly-missing `3,317` eras /
`1,046,277` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated27/`.

## Priority-queue curated trust, ETF, notes, warrant and micro-cap validation (batch 28)

Resolved `23` eras / `306` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `SDT#004` 14 → SandRidge Mississippian Trust I 1509228
- `JW.B#001` 14 → John Wiley & Sons Class B 107140
- `FPP#001` 13 + `FPP#003` 13 → FieldPoint Petroleum 316736
- `KEMP#005` 13 → KraneShares FTSE Emerging Markets Plus ETF 1547576
- `MBFIP#008` 13 → MB Financial Series A preferred 1139812
- `PZRX#003` 13 → PhaseRx 1429386
- `GLACW#001` 13 → Greenland Acquisition warrants 1735041 (now GTEC)
- `HTGY*#001` 13 → Hercules Capital 7.00% Notes due 2019 1280784
- `INAQU#002` 13 → Insight Acquisition units 1862463 (now Alpha Modus AMOD)
- Repeats: `RFTA#002` → 1045425 (RAIT Financial); `TANNL#001` → 1378453; `TCCA#003` → 1379785; `AMBCW#002` → 874501; `LCAHU#005` → 1653247; `AJXA#005` → 1614806; `ISIG#006` → 727634; `PHII#001` → 350403; `PXLV#003`/`PXSG#005`/`PXSV#004` → 1209466; `WMLP#003` → 1412347; `DYN+A#003` → 1379895

Priority queue: `624` eras / `3,113` rows. Cumulative: `identity_fact_total` `23,683`;
usable default `22,328 / 25,622` eras (`87.14%`) / `1,033,286,944 / 1,034,332,915` rows
(`99.90%`); corroborated `8,177`; contested `71 / 1,051`; truly-missing `3,294` eras /
`1,045,971` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated28/`.

## Priority-queue curated ETF, trust, notes, SPAC and micro-cap validation (batch 29)

Resolved `26` eras / `316` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `YSAC+#001` 13 → Yellowstone Acquisition warrants 1823587 (now Sky Harbour SKYH)
- `QVCB#001` 14 → Liberty Interactive QVC Group tracking stock 1355096 (now QVC Group)
- `FSCFL#001` 12 → Fifth Street Finance preferred 1414932 (now OCSL)
- `PUNK#001` 12 → Subversive Metaverse ETF 1650149 (Series Portfolios Trust)
- `HHHHW#001` 12 → Wealthbridge Acquisition warrants 1753673 (now Scienjoy SJ)
- `DFBG#002` 12 → Differential Brands Group 844143
- `QPAC#004` 12 → Quinpario Acquisition Corp. 2 1620179 (now Exela XELA)
- `MFO#001` 12 → MFA Financial senior notes 1055160
- `PNTA#001` 12 → PennantPark Investment notes 1383414
- `QWST#001` 12 → Harbor Small Cap Explorer ETF 1860434
- `VRTSP#002` 12 → Virtus Investment Partners preferred 883237
- Repeats: `OACQW#008` → 1619551; `EWMC#003` → 1208211; `MMV#006` → 1074690; `MTGEP#010` → 1516973; `NFEC#003` → 1213660; `ONEK#004` → 1064642; `QCAN#007` → 1168164; `QQQC#002` → 1432353; `RFT#004` → 1045425; `TCCB#002` → 1379785; `ZBK#003` → 109380; `AMBCW#005` → 874501; `HRMNW#001` → 1612720; `HTGZ*#001` → 1280784; `DPW#002` → 896493

Priority queue: `598` eras / `2,797` rows. Cumulative: `identity_fact_total` `23,709`;
usable default `22,354 / 25,622` eras (`87.25%`) / `1,033,287,260 / 1,034,332,915` rows
(`99.90%`); corroborated `8,203`; contested `71 / 1,051`; truly-missing `3,268` eras /
`1,045,655` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated29/`.

## Priority-queue curated ETF, notes, unit, warrant and micro-cap validation (batch 30)

Resolved `19` eras / `212` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `TIK#001` 11 + `TIK#005` 11 → Tel-Instrument Electronics 96885
- `VHAI+B#001` 12 → Vocodia Holdings warrants 1880431
- `BALB#001` 11 → Barclays iPath Bloomberg Cotton ETN 312070
- `FXCO#002` 11 → Financial Strategies Acquisition 1817565
- `HSPX#003` 11 → Horizons S&P 500 Covered Call ETF 1547950
- `MBNAB#001` 11 → Mercantil Bank Holding Class B 1734342 (now Amerant AMTB)
- `NYMTO#001` 11 → New York Mortgage Trust Series C preferred 1273685
- `PFK#001` 11 → Prudential Financial 1137774
- Repeats: `LCAHU#003` → 1653247; `OACQW#001` → 1619551; `CNFR#002` → 1502292; `ISM#003` → 1593538 (Navient, formerly SLM); `ONP#001` → 1358190 (IT Tech Packaging); `SIVBO#002`/`SIVBO#005` → 719739; `AHPAU#008` → 1661181; `KAACW#003` → 1692787; `CADC#006` → 1392363

Priority queue: `579` eras / `2,585` rows. Cumulative: `identity_fact_total` `23,728`;
usable default `22,373 / 25,622` eras (`87.32%`) / `1,033,287,472 / 1,034,332,915` rows
(`99.90%`); corroborated `8,222`; contested `71 / 1,051`; truly-missing `3,249` eras /
`1,045,443` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated30/`.

## Priority-queue top remaining eras: SCE preferred trusts, ETFs, Medley notes (batch 31)

Resolved `12` eras / `557` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `SCE-J#001` 270 → SCE Trust IV 5.375% trust preference securities 1627425
- `SCE-F*#001` 82 → SCE Trust I 5.625% trust preference securities 1122391
- `SCE-E#001` 20 → Southern California Edison 4.78% Series Cumulative Preferred 92103
- `AIRL#001` 30 → Themes Airlines ETF 1976322 (Themes ETF Trust)
- `MCV#002` 27 + `MCX#001` 26 + `MCX#003` 11 + `MCX#004` 15 → Medley Capital notes 1536577
- `GAST#001` 22 → Gabelli Automation ETF 1748425 (Gabelli ETFs Trust)
- `RDMX#001` 20 → SPDR Bloomberg SASB Developed Markets ex US ESG Select ETF 1168164
- `OEUR#001` 17 → O'Shares FTSE Europe Quality Dividend ETF 1479599 (FQF Trust)
- `GBB#010` 17 → Barclays iPath GBP/USD Exchange Rate ETN 312070

Corrects the earlier "SCE has no trust CIK / no_target by convention" note: SCE Trust I
and IV are separate SEC filers (1122391, 1627425), and SCE-E is the operating company's
4.78% preferred (CIK 92103).

Priority queue: `567` eras / `2,028` rows. Cumulative: `identity_fact_total` `23,740`;
usable default `22,385 / 25,622` eras (`87.37%`) / `1,033,288,029 / 1,034,332,915` rows
(`99.90%`); corroborated `8,234`; contested `71 / 1,051`; truly-missing `3,237` eras /
`1,044,886` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated31/`.

## Priority-queue top remaining eras: HealthSouth, BLDRS, IPL preferred, CABCO, SATURNS, DowDuPont (batch 32)

Resolved `9` eras / `199` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `HLS+#001` 38 → HealthSouth Corporation 785161 (now Encompass Health EHC)
- `ADRA#003` 27 → BLDRS Asia 50 ADR Index Fund 1169717 (Invesco BLDRS Index Funds Trust)
- `IPL-D#001` 26 + `IPL-D#004` 22 + `IPL-D#007` 16 + `IPL-D#006` 15 → Interstate Power and Light 5.10% Series D Cumulative Perpetual Preferred 52485
- `GYC#003` 25 → CABCO Series 2004-102 Trust (SBC Communications) certificates 1310227
- `HJV#004` 18 → MS Structured SATURNS Series 2007-1 J.C. Penney debenture-backed units 1389936
- `DD-A#009` 12 → DowDuPont Inc. $3.50 Series A Cumulative Preferred 1666700 (now Corteva CTA-A)

Priority queue: `558` eras / `1,829` rows. Cumulative: `identity_fact_total` `23,749`;
usable default `22,394 / 25,622` eras (`87.40%`) / `1,033,288,228 / 1,034,332,915` rows
(`99.90%`); corroborated `8,243`; contested `71 / 1,051`; truly-missing `3,228` eras /
`1,044,687` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated32/`.

## Priority-queue ETF, notes, ADR and preferred validation (batch 33)

Resolved `8` eras / `101` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `GSD#008` 24 → WisdomTree Global SmallCap Dividend Fund 1350487
- `CGA#003` 11 → China Green Agriculture 857949 (now Enlightify)
- `INBKL#004` 11 → First Internet Bancorp 6.0% Senior Notes 1562463
- `NVGN#003` 11 → Novogen ADR 1075880 (now Kazia Therapeutics KZIA)
- `TICCL#002` 11 → TICC Capital 6.50% Senior Notes 1259429 (now Oxford Square OXSQ)
- `TWMC#002` 11 → Trans World Entertainment 795212 (now Kaspien Holdings)
- `XNY#006` 11 → China Xiniya Fashion ADR 1499494 (now Eason Technology DXF)
- `FCH-A#001` 11 → FelCor Lodging Trust Series A preferred 923603

Priority queue: `550` eras / `1,728` rows. Cumulative: `identity_fact_total` `23,757`;
usable default `22,402 / 25,622` eras (`87.43%`) / `1,033,288,329 / 1,034,332,915` rows
(`99.90%`); corroborated `8,251`; contested `71 / 1,051`; truly-missing `3,220` eras /
`1,044,586` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated33/`.

## Priority-queue ETF, ETN, warrant and ADR validation (batch 34)

Resolved `23` eras / `232` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `ONSIW#003` 11 → Oncobiologics warrants 1649989 (now Outlook Therapeutics OTLK)
- `RXIIW#007` 11 → RXi Pharmaceuticals warrants 1533040 (now Phio PHIO)
- `BOM#005` 10 → Deutsche Bank DB Base Metals Double Short ETN 1159508
- `CCCL#003` 10 → China Ceramics 1470683 (now Antelope Enterprise AEHL)
- `CLYH#002` 10 → iShares Interest Rate Hedged 10+ Year Credit Bond ETF 1524513
- `DVP#001` 10 → Deep Value ETF 1540305 (ETF Series Solutions)
- `DYY#004` 10 → Deutsche Bank ETN 1159508
- `HGSD#003` 10 → WisdomTree Global Hedged SmallCap Dividend Fund 1350487
- `JJCB#001` 10 → Barclays commodity ETN 312070
- `MPCT#007` 10 → iShares MSCI Global Impact ETF 1100663
- `OASM#005` 10 → Oasmia Pharmaceutical ADR 1607245
- `UZA#004` 10 → United States Cellular preferred 821130
- `WEAR#002` 10 → The WEAR ETF 1547950
- `XKII#001` 10 → SPDR Kensho Intelligent Structures ETF 1064642
- `BCACW#001` 10 → Bison Capital Acquisition warrants 1697805 (now Xynomic)
- `FPP+#002` 10 → FieldPoint Petroleum warrants 316736
- Repeats: `LVHB#004` → 1595106; `MBFIP#004` → 1139812; `SDT#005` → 1509228; `SIVBO#004` → 719739; `SSNT#004` → 1236275; `TWOK#003` → 1064642; `UCI#001` → 1114446

Priority queue: `527` eras / `1,496` rows. Cumulative: `identity_fact_total` `23,780`;
usable default `22,425 / 25,622` eras (`87.52%`) / `1,033,288,561 / 1,034,332,915` rows
(`99.90%`); corroborated `8,274`; contested `71 / 1,051`; truly-missing `3,197` eras /
`1,044,354` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated34/`.

## Priority-queue notes, preferred, warrant, unit and ADR validation (batch 35)

Resolved `28` eras / `252` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CELGZ#001` 9 → Celgene CVR 816284
- `DHXM#001` 9 → DHX Media 1490186 (now WildBrain)
- `EMCA#001` 9 → Emerge EMPWR Sustainable Dividend Equity ETF 1914404
- `IFMI#003` 9 → Institutional Financial Markets 1270436 (now Cohen & Co COHN)
- `JMPB#001` 9 → JMP Group senior notes 1302350
- `OSBCP#002` 9 → Old Second Capital Trust I preferred 357173
- `QINC#007` 9 → First Trust RBA Quality Income ETF 1552740
- `CMA+#006` 9 → Comerica warrants 28412
- `CNACW#001` 9 → Constellation Alpha Capital warrants 1651944 (now DermTech)
- `DTZ*#001` 9 → DTE Energy 6.50% Junior Subordinated Debentures 936340
- `GECXU#001` 9 → Great Elm Capital Group units 1082506 (now Forest Investments)
- `HUNTU#006` 9 → Hunter Maritime Acquisition units 1679450
- `KBLMW#001` 9 → KBL Merger Corp. IV warrants 1690080 (now Forum Markets FRMM)
- Repeats: `AYT#003` → 312070; `AZRX#002` → 1604191; `CJJD#003` → 1413263; `CUBN#001` → 1606440; `IBKCO#002`/`IBKCO#003` → 933141; `KEMP#004` → 1547576; `MTP#001`/`MTP#003` → 1643918; `OASM#006` → 1607245; `PBIB#005` → 1358356; `PXMV#005` → 1209466; `UCI#004` → 1114446; `AHPAU#004` → 1661181; `IPL-D#002` → 52485

Priority queue: `499` eras / `1,244` rows. Cumulative: `identity_fact_total` `23,808`;
usable default `22,453 / 25,622` eras (`87.63%`) / `1,033,288,813 / 1,034,332,915` rows
(`99.90%`); corroborated `8,302`; contested `71 / 1,051`; truly-missing `3,169` eras /
`1,044,102` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated35/`.

## Priority-queue warrant, preferred, note and ETF validation (batch 36)

Resolved `37` eras / `283` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `KLREW#002` 8 → KLR Energy Acquisition warrants 1659122 (now Rosehill)
- `MIIIW#002` 8 → M III Acquisition warrants 1652362
- `SCE-D#001` 8 → Southern California Edison 4.32% Series Cumulative Preferred 92103
- `SCQ*#001` 8 → Stellus Capital Investment ELKS 1551901
- `SLTB*#001` 8 → Scorpio Bulkers 7.50% Senior Notes 1587264 (now Eneti)
- `STI+B#002` 8 → SunTrust Bank warrants 750556
- `ACY#003` 7 → AeroCentury 1036848
- `EZY#007` 7 → WisdomTree US LargeCap Value Fund 1350487
- `GJV#007` 7 → STRATS Trust for News Corp. Series 2006-4 1373206
- `FIEG#001` 8 → Deutsche Bank FI Enhanced Global High Yield ETN 1159508
- `PRMN#001` 8 → PlanRock Market Neutral Income ETF 1537140 (Northern Lights III)
- `WGLD#001` 8 → Wilshire wShares Enhanced Gold Trust 1799858
- `GGO-A#002` 8 → Gabelli Go Anywhere Trust Series A preferred 1635193
- `BDR#008` 8 → Blonder Tongue Laboratories 1000683
- Repeats: `COWNL#008`/`COWNL#004` → 1466538; `DAG#006`/`BDD#004` → 1159508; `EVAR#004` → 1597426; `GSH#006` → 1012139; `PXLG#005` → 1209466; `RYJ#006` → 1208211; `SBRAP#004` → 1492298; `ZBK#002` → 109380; `AHPAW#004` → 1661181; `IPL-D#003` → 52485; `KBLMW#002` → 1690080; `OACQW#002` → 1619551; `ONSIW#001` → 1649989; `BPFHP#007` → 821127; `BWV#006` → 312070; `CNAC#002` → 1651944; `CTIB#002` → 891293; `DYNT#006` → 720875; `FSCFL#007` → 1414932; `LMRKO#002` → 1615346; `MDLQ#002` → 1611110

Priority queue: `462` eras / `961` rows. Cumulative: `identity_fact_total` `23,845`;
usable default `22,490 / 25,622` eras (`87.78%`) / `1,033,289,096 / 1,034,332,915` rows
(`99.90%`); corroborated `8,339`; contested `71 / 1,051`; truly-missing `3,132` eras /
`1,043,819` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated36/`.

## Priority-queue ETF, preferred, warrant and operating-company validation (batch 37)

Resolved `38` eras / `245` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `OCTA#001` 7 → Octane All-Cap Value Energy ETF 1924868 (Tidal Trust II)
- `RHLDV#001` 7 → Resolute Holdings Management when-issued 2039497 (now RHLD)
- `SOHOM#006` 7 → Sotherly Hotels Series D preferred 1301236
- `TTFS#002` 7 → AdvisorShares trust 1408970
- `UCI#003` 7 → UBS AG ETN 1114446
- `USATP#005` 7 → USA Technologies Series A Convertible Preferred 896429 (now Cantaloupe CTLP)
- `WMW#003` 7 → ELEMENTS Morningstar Wide Moat Focus ETN 1159508 (Deutsche Bank)
- `AAN##001` 7 → The Aaron's Company 1821393
- `HK+#007` 7 → Halcon Resources warrants 1282648 (now Battalion Oil BATL)
- `RBZAW#001` 7 → Reebonz Holding warrants 1752108
- `TCF+#003` 7 → TCF Financial Corp. warrants 814184
- `VNE##001` 7 → Veoneer 1733186 (now Arriver Holdco)
- `DSXN#004` 6 → Diana Shipping 8.50% Senior Notes 1318885
- `EAB#004` 6 → Entergy Arkansas 7323
- `KAP#007` 6 → KCAP Financial 5.25% Senior Notes 1372807 (now BCP Investment)
- `MGRO#001` 6 → VanEck Morningstar Wide Moat Growth ETF 1137360
- `VXZB#001` 6 → Barclays iPath Series B S&P 500 VIX Mid-Term Futures ETN 312070
- `EVHC-#004` 6 → Envision Healthcare Corp. 1678531
- `FCE.B#004` 6 → Forest City Realty Trust Class B 1647509
- Repeats: `BHACW#004`/`BHACW#002` → 1622175; `DYN+A#002` → 1379895; `FMCIW#003` → 1697152; `LCAHU#004` → 1653247; `MIIIW#003` → 1652362; `DAG#004` → 1159508; `DBAP#005` → 1503123; `DVP#006` → 1540305; `GSH#005` → 1012139; `KEMP#006` → 1547576; `MBNAA#001` → 1734342; `PXLG#003` → 1209466; `QQQC#003` → 1432353; `TCBIL#007` → 1077428; `CLDCW#001` → 1611852; `AHPAW#005` → 1661181; `AMBCW#003` → 874501; `CMA+#005` → 28412

Priority queue: `424` eras / `716` rows. Cumulative: `identity_fact_total` `23,883`;
usable default `22,528 / 25,622` eras (`87.92%`) / `1,033,289,341 / 1,034,332,915` rows
(`99.90%`); corroborated `8,377`; contested `71 / 1,051`; truly-missing `3,094` eras /
`1,043,574` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated37/`.

## Contested OpenFIGI re-adjudication: UBS/DB/Barclays/BMO ETNs, Invesco RCD, BlackRock BNJ, DoubleLine OPP, Osprey (batch 38)

Resolved `41` eras / `656` rows from the contested queue:
- UBS AG ETNs/ETRACS `GLDI#001-#003`, `UCIB#001/#002`, `USOI#001`, `BDCZ#001` → 1114446
- Deutsche Bank `DGZ#001-#003` → 1159508
- Invesco S&P 500 Equal Weight `RCD#001-#005` → 1209466
- BlackRock New Jersey Municipal Income Trust `BNJ#001-#003` → 1137440
- RiverNorth/DoubleLine Strategic Opportunity `OPP#001` → 1678130
- Innovator `TAPR#001-#004` → 1595106
- Barclays iPath Series B Carbon `GRN#001-#005` → 312070
- Bank of Montreal MicroSectors `DULL#001-#005`, `WTID#001-#003`, `WTIU#001`, `OILD#001` → 927971
- Qwest 7.50% Notes `CTW#001` → 68622
- Osprey Acquisition `OSPR#001/#002` → 1703785

Contested queue: `30` eras / `395` rows. Cumulative: `identity_fact_total` `23,924`;
usable default `22,569 / 25,622` eras (`88.08%`) / `1,033,289,997 / 1,034,332,915` rows
(`99.90%`); corroborated `8,418`; truly-missing `3,053` eras / `1,042,918` rows.
Output: `reports/dead-ticker-review/contested-priority-curated38/`.

## Contested OpenFIGI re-adjudication: Apollo notes, Appliance Recycling, IndexIQ Canada (batch 39)

Resolved `18` eras / `257` rows from the contested queue:
- `AIB#001-#005` (160) → Apollo Investment Corp. 6.625% Senior Notes due 2042, CIK 1278752 (now MidCap Financial MFIC) — not AIB Data Centers
- `ARCI#001-#006` (60) → Appliance Recycling Centers of America, CIK 862861 (now AI Financial Corp AIFC) — not Archimedes Tech SPAC
- `CNDA#001-#006` + `CNDA#008` (37) → IQ Canada Small Cap ETF, CIK 1415995 (IndexIQ ETF Trust) — not Concord Acquisition

Contested queue: `12` eras / `138` rows. Cumulative: `identity_fact_total` `23,942`;
usable default `22,587 / 25,622` eras (`88.15%`) / `1,033,290,254 / 1,034,332,915` rows
(`99.90%`); corroborated `8,436`; truly-missing `3,035` eras / `1,042,661` rows.
Output: `reports/dead-ticker-review/contested-priority-curated39/`.

## Contested OpenFIGI re-adjudication: TACOW → Del Taco Restaurants (batch 40)

Resolved `7` eras / `32` rows (`TACOW#001-#007`) to Del Taco Restaurants, Inc.,
CIK 1585583 (TACO/TACOW; acquired by Jack in the Box in 2022). OpenFIGI's
"Berto Acquisition Corp" mapping points at CIK 2033122, the 2025 SPAC, not the
2016–17 warrant issuer.

Contested queue: `5` eras / `106` rows (remaining: `CRACU#001` 104 rows whose
first filing 2025-05-30 follows the 2025-05-23 era, and `GIVE#001` 2 rows).
Cumulative: `identity_fact_total` `23,949`; usable default `22,594 / 25,622`
eras (`88.18%`) / `1,033,290,286 / 1,034,332,915` rows (`99.90%`); corroborated
`8,443`; truly-missing `3,028` eras / `1,042,629` rows.
Output: `reports/dead-ticker-review/contested-priority-curated40/`.

## Priority-queue notes, preferred, warrants, rights and operating companies (batch 41)

Resolved `39` eras / `201` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `TPGE#001` 7 → TPG Pace Energy Holdings 1698990
- `HCFT-A*#001` 7 → Hunt Companies Finance Trust Series A preferred 1547546 (now Lument LFT)
- `FCE.B#002` 6 → Forest City Realty Trust Class B 1647509
- `FPP+#006` 6 → FieldPoint Petroleum warrants 316736
- `JW.B#002` 6 → John Wiley & Sons Class B 107140
- `KLREW#004` 6 → KLR Energy warrants 1659122
- `OPXAW#001` 6 → Opexa Therapeutics warrants 1069308
- `SCE-B#003` 6 → SCE Trust II 1122392
- `SCE-D#006` 6 → Southern California Edison 4.32% preferred 92103
- `BOON#001` 5 → NYSE Pickens Oil Response ETF 1540305
- `CIVBP#004` 5 → Civista Bancshares preferred 944745
- `CMCTP#001` 5 → Creative Media & Community Trust preferred 908311
- `DISHV#001` 5 → DISH Network 1001082
- `FONE#007` 5 → First Trust NASDAQ CEA Smartphone Index Fund 1329377
- `IGIH#005` 5 → Xtrackers Investment Grade Bond - Interest Rate Hedged ETF 1503123
- `AST+#003` 5 → Asterias Biotherapeutics warrants 1572552
- `BWL.A#001` 5 → Bowl America Class A 13573
- `CBS.A#007` 5 → CBS Corporation Class A 813828
- `GPIAW#002` 5 → GP Investments Acquisition warrants 1635282
- `KFI*#001` 5 → KKR Financial Holdings notes 1386926
- `MSDIW#008` 5 → Monster Digital warrants 1551986 (now 9 Meters Biopharma)
- `NMK-B#001` 5 → Niagara Mohawk Power 3.60% preferred 71932
- `OSLE*#001` 5 → Oaktree Specialty Lending 5.875% notes 1414932
- `SOV-C#005` 5 → Santander Holdings USA 7.30% Series C preferred 811830
- `STI+A#005` 5 → SunTrust Bank warrants 750556
- `AIFER#001` 4 → Aifeex Nexus Acquisition rights 2030829 (formerly Pantages)
- `BORN#006` 4 → China New Borun 1490366
- `BOS#003` 4 → BOS Better Online Solutions 1005516
- `CTHR#005` 4 → Charles & Colvard 1015155
- `NEWTL#010` 4 → Newtek Business Services notes 1587987 (now NewtekOne)
- Repeats: `DBAP#006` → 1503123; `ECCA#006` → 1604174; `FIEG#010` → 1159508; `PXSG#006` → 1209466; `SZO#007` → 312070; `CMA+#007` → 28412; `MIIIW#005` → 1652362; `PLM^#001` → 866028; `SCE-E#002` → 92103

Priority queue: `385` eras / `515` rows. Cumulative: `identity_fact_total` `23,988`;
usable default `22,633 / 25,622` eras (`88.33%`) / `1,033,290,487 / 1,034,332,915` rows
(`99.90%`); corroborated `8,482`; contested `5 / 106`; truly-missing `2,989` eras /
`1,042,428` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated41/`.

## Priority-queue SCE trusts, warrants, units and ETNs (batch 42)

Resolved `37` eras / `139` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `HDRAW#001` 4 → Hydra Industries Acquisition warrants 1615063 (now Inspired Entertainment INSE)
- `VMEOV#001` 4 → Vimeo warrants 1837686
- `SCE-C#006` 4 → SCE Trust III 1311068
- `SGY+#002` 4 → Stone Energy warrants 904080 (now Talos Petroleum)
- `BOFIL#005` 4 → BofI Holding 6.25% notes 1299709 (now Axos AX)
- `DCPE#001` 4 → DoubleLine Shiller CAPE U.S. Equities ETF 1886172
- `KODK+A#001` 4 → Eastman Kodak warrants 31235
- `NGHCZ#004` → 1578735; `ONEK#005` → 1064642; `AHPAU#009/#007` → 1661181; `AIFEU#001` → 2030829; `AMBCW#006` → 874501; `ECCZ*#001` → 1604174; `EVHC-#003` → 1678531; `FMCIW#002` → 1697152; `FPP+#001` → 316736; `HK+#001` → 1282648; `HLS+#002` → 785161; `HUNTU#003` + `HUNTW#001` → 1679450; `KAACW#002` → 1692787; `KAP*#001` → 1372807; `MIIIW#001` → 1652362; `ONSIW#002` → 1649989; `RXIIW#001` → 1533040; `SCE-B#001` → 1122392; `SCE-D#004` → 92103; `SCE-E#006` → 92103; `SCE-F#002` → 1122391; `BLNG#002` → 312070; `JJAB#001` → 312070; `MDLQ#007` → 1611110; `OACQ#003` → 1619551; `QCAN#006` → 1168164; `RENW#001` → 1540305; `WEAR#004` → 1547950

Priority queue: `348` eras / `376` rows. Cumulative: `identity_fact_total` `24,025`;
usable default `22,670 / 25,622` eras (`88.48%`) / `1,033,290,626 / 1,034,332,915` rows
(`99.90%`); corroborated `8,519`; contested `5 / 106`; truly-missing `2,952` eras /
`1,042,289` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated42/`.

## Priority-queue SCE preferreds, SPAC units/warrants, ETNs and operating companies (batch 43)

Resolved `36` eras / `100` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `ESDIW#002` 3 → Eastside Distilling warrants 1534708 (now Beeline BLNE)
- `GPE-A#003` 3 → Georgia Power 6.125% Series A preferred 41091
- `IMUC+#001` 3 → ImmunoCellular Therapeutics warrants 822411 (now EOM)
- `SHLDW#004` 3 → Sears Holdings warrants 1310067
- `AETI#004` 2 → American Electric Technologies 1043186
- `BEF#002` 2 → Aberdeen Standard Investments ETFs 1597934
- `HSONP#001` 2 → Star Equity Holdings preferred 1210708
- `ICI#003` 2 → Barclays iPath Optimized Currency Carry ETN 312070
- `LYLTV#001` 2 → Loyalty Ventures warrants 1870997
- `TGN#001` 2 → AXS Brendan Wood TopGun Index ETF 1587982
- Repeats: `AHPAU#005/#006` → 1661181; `BAC+B#002` → 70858; `CMA+#002` → 28412; `GJV*#001` → 1373206; `GSHTW#002` → 1682745; `HUNTU#004/#001` → 1679450; `KCAC+A#001` → 1899287; `KLREW#003` → 1659122; `LCAHU#007` → 1653247; `RXIIW#003/#005` → 1533040; `SCE-B#005/#002` → 1122392; `SCE-C#002/#003` → 1311068; `SCE-D#005/#002` → 92103; `SCE-E#003` → 92103; `SGY+#003` → 904080; `SOV-C#003` → 811830; `TPGE+#001` + `TPGE=#003` → 1698990; `FPP#006` → 316736; `NFEC#008` → 1213660

Priority queue: `312` eras / `276` rows. Cumulative: `identity_fact_total` `24,061`;
usable default `22,706 / 25,622` eras (`88.62%`) / `1,033,290,726 / 1,034,332,915` rows
(`99.90%`); corroborated `8,555`; contested `5 / 106`; truly-missing `2,916` eras /
`1,042,189` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated43/`.

## Priority-queue share classes, preferreds, SPAC units/warrants and ADRs (batch 44)

Resolved `39` eras / `72` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `XKFS#001` 3 → SPDR Kensho Future Security ETF 1064642 (SPDR Series Trust)
- `ENIA##001/#002` 3 → Enersis Américas 912505 (now Enel Américas)
- `BHACW#003/#001` 3 → Barington/Hilco Acquisition warrants 1622175
- `EXTO##001` 2 → Almacenes Éxito ADRs 1957146
- `CBD##002` 4 → Companhia Brasileira de Distribuição ADR 1038572
- `WYND##001` 2 → Wyndham Destinations 1361658 (now Travel + Leisure TNL)
- `FNTEW#002` 2 → FinTech Acquisition Corp. II warrants 1683695 (now Intermex IMXI)
- `MPACU#004` 2 → Matlin & Partners Acquisition units 1670349 (now U.S. Well Services)
- `TPVZ*#001` 2 → TriplePoint Venture Growth BDC 6.75% notes 1580345
- `TSVTV#001` 2 → bluebird bio when-issued 1293971
- `YSAC=#001` 2 → Yellowstone Acquisition units 1823587 (now Sky Harbour SKYH)
- Repeats: `AHPAU#001` → 1661181; `LCAHU#001` → 1653247; `STI+B#001` → 750556; `MSDIW#001/#002/#003` → 1551986; `BWL.A#002/#007` → 13573; `NMK-C#001/#003` → 71932; `HK+#002` → 1282648; `SOV-C#002/#001` → 811830; `RXIIW#004` → 1533040; `CMA+#004` → 28412; `SCE-C#004/#005/#001` → 1311068; `FMCIW#004` → 1697152; `GPE-A#006/#001` → 41091; `SCE-B#006` → 1122392; `ECCA*#001` → 1604174; `FCE.B#001` → 1647509; `CBS.A#001` → 813828; `EVHC-#001` → 1678531

Priority queue: `273` eras / `204` rows. Cumulative: `identity_fact_total` `24,100`;
usable default `22,745 / 25,622` eras (`88.77%`) / `1,033,290,798 / 1,034,332,915` rows
(`99.90%`); corroborated `8,594`; contested `5 / 106`; truly-missing `2,877` eras /
`1,042,117` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated44/`.

## Priority-queue single-row warrant/unit/preferred/share-class eras (batch 45)

Resolved `41` eras / `41` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `COYNW#001` → COPsync warrants 1383154
- `HTGZ*#002` → Hercules Capital 7.00% Notes due 2019 1280784
- `JSYNW#001/#002` → Jensyn Acquisition warrants 1634447 (now ISUN)
- `QPACU#001` → Quinpario Acquisition Corp. 2 units 1620179 (now Exela Technologies)
- Repeats: `CBS.A#002/#004/#005` → 813828; `STI+A#001/#003` → 750556; `KLREU#001` → 1659122; `CMA+#001` → 28412; `AHPAU#002/#003` + `AHPAW#001` → 1661181; `RXIIW#002/#006` → 1533040; `HUNTU#002/#005` → 1679450; `EVHC-#002` → 1678531; `GPIAW#001` + `GPIAU#002` → 1635282; `SCE-D#003` → 92103; `FCE.B#003` → 1647509; `OACQW#003` → 1619551; `NMK-C#002` → 71932; `BWL.A#003/#004/#005` → 13573; `KODK+A#002` → 31235; `SCE-E#004/#005` → 92103; `SCE-B#004` → 1122392; `AMBCW#004` → 874501; `HK+#003/#004/#005` → 1282648; `IMUC+#002` → 822411; `MSDIW#004` → 1551986; `AST+#002` → 1572552; `IPL-D#005` → 52485

Priority queue: `232` eras / `163` rows. Cumulative: `identity_fact_total` `24,141`;
usable default `22,786 / 25,622` eras (`88.93%`) / `1,033,290,839 / 1,034,332,915` rows
(`99.90%`); corroborated `8,635`; contested `5 / 106`; truly-missing `2,836` eras /
`1,042,076` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated45/`.

## Priority-queue preferreds, warrants, ETNs, ETFs and operating companies (batch 46)

Resolved `56` eras / `56` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `CNFR#004` → Conifer Holdings 1502292 (now Presurance PRHI)
- `ISM#004` → Navient medium-term notes 1593538
- `TPGH=#003` → TPG Pace Holdings units 1698991 (now Accel Entertainment ACEL)
- `PIY#004` → Merrill Lynch Depositor PreferredPlus Trust CZN-1 1157987
- `GGT-B#006` → Gabelli Multimedia Trust preferred 921671
- `SBNA#007` → Scorpio Tankers notes 1483934
- `GRX-A#008` → Gabelli Healthcare & WellnessRx Trust preferred 1391437
- `IAMXW#001` → Simplicity Esports & Gaming warrants 1708410
- `LLSP#003` → Direxion Shares ETF Trust 1424958
- `BJJN#001` + `COWB#001` → Barclays Bank PLC ETNs 312070
- `XKFF#001` → SPDR Kensho Clean Power ETF 1064642
- `QRTEV#001` → Qurate Retail when-issued preferred 1355096
- `MIMO+B#001` → Airspan Networks warrants 1823882
- `VMW##001` → VMware 1124610
- `MRND#001` → IQ U.S. Mid Cap R&D Leaders ETF 1415995
- `ZIMVV#001` → ZIM Integrated Shipping when-issued 1654126
- `KLG##001` → WK Kellogg Co 1959348
- Repeats: `FNTEW#003/#004/#005/#006` → 1683695; `QPACU#002` → 1620179; `IMUC+#003/#004` → 822411; `GPE-A#004/#005` + `GPE-A*#001` → 41091; `MSDIW#005` → 1551986; `SOV-C#004` → 811830; `FPP+#003/#004` → 316736; `GPIAW#004/#005` → 1635282; `SCE-D#007` → 92103; `SCE-E#007` → 92103; `TCF+#001/#002` → 814184; `BCACW#002` → 1697805; `QCAN#005` → 1168164; `HUNTU#007/#009` → 1679450; `PXLG#004` → 1209466; `DOD#004` → 1159508; `AYT#005` → 312070; `FMCIW#005` → 1697152; `TTFS#005` → 1408970; `SCE-C#007` → 1311068; `STI+B#003` → 750556; `OACQW#007` → 1619551; `TPGE+#003` → 1698990; `JMPC#010` → 1302350; `AHPAU#010` → 1661181; `OACQR#005` → 1619551; `QDEU#004` + `QGBR#002` → 1168164

Priority queue: `176` eras / `107` rows. Cumulative: `identity_fact_total` `24,197`;
usable default `22,842 / 25,622` eras (`89.15%`) / `1,033,290,895 / 1,034,332,915` rows
(`99.90%`); corroborated `8,691`; contested `5 / 106`; truly-missing `2,780` eras /
`1,042,020` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated46/`.

## Zero-row priority eras — SPAC units/warrants, preferreds, ETNs (batch 47)

Resolved `46` zero-row eras via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `NSPR+B#002` → InspireMD Series B warrants 1433607
- `MACQW#001` → Priority Technology Holdings warrants 1653558
- `WRLSW#002` → American Virtual Cloud warrants 1704760
- `WYIG#003` + `WYIGW#001/#002` → JM Global Holding 1641398 (now GD Culture Group GDC)
- `JJUB`/`JJTB`/`PGMB`/`JJSB`/`JJPB`/`JJMB`/`JJGB`/`JJEB` → Barclays Bank PLC ETNs 312070
- Repeats: `TPGH=#004` + `TPGH+#001` → 1698991; `ESDIW#001` → 1534708; `GGO-A#001` → 1635193; `SOV-C#006` → 811830; `SGY+#004` → 904080; `SCE-E#008`/`SCE-D#008` → 92103; `RXIIW#008` → 1533040; `OACQW#006`/`OACQU#001/#002` → 1619551; `NMK-C#004` → 71932; `MSDIW#007` → 1551986; `BHACU#001/#002` + `BHACW#005` → 1622175; `STI+A#004` → 750556; `FMCIW#006` → 1697152; `FPP+#005` → 316736; `LCAHU#008` → 1653247; `CNACW#002` → 1651944; `KODK+A#003` → 31235; `KBLMW#003` → 1690080; `TPGE+#002` → 1698990; `JSYNW#003` → 1634447; `HUNTW#002` + `HUNTU#008` → 1679450; `HK+#006` → 1282648; `GSHTW#004` → 1682745; `GPIAU#003` → 1635282; `BCACW#003` → 1697805; `BWL.A#006` → 13573

Priority queue: `130` eras / `107` rows (rows unchanged; zero-row eras cleared).
Cumulative: `identity_fact_total` `24,243`; usable default `22,888 / 25,622` eras
(`89.33%`) / `1,033,290,895 / 1,034,332,915` rows (`99.90%`); corroborated `8,737`;
contested `5 / 106`; truly-missing `2,734` eras / `1,042,020` rows.
Output: `reports/dead-ticker-review/priority-ticker-efts-curated47/`.

## Priority-queue Arconic/Alcoa, Maiden ELKS, SPDR ETF, TCF warrants and related eras (batch 48)

Resolved `22` eras / `74` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `ARNC-#001..#006` + `ARNC##001` (25) → Arconic Inc. 4281 (formerly Alcoa Inc., now Howmet Aerospace HWM)
- `MHNB*#001` (7) → Maiden Holdings North America ELKS 1412100
- `SMD#006` (10) → SPDR S&P 1000 ETF 1064642 (SPDR Series Trust)
- `TCB+#001..#004` (7) → TCF Financial warrants 814184
- `WUSA#003` (3) → WisdomTree U.S. Domestic Economy Fund 1350487 (WisdomTree Trust)
- `XKCP#001` (3) → SPDR Kensho Clean Power ETF 1064642
- `RBNEV#001` (3) → Robin Energy when-issued 2039060 (Toro Corp spin-off)
- `MSCA#007` + `MSCA*#001` (6) → Main Street Capital notes 1396440
- `SZC^##002` + `SZC^##001` (4) → Cushing Renaissance Fund rights 1506488 (now NXG)
- `STSB#001/#002` (6) → iShares Factors US Small Blend Style ETF 1100663 (iShares Trust)

Priority queue: `108` eras / `33` rows. Cumulative: `identity_fact_total` `24,265`;
usable default `22,910 / 25,622` eras (`89.42%`) / `1,033,290,969 / 1,034,332,915` rows
(`99.90%`); corroborated `8,759`; contested `5 / 106`; truly-missing `2,712` eras /
`1,041,946` rows. Output: `reports/dead-ticker-review/priority-ticker-efts-curated48/`.

## Priority-queue Deutsche Bank agriculture ETN and Gabelli Automation ETF (batch 49)

Resolved `2` eras / `11` rows:
- `AGF#004` (11) → Deutsche Bank Agriculture Long ETN, CIK 1159508
- `GAST#002` (0) → Gabelli Automation ETF, CIK 1748425 (Gabelli ETFs Trust)

Priority queue: `106` eras / `22` rows — remaining positive-row eras are
`CLA#003` (13), `CLA*#001` (5), `RTL#001` (4); 104 zero-row eras.
Cumulative: `identity_fact_total` `24,267`; usable default `22,912 / 25,622`
eras (`89.42%`) / `1,033,290,980 / 1,034,332,915` rows (`99.90%`); corroborated
`8,761`; contested `5 / 106`; truly-missing `2,710` eras / `1,041,935` rows.
Output: `reports/dead-ticker-review/priority-ticker-efts-curated49/`.

## Final positive-row priority eras — Capitala Finance and Pacer Retail ETF (batch 50)

Resolved `3` eras / `22` rows:
- `CLA#003` (13) + `CLA*#001` (5) → Capitala Finance Corp., CIK 1571329 (7.125% Notes due 2021, ticker CLA**)
- `RTL#001` (4) → Pacer Benchmark Retail Real Estate SCTR ETF, CIK 1616668 (Pacer Funds Trust)

Priority queue: `103` eras / `0` rows — **no remaining priority trade rows**;
the remaining 103 priority eras all carry zero rows.
Cumulative: `identity_fact_total` `24,270`; usable default `22,915 / 25,622`
eras (`89.43%`) / `1,033,291,002 / 1,034,332,915` rows (`99.90%`); corroborated
`8,764`; contested `5 / 106`; truly-missing `2,707` eras / `1,041,913` rows.
Output: `reports/dead-ticker-review/priority-ticker-efts-curated50/`.

## Current-evidence bucket share-class, when-issued, ETF and ADR-preference eras (batch 51)

Resolved `57` eras / `263` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- Share classes: `MKC.V` → 63754; `GTN.A` → 43196; `AGM.A` → 845877; `BIO.B` → 12208; `HVT.A` → 216085; `MOG.B` → 67887; `TAP.A` → 24545; `WSO.B` → 105016; `MAA-I` → 912595; `VR-A` → 1495320; `MSGS##001` → 1636519; `BIPC##001` → 1788348; `CIG.C` → 1157557
- When-issued: `T$` → 732717; `JNJ$` → 200406; `DHR$` → 313616; `CMI$` → 26172; `DD$` → 1666700
- Notes/ETF/preference: `PPLC` → 922224; `BJK` → 1137360; `KRMA` → 1432353; `SPVU` → 1209466; `PUK-` → 1116578
- `MSGE##001` left open (CIK 1952073 first filing 2022-10-26 is after the 2020-04 era)

Current-evidence bucket: `71` eras / `3,392` rows (was 128 / 3,655).
Cumulative: `identity_fact_total` `24,327`; usable default `22,972 / 25,622` eras
(`89.66%`) / `1,033,291,265 / 1,034,332,915` rows (`99.90%`); corroborated `8,821`;
contested `5 / 106`; priority `103 / 0`; truly-missing `2,650` eras / `1,041,650` rows.
Output: `reports/dead-ticker-review/current-evidence-bucket-curated51/`.

## Remaining meaningful current-evidence bucket eras (batch 52)

Resolved `20` eras / `147` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `SPYB#007` (69) → State Street S&P 500 Laddered 10% Buffer ETF 1064642 (SPDR Series Trust)
- `AI-B#001..#003` (27) → Arlington Asset Investment 7.00% Series B preferred 1209028
- `ZYN#001` (23) → PTL Ltd 2016337
- `FTW#001..#005` (17) → First Trust Taiwan AlphaDEX Fund 1510337
- `HCAC+#001` (7) → Hennessy Capital Acquisition Corp. III 1703038
- `MSGE##001` (2) → Madison Square Garden Entertainment 1795250 (now Sphere Entertainment SPHR)
- `RVI##001` (2) → Retail Value Inc. 1735184
- `IINN#001` (0) → Inspira Technologies Oxy B.H.N. 1837493 (now QTREX Quantum)
- `FGXCU#001` (0) → FG Merger III Corp. 1997389
- When-issued: `ECL$` 31462; `FTV$` 1659166; `LLY$` 59478; `MCK$` 927653; `MMM$` 66740

Current-evidence bucket: `51` eras / `3,245` rows (2,853 rows are IEX synthetic
test symbols `ZXZZT`, `NTEST`, `ZTEST`).
Cumulative: `identity_fact_total` `24,347`; usable default `22,992 / 25,622` eras
(`89.74%`) / `1,033,291,412 / 1,034,332,915` rows (`99.90%`); corroborated `8,841`;
contested `5 / 106`; priority `103 / 0`; truly-missing `2,630` eras / `1,041,503` rows.
Output: `reports/dead-ticker-review/current-evidence-bucket-curated52/`.

## Remaining bucket warrant/preferred eras (batch 53)

Resolved `5` eras / `34` rows via `validated_priority_efts_ticker`
(`sec_submissions_priority_efts_curated`):
- `BTX+#001..#003` (16) → BioTime, Inc. warrants 876343 (now Lineage Cell Therapeutics LCTX)
- `KCAC+#004` (16) → Kensington Capital Acquisition Corp. VI warrants 2102713 (now Nth Cycle Holdings NTH)
- `SHO-E#004` (2) → Sunstone Hotel Investors 6.95% Series E preferred 1295810

Current-evidence bucket: `46` eras / `3,211` rows — 2,853 rows are IEX synthetic test
symbols; remaining real: `CTY` (130; City of London Investment Trust, LSE-only), `AFA*` (23),
`SAN-A` (23; San-A Japan ADR).
Cumulative: `identity_fact_total` `24,352`; usable default `22,997 / 25,622` eras
(`89.75%`) / `1,033,291,446 / 1,034,332,915` rows (`99.90%`); corroborated `8,846`;
contested `5 / 106`; priority `103 / 0`; truly-missing `2,625` eras / `1,041,469` rows.
Output: `reports/dead-ticker-review/current-evidence-bucket-curated53/`.

## Terminal preferred-series eras bound to parent CIKs (batch 54)

Resolved `1,280` eras / `831,157` rows of `preferred_security_terminal_action`
(`ledger_terminal_disposition`, `terminal_parent_security_linked`) via curated
parent-root binding: each `BASE-SERIES` preferred symbol binds to the parent
issuer CIK after verifying the SEC submissions payload's first filing is not
after the era end. The mapping uses current SEC ticker→CIK with era-aware
overrides where the ticker was reused: `BBT`→92230 (BB&T/Truist), `STI`→750556
(SunTrust), `MNR`→67625 (Monmouth), `PRE`→911421 (PartnerRe), `MH`→1412100
(Maiden), `PL`→355429 (Protective Life), `DYN`→1379895 (Dynegy), `NCT`→1175483
(Newcastle/Drive Shack), `CAI`→1388430, `JCAP`→1622353 (Jernigan), `AL`→1487712
(Air Lease/Sumisho), `AHL`→1267395 (Aspen), `IRET`→798359 (Centerspace),
`GPT`→1297587 (Gramercy), `BK`→1390777 (BNY Mellon), `AI`→1209028 (Arlington),
`ALP`→3153 (Alabama Power).

Skipped only `MP-D`/`MP-D*` (10 eras / 37 rows; Mississippi Power 5.25% Series D,
CIK not yet confirmed).
Cumulative: `identity_fact_total` `25,632`; usable default `24,277 / 25,622` eras
(`94.75%`) / `1,034,122,603 / 1,034,332,915` rows (`99.98%`); corroborated `10,126`;
contested `5 / 106`; priority `103 / 0`; current-evidence bucket `46 / 3,211`;
truly-missing `1,345` eras / `210,312` rows.
Output: `reports/dead-ticker-review/terminal-preferred-root-batch54/`.

## Vale Class P preferred and terminal warrant/unit parent-root eras (batch 55)

Resolved `36` eras / `143,468` rows:
- `VALE.P#001` (120,240) → Vale S.A. Class P preferred ADR, CIK 917851
- `35` `warrant_unit_right_terminal_action` eras (23,228 rows) bound to parent root
  CIK via current SEC ticker with suffix stripping (`W`/`U`/`+`/`=`/`*`/`^`/`#`,
  hyphen, dot) plus first-filing check — e.g. `WFC-W`→72971, `LCIDW`→LCID,
  `SOFIW`→SOFI, `CLOVW`→CLOV, `DKNGW` stays open (DraftKings CIK first filing
  after the 2020-era window in this check)

Remaining truly-missing warrant roots are SPAC-era where the current ticker map no
longer carries the old symbol (`SPAQ`, `HCAC`, `IPOD`, `ACII`, `FEAC`, `FRGE`, etc.).
Cumulative: `identity_fact_total` `25,668`; usable default `24,313 / 25,622` eras
(`94.89%`) / `1,034,266,071 / 1,034,332,915` rows (`99.99%`); corroborated `10,162`;
contested `5 / 106`; priority `103 / 0`; current-evidence bucket `46 / 3,211`;
truly-missing `1,309` eras / `66,844` rows.
Output: `reports/dead-ticker-review/terminal-unit-root-batch55/`.

## SPAC-era unit/warrant eras (batch 56)

Resolved `49` eras / `58,017` rows (47 facts; 2 skipped `entity_postdates_era`) via
`sec_submissions_priority_efts_curated`: `SPAQ`→1720990, `HCAC`→1703038,
`FRGE`→1827821, `IPOD`→1818873, `ACII`→1838614, `FEAC`→1801661,
`CLIM`→1835713, `CPSR`→1805087, `CBRG`→1845149, `CAS`→1822309,
`GLBL`→1838615, `FLAG`→1855485, `AMCI`→1843724, `DKNG`→1772757,
`EAGL`→1647088, `NSH`→1816017, `PIPP`→1822835, `TRNY`→1844300,
`FDHA`→1868951, `ITCB`→1276671, `MIMO`→1823882, `ENIA`→912505,
`SHLD`→1310067, `TPGH`→1698991, `ONS`→1810200. Skipped `GIG` (first filing
2020-12-31 after era), `HYACU`, `CHAC`, `CAPNW` (postdated eras).
Cumulative: `identity_fact_total` `25,715`; usable default `24,360 / 25,622` eras
(`95.07%`) / `1,034,323,463 / 1,034,332,915` rows; corroborated `10,209`;
contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`;
truly-missing `1,262` eras / `9,452` rows.
Output: `reports/dead-ticker-review/terminal-spac-warrant-batch56/`.

## 2016-2019 SPAC predecessor warrants/units (batch 57)

Resolved `11` eras / `1,704` rows via `sec_submissions_priority_efts_curated`:
`HCACW`→1642453 (Hennessy II/Daseke), `GIG^`/`GIG+`/`GIG=`→1719489
(GigCapital/Kaleyra), `AMCIU`→1744494 (AMCI/Advent), `SHOTW`→1760903
(Safety Shot/BONK), `HYACU`→1707306 (Haymaker/OneSpaWorld), `MDGN`→1138776
(Medgenics/Aevi Genomic), `QPAC#003`→1620179 (Quinpario 2/Exela).
Cumulative: `identity_fact_total` `25,726`; usable default `24,371 / 25,622` eras
(`95.12%`) / `1,034,325,167 / 1,034,332,915` rows; corroborated `10,220`;
contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`;
truly-missing `1,251` eras / `7,748` rows.
Output: `reports/dead-ticker-review/terminal-spac-warrant-batch57/`.

## Terminal share-class, preferred, and SPAC-root eras (batch 58)

Resolved `22` eras / `297` rows via `sec_submissions_priority_efts_curated`:
`STZ.B#001..#004`→16918 (Constellation Brands Class B), `BALY.T#001`→1747079
(Bally's when-issued), `MP-D#001..#009`→66904 (Mississippi Power Series D),
`PONOW#001`→1855631 (Pono/Aerwins), `OSPRW#001..#003`→1703785 (Osprey/STR Sub),
`CHAC=#001`+`CHAC+#001`→1739174 (Chardan Healthcare/Tessera Defense),
`MHNB#001`+`MHNB#003`→1412100 (Maiden Holdings).
Cumulative: `identity_fact_total` `25,748`; usable default `24,393 / 25,622` eras
(`95.20%`) / `1,034,325,464 / 1,034,332,915` rows; corroborated `10,242`;
contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`;
truly-missing `1,222` eras / `7,451` rows.
Output: `reports/dead-ticker-review/terminal-parent-root-batch58/`.

## Low-materiality artifact eras via symdir + EFTS (batch 59)

Resolved `494` eras / `2,013` rows of `low_materiality_market_data_artifact` using
the nearest cached NasdaqTrader symbol-directory snapshot name, normalized
issuer-name agreement against EFTS full-text ticker hits in primary filings
(8-K/10-K/10-Q/424B3/20-F/6-K/10-K405/425) with custom date windows, and payload
first-filing validation (`sec_submissions_priority_efts_curated`). Examples:
`FNTE`→1683695, `GPIA`→1635282, `HRMN`→1612720, `BDR`→1000683, `HUSA`→1156041,
`CNAC`→1651944, `EQCO`→803649, `OHGI`→225211, `CELGZ`→816284, `LPTN`→1251769,
`AHPA`→1661181, `DRWI`→1178946, `DYNT`→720875, `ENRJ`→8504, `KBSF`→1546383,
`GSHT`→1682745, `PVBC`→1635840, `TIK`→96885, `NTN`→748592, `TCRZ`→1464963,
`CTHR`→1015155.
Cumulative: `identity_fact_total` `26,242`; usable default `24,887 / 25,622` eras
(`97.13%`) / `1,034,327,477 / 1,034,332,915` rows; corroborated `10,736`;
contested `5 / 106`; priority `93 / 0`; current-evidence bucket `46 / 3,211`;
truly-missing `735` eras / `5,438` rows.
Output: `reports/dead-ticker-review/low-materiality-efts-batch59/`.

## Caveats

- EDGAR current ticker matches are leads only.
- Current CIK evidence does not prove that an old `symbol_era_id` belonged to the same issuer.
- Funds, warrants, units, bankruptcies, acquisitions, and ticker reuse need separate treatment.
- Never overwrite an existing manual override without preserving the source rationale.
