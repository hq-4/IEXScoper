# Agent token efficiency and shared harness policy

Recorded 2026-12-24. Status: recommendations documented; no harness enforcement or runtime settings changed by this document.

## Audit findings and limits

The 2026-12-21 08:47 through 2026-12-24 08:47 EST host-log audit recorded 3,147 successful OpenCode Go main-agent-loop calls: 478.5M input tokens (458.3M cached; 20.25M uncached) and 2.92M output tokens. This ticker conversation and linked children accounted for 40.7% of input and 49.8% of output. Auxiliary routing logs are not billed-request counts; these totals are not full provider billing records.

The largest observed avoidable research input was repeated approximately 100,000-character inventory/override reads by multiple ticker subagents. Completed-output failure did not imply zero inference usage: the morning eight-child wave made successful calls before the weekly limit prevented completion.

## Research execution recommendations

1. Parse inventories deterministically before delegation. Hand each worker only assigned era rows, necessary columns, relevant existing overrides and evidence paths. Do not make every child read full queues or override inventories.
2. Run one small pilot before fan-out. Specify a model-call budget, allowed sources, output schema, stop conditions and explicit verified/pending dispositions. Check pilot output and evidence quality before expanding.
3. Cache source documents and evidence by issuer, accession/event and source URL. Reuse evidence across overlapping symbol eras, preserving era boundaries and identity/event distinctions.
4. Batch mechanical lookups, joins, filtering and validation in scripts or execute_code. Return counts, exceptions and short evidence excerpts; retain full data on disk.
5. Prefer targeted search and paginated reads. Return small relevant source excerpts and exact URLs rather than entire filings, inventories or unfiltered logs.
6. Return compact child summaries with artifact paths and verified/pending counts. Aggregate and deduplicate programmatically; parent review remains required before importing overrides.
7. Use project checkpoints/manifests to record completed and pending rows, source paths and blockers. Avoid reconstructing progress from long conversations.
8. After the initial skill load, use relevant linked references rather than repeatedly loading long unrelated skill bodies.
9. Stop new provider-bound work after a confirmed hard allowance or billing error. Preserve partial artifacts and report the blocker; use bounded retries only for genuinely transient errors. Do not automatically enable paid balance or change providers.
10. Select a working web backend instead of repeatedly invoking a known credit-exhausted backend and adding its error envelopes to context.
11. Keep approval safety checks. Review their auxiliary model route rather than disabling safeguards to save tokens.
12. Preserve prompt-cache stability. Do not globally lower compression thresholds or enable per-turn history rewrites solely because cached-input totals look large. Compare uncached cost, cache invalidation and information loss first.

## Model and allowance snapshot (not permanent pricing)

The global delegation route was changed and read back as opencode-go / deepseek-v4.1-flash on 2026-12-24. Go Plus is $40/month; shared paid-model allowance has a five-hour cap of 20%, weekly cap of 50% (Monday 00:00 UTC reset), and billing-cycle monthly reset. Live metadata reported exclusive-model monthly usage equivalents of $200 for Flash and $60 for Pro. These are normalization denominators for one shared allowance, not separate balances.

Flash token prices per million were input $0.15, cached read $0.003, output $0.60; Pro $0.66, $0.022, $1.98. Metadata also reported a weekday 2x price multiplier at 01:00–04:00 and 06:00–10:00 UTC. Consider scheduling nonurgent batches outside those windows; refresh metadata before relying on these prices.

Applying those current prices and multipliers to logged three-day traffic estimated 2.50% of a Plus monthly allowance for Flash and 10.90% for Pro. Identical Pro token quantities at Flash prices would be approximately 0.78%; identical task quality/call counts are not guaranteed. These are counterfactual estimates, not billed usage or historical price verification. Prefer provider-reported opencode.allowance when available.

Known follow-ups: repair the deprecated goal-judge model selection; review auxiliary routes for approvals, vision, titles and compression. A Codex main session does not migrate those routes automatically.

Sources:
- https://opencode.ai/docs/go
- https://opencode.ai/console/go
- https://opencode.ai/inference/go/v1/models
- https://hermes-agent.nousresearch.com/docs/user-guide/configuration/

## Normalize in the Hermes harness, not just this repository

Use two layers:

- Behavioral policy: a short shared harness instruction for bounded tool outputs, deterministic preprocessing, evidence caching, budgeted delegation and checkpoints. Keep ticker-specific evidence rules in this repo and its research skill. A skill alone loads only when relevant; it is not universal enforcement.
- Mechanical enforcement: built-in per-tool output limits and file-backed overflow where available; provider-aware hard-quota stops; scoped worker tools/call budgets; stable provider session headers; model/auxiliary routing and per-run usage telemetry. Verify supported settings in the installed harness before changing them. Missing controls require a tested harness change, not an invented config key.

Pinning a model alone standardizes routing, not token volume. Prompt instructions cannot guarantee hard budgets or output caps. A shared harness policy should apply across chats, cron, Kanban, API-server sessions and delegated workers where supported, without changing unrelated provider choices or weakening approvals.

## Acceptance checks before claiming optimization is implemented

- Compare a fixed pilot cohort before/after with the same evidence acceptance criteria.
- Measure calls, uncached/cached input, output, auxiliary usage where exposed, normalized allowance, verified rows and failed/repeated work.
- Confirm output truncation preserves full file artifacts and sources.
- Confirm quota stops preserve resumable state and do not silently switch to paid balance.
- Confirm runtime model/auxiliary routes rather than only saved defaults.
- Retain importer dry-run, identity/event separation and parent review gates.
