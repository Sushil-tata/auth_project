# auth_retry: authorization retry consolidation

Card authorization logs contain many rows that look like duplicates but are not the same thing. This project
separates them and consolidates repeated declines that belong to one purchase, so approval and
insufficient-funds metrics count purchases, not attempts.

## Method

Four kinds of repetition are handled differently:

1. **Ingestion copies**: the same message stored twice. Detected on card + STAN + RRN + acquirer + amount +
   response + time, and removed.
2. **Lifecycle messages**: reversals, cancellations and advices that share a reference with the original. They
   are not new attempts and are never counted as retries.
3. **Retries**: a new attempt with the same card, canonical merchant, exact amount, currency and channel class
   after a decline. Consecutive retries form one **decline episode**.
4. **Changed retries**: a different amount, card or merchant descriptor for the same purchase. Linked into a
   **purchase journey** through looser, tiered links (L0 to L4).

Three solutions are compared: **A** strict exact-key grouping, **B** hierarchical rules with a state machine
(the reference), and **C** B plus a Fellegi–Sunter match score for the L3 tier only.

**Windows are measured, not assumed.** For each channel class (CP, CNP e-commerce, CNP mail/phone, merchant
initiated) the notebook compares how often the same key repeats after a *decline* with how often it repeats after
an *approval*. The difference (excess repeats) isolates retries from ordinary repeat purchases. The proposed span
is where 95% or 99% of the cumulative excess has arrived.

**Diagnose before building.** Phase 1 decides, from the data, which timestamp orders events correctly, how status
and response codes map to approved / declined / not-a-decision, how the channel is identified, and which merchant
field to match on. Matching logic is only written after those are approved.

**Metric:** episode-adjusted approval rate, EAAR = approved / (approved + decline episodes), alongside the gross
approval rate and NSF metrics.

## Guarantees

- Read-only: the notebook runs only `SELECT`s. It creates no tables and writes no files.
- Aggregates only: `emit()` refuses any result carrying card or account columns.
- No silent drops: every source row ends with a result or an explicit `exclusion_reason`.
- No defaults for business values: every window, cap and threshold is a named parameter
  (`params/research-0.1.yaml`), and a missing one raises an error.

## Status

| Phase | State |
|---|---|
| 1 Diagnostics | Round 1 run; round 2 (R1–R6, lifecycle L3–L6, D7 curves) ready, config-driven |
| 2 Engine | `phase2_engine.py` + `auth_retry/state_machine.py` written and unit-tested; results stay DIAGNOSTIC until windows, clock and holdouts are approved |
| 3 Compare | Not started |

## How to run Phase 1

1. Copy `config/scope.example.json` and fill in the table, scope filter, expected row count and attribution
   month. Save it in your Databricks workspace, not in the repo (`config/*.local.json` is gitignored if you keep a
   local copy). The notebook stops if any value is missing or still a placeholder.
2. Import `notebooks/phase1_diagnostics.py` into Databricks (Databricks source format). Run the parameter cell
   once to create the `SCOPE_CONFIG_PATH` widget, then enter the config's full workspace path (`/Workspace/...`)
   in it. The notebook stops with "scope config not found" if the widget is empty or the file is missing.
3. Run all. The notebook prints the round-1 BUNDLE; D7 then stops at its approval gate by design.
4. Review the BUNDLE (aggregates only) before sharing it.

## How to run Phase 1 round 2

Set `"ROUND": 2` and fill the round-2 keys (see `config/phase2.example.json`) in the same private config.
Run all. The bundle prints at the end and, if `BUNDLE_PATH` is set, is also written to that workspace file
(use it when the notebook output is truncated).

## How to run Phase 2

1. Fill every key in `config/phase2.example.json` in your private config, including `WINDOWS` from the D7 curves,
   `EVENT_TIMEZONE` (the engine sets the Spark session time zone from it) and `REPORT_DATE_COL` (scope date used
   for scope and month attribution).
   There are no defaults; the notebook stops on any missing or placeholder value.
2. Open `notebooks/phase2_engine.py` from the Git folder (it imports `auth_retry` from the repo root), set the
   `CONFIG_PATH` widget, run all.
3. Critical checks: rows preserved, IDs unique, declines = episodes + merged, no approval inside an episode,
   at most one approval per journey, UNKNOWN share within limit. Any failure → BLOCKED, nothing written.
4. KPIs per month x channel include the strict `eaar` and `eaar_inclusive` (also merges L3-tagged pairs:
   MIT without a resubmission indicator, CNP across dates with an unvalidated clock), with their gap in
   `eaar_band_pp`. Match keys above `OVERSIZED_KEY_ROWS` are link-blocked (`oversized_key`) and their row and
   decline shares reported. `match_key` uses HMAC-SHA256 when `KEY_HASH_SECRET_SCOPE` / `KEY_HASH_SECRET_KEY` name a
   Databricks secret; otherwise an unkeyed SHA-256 with a logged warning.
5. Status is CERTIFIED only when the clock is validated, holdouts resolved and all checks pass; otherwise
   DIAGNOSTIC. Tables are written only when `WRITE_ENABLED` is true (Delta, replaceWhere on `run_id`).

Unit tests for the state machine and config checks: `python -m pytest tests`. Raw `CARD_NUMBER` and
`ACCOUNT_NUMBER` are never written (plus any `SENSITIVE_COLUMNS` named in the config).

## Monthly production run

`notebooks/monthly_run.py` runs the frozen method with no manual edits. Schedule it as a job on the **10th of each
month** with one parameter, `TEMPLATE_CONFIG_PATH` (the frozen certification config, outside the Git folder).

* It picks the previous complete month and the latest snapshot, checks the snapshot holds the month plus 8 days of
  follow-up and exists in every table the scope filter reads, writes the month's config (reports only the month;
  loads 15 days before and 8 after), recounts `EXPECTED_ROWS`, runs the engine and checks status and completion.
* Backfill: `MONTHS` = `2025-09..2025-12` or a list. Reruns are safe (same `run_id`, rows replaced).
* `monthly/monthly_history.csv` keeps one line of headline figures per month.
* The job fails (and emails, if notifications are on) when a check fails or the status is not CERTIFIED;
  `REQUIRE_CERTIFIED = no` for trial runs.

## Interrupted runs

`auth_run_log.completed` is false until every output table is written. A run with `completed = false` was
interrupted: do not use its rows. Rerun the same config: the same `run_id` replaces that run's rows. If the source
table changed in between (new `run_id`), delete the old run's rows with `DELETE FROM <table> WHERE run_id = '<old>'`.

## Metrics (plain names, as in every HEADLINE table)

| Name | Meaning |
|---|---|
| `gross_approval_rate` | approvals / (approvals + every decline) |
| `decision_rate_strict` | approvals / (approvals + decline episodes): retries collapsed, strict rules (headline) |
| `decision_rate_scenario` | same, also merging tagged recurring and cross-date pairs: a scenario, not a validated upper bound |
| `purchase_first_try_rate` | purchase journeys approved at the first attempt / all journeys |
| `purchase_eventual_strict` / `_scenario` | journeys eventually approved / journeys with full follow-up |
| `nsf_same_card_recovery_7d_strict` / `_scenario` | NSF-first journeys later approved on the same card within the horizon. Same-card authorization recovery only, not customer-level recovery or repayment capacity |
| `retry_share_of_declines_strict` / `_scenario` | 1 - decline episodes / declines |

Each Phase 2 run also lists merchant categories where identical approved purchases often repeat within the gap
limit (`MERCHANT_DIAGNOSTIC_TOP60`, flag `REVIEW`): merged declines there may be separate purchases.

## Phase 3: sensitivity, out-of-time and spot-check

* `notebooks/phase3_sensitivity.py` runs the engine once per variant (one-at-a-time window changes and an
  out-of-time period) and writes `sensitivity/sensitivity_summary.txt` next to the base config. Run it as a job;
  widgets: `BASE_CONFIG_PATH`, `RUN_SET` (`windows`, `oot`, `all` or variant names), `OOT_START`, `OOT_END`,
  `MAX_PARALLEL`, `TIMEOUT_MIN`. Finished runs are reused on a restart.
* Spot-check: set `SPOTCHECK_PATH` in the config (outside the Git folder) and run the engine once. The CSV holds a
  stratified sample of linked, scenario-linked, near-boundary and near-miss pairs with a reviewer column.
  Internal only.

## Files

- `notebooks/phase1_diagnostics.py`: Phase 1 diagnostics D0–D7
- `params/research-0.1.yaml`: parameter skeleton, all null until decided; research grids are illustrative
- `config/scope.example.json`: template for the local scope config (round 1)
- `config/phase2.example.json`: template for round 2 and Phase 2 (placeholders only)
- `notebooks/phase2_engine.py`: Phase 2 consolidation engine and KPIs
- `auth_retry/state_machine.py`: per-key linking state machine (pure Python)
- `auth_retry/config.py`: config validation, run identity, lossless-decimal and output-column guards
- `notebooks/phase3_sensitivity.py`: sensitivity and out-of-time driver
- `notebooks/monthly_run.py`: monthly production run (scheduled job)
- `auth_retry/reporting.py`: headline metrics, sensitivity variants, out-of-time scope
- `tests/`: state-machine scenarios, config checks, reporting
- `tests/test_review_fixes.py`, `tests/test_review2.py`: tests for the review fixes
