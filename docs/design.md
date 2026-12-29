# Clickstream Lakehouse - Design Doc

Status: draft (phase 0)
Owner: Yash

## 1. Problem and goals

An e-commerce app emits behavioural events (view, cart, purchase, plus app
events). Product teams make decisions from metrics built on them: sessions,
conversion, retention, revenue and A/B results. In practice those metrics
are broken more often by the data than by the product: late events,
duplicates, malformed records and schema changes in app releases. A number
that moved is not useful unless someone can say whether it moved because
users changed or because the pipeline did.

The question this project answers: "Can we trust this number, and if it
moved, why?"

Goals:
- Turn raw events into product metrics with written, testable definitions
  (section 4).
- Handle late data, duplicates, malformed records, schema drift, reruns and
  backfills without silent data loss (sections 5 and 6).
- Detect metric anomalies and label each one "likely data issue" or "likely
  real business change", with the evidence and the slice that explains it.
- Analyse A/B experiments and refuse to report results that fail a Sample
  Ratio Mismatch check.
- Prove all of the above with injected failures of known type and size, and
  report only measured results.

Non-goals:
- Real-time metrics. Streams run as scheduled incremental batches
  (`Trigger.AvailableNow`), a constraint of the serverless environment.
- Net revenue, refunds or multiple currencies; the source cannot support
  them (section 4.4).
- Machine-learning anomaly detection. A simple, explainable baseline comes
  first.
- Identity resolution across devices or anonymous users. `user_id` is taken
  as given.

## 2. Users and use cases

| User | Question | Served by |
|---|---|---|
| Product manager | How are conversion, revenue and retention trending, by app version, platform and category? | Gold tables and the dashboard. |
| Product manager | Conversion dropped yesterday. Is it real, and where? | Metric incidents with triage label and slice drill-down. |
| Experiment owner | Did the treatment work, and can I trust the result? | Experiment results with lift, CIs, p-value, SRM status and provisional or final status. |
| Data engineer on call | Is the pipeline healthy and on time? What broke? | `run_log`, `dq_results`, freshness check, alerts. |
| Data engineer on call | Late data or a bug fix changed history. How do I repair it? | Idempotent reruns and the parameterised backfill job. |

## 3. Source data and event contract

### 3.1 Source

- Kaggle "eCommerce behavior data from multi category store". Columns:
  `event_time`, `event_type` (view, cart, purchase), `product_id`,
  `category_id`, `category_code`, `brand`, `price`, `user_id`,
  `user_session`.
- The full dataset is far larger than the Free Edition budget. It is
  downloaded on the laptop and sampled there to thousands to low millions of
  rows, then uploaded to a Unity Catalog volume. The sampling method is
  decided in phase 2; it must sample whole users, not single events, or
  sessions, funnels and retention fall apart.
- Known properties that shaped the definitions: purchases without a cart
  event (section 4.2), frequent nulls in `brand` and `category_code`
  (section 6.1), no order id, quantity or refunds (section 4.4), a hard start
  date (section 4.3).

### 3.2 Enrichment by the replay generator

The generator replays the sample in `event_time` order as micro-batch JSON
files in the landing volume and adds:

| Field | Meaning |
|---|---|
| `event_id` | Unique id per event; the deduplication key (section 6.2). |
| `received_ts` | When the pipeline received the event; stands in for the collection endpoint (section 5). |
| `app_version` | App release that sent the event; selects the contract (section 6.3). |
| `device_os` | Platform, for example android, ios, web. |
| `experiment_id`, `experiment_variant` | Assignment, null when the user is not in an experiment (section 4.5). |

It also injects failures, each controlled by config and logged with its
type, size and affected rows, so detection can be scored against the truth:
late events, exact duplicates, malformed records, schema drift, a real
conversion drop in one slice, a treatment effect and a broken split.

### 3.3 Event contract (silver schema)

| Field | Type | Required | Notes |
|---|---|---|---|
| `event_id` | string | yes | |
| `event_time` | timestamp (UTC) | yes | Attribution time (section 5). |
| `event_date` | date | derived | UTC date of `event_time`. |
| `received_ts` | timestamp (UTC) | yes | |
| `event_type` | string | yes | Allowed set defined per contract version. |
| `user_id` | long | yes | |
| `user_session` | string | no | Source session id, used only for the agreement check. |
| `product_id` | long | for view, cart, purchase | |
| `category_id` | long | no | |
| `category_code` | string | no | Warn rule when null. |
| `brand` | string | no | Warn rule when null. |
| `price` | double | on purchase | Must not be negative (section 6.1). |
| `app_version` | string | no | Missing or unknown version uses the latest contract. |
| `device_os` | string | no | |
| `experiment_id` | string | no | |
| `experiment_variant` | string | no | |
| `_payload_hash` | string | derived | For conflicting-duplicate detection (section 6.2). |
| `_ingest_ts`, `_source_file`, `_batch_id` | | derived | Ingestion metadata from bronze. |

Contract versions:
- 1.x: the fields above.
- 2.x: the schema-drift scenario, for example `price` renamed to
  `item_price` plus a new field. The exact drift is designed in phase 2 and
  mapped in `contracts.py` (section 6.3).

## 4. Metric definitions

### 4.1 Session

A session is a run of events from one user with no gap longer than the
inactivity threshold between consecutive events.

Definition:
- Partition events by `user_id`, order by `event_time` (UTC). Ties on
  `event_time` are broken by `event_id` so ordering is deterministic.
- A new session starts on a user's first event, and on any event whose gap
  to the previous event of the same user is greater than
  `session_gap_minutes`.
- `session_gap_minutes` is config, default 30 (the common industry default,
  used by tools such as Google Analytics and Amplitude).
- `session_id` is a deterministic hash of `user_id` and the session start
  timestamp, so a rerun over the same input produces the same ids.
- `session_date` is the UTC date of the session's first event. A session that
  crosses midnight counts entirely toward the day it started.

Inputs and exclusions:
- Sessionization runs on silver events only: duplicates are already removed
  and invalid rows (for example null `user_id`) are already quarantined.
  Invalid events therefore never create or extend a session.
- There is no maximum session length. Unusually long sessions are a data
  quality signal, not something the definition silently splits (section
  6.4).

Why derive sessions instead of using the source `user_session` column:
- The source column is generated by logic we cannot see or test. If the app
  changes how it assigns sessions, every downstream metric moves with no
  change in user behaviour.
- A derived definition is deterministic, unit-testable, and its threshold is
  an explicit, documented choice.

Agreement check against the source column:
- We keep the source `user_session` and compute a daily
  `session_agreement_rate`: the share of derived sessions whose events all
  carry a single source `user_session` value.
- This is not a metric for product users. It is a data-health signal: a
  sudden drop means something changed upstream (app release, tracking bug)
  and feeds the incident detector's triage.

Late data:
- Adding an event can only shrink gaps, never widen them. So a late event
  can extend a session or merge two sessions, but never split one. A split
  only happens if an event is removed (for example a duplicate deleted on
  rerun).
- Effect of a late event on `session_id`, by where its `event_time` lands:
  - inside a session or after its last event: session extends, id unchanged
  - before a session's first event (within the gap threshold): the start
    time moves earlier, so the id changes
  - inside a gap, bridging two sessions: they merge, the earlier session
    keeps its id and the later session's id disappears
- Sessions are therefore recomputed for every event date inside the gold
  lookback window (see section 5), not appended once. Consumers must join on
  the recomputed table, not cache ids.

Edge cases the unit tests must cover:
- Gap exactly equal to the threshold (same session) vs one second over
  (new session).
- Session crossing midnight UTC (counts toward the start date).
- Two events with identical `event_time` for the same user.
- A late event that fills a gap and merges two sessions.
- A late event earlier than a session's first event (start and id change).
- A user with a single event (a one-event session).

### 4.2 Funnel and conversion

Grain: one row per session (section 4.1), attributed to `session_date`.
Only `view`, `cart` and `purchase` events take part; other app events are
ignored by the funnel.

Step flags per session (presence, not order):
- `has_view`: at least one `view` event.
- `has_cart`: `has_view` and at least one `cart` event.
- `has_purchase`: `has_view` and at least one `purchase` event. A cart is
  not required (see below).

Daily metrics:
- `view_sessions` = count of sessions with `has_view`.
- `cart_rate` = sessions with `has_cart` / `view_sessions`.
- `conversion_rate` = sessions with `has_purchase` / `view_sessions`.
  This is the headline metric the incident detector monitors.

Why presence and not strict order:
- Events inside a session can arrive with near-identical timestamps or
  slightly out of order (client clocks, batching). A strict order rule would
  turn timing noise into fake funnel drop-off.

Why purchase does not require a cart:
- The source data contains purchasing sessions with no cart event (a
  buy-now flow or a tracking gap). Requiring a cart would silently remove
  real purchases from conversion. As a result the purchase step is not
  strictly a subset of the cart step, and the funnel chart must not imply it
  is.

Health signals (data health, not product metrics):
- `purchase_without_cart_rate` = purchasing sessions with no cart event /
  purchasing sessions.
- `purchase_without_view_count` = sessions with a purchase but no view. These
  are excluded from conversion (no denominator) but counted.
- A sudden change in either one, especially within a single `app_version`,
  points to a tracking change rather than a change in user behaviour.

Slicing:
- `app_version` and `device_os` are taken from the session's first event.
  A mid-session app upgrade is rare and is accepted as noise.
- Category slices use a session x category grain: a session counts in
  category C's funnel if it viewed a product in C, and its cart or purchase
  flags only count events in C. A session that browses several categories
  appears in each, so category slices do not sum to the total.

### 4.3 Retention (D1, D7)

Cohort:
- A user's `cohort_date` is the UTC `event_date` of their first valid event
  of any type (first seen). Purchase-based retention is a possible later
  addition, not part of this definition.

Retention:
- A user is active on a day if they have at least one valid silver event
  with that `event_date`.
- `dN_retention(cohort_date)` = users in the cohort active on exactly
  `cohort_date + N` / cohort size, for N in (1, 7). Exact day, not "within N
  days"; the two are different metrics and are often confused.

Left censoring (users who existed before our data starts):
- The source data has a hard start date. A long-time customer whose first
  event in our data is on that date looks like a new user, which inflates
  early-cohort retention.
- Mitigation: cohorts in the first `retention_warmup_days` (config, default
  7) of the dataset are not reported. This reduces the bias; it does not
  remove it, and the README must say so.

Right censoring (outcomes not yet observable):
- If `cohort_date + N` is later than the latest event date in the data,
  `dN_retention` is stored as null, never 0. A 0 would look like a retention
  collapse on every recent cohort and trigger false incidents.
- `dN_retention` for cohort D is final once the run for
  D + N + `lookback_days` has completed.

Recompute window:
- An event on date E can change cohort E (membership), cohort E - 1 (D1)
  and cohort E - 7 (D7). Each run reprocesses event dates in the lookback
  window, so it must recompute cohorts from
  `run_date - lookback_days - 7` to `run_date`.
- General rule used throughout this design: a metric's recompute window is
  the late-data lookback plus the longest time span the metric looks across.

Edge cases the unit tests must cover:
- User active on day 1 and day 7 (counts in both).
- User active on day 2 to 6 only (counts in neither).
- Cohort whose day 7 is in the future (null, not 0).
- Late event that is a cohort's day-7 return, arriving inside the window.

### 4.4 Revenue

Source constraints:
- The source data has no order id, no quantity and no refunds. Each
  `purchase` event is one unit of one product at its `price`.
- Currency is not stated in the source; it is assumed to be USD.

Definitions:
- `revenue` = sum of `price` over deduplicated silver `purchase` events,
  attributed by `event_date`. Rows with null or negative `price` are
  quarantined in silver and never counted.
- This is gross revenue. Net revenue (refunds, cancellations) is out of scope
  because the source cannot support it.
- `revenue_per_view_session` = `revenue` / `view_sessions` (section 4.2).

Why the incident detector watches ratios as well as volumes:
- Volume metrics (`view_sessions`, `revenue`) move with traffic. Ratio
  metrics (`conversion_rate`, `revenue_per_view_session`) move with user
  behaviour. Each catches failures the other misses:

  | Day | View sessions | Revenue | Revenue per view session | Cause |
  |---|---|---|---|---|
  | Normal weekday | 10,000 | 30,000 | 3.00 | none |
  | Quiet Sunday | 6,000 | 18,000 | 3.00 | normal weekly pattern |
  | Checkout bug | 10,000 | 21,000 | 2.10 | users cannot buy |
  | Traffic loss | 5,000 | 15,000 | 3.00 | campaign ended or tracking lost |

  (Illustrative numbers, not measured.)
- Revenue decomposes into factors, which triage uses to say which part
  moved:

  `revenue = view_sessions x conversion_rate x revenue_per_purchasing_session`

  - `view_sessions` moved: traffic, outage or lost tracking.
  - `conversion_rate` moved: checkout, UX or an experiment.
  - `revenue_per_purchasing_session` moved: pricing or product mix.
- Weekly patterns are also handled by the anomaly baseline (same-weekday
  comparison, section 8); the ratio is not the only defence.

### 4.5 Experiment metrics

Experiment config (in config, not code), one entry per experiment:
- `experiment_id`, `start_date`, planned `end_date`, variants with their
  planned split (for example control 50, treatment 50), the primary metric
  and the secondary metrics.

Assignment:
- The randomization unit is the user. A user's variant is a deterministic
  hash of (`experiment_id`, `user_id`) mod 100, mapped onto the split
  buckets. The same user always gets the same variant and a rerun
  reproduces it. Including `experiment_id` in the hash keeps assignments in
  different experiments independent of each other.
- In this project the generator performs the assignment and stamps
  `experiment_variant` on each event. It stands in for the app's assignment
  service.
- Without an injected effect, assignment is random with respect to
  behaviour, so the experiment is an A/A test. Over many A/A runs about 5%
  should come out significant at alpha 0.05; a higher rate means the
  statistics are wrong.

Exposure:
- A user is exposed at their first valid silver event that carries a
  non-null `experiment_variant` and has `event_time` inside
  [`start_date`, `end_date`].
- Only that user's events from the exposure time to the end of `end_date`
  count. Events before exposure cannot have been caused by the treatment and
  would only dilute the effect.
- A user whose events carry more than one variant is excluded from the
  analysis and counted. `multi_variant_user_rate` = such users / exposed
  users is a data-health signal: a rise means assignment or tracking broke.

Unit of analysis:
- One row per user per experiment, matching the randomization unit.
- Why not sessions: sessions of the same user are correlated (a heavy buyer
  contributes many). Tests that treat them as independent underestimate the
  variance and produce false positives.

Metrics per user, over the exposure window:
- `converted`: 1 if the user has at least one `purchase` event, else 0.
- `revenue`: sum of `price` over the user's `purchase` events, 0 if none.
  Users with zero revenue are kept; dropping them turns the metric into
  revenue per buyer, a different metric.

Metrics per variant:
- `users` = analysed users, `conversion` = mean of `converted`,
  `revenue_per_user` = mean of `revenue`.
- The primary metric (default `conversion`) decides the result. Secondary
  metrics (default `revenue_per_user`) are supporting evidence only:
  testing many metrics makes one look significant by chance.

Statistics (treatment t against control c, two-sided, `alpha` config,
default 0.05):
- Computed from per-variant aggregates n, sum(x) and sum(x^2), produced by
  one Spark aggregation. No raw rows are collected and nothing is cached.
  mean = sum / n; sample variance s^2 = (sum(x^2) - n * mean^2) / (n - 1).
- Absolute difference d = mean_t - mean_c, with standard error
  SE = sqrt(s_t^2 / n_t + s_c^2 / n_c) and 95% CI d +/- 1.96 * SE.
- p-value: for `conversion`, the two-proportion z-test (pooled proportion
  for the standard error under the null hypothesis); for `revenue_per_user`,
  Welch's t-test (unequal variances). Revenue is heavy-tailed, but with
  thousands of users per variant the sample means are close to normal.
- Relative lift r = mean_t / mean_c - 1. Its CI uses the delta method,
  because the denominator is itself an estimate:
  Var(r) ~= var_t / mean_c^2 + mean_t^2 * var_c / mean_c^4,
  where var_v = s_v^2 / n_v. CI is r +/- 1.96 * sqrt(Var(r)). If mean_c is
  0, relative lift and its CI are null.

Sample Ratio Mismatch (SRM) check:
- Chi-square goodness-of-fit test of analysed users per variant against the
  planned split, with (number of variants - 1) degrees of freedom.
- Flagged when p < `srm_p_threshold` (config, default 0.001). The strict
  threshold matters because the check runs every day for every experiment;
  at 0.05 it would raise false alarms routinely, while real assignment bugs
  give far smaller p-values.
- When flagged, the result is not reported: difference, lift, CIs and
  p-values are null and only the counts are shown, so the cause can be
  investigated. A skewed split means the groups differ for some reason
  other than the treatment, and every lift number is biased in an unknown
  direction.
- The check runs on analysed users (after excluding multi-variant users),
  so an exclusion that hits one variant harder also triggers it.

Result status (per experiment, metric and run date), first match wins:
- `invalid_srm`: the SRM check failed.
- `provisional`: the run date is before `end_date + lookback_days`. Numbers
  are shown, without a verdict.
- `final_significant` / `final_not_significant`: the experiment has ended
  and its last dates are final (section 5).
- Why no verdict before the end: checking a fixed-horizon test daily and
  stopping at the first p < 0.05 pushes the false positive rate well above
  5% (the peeking problem).

Recompute window:
- Each run recomputes the whole experiment, event dates
  [`start_date`, min(`run_date`, `end_date`)]. By the general rule the span
  is the entire experiment, since one late event can change a user's
  exposure time, conversion or revenue. At our data size this is cheap.

What this requires from the generator (phase 2):
- Deterministic hash-based assignment, as above.
- An injectable treatment effect of known size, so the measured lift can be
  checked against the truth.
- An injectable broken split (for example dropping part of one variant's
  users), which must produce `invalid_srm`.

Edge cases the unit tests must cover:
- User with no purchase (`converted` 0, `revenue` 0, still counted).
- Purchase before the user's exposure (not counted).
- User with events in two variants (excluded and counted).
- Control mean of 0 (relative lift null, no division error).
- Split matching the plan (SRM passes) and a skewed split (SRM fails).
- Run date before the end of the experiment (`provisional`).

## 5. Time semantics

Timestamps:
- `event_time`: when the event happened on the client.
- `received_ts`: when the pipeline received it (set by the generator, which
  stands in for the collection endpoint).
- All timestamps are stored and compared in UTC. `event_date` is the UTC date
  of `event_time`. Local-time reporting, if ever needed, is a presentation
  concern and not part of the tables.

Attribution:
- Every metric is attributed by `event_time`, never by `received_ts`.
  Attributing by arrival would move a Monday purchase that arrives on
  Wednesday into Wednesday's revenue, creating a fake drop and a fake spike.
- Session metrics are attributed by `session_date` (section 4.1).

Lookback window:
- Each gold run recomputes all event dates in
  `[run_date - lookback_days, run_date]` and overwrites exactly those dates
  (Delta `replaceWhere` on `event_date`). Rerunning the same window with the
  same input gives the same tables.
- `lookback_days` is config, default 3.
- Finality promise: metrics for date D are final once the run for
  D + `lookback_days` has completed. Dashboards should mark dates inside the
  window as provisional.
- Session buffer: to sessionize correctly at the window's start, the run
  reads one extra day of events before the window. Sessions whose
  `session_date` falls before the window are used only to assign events
  correctly and are not rewritten.

Lateness:
- `lateness = received_ts - event_time`. It depends only on the event, not
  on when a job ran, so it is the same on every rerun.
- An event is `beyond_lookback` when
  `date(received_ts) - event_date > lookback_days`. Such events are never
  dropped: they are kept in bronze and silver, but the regular gold run will
  not pick them up.
- Daily data-health signals for the incident detector: late-event rate
  (lateness over 1 hour) and beyond-lookback count. A rising late rate points
  to an upstream delivery problem, not a business change.
- Repair path: the parameterised backfill job (phase 6) recomputes any given
  date range on demand.

How this fails and how we detect it:
- Pipeline outage longer than the window: events received during the outage
  are on time by the definition above, but their dates have left the window
  by the time a run happens. Detected by the freshness check (section 7);
  fixed by a backfill over the outage dates.
- Client clock skew (`event_time` in the future relative to `received_ts`):
  accepted up to a small tolerance, quarantined beyond it (section 6.4).

## 6. Data quality and failure handling

Principle: bronze keeps everything, silver accepts only rows that satisfy
the contract, and nothing disappears without being counted. Every bronze
row ends in exactly one of three places: silver, quarantine, or the
duplicate count.

### 6.1 Validation and quarantine

Rules run per row after parsing and contract mapping (6.3). Each rule has a
severity.

Reject rules (the row goes to quarantine):

| Reason code | Condition |
|---|---|
| `malformed_json` | The record cannot be parsed. |
| `missing_event_id` | `event_id` is null or empty. |
| `missing_user_id` | `user_id` is null. |
| `invalid_event_time` | `event_time` is null or cannot be parsed. |
| `future_event_time` | `event_time` > `received_ts` + `clock_skew_tolerance_minutes` (6.4). |
| `unknown_event_type` | `event_type` is not in the contract's allowed set. |
| `invalid_price` | `price` is negative, or null on a `purchase`. |
| `contract_violation` | A required field is missing after version mapping. |

Warn rules (the row goes to silver and is counted in `dq_results`):
- `missing_brand`, `missing_category_code`. These are common in the source
  data and do not affect any metric; quarantining them would discard a large
  share of valid events.

Quarantine table `clickstream_silver.events_quarantine`:
- Keeps the raw record, the fields that could be parsed, a `reasons` array,
  and the ingestion metadata (`_source_file`, `_batch_id`, `_ingest_ts`).
- `reasons` holds every failed rule, not only the first, so fixing one rule
  does not hide another problem in the same row.
- Writes replace the rows of the batch being processed (`replaceWhere` on
  `_batch_id`), so reprocessing a batch does not duplicate quarantine rows.

Recovery:
- Bronze, not quarantine, is the source of truth. If a rule was wrong, fix
  it and rerun silver for the affected dates from bronze (backfill job,
  phase 6). Quarantine rows are never edited by hand.

How this fails and how we detect it:
- A rule is too strict, for example a new valid `event_type` ships in an app
  release. The quarantine rate jumps, usually within one `app_version`.
  Detected by the quarantine-rate checks (6.5) and the incident detector's
  triage; repaired by fixing the contract and rerunning silver.

### 6.2 Deduplication

Key: `event_id`. A duplicate can arrive in the same file, the next batch or
days later, so deduplication has two stages.

Stage 1, within the batch:
- Keep one row per `event_id`: the earliest `received_ts` (first arrival),
  then the smallest `_source_file`, then the smallest payload hash. The
  ordering is total, so a rerun keeps the same copy.

Stage 2, across batches:
- `MERGE` the batch into silver events on `event_id`, insert only when not
  matched. An existing row is never updated, so first arrival wins and
  rerunning a batch inserts nothing new.
- The merge target is restricted to the `event_date` values present in the
  batch. A true duplicate has the same `event_time`, so it has the same
  `event_date`; the restriction is correct and avoids scanning the whole
  table. Silver events are partitioned or clustered by `event_date` for this
  reason.

Conflicting duplicates:
- Same `event_id`, different payload. This is not a retry but an upstream
  bug. Silver stores `_payload_hash` (hash of the business fields) so the job
  can count matched rows whose hash differs (`conflicting_duplicate_count`,
  a health signal). The first copy is kept.
- Limitation: if a conflicting duplicate has a different `event_date`, the
  date-restricted merge cannot see the existing row and would insert a
  second row with the same `event_id`. The `event_id` uniqueness check over
  the whole silver table (6.5) catches this. At our data size the check is
  cheap.

Counted per batch: `duplicates_within_batch`, `duplicates_across_batches`,
`conflicting_duplicate_count`.

### 6.3 Schema drift and contracts

Bronze is flexible:
- Bronze keeps each record's raw text and Auto Loader's `_rescued_data`
  column, so no input ever fails ingestion, including unparseable records.
  The exact Auto Loader schema mode is decided in phase 3.

Silver is strict:
- `contracts.py` defines, per `app_version` range, a field rename map (for
  example 2.x `item_price` to `price`), the required fields and the allowed
  event types.
- Silver parses the record, applies the mapping for the row's
  `app_version`, then casts to one fixed silver schema.
- An unknown `app_version` uses the latest contract and is logged as a drift
  event.
- An unknown extra field does not block the row. It is logged to
  `clickstream_ops.schema_drift_events` (`app_version`, field name, first
  seen, row count), a health signal for triage.
- A required field still missing after mapping quarantines the row with
  `contract_violation`.
- The silver schema changes only through a reviewed change to
  `contracts.py`, never automatically.

How this fails and how we detect it:
- A release renames a field that is not in the map. Rows from that version
  fail `contract_violation`, the quarantine rate jumps within one
  `app_version`, and drift events appear for the new field name. Triage
  labels the incident "likely data issue". Repaired by adding the mapping
  and rerunning silver for the affected dates.

### 6.4 Clock skew and long sessions

Clock skew:
- An `event_time` up to `clock_skew_tolerance_minutes` (config, default 5)
  after `received_ts` is accepted as is; small skew is normal on phones.
- Beyond the tolerance the row is quarantined with `future_event_time`.
  Clamping it to `received_ts` would invent a timestamp and could move the
  event to another day.

Long sessions:
- Sessions are never split or dropped for length. Sessions longer than
  `long_session_hours` (config, default 12) are counted as
  `long_session_count`, a health signal; they usually mean bots or a stuck
  tracker. Changing the session definition to hide them would hide the
  problem.

### 6.5 Data quality checks

Every check writes a row to `clickstream_ops.dq_results`: `run_id`,
`check_name`, scope (batch or date), observed value, threshold, severity,
status (pass, warn, fail), check time.

Fail checks (the job fails and downstream gold tasks do not run):
- `row_conservation`: bronze rows in the batch = silver inserted +
  quarantined + duplicates within batch + duplicates across batches. Exact
  equality, no tolerance. If it does not hold, the pipeline lost or created
  rows in its own code and every downstream number is suspect.
- `event_id_unique`: no `event_id` appears twice in silver events.
- `quarantine_rate` above `quarantine_fail_rate` (config, default 0.20):
  usually a broken contract or a bad release.

Warn checks (the job continues; the signal is recorded for the incident
detector):
- `quarantine_rate` above `quarantine_warn_rate` (config, default 0.02).
- Duplicate rate, late-event rate, beyond-lookback count, schema drift
  events, conflicting duplicates, long sessions, warn-level nulls,
  `multi_variant_user_rate`, `session_agreement_rate`.

Notes:
- The default thresholds are starting points, to be tuned once the
  generator's real rates are measured.
- Warn checks use fixed thresholds. The incident detector (section 8)
  compares the same signals against a baseline instead, so a gradual change
  that never crosses a fixed threshold can still be flagged.
- Checks run after the silver write in the same task. Because every step is
  idempotent, the fix after a failure is to correct the cause and rerun; no
  manual clean-up of silver is needed.

## 7. Freshness and reliability targets

Schedule:
- The pipeline runs as one scheduled job every `schedule_interval_hours`
  (bundle variable, default 6), within Free Edition compute limits. Manual
  runs are used for development and demos.

Freshness, two separate signals:
- Ingestion lag = now - max(`_ingest_ts`) in silver. It measures whether the
  pipeline is running, independent of event dates.
- Processing lag = latest `event_date` in silver - latest `event_date` in
  gold. It measures whether gold kept up with silver.
- Target: ingestion lag below 2 x `schedule_interval_hours`, so one missed
  run is tolerated and two are not. Processing lag of 0 days after a
  successful run. These are targets, not measured results.
- Both are checked at the end of each run and written to `dq_results`;
  breaching the ingestion target sends an alert. This is also how an outage
  longer than the lookback window is detected (section 5).

Reliability:
- Idempotency: every task can be rerun for the same input and gives the same
  tables (MERGE on `event_id`, `replaceWhere` on dates or batches,
  deterministic ids). This is what makes retries and backfills safe.
- Retries: each job task retries a small number of times on failure (bundle
  config). Retries are safe only because of idempotency.
- A failed fail-level DQ check stops downstream tasks (section 6.5).
- Every task writes a row to `clickstream_ops.run_log` (job, task,
  `run_id`, start, end, status, rows in, rows out).
- Any task failure sends an alert.
- Landing files and bronze are never deleted by the pipeline, so any date
  can be rebuilt from bronze.

Recovery runbook:
- Transient failure: rerun the job.
- Wrong rule or contract: fix it, then run the backfill job for the affected
  dates (silver from bronze, then gold).
- Outage longer than the lookback window: run the backfill job for the
  outage dates.

## 8. Architecture

### 8.1 Data flow

```
laptop: Kaggle file -> sample -> upload
                                   |
                                   v
UC volume (clickstream_raw)     replay generator (enrich + inject failures)
                                   |
                                   v
                         landing volume (micro-batch JSON)
                                   |
                     Auto Loader, Trigger.AvailableNow
                                   v
bronze   clickstream_bronze.events_raw      (everything + ingestion metadata)
                                   |
                     parse, contract, validate, dedup
                                   v
silver   clickstream_silver.events          clickstream_silver.events_quarantine
                                   |
                     lookback-window recompute
                                   v
gold     sessions, daily_funnel, retention_cohorts, daily_metrics,
         experiment_results
                                   |
                                   v
ops      run_log, dq_results, schema_drift_events, data_health_daily,
         metric_incidents  ->  alerts (Telegram or email webhook)
                                   |
                                   v
         AI/BI dashboard: metrics, incidents, experiments
```

Checkpoints live in the `clickstream_raw.checkpoints` volume. Catalog name
and paths are bundle variables.

### 8.2 Job DAG

```
bronze -> silver -> dq_checks -> sessions -> daily_funnel ----+
                                    |-----> retention ---------+--> data_health -> incidents -> alerts
                                    +-----> experiments -------+
```

- One job defined in an Asset Bundle, with dev and prod targets.
- At most three tasks run in parallel (funnel, retention, experiments),
  inside the Free Edition limit of 5 concurrent tasks.
- Each task is a thin entry point in `jobs/` (read, transform, write); the
  logic lives in importable modules so it can be unit-tested.
- A separate backfill job takes a date range and runs silver and gold for
  it.

### 8.3 Incident detector (outline, designed in phase 8)

- Baseline per metric and slice: same-weekday comparison with a rolling
  median and MAD, chosen because it is explainable and handles weekly
  patterns.
- Triage reads `data_health_daily` for the same window and labels each
  anomaly.
- Drill-down ranks slices by their share of the change.
- Scored against the generator's injection log: precision and recall are
  reported only from measured runs.

## 9. Options considered

### 9.1 Session definition

| Option | Decision | Reason |
|---|---|---|
| A. Trust source `user_session` | Rejected | Opaque logic, not testable, silently changes if the app changes. |
| B. Inactivity gap (30 min) | Part of chosen option | Standard, deterministic, threshold is config. |
| C. B plus agreement check against A | Chosen | Same as B, and the agreement rate becomes a free upstream-change signal. |

Midnight handling: count toward the start day (chosen) vs split the session
at midnight (rejected: inflates session counts and breaks funnel paths that
cross midnight).

### 9.2 Metric time attribution and late data

| Option | Decision | Reason |
|---|---|---|
| A. Attribute by `received_ts`, append only | Rejected | Simple, but late data shifts metrics to the wrong day and looks like a real anomaly. |
| B. Attribute by `event_time`, recompute a lookback window | Part of chosen option | Correct dates, bounded reprocessing cost. |
| C. B plus tracking events beyond the window | Chosen | Same as B, and beyond-window events become a measured health signal with a backfill repair path. |

Window size: 3 days is a starting point. A larger window catches more late
data but reprocesses more each run and keeps metrics provisional longer. To
revisit once the generator's lateness distribution is measured.

### 9.3 Funnel definition

| Option | Decision | Reason |
|---|---|---|
| Raw event counts per step | Rejected | Repeated carts in one session push step ratios above 100%. |
| User-per-day grain | Rejected for now | Useful for marketing, but hides visit-level behaviour; can be added later. |
| Session grain, strict step order | Rejected | Timestamp noise becomes fake drop-off; drops buy-now purchases. |
| Session grain, presence-based, purchase needs view only | Chosen | Robust to ordering noise, keeps real purchases, anomalies tracked as health signals. |
| Product-level funnel (view X, then cart X) | Deferred | More realistic but much more complex; a stretch idea. |

### 9.4 Retention

| Option | Decision | Reason |
|---|---|---|
| Cohort by first purchase | Deferred | Answers "do buyers return", a narrower question. |
| Cohort by first seen | Chosen | Answers "do people come back at all". |
| "Within N days" retention | Rejected | Smoother, but a different metric that is easy to misread as DN. |
| Exact-day DN retention | Chosen | Standard definition. |
| Ignore left censoring | Rejected | Early cohorts look falsely healthy. |
| Exclude cohorts before a warm-up period | Chosen | Cheap; reduces the bias, stated as a limitation. |
| Require N days of prior inactivity per user | Rejected | Cleaner but discards far more data. |

### 9.5 Experiment analysis

| Option | Decision | Reason |
|---|---|---|
| Randomize per event or session | Rejected | One user sees both variants, so effects leak between groups. |
| Randomize per user, analyse per session | Rejected | Correlated sessions understate variance and give false positives. |
| Randomize and analyse per user | Chosen | Unit of analysis matches unit of randomization; simple, honest statistics. |
| Count all events of exposed users | Rejected | Pre-exposure events dilute the effect. |
| Count events from first exposure | Chosen | Only measures what the treatment could have caused. |
| Bootstrap confidence intervals | Rejected | Hundreds of resamples without caching on serverless; slow. |
| Bayesian analysis | Rejected for now | Easier to read, but needs a defended prior and a different framework. |
| z-test and Welch's t-test from aggregates, delta-method CI for relative lift | Chosen | One Spark pass, standard, valid at our sample sizes. |
| SRM threshold 0.05 | Rejected | Daily checks would raise false alarms routinely. |
| SRM threshold 0.001, block the result | Chosen | A flag almost always means a real bug. |
| Daily verdicts | Rejected | Peeking inflates false positives. |
| Provisional until the planned end | Chosen | Simple and valid for a fixed-horizon test. |
| Sequential testing (mSPRT, alpha spending) | Deferred | Valid under peeking, but much more math; a stretch idea. |
| CUPED variance reduction | Deferred | Needs pre-experiment data per user; a stretch idea. |

### 9.6 Data quality and failure handling

| Option | Decision | Reason |
|---|---|---|
| Drop invalid rows | Rejected | Data disappears silently. |
| Fix invalid rows (for example price to 0) | Rejected | Invents data and corrupts metrics. |
| Quarantine with all reason codes, reject and warn severities | Chosen | Nothing lost, quarantine rate becomes a signal, warn rules avoid discarding usable rows. |
| `dropDuplicates` per batch only | Rejected | Misses duplicates across batches. |
| Streaming dedup with a watermark | Rejected | Duplicates arriving after the watermark pass; state to manage. |
| In-batch dedup plus insert-only `MERGE` pruned by `event_date` | Chosen | Correct for any delay, idempotent, bounded scan. |
| Fail on unknown schema | Rejected | One app release stops all data. |
| Automatic schema evolution in silver | Rejected | Silent schema changes; renamed fields become null columns. |
| Flexible bronze, strict silver with versioned contracts | Chosen | Nothing breaks and nothing changes silently. |
| Clamp future `event_time` to `received_ts` | Rejected | Invents a timestamp. |
| Tolerance, then quarantine | Chosen | Accepts normal skew, isolates the rest. |
| Every DQ check fails the job | Rejected | Noisy checks block metrics and get disabled. |
| Every DQ check only warns | Rejected | Nothing stops bad data reaching dashboards. |
| Tiered checks with row conservation as a hard check | Chosen | A failure always means something real. |

## 10. Open questions and risks

- Should the replay generator shift the source dates (2019) to the present?
  To decide in phase 2.
- How does the generator inject a treatment effect into replayed real
  events (for example adding or removing purchases for one variant) without
  creating unrealistic sessions? To decide in phase 2.
- How is `event_id` generated? A hash of the source row is reproducible, but
  the source may contain identical rows, which would then collapse into one
  event. A random id per replay is unique but changes on regeneration. To
  decide in phase 2.
- Does the generator run locally through Databricks Connect or as a job, and
  where does the sampled source file live? To decide in phase 2.
