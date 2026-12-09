# CLAUDE.md - Clickstream Lakehouse (product event analytics platform)

## What this project is
A portfolio project that mirrors how data engineering works at a product company:
an e-commerce app emits behavioural events (view, cart, purchase, plus app events),
and this pipeline turns them into trustworthy product metrics (sessions, funnel,
retention, A/B results) with real-world failure handling (late data, duplicates,
schema drift, reruns, backfills).

Owner: Yash (data engineer, PySpark / Databricks / Delta). Built from scratch, at zero cost.

## Signature features (what makes this more than a medallion pipeline)
The question this project answers is: "Can we trust this number, and if it moved, why?"

1. Metric incident detector
   - Monitors gold metrics (sessions, conversion rate, revenue, events per user) per day,
     sliced by app_version, device_os and category.
   - Flags anomalies against a baseline (start simple: rolling median + MAD or seasonal
     same-weekday comparison; no black-box ML first).
   - Triage: for each anomaly, automatically checks DATA HEALTH signals for the same window
     (late-event rate, duplicate rate, quarantine rate, schema-drift events, freshness lag)
     and labels it "likely data issue" vs "likely real business change", with the evidence.
   - Drill-down: finds which slice explains most of the move (e.g. "drop is 90% from
     app_version 2.1 on Android").
   - Writes incidents to `clickstream_ops.metric_incidents` and sends an alert
     (Telegram bot or email webhook, from a job, free tier).
   - Proof: the failure injector creates known incidents; the detector must catch them.
     We report precision/recall on injected incidents in the README.

2. Experimentation analysis (A/B platform-lite)
   - Per experiment and variant: users, conversion, revenue per user, lift with confidence
     interval, p-value.
   - Sample Ratio Mismatch (SRM) check with a chi-square test: if the split is not what was
     configured, the result is marked untrustworthy instead of reported.
   - The generator can inject a real treatment effect and a broken assignment (SRM) so we can
     show both are detected.

3. Stretch (only after 1 and 2 work): a "metric explainer" that turns an incident row into
   a short plain-English summary for a PM, using the structured evidence (no free-form
   guessing; every sentence must map to a number in the incident row).

## How to work with me (most important section)
- I want to LEARN the reasoning, not just receive code. Before writing any module:
  1. Explain the problem it solves and the 2-3 options for solving it.
  2. Give the trade-offs and recommend one, with the reason.
  3. Wait for my confirmation before writing the code.
- Work in small steps: one module or function at a time, then stop so I can review and run it.
- After writing code, explain the non-obvious lines (why, not what).
- When something can fail in production, say how it fails and how we detect it.
- If I ask "why", answer the why before changing any code.
- No emojis anywhere: not in code, comments, logs, commit messages or docs.
- Do not invent numbers for the README or docs. Only use metrics we actually measured.

## Environment
- Editor: VS Code with the Databricks extension, connected to a Databricks Free Edition workspace.
- Local runs: Databricks Connect against SERVERLESS compute
  (`DatabricksSession.builder.serverless().getOrCreate()` or a profile with `serverless_compute_id = auto`).
- Deployed runs: Databricks Asset Bundles (`databricks bundle validate / deploy / run`), jobs on serverless.
- Python env: the venv built by the Databricks extension (uses uv). Do not pip install pyspark into it;
  pyspark and databricks-connect conflict.

## Free Edition / serverless constraints (design around these)
- Serverless only. No custom clusters, no Scala or R.
- Structured Streaming: only `Trigger.AvailableNow()` (or deprecated `Trigger.Once()`). No processingTime
  or continuous triggers. Streams run as scheduled incremental batches.
- No `df.cache()` / `persist()` / `CACHE TABLE` on serverless.
- Outbound internet from the workspace is restricted. No external Kafka, no downloads from inside
  notebooks. Raw data is uploaded from the laptop into a Unity Catalog volume.
- Jobs: max 5 concurrent job tasks per account. One SQL warehouse (2X-Small).
- Keep data small: thousands to low millions of rows. Sample the source dataset.
- `dbutils.widgets` is not usable through Databricks Connect. Pass parameters as function args
  or job parameters, never widgets inside core logic.

## Tech stack
PySpark, Delta Lake, Unity Catalog (catalog/schema/volume), Auto Loader, Databricks Jobs via
Asset Bundles, pytest, GitHub Actions, Databricks AI/BI dashboard.

## Data source
- Base: Kaggle "eCommerce behavior data from multi category store" (event_time, event_type
  view/cart/purchase, product_id, category_id, category_code, brand, price, user_id, user_session).
  Downloaded on the laptop, sampled, uploaded to a volume.
- A replay generator writes it to the landing volume in time-ordered micro-batch JSON files and
  ENRICHES each event with: event_id, received_ts, app_version, device_os, experiment_variant.
- The generator INJECTS failures on purpose, each controlled by config and logged so we can
  prove the pipeline handles them:
  - late events (received_ts hours/days after event_time)
  - exact duplicates (same event_id re-sent)
  - malformed records (bad JSON, null user_id, negative price)
  - schema drift (app_version 2.x renames or adds a field)
  - business-level scenarios for the signature features: a real conversion drop in one
    slice, a treatment effect for an experiment variant, a broken variant split (SRM)

## Unity Catalog layout
Use the workspace default catalog (on Free Edition usually `workspace`); make it a bundle variable.
- Volume: `<catalog>.clickstream_raw.landing` (incoming JSON), `<catalog>.clickstream_raw.checkpoints`
- Schemas: `clickstream_bronze`, `clickstream_silver`, `clickstream_gold`, `clickstream_ops`

## Repo layout
```
databricks.yml            # bundle config, dev and prod targets, variables (catalog, paths)
resources/                # job definitions (YAML)
src/clickstream/
  config.py               # typed config loaded from args/bundle variables
  spark_session.py        # one place that builds the session
  generator/              # replay + enrichment + failure injection
  contracts.py            # expected schemas per app_version, validation rules
  bronze.py               # Auto Loader ingest, ingestion metadata
  silver.py               # parse, validate, quarantine, dedup, conform
  gold/                   # sessions.py, funnel.py, retention.py, experiments.py
  ops/                    # run_log, dq_results, freshness checks, backfill entry point
  experiments/            # variant metrics, lift, confidence intervals, SRM check
  incidents/              # data-health signals, anomaly detection, triage, drill-down, alerts
  jobs/                   # thin entry points: read -> transform -> write
tests/                    # pytest, small hand-built DataFrames
docs/design.md            # design doc (written in phase 0)
docs/incidents/           # incident write-ups from injected failures
.github/workflows/ci.yml
```

## Engineering conventions
- Separate logic from I/O: transformation functions take a DataFrame and return a DataFrame.
  Only `jobs/` entry points read and write tables. This keeps logic unit-testable.
- Idempotency is a requirement: rerunning any job for the same input must give the same tables.
- Bronze keeps everything (including bad records) plus ingestion metadata
  (_ingest_ts, _source_file, _batch_id).
- Silver never silently drops data: invalid rows go to a quarantine table with a reason column.
- Gold reprocesses a lookback window of event dates so late data lands correctly; the window
  size is config, not a magic number.
- Every job writes a row to `clickstream_ops.run_log` (job, run_id, start, end, status, rows in/out).
- Config lives in bundle variables / a config module. No hard-coded catalogs or paths.
- Type hints and docstrings on public functions. Logging via `logging`, not print.
- Small commits with clear messages, one concern per commit.

## Testing
- Unit tests build tiny DataFrames by hand that cover edge cases (late event, duplicate,
  session crossing midnight, user with no purchase).
- Locally, tests use the Databricks Connect session.
- CI (GitHub Actions) runs the same pure-transformation tests with open-source pyspark in a
  separate requirements file, so CI needs no workspace credentials. Delta-specific behaviour
  (MERGE, replaceWhere) is verified by integration runs on Databricks, not in CI.

## Phases (do them in order; each ends with a working, committed state)
0. Design doc: requirements, metric definitions, SLAs (freshness target), options considered.
1. Setup: repo skeleton, bundle config, session helper, UC objects, smoke test on serverless.
2. Data: sample the Kaggle file, build the replay generator with enrichment and failure injection.
3. Bronze: Auto Loader with AvailableNow, schema handling, ingestion metadata, checkpoints.
4. Silver: contract validation, quarantine, dedup (within and across batches), conformed types.
5. Gold: sessions (inactivity gap), daily funnel, D1/D7 retention cohorts, experiment metrics.
6. Ops: job DAG in a bundle, run_log, DQ checks, freshness check, parameterised backfill.
7. Experimentation: variant metrics, lift + confidence intervals, SRM check, injected effects.
8. Incident detector: data-health signals, anomaly baseline, triage labels, slice drill-down,
   alerts, precision/recall against injected incidents.
9. Showcase: dashboard (metrics + incidents + experiments), README with architecture diagram,
   measured numbers, incident write-ups, CI. Stretch: metric explainer.

## Definition of done for each phase
- Code runs on serverless via Databricks Connect and as a bundle job.
- Tests for the new logic pass.
- I can explain every design decision in the phase in my own words.
