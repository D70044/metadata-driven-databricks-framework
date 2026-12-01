# metadata-driven-databricks-framework
Metadata-driven data engineering framework on Databricks — one generic PySpark/Delta loader driven entirely by control tables. Add a dataset by inserting a config row, no new code.
# Metadata-Driven Framework on Databricks

A metadata-driven ingestion framework built on Databricks (PySpark + Delta Lake + Unity Catalog). Instead of writing one pipeline per dataset, a single generic loader reads its instructions from control tables — onboarding a new dataset means inserting one config row, not writing new code.

## How it works
- **control.pipeline_config** — one row per dataset: source, bronze/silver tables, load type, primary keys, watermark column, DQ rules (as JSON)
- **Bronze** — raw data landed append-only with lineage columns (_run_id, _ingested_at)
- **Silver** — merge / full / incremental-append loads, deduplicated on primary keys
- **Data quality** — rules evaluated before anything reaches silver; a failed dataset writes nothing and its watermark does not advance
- **control.run_log / dq_results** — every run and every DQ check is recorded

## Verified behaviour
- Initial load of 3 datasets (orders, customers, payment events) from one engine
- A poison row (order with NULL customer) failed only its own dataset — silver untouched, watermark held — while the other datasets loaded
- After fixing the source and replaying, the dataset recovered: watermark advanced, no duplicates (a redelivered event was stored exactly once)
- Two real bugs found and fixed while building: duplicate config rows causing double processing, and a watermark window that scanned full bronze history and resurrected already-fixed bad rows (fixed by scoping the window to the current run's landing)

## Stack
Databricks · PySpark · Delta Lake · Unity Catalog · SQL

Built as a personal project in Databricks Free Edition with simulated data.
