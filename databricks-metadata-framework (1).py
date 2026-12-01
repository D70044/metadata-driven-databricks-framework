# Databricks notebook source
# Metadata-Driven Framework — generic loader for Databricks (PySpark + Delta + Unity Catalog)
# Companion to databricks-metadata-framework-starter.md
#
# How to use:
#   1. Run the SETUP cells once to create the control schema and tables.
#   2. INSERT one row into control.pipeline_config per dataset.
#   3. Run the DRIVER cell (or schedule this notebook in a Workflow).
#   Adding a dataset never requires changing this code.
#
# Widgets (job parameters):
#   backfill_pipeline  - optional pipeline_id to replay
#   watermark_override - optional ISO timestamp; replay from here instead of the stored watermark

# COMMAND ----------

# MAGIC %md
# MAGIC ## SETUP — control tables (run once)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS control;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS control.pipeline_config (
# MAGIC   pipeline_id       STRING,
# MAGIC   source_type       STRING,        -- 'delta', 'jdbc', 'file'
# MAGIC   source_location   STRING,        -- table name, JDBC table, or path
# MAGIC   bronze_table      STRING,
# MAGIC   silver_table      STRING,
# MAGIC   load_type         STRING,        -- 'full', 'incremental_append', 'merge'
# MAGIC   primary_keys      STRING,        -- comma-separated
# MAGIC   watermark_column  STRING,        -- NULL for full loads
# MAGIC   partition_columns STRING,        -- comma-separated, NULL allowed
# MAGIC   dq_rules          STRING,        -- JSON, e.g. {"not_null":["order_id"],"min_rows":1}
# MAGIC   is_active         BOOLEAN
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS control.run_log (
# MAGIC   run_id STRING, pipeline_id STRING,
# MAGIC   started_at TIMESTAMP, finished_at TIMESTAMP,
# MAGIC   rows_read BIGINT, rows_written BIGINT, rows_rejected BIGINT,
# MAGIC   watermark_before STRING, watermark_after STRING,
# MAGIC   status STRING, error STRING
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS control.dq_results (
# MAGIC   run_id STRING, pipeline_id STRING, checked_at TIMESTAMP,
# MAGIC   rule STRING, expected STRING, actual STRING, passed BOOLEAN
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example config rows (one INSERT per dataset — this is the whole "onboarding")

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO control.pipeline_config VALUES
# MAGIC ('sales_orders', 'file', '/Volumes/main/landing/orders',
# MAGIC  'main.bronze.orders', 'main.silver.orders', 'merge',
# MAGIC  'order_id', 'updated_at', 'order_date',
# MAGIC  '{"not_null":["order_id","customer_id"],"min_rows":1}', true),
# MAGIC ('ref_customers', 'delta', 'main.raw.customers',
# MAGIC  'main.bronze.customers', 'main.silver.customers', 'full',
# MAGIC  'customer_id', NULL, NULL,
# MAGIC  '{"not_null":["customer_id"]}', true),
# MAGIC ('pay_events', 'file', '/Volumes/main/landing/payments',
# MAGIC  'main.bronze.pay_events', 'main.silver.pay_events', 'incremental_append',
# MAGIC  'event_id', 'event_time', 'event_date',
# MAGIC  '{"not_null":["event_id"],"min_rows":1}', true);

# COMMAND ----------

# MAGIC %md
# MAGIC ## ENGINE — the generic loader

# COMMAND ----------

import json, uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("backfill_pipeline", "")
dbutils.widgets.text("watermark_override", "")

def now():
    return datetime.now(timezone.utc)

def get_watermark(pipeline_id, column):
    """Last successfully processed watermark for this pipeline (None = start from the beginning)."""
    if column is None:
        return None
    rows = (spark.table("control.run_log")
            .filter((F.col("pipeline_id") == pipeline_id) & (F.col("status") == "SUCCESS"))
            .agg(F.max("watermark_after").alias("wm")).collect())
    return rows[0]["wm"] if rows and rows[0]["wm"] is not None else None

def read_source(cfg):
    if cfg["source_type"] == "delta":
        return spark.table(cfg["source_location"])
    if cfg["source_type"] == "file":
        # Auto Loader: incremental file ingestion with schema tracking
        return (spark.readStream.format("cloudFiles")
                .option("cloudFiles.format", "json")
                .option("cloudFiles.schemaLocation", f"/Volumes/main/control/_schemas/{cfg['pipeline_id']}")
                .load(cfg["source_location"]))
    raise ValueError(f"Unsupported source_type: {cfg['source_type']}")

def run_dq(df, cfg, run_id):
    """Evaluate the JSON DQ rules; returns (passed_all, results_rows). Bad data never passes silently."""
    rules = json.loads(cfg["dq_rules"] or "{}")
    results, passed_all = [], True
    total = df.count()
    if "min_rows" in rules:
        ok = total >= rules["min_rows"]
        results.append((run_id, cfg["pipeline_id"], now(), "min_rows", str(rules["min_rows"]), str(total), ok))
        passed_all &= ok
    for col in rules.get("not_null", []):
        bad = df.filter(F.col(col).isNull()).count()
        ok = bad == 0
        results.append((run_id, cfg["pipeline_id"], now(), f"not_null:{col}", "0 nulls", f"{bad} nulls", ok))
        passed_all &= ok
    if results:
        spark.createDataFrame(results, "run_id STRING, pipeline_id STRING, checked_at TIMESTAMP, rule STRING, expected STRING, actual STRING, passed BOOLEAN") \
             .write.format("delta").mode("append").saveAsTable("control.dq_results")
    return passed_all

def load_dataset(cfg):
    run_id = str(uuid.uuid4())
    started = now()
    wm_before = dbutils.widgets.get("watermark_override") or get_watermark(cfg["pipeline_id"], cfg["watermark_column"])
    rows_read = rows_written = rows_rejected = 0
    wm_after = wm_before
    try:
        # 1) BRONZE — land raw, append-only, with lineage columns
        raw = read_source(cfg)
        if cfg["source_type"] == "file":
            raw = raw.withColumn("_source_file", F.col("_metadata.file_path"))
        bronze = raw.withColumn("_ingested_at", F.current_timestamp()).withColumn("_run_id", F.lit(run_id))
        (bronze.write.format("delta").mode("append")
               .option("mergeSchema", "true").saveAsTable(cfg["bronze_table"]))
        rows_read = bronze.count()

        # 2) SILVER — take only what arrived since the watermark.
        # The window is scoped to THIS run's landing (_run_id), then filtered by
        # the watermark. Scanning all of bronze history instead would resurrect
        # rows that were bad in an old landing even after the source was fixed —
        # bronze is append-only history and never forgets a bad row.
        incr = spark.table(cfg["bronze_table"]).filter(F.col("_run_id") == run_id)
        if cfg["watermark_column"] and wm_before:
            incr = incr.filter(F.col(cfg["watermark_column"]) > F.lit(wm_before))

        # 3) DQ — evaluate before anything reaches silver
        if not run_dq(incr, cfg, run_id):
            raise RuntimeError("DQ rules failed — see control.dq_results; silver not updated, watermark not advanced")

        keys = [k.strip() for k in cfg["primary_keys"].split(",")]
        if cfg["load_type"] == "full":
            (incr.drop("_ingested_at", "_run_id").write.format("delta").mode("overwrite")
                 .option("overwriteSchema", "true").saveAsTable(cfg["silver_table"]))
            rows_written = incr.count()
        elif cfg["load_type"] == "incremental_append":
            # dedup on primary keys against what silver already holds
            if spark.catalog.tableExists(cfg["silver_table"]):
                existing = spark.table(cfg["silver_table"]).select(*keys).distinct()
                incr = incr.join(existing, keys, "left_anti")
            (incr.drop("_ingested_at", "_run_id").write.format("delta").mode("append")
                 .saveAsTable(cfg["silver_table"]))
            rows_written = incr.count()
        elif cfg["load_type"] == "merge":
            incr = (incr.orderBy(F.col(cfg["watermark_column"]).desc())
                        .dropDuplicates(keys))  # latest version of each key in this batch wins
            if spark.catalog.tableExists(cfg["silver_table"]):
                target = DeltaTable.forName(spark, cfg["silver_table"])
                cond = " AND ".join([f"t.{k} = s.{k}" for k in keys])
                (target.alias("t").merge(incr.alias("s"), cond)
                       .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
            else:
                (incr.drop("_ingested_at", "_run_id").write.format("delta")
                     .saveAsTable(cfg["silver_table"]))
            rows_written = incr.count()
        else:
            raise ValueError(f"Unsupported load_type: {cfg['load_type']}")

        # 4) Advance the watermark LAST — only after the silver write succeeded.
        if cfg["watermark_column"]:
            wm_after = incr.agg(F.max(cfg["watermark_column"]).alias("m")).collect()[0]["m"]
            wm_after = str(wm_after) if wm_after is not None else wm_before
        status, error = "SUCCESS", None
    except Exception as e:
        status, error = "FAILED", str(e)[:2000]
    spark.createDataFrame(
        [(run_id, cfg["pipeline_id"], started, now(), rows_read, rows_written, rows_rejected,
          wm_before, wm_after, status, error)],
        "run_id STRING, pipeline_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, "
        "rows_read BIGINT, rows_written BIGINT, rows_rejected BIGINT, "
        "watermark_before STRING, watermark_after STRING, status STRING, error STRING",
    ).write.format("delta").mode("append").saveAsTable("control.run_log")
    print(f"{cfg['pipeline_id']}: {status} read={rows_read} written={rows_written} wm {wm_before} -> {wm_after}")
    return status

# COMMAND ----------

# MAGIC %md
# MAGIC ## DRIVER — run every active dataset; one failure never stops the others

# COMMAND ----------

only = dbutils.widgets.get("backfill_pipeline")
configs = spark.table("control.pipeline_config").filter(F.col("is_active")).collect()
if only:
    configs = [c for c in configs if c["pipeline_id"] == only]
results = {c["pipeline_id"]: load_dataset(c.asDict()) for c in configs}
print(results)
# In a Workflow, add a final task that fails the job if any pipeline FAILED and alerts on it —
# the per-dataset isolation above is for loading, not for hiding failures.
