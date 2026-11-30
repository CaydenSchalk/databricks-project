# Databricks notebook source
# MAGIC %md
# MAGIC # late vendor demo
# MAGIC store 7, 10:00 window. grab the current value, send a sale that showed up 2h late, merge it, then replay it

# COMMAND ----------

import os, sys, uuid, datetime as dt
from decimal import Decimal
sys.path.insert(0, os.path.abspath(".."))
from pyspark.sql import functions as F
from shopfast import uc

FQ = "workspace.shopfast"
T = uc.names(FQ)
STORE, WINDOW_START = 7, "2026-11-27 10:00:00"
key = (F.col("store_id") == STORE) & (F.col("window_start") == F.lit(WINDOW_START).cast("timestamp"))
gold = lambda: spark.table(T["gold_store_15m"]).filter(key).select("store_id", "window_start", "sales_amount", "txn_count", "vendor_amount")

provisional = gold().first()
display(gold())

# COMMAND ----------

late = spark.createDataFrame(
    [(f"VND-LATE-DEMO-{uuid.uuid4().hex[:8]}", STORE,
      0, dt.datetime(2026, 11, 27, 10, 7, 30), dt.datetime(2026, 11, 27, 12, 1, 0),
      3, Decimal("123.45"), "MARKETPLACE", None, "vendor", "vendor_settlement_late.parquet")],
    "event_id STRING, store_id INT, register_id INT, event_time TIMESTAMP, ingest_ts TIMESTAMP, item_count INT, "
    "amount DECIMAL(12,2), payment_type STRING, card_number STRING, source STRING, _source_file STRING")
display(late)
uc.incremental_update(spark, FQ, late)
display(gold())

# COMMAND ----------

after = gold().first()
uc.incremental_update(spark, FQ, late)
assert gold().first() == after, "replay changed Gold"
print("replay was a no-op:", after)
print(uc.verify(spark, FQ))

# COMMAND ----------

exact = gold().first()
display(spark.createDataFrame(
    [("provisional (before late record)", provisional.sales_amount, provisional.txn_count, provisional.vendor_amount),
     ("exact (after MERGE)", exact.sales_amount, exact.txn_count, exact.vendor_amount)],
    "version STRING, sales_amount DECIMAL(22,2), txn_count BIGINT, vendor_amount DECIMAL(22,2)"))
assert exact.sales_amount - provisional.sales_amount == Decimal("123.45")
display(spark.sql(f"DESCRIBE HISTORY {T['gold_store_15m']}").select("version", "timestamp", "operation", "operationMetrics").limit(5))
