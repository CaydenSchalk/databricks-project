import datetime as dt
import shutil
from decimal import Decimal

from pyspark.sql import functions as F

from shopfast.generate import generate
from shopfast.pipeline import incremental_update, run_batch, tables, verify
from shopfast.spark_session import ROOT, build_spark

ROWS = 100_000
landing = ROOT / "data/landing/smoke"
lake = ROOT / "data/lake/smoke"

spark = build_spark(app="smoke")
shutil.rmtree(lake, ignore_errors=True)
generate(spark, landing, ROWS)

pos = spark.read.parquet(str(landing / "pos"))
n_pos = pos.count()
dup_rate = n_pos / ROWS - 1
late_rate = pos.filter(F.unix_micros("ingest_ts") - F.unix_micros("event_time") > 10 * 60 * 1e6).count() / n_pos
print(f"pos rows={n_pos}  dup_rate={dup_rate:.4f}  late_rate={late_rate:.4f}")
assert 0.015 < dup_rate < 0.025 and 0.007 < late_rate < 0.014

print(run_batch(spark, landing, lake))
print(verify(spark, lake))

t = tables(lake)
gold = lambda: spark.read.format("delta").load(t["gold_store_15m"])
key = (F.col("store_id") == 7) & (F.col("window_start") == F.lit("2026-11-27 10:00:00").cast("timestamp"))
before = gold().filter(key).select("sales_amount", "txn_count").first()
print("before:", before)

late = spark.createDataFrame(
    [("VND-LATE-000001", 7, 0, dt.datetime(2026, 11, 27, 10, 7, 30), dt.datetime(2026, 11, 27, 12, 1, 0),
      3, Decimal("123.45"), "MARKETPLACE", None, "vendor", "late_vendor_demo.parquet")],
    "event_id STRING, store_id INT, register_id INT, event_time TIMESTAMP, ingest_ts TIMESTAMP, item_count INT, "
    "amount DECIMAL(12,2), payment_type STRING, card_number STRING, source STRING, _source_file STRING")
incremental_update(spark, lake, late)
after = gold().filter(key).select("sales_amount", "txn_count").first()
print("after:", after)
assert after.sales_amount == before.sales_amount + Decimal("123.45")
assert after.txn_count == before.txn_count + 1

incremental_update(spark, lake, late)
again = gold().filter(key).select("sales_amount", "txn_count").first()
assert again == after, "replay changed Gold"
print(verify(spark, lake))
print("SMOKE TEST PASSED")
spark.stop()
