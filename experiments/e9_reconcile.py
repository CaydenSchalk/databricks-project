import argparse
import time

from pyspark.sql import functions as F

from experiments.common import LANDING, append_rows, cores
from shopfast.pipeline import incremental_update, read_landing, tables, verify
from shopfast.spark_session import ROOT, build_spark

ap = argparse.ArgumentParser()
ap.add_argument("--lake", default=str(ROOT / "data" / "exp" / "strong_c8"))
ap.add_argument("--rows", type=int, default=60_000)
a = ap.parse_args()
n = cores()
spark = build_spark(cores=n, app="e9_reconcile")
t = tables(a.lake)

tag = f"LATE{int(time.time())}-"
late = (read_landing(spark, LANDING / "main_10m").where("source = 'vendor'").limit(a.rows)
        .withColumn("event_id", F.concat(F.lit(tag), "event_id"))
        .withColumn("ingest_ts", F.current_timestamp())).cache()
late.count()

gold = lambda: spark.read.format("delta").load(t["gold_store_15m"]).agg(
    F.sum("sales_amount").alias("s"), F.sum("txn_count").alias("c")).first()
g0 = gold()
t0 = time.perf_counter()
keys = incremental_update(spark, a.lake, late)
apply_s = time.perf_counter() - t0
n_keys = keys.count()
g1 = gold()
inv = verify(spark, a.lake)

t0 = time.perf_counter()
incremental_update(spark, a.lake, late)
replay_s = time.perf_counter() - t0
g2 = gold()
added = late.where("amount > 0").agg(F.sum("amount")).first()[0]

res = dict(cores=n, late_rows=a.rows, gold_windows_touched=n_keys, apply_s=round(apply_s, 1),
           replay_s=round(replay_s, 1), gold_delta_amount=str(g1["s"] - g0["s"]), batch_valid_amount=str(added),
           gold_delta_txn=int(g1["c"] - g0["c"]), replay_noop=bool(g2["s"] == g1["s"] and g2["c"] == g1["c"]),
           invariants_ok=bool(inv.get("ok", True)),
           worst_case_delay_min=round(10 + apply_s / 60, 1))
print(res, inv, flush=True)
append_rows("e9_reconcile.csv", [res])
