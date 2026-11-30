import argparse
import time

from pyspark.sql import functions as F

from experiments.common import LANDING, append_rows, cores
from shopfast.metrics import job_group, loadavg, stage_stats, time_action
from shopfast.spark_session import build_spark

ap = argparse.ArgumentParser()
ap.add_argument("--trials", type=int, default=3)
ap.add_argument("--salts", type=int, default=16)
ap.add_argument("--partitions", type=int, default=200)
a = ap.parse_args()

n = cores()
SKEW_THRESHOLD, SKEW_FACTOR = "2MB", 3
spark = build_spark(cores=n, shuffle_partitions=a.partitions, app="e4_skew", extra={
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": SKEW_THRESHOLD,
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": str(SKEW_FACTOR),
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "2MB",
})


def profile(dataset):
    st = spark.read.parquet(str(LANDING / dataset / "stores"))
    return st.select("store_id", "region", (F.col("sq_ft") / 1000).alias("ksqft"))


def query(dataset, variant):
    sales = (spark.read.parquet(str(LANDING / dataset / "pos"))
             .filter(F.col("amount") > 0).select("event_id", "store_id", "amount", "item_count"))
    dim = profile(dataset)
    if variant == "salted":
        sales = sales.withColumn("salt", F.pmod(F.xxhash64("event_id"), F.lit(a.salts)).cast("int"))
        dim = dim.crossJoin(spark.range(a.salts).select(F.col("id").cast("int").alias("salt")))
        j = sales.join(dim, ["store_id", "salt"])
    elif variant == "broadcast":
        j = sales.join(F.broadcast(dim), "store_id")
    else:
        j = sales.join(dim, "store_id")
    return j.groupBy("region").agg(F.sum("amount").alias("revenue"),
                                   F.sum(F.col("amount") / F.col("ksqft")).alias("rev_per_ksqft"),
                                   F.count(F.lit(1)).alias("txns"))


rows, answers = [], {}
for dataset in ["main_10m", "noskew_10m"]:
    for variant in ["baseline", "aqe", "salted", "broadcast"]:
        spark.conf.set("spark.sql.adaptive.enabled", "true" if variant == "aqe" else "false")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true" if variant == "aqe" else "false")
        query(dataset, variant).collect()
        for trial in range(1, a.trials + 1):
            # new dataframe each trial otherwise spark just reuses the old shuffle files
            q = query(dataset, variant)
            g = f"e4-{dataset}-{variant}-{trial}"
            la = loadavg()
            with job_group(spark, g):
                res, wall = time_action(g, q.collect)
            answers.setdefault(dataset, {})[variant] = sorted((r.region, r.revenue, r.txns) for r in res)
            st = stage_stats(spark, g)
            join_stage = max(st, key=lambda s: s["shuffle_read_bytes"])
            rows.append(dict(dataset=dataset, variant=variant, trial=trial, cores=n, shuffle_partitions=a.partitions,
                             salts=a.salts if variant == "salted" else 0,
                             skew_threshold=SKEW_THRESHOLD, skew_factor=SKEW_FACTOR,
                             wall_s=round(wall, 3), stage=join_stage["name"], stage_tasks=join_stage["num_tasks"],
                             stage_shuffle_read_mb=round(join_stage["shuffle_read_bytes"] / 2**20, 1),
                             max_task_ms=join_stage["max_task_ms"], median_task_ms=join_stage["median_task_ms"],
                             max_over_median=round(join_stage["max_task_ms"] / max(1.0, join_stage["median_task_ms"]), 2),
                             total_tasks=sum(s["num_tasks"] for s in st),
                             loadavg_before=round(la, 2), timestamp=time.strftime("%Y-%m-%dT%H:%M:%S")))
            print(rows[-1], flush=True)
        if variant == "aqe":
            print("AQE final plan:")
            q.explain("formatted")

for ds, by_variant in answers.items():
    ref = by_variant["baseline"]
    for v, ans in by_variant.items():
        assert [(r, rev, t) for r, rev, t in ans] == ref, f"{ds}/{v} result differs from baseline"
print("all variants return identical region totals")
append_rows("e4_skew.csv", rows)
spark.stop()
