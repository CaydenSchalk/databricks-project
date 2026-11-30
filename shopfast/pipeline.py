import argparse
import uuid
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from shopfast.metrics import job_group, stage_stats, summarize_stages, time_action
from shopfast.spark_session import ROOT, build_spark

WINDOW = "15 minutes"


def tables(lake):
    lake = Path(lake)
    return {k: str(lake / k) for k in ("bronze_sales", "silver_sales", "quarantine_sales", "gold_store_15m", "dim_stores")}


def read_landing(spark, landing):
    def src(sub):
        return (spark.read.parquet(str(Path(landing) / sub))
                .withColumn("_source_file", F.col("_metadata.file_name")))
    return src("pos").unionByName(src("vendor"))


def to_bronze(raw):
    return raw.withColumn("_bronze_ts", F.current_timestamp())


def classify(bronze, stores):
    # keep the earliest copy of each event
    w = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").asc(), F.col("_source_file").asc())
    dedup = bronze.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    enriched = dedup.join(F.broadcast(stores.select("store_id", "region")), "store_id", "left")
    reason = (F.when(F.col("amount").isNull(), "NULL_AMOUNT")
               .when(F.col("amount") <= 0, "NON_POSITIVE_AMOUNT")
               .when(F.col("region").isNull(), "UNKNOWN_STORE"))
    return (enriched
            .withColumn("reject_reason", reason)
            .withColumn("sale_date", F.to_date("event_time"))
            .withColumn("ingest_lag_s", F.unix_micros("ingest_ts") / 1e6 - F.unix_micros("event_time") / 1e6))


def to_gold(silver):
    return (silver.groupBy("store_id", "region", F.window("event_time", WINDOW).alias("w"))
            .agg(F.sum("amount").alias("sales_amount"),
                 F.count(F.lit(1)).alias("txn_count"),
                 F.sum("item_count").alias("item_count"),
                 F.sum(F.when(F.col("source") == "vendor", F.col("amount")).otherwise(F.lit(0))).alias("vendor_amount"))
            .select("store_id", "region", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "sales_amount", "txn_count", "item_count", "vendor_amount"))


def run_batch(spark, landing, lake, collect_stats=False, quiet=False):
    t = tables(lake)
    timings = {}
    run_id = uuid.uuid4().hex[:8]

    def stage(name, fn):
        group = f"{name}-{run_id}"
        with job_group(spark, group):
            _, timings[f"{name}_s"] = time_action(name, fn, quiet=quiet)
        if collect_stats:
            timings[f"{name}_stages"] = stage_stats(spark, group)

    stores = spark.read.parquet(str(Path(landing) / "stores"))
    stage("dim", lambda: stores.write.format("delta").mode("overwrite").save(t["dim_stores"]))
    stage("bronze", lambda: to_bronze(read_landing(spark, landing))
          .write.format("delta").mode("overwrite").save(t["bronze_sales"]))

    def silver():
        c = classify(spark.read.format("delta").load(t["bronze_sales"]),
                     spark.read.format("delta").load(t["dim_stores"])).persist()
        try:
            c.filter(F.col("reject_reason").isNull()).drop("reject_reason") \
             .write.format("delta").mode("overwrite").save(t["silver_sales"])
            c.filter(F.col("reject_reason").isNotNull()) \
             .write.format("delta").mode("overwrite").save(t["quarantine_sales"])
        finally:
            c.unpersist()
    stage("silver", silver)
    stage("gold", lambda: to_gold(spark.read.format("delta").load(t["silver_sales"]))
          .write.format("delta").mode("overwrite").save(t["gold_store_15m"]))
    timings["total_s"] = sum(v for k, v in timings.items() if k.endswith("_s"))
    if collect_stats:
        allst = [s for k, v in timings.items() if k.endswith("_stages") for s in v]
        timings["summary"] = summarize_stages(allst)
    return timings


def incremental_update(spark, lake, new_raw):
    t = tables(lake)
    new_raw = new_raw.withColumn("_bronze_ts", F.current_timestamp())
    new_raw.write.format("delta").mode("append").save(t["bronze_sales"])

    c = classify(new_raw, spark.read.format("delta").load(t["dim_stores"])).persist()
    valid = c.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    (DeltaTable.forPath(spark, t["silver_sales"]).alias("t")
        .merge(valid.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute())
    (DeltaTable.forPath(spark, t["quarantine_sales"]).alias("t")
        .merge(c.filter(F.col("reject_reason").isNotNull()).alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute())

    keys_df = (valid.select("store_id", F.window("event_time", WINDOW).start.alias("window_start"))
                    .distinct().persist())
    if keys_df.count() > 0:
        # redo the whole window from silver instead of adding to it, so a replay cant double count
        silver = spark.read.format("delta").load(t["silver_sales"])
        silver_hit = silver.join(F.broadcast(keys_df.select("store_id").distinct()), "store_id")
        fresh = to_gold(silver_hit).join(F.broadcast(keys_df), ["store_id", "window_start"])
        (DeltaTable.forPath(spark, t["gold_store_15m"]).alias("t")
            .merge(fresh.alias("s"), "t.store_id = s.store_id AND t.window_start = s.window_start")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    c.unpersist()
    return keys_df


def verify(spark, lake):
    t = tables(lake)
    rd = lambda k: spark.read.format("delta").load(t[k])
    return check_invariants(rd("bronze_sales"), rd("silver_sales"), rd("quarantine_sales"), rd("gold_store_15m"))


def check_invariants(bronze, silver, quar, gold):
    n_bronze = bronze.count()
    n_unique = bronze.select("event_id").distinct().count()
    n_silver = silver.count()
    n_silver_keys = silver.select("event_id").distinct().count()
    n_quar = quar.count()
    s_silver = silver.agg(F.sum("amount")).first()[0]
    s_gold = gold.agg(F.sum("sales_amount")).first()[0]
    c_gold = gold.agg(F.sum("txn_count")).first()[0]
    r = dict(bronze_rows=n_bronze, unique_events=n_unique, duplicates_removed=n_bronze - n_unique,
             silver_rows=n_silver, quarantine_rows=n_quar, gold_rows=gold.count(),
             silver_amount=str(s_silver), gold_amount=str(s_gold))
    assert n_silver == n_silver_keys, "duplicate event_id in Silver"
    assert n_unique == n_silver + n_quar, "rows lost between Bronze and Silver+Quarantine"
    assert s_silver == s_gold, f"Gold {s_gold} != Silver {s_silver}"
    assert c_gold == n_silver, "Gold txn_count != Silver rows"
    return r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", default=str(ROOT / "data/landing/main_10m"))
    ap.add_argument("--lake", default=str(ROOT / "data/lake/main"))
    a = ap.parse_args()
    spark = build_spark(app="pipeline")
    print(run_batch(spark, Path(a.landing), Path(a.lake)))
    print(verify(spark, Path(a.lake)))
    spark.stop()


if __name__ == "__main__":
    main()
