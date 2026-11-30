import shutil
import statistics
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shopfast.generate import HOT_STORE, NUM_STORES, stores_df

WATERMARK = "10 minutes"
WINDOW = "15 minutes"


def events(spark, rate, partitions, hot_factor=20.0):
    src = (spark.readStream.format("rate")
           .option("rowsPerSecond", rate).option("numPartitions", partitions).option("rampUpTime", "0s").load())
    return derive(src, hot_factor)


def derive(src, hot_factor=20.0):
    v = F.col("value")
    eid = v - F.when(F.pmod(v, F.lit(50)) == 0, 1).otherwise(0)
    h = lambda seed: F.pmod(F.xxhash64(F.col("eid"), F.lit(seed)), F.lit(1_000_000)) / 1e6
    hot_frac = hot_factor / (hot_factor + NUM_STORES - 1)
    k = F.pmod(F.xxhash64(F.col("eid"), F.lit(2)), F.lit(NUM_STORES - 1)) + 1
    return (src.withColumn("eid", eid)
            .select(F.format_string("POS-%012d", F.col("eid")).alias("event_id"),
                    F.when(h(1) < hot_frac, F.lit(HOT_STORE))
                     .otherwise(F.when(k < HOT_STORE, k).otherwise(k + 1)).cast("int").alias("store_id"),
                    F.when(F.pmod(F.col("eid"), F.lit(100)) == 7, F.col("timestamp") - F.expr("INTERVAL 30 MINUTES"))
                     .otherwise(F.col("timestamp")).alias("event_time"),
                    ((F.pmod(F.xxhash64("eid", F.lit(5)), F.lit(15)) + 1) *
                     (F.pmod(F.xxhash64("eid", F.lit(6)), F.lit(3800)) + 199)).cast("decimal(14,0)").alias("cents")))


def gold_stream(ev, stores):
    return (ev.withWatermark("event_time", WATERMARK)
            .dropDuplicatesWithinWatermark(["event_id"])
            .join(F.broadcast(stores.select("store_id", "region")), "store_id")
            .groupBy("store_id", "region", F.window("event_time", WINDOW).alias("w"))
            .agg((F.sum("cents") / 100).cast("decimal(18,2)").alias("sales_amount"), F.count(F.lit(1)).alias("txn_count"))
            .select("store_id", "region", F.col("w.start").alias("window_start"), "sales_amount", "txn_count"))


def merge_sink(gold_path):
    def upsert(batch, batch_id):
        spark = batch.sparkSession
        if not DeltaTable.isDeltaTable(spark, gold_path):
            batch.limit(0).write.format("delta").save(gold_path)
        (DeltaTable.forPath(spark, gold_path).alias("t")
            .merge(batch.alias("s"), "t.store_id = s.store_id AND t.window_start = s.window_start")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    return upsert


def run_rate(spark, rate, cores, workdir, duration_s=45,
             trigger_s=2, warmup_batches=3, sink="merge"):
    workdir = Path(workdir)
    shutil.rmtree(workdir, ignore_errors=True)
    stores = stores_df(spark).cache()
    stores.count()
    w = (gold_stream(events(spark, rate, cores), stores).writeStream
         .outputMode("update")
         .option("checkpointLocation", str(workdir / "chk"))
         .trigger(processingTime=f"{trigger_s} seconds"))
    w = w.foreachBatch(merge_sink(str(workdir / "gold"))) if sink == "merge" else w.format("noop")
    q = w.start()
    t0 = time.time()
    while time.time() - t0 < duration_s and q.isActive:
        time.sleep(1)
    prog = [p for p in q.recentProgress if p["numInputRows"] > 0]
    q.stop()
    stores.unpersist()
    if q.exception():
        raise RuntimeError(q.exception())
    prog = prog[warmup_batches:] or prog
    durs = [p["durationMs"]["triggerExecution"] / 1000 for p in prog]
    rows_in = sum(p["numInputRows"] for p in prog)
    proc = rows_in / sum(durs) if durs else 0.0
    dropped = sum(sum(o.get("numRowsDroppedByWatermark", 0) for o in p["stateOperators"]) for p in prog)
    state_rows = max((sum(o.get("numRowsTotal", 0) for o in p["stateOperators"]) for p in prog), default=0)
    state_mem = max((sum(o.get("memoryUsedBytes", 0) for o in p["stateOperators"]) for p in prog), default=0)
    span = sum(durs) if len(durs) < 2 else max(trigger_s * len(durs), sum(durs))
    arrival = rows_in / span if span else 0.0
    p90 = sorted(durs)[int(0.9 * (len(durs) - 1))] if durs else 0.0
    third = max(1, len(durs) // 3)
    growth = (statistics.mean(durs[-third:]) / statistics.mean(durs[:third])) if durs else float("inf")
    keeps_up = bool(durs) and proc >= 0.97 * rate and growth <= 1.25
    # wait for the next batch plus the batch itself
    freshness_p90 = max(trigger_s, p90) + p90
    add_batch = [p["durationMs"].get("addBatch", 0) / 1000 for p in prog]
    return dict(cores=cores, sink=sink, target_rate=rate, trigger_s=trigger_s, batches=len(prog), input_rows=rows_in,
                arrival_rows_s=round(arrival, 1), processed_rows_s=round(proc, 1),
                mean_batch_s=round(statistics.mean(durs), 3) if durs else None, p90_batch_s=round(p90, 3),
                max_batch_s=round(max(durs), 3) if durs else None,
                mean_add_batch_s=round(statistics.mean(add_batch), 3) if add_batch else None,
                batch_growth=round(growth, 3), freshness_p90_s=round(freshness_p90, 3),
                meets_5s_slo=bool(keeps_up and freshness_p90 <= 5.0),
                rows_dropped_by_watermark=dropped,
                max_state_rows=state_rows, max_state_mem_mb=round(state_mem / 2**20, 1), keeps_up=keeps_up,
                batch_s_list=";".join(f"{d:.3f}" for d in durs))
