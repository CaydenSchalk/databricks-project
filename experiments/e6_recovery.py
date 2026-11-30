import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from experiments.common import EXP_LAKE, append_rows, cores
from shopfast.generate import stores_df
from shopfast.spark_session import build_spark
from shopfast.streaming import derive, gold_stream, merge_sink

WORK = EXP_LAKE / "e6"
TRIGGER_S = 2

ap = argparse.ArgumentParser()
ap.add_argument("phase", choices=["run", "verify"])
ap.add_argument("--rate", type=int, default=2000)
ap.add_argument("--seconds", type=int, default=60)
ap.add_argument("--log", default=str(WORK / "progress.jsonl"))
ap.add_argument("--t-kill", type=float)
ap.add_argument("--t-restart", type=float)
ap.add_argument("--outage", type=float)
a = ap.parse_args()

n = cores()
spark = build_spark(cores=n, shuffle_partitions=max(2 * n, 8), app=f"e6_{a.phase}", extra={
    "spark.sql.streaming.stateStore.providerClass":
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"})
gold_path = str(WORK / "gold")

if a.phase == "run":
    t_start = time.time()
    stores = stores_df(spark).cache()
    stores.count()
    src = (spark.readStream.format("rate").option("rowsPerSecond", a.rate).option("numPartitions", n)
           .option("rampUpTime", "0s").load())
    q = (gold_stream(derive(src), stores).writeStream.outputMode("update")
         .option("checkpointLocation", str(WORK / "chk"))
         .trigger(processingTime=f"{TRIGGER_S} seconds")
         .foreachBatch(merge_sink(gold_path)).start())
    seen = -1
    with open(a.log, "a") as f:
        f.write(json.dumps({"event": "start", "t": t_start, "t_query_started": time.time()}) + "\n")
        while time.time() - t_start < a.seconds and q.isActive:
            for p in q.recentProgress:
                if p["batchId"] > seen:
                    seen = p["batchId"]
                    f.write(json.dumps({"event": "batch", "t": time.time(), "batch": p["batchId"],
                                        "rows": p["numInputRows"], "dur_s": p["durationMs"]["triggerExecution"] / 1000,
                                        "end": p["sources"][0]["endOffset"]}) + "\n")
                    f.flush()
            time.sleep(0.2)
    q.stop()
    print("run phase finished", flush=True)

else:
    log = [json.loads(l) for l in open(a.log)]
    batches = [r for r in log if r["event"] == "batch"]
    starts = [r for r in log if r["event"] == "start"]
    first_run_start = starts[0]["t"]
    after = [b for b in batches if b["t"] > a.t_restart and b["rows"] > 0]
    steady = a.rate * TRIGGER_S
    first = after[0]
    backlog = after[1]
    caught = next(b for b in after[1:] if b["rows"] <= 1.5 * steady)
    end_offset = int(batches[-1]["end"])
    # rate source offsets are in seconds
    n_values = end_offset * a.rate

    gold = spark.read.format("delta").load(gold_path)
    run_floor = datetime.fromtimestamp(first_run_start // 900 * 900, tz=timezone.utc).replace(tzinfo=None)
    g = gold.where(F.col("window_start") >= F.lit(run_floor)).agg(
        F.sum("sales_amount").alias("amt"), F.sum("txn_count").alias("cnt"), F.count("*").alias("rows")).first()
    dup_keys = gold.groupBy("store_id", "window_start").count().where("count > 1").count()

    ev = derive(spark.range(n_values).withColumnRenamed("id", "value")
                .withColumn("timestamp", F.current_timestamp()))
    exp = (ev.where(F.pmod(F.regexp_extract("event_id", r"(\d+)$", 1).cast("long"), F.lit(100)) != 7)
           .dropDuplicates(["event_id"])
           .agg((F.sum("cents") / 100).cast("decimal(18,2)").alias("amt"), F.count("*").alias("cnt")).first())
    res = dict(cores=n, rate=a.rate, outage_s=a.outage, end_offset_s=end_offset, source_values=n_values,
               inflight_batch_id=first["batch"], inflight_replay_rows=first["rows"],
               restart_to_replay_done_s=round(first["t"] - a.t_restart, 1), replay_batch_s=round(first["dur_s"], 2),
               backlog_rows=backlog["rows"], backlog_batch_s=round(backlog["dur_s"], 2),
               restart_to_backlog_done_s=round(backlog["t"] - a.t_restart, 1),
               kill_to_caught_up_s=round(caught["t"] - a.t_kill, 1),
               restart_to_caught_up_s=round(caught["t"] - a.t_restart, 1),
               gold_txn=int(g["cnt"]), expected_txn=int(exp["cnt"]),
               gold_amount=str(g["amt"]), expected_amount=str(exp["amt"]),
               duplicate_gold_keys=dup_keys,
               exactly_once=bool(g["cnt"] == exp["cnt"] and g["amt"] == exp["amt"] and dup_keys == 0))
    print(json.dumps(res, indent=2))
    append_rows("e6_recovery.csv", [res])
    Path(WORK / "result.json").write_text(json.dumps(res, indent=2))
