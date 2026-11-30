import argparse
import shutil
import statistics
import time

import numpy as np
from pyspark.sql import functions as F

from experiments.common import EXP_LAKE, append_rows, cores
from shopfast.metrics import loadavg
from shopfast.spark_session import build_spark

ap = argparse.ArgumentParser()
ap.add_argument("--rates", default="700,2000")
ap.add_argument("--duration", type=int, default=60)
ap.add_argument("--warmup", type=int, default=15, help="seconds discarded at the start")
a = ap.parse_args()
n = cores()
spark = build_spark(cores=n, shuffle_partitions=n, app="e8_fraud", extra={
    "spark.sql.streaming.stateStore.providerClass":
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"})


def run(rate):
    work = EXP_LAKE / f"e8_c{n}_{rate}"
    shutil.rmtree(work, ignore_errors=True)
    auth = (spark.readStream.format("rate").option("rowsPerSecond", rate).option("numPartitions", n).load()
            .select(F.format_string("CARD-%07d", F.pmod(F.xxhash64("value"), F.lit(200_000))).alias("card_token"),
                    (F.pmod(F.xxhash64("value", F.lit(1)), F.lit(500_000)) / 100).alias("amount"),
                    F.col("timestamp"), F.col("value")))
    scored = (auth.withWatermark("timestamp", "30 seconds")
              .groupBy("card_token", F.window("timestamp", "1 minute"))
              .agg(F.count("*").alias("n_1m"), F.max("amount").alias("max_amt"), F.max("timestamp").alias("last_ts"),
                   F.max("value").alias("last_value")))
    lat=[]
    adj=[]
    start = {}
    t_begin = time.time()

    def sink(batch, batch_id):
        alerts = batch.where((F.col("n_1m") > 5) | (F.col("max_amt") > 4_000))
        alerts.write.format("noop").mode("overwrite").save()
        done = time.time()
        rows = batch.select(F.unix_micros("last_ts"), "last_value").collect()
        if not rows:
            return
        if "t0" not in start:
            ts, v = min(rows, key=lambda r: r[1])
            start["t0"] = ts / 1e6 - v / rate
        if done - t_begin > a.warmup:
            for ts, v in rows:
                lat.append(done - ts / 1e6)
                # rate source only hands out whole seconds, so measure from when the row was readable
                adj.append(done - (start["t0"] + (v // rate + 1)))

    q = (scored.writeStream.outputMode("update").option("checkpointLocation", str(work / "chk"))
         .trigger(processingTime="0 seconds").foreachBatch(sink).start())
    while time.time() - t_begin < a.duration + a.warmup and q.isActive:
        time.sleep(0.5)
    prog = [p for p in q.recentProgress if p["numInputRows"] > 0]
    q.stop()
    durs = [p["durationMs"]["triggerExecution"] / 1000 for p in prog]
    x, y = np.array(lat), np.array(adj)
    return dict(cores=n, rate=rate, trigger="processingTime=0", samples=len(x), batches=len(durs),
                mean_batch_s=round(statistics.mean(durs), 3),
                p50_s=round(float(np.percentile(x, 50)), 3), p95_s=round(float(np.percentile(x, 95)), 3),
                p99_s=round(float(np.percentile(x, 99)), 3), max_s=round(float(x.max()), 3),
                adj_p50_s=round(float(np.percentile(y, 50)), 3), adj_p95_s=round(float(np.percentile(y, 95)), 3),
                adj_p99_s=round(float(np.percentile(y, 99)), 3), adj_max_s=round(float(y.max()), 3),
                meets_1s_p99_raw=bool(np.percentile(x, 99) <= 1.0), meets_1s_p99_adj=bool(np.percentile(y, 99) <= 1.0), loadavg_before=round(loadavg(), 2))


rows = []
for r in [int(v) for v in a.rates.split(",")]:
    rows.append(run(r))
    print(rows[-1], flush=True)
append_rows("e8_fraud.csv", rows)
spark.stop()
