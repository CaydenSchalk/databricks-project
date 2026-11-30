import argparse
import time

from experiments.common import EXP_LAKE, append_rows, cores
from shopfast.metrics import loadavg
from shopfast.spark_session import build_spark
from shopfast.streaming import run_rate

ap = argparse.ArgumentParser()
ap.add_argument("--rates", default="1000,2500,5000,10000,20000,40000,80000,160000,320000,640000")
ap.add_argument("--duration", type=int, default=60)
ap.add_argument("--trigger", type=int, default=2)
ap.add_argument("--sink", choices=["merge", "noop"], default="merge")
ap.add_argument("--delta-ckpt-interval", type=int, default=10,
                help="delta log checkpoint every n commits, try 100")
ap.add_argument("--out", default="e5_stream.csv")
a = ap.parse_args()

n = cores()
spark = build_spark(cores=n, shuffle_partitions=max(2 * n, 8), app="e5_stream", extra={
    "spark.sql.streaming.stateStore.providerClass":
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    "spark.sql.streaming.metricsEnabled": "true",
    "spark.databricks.delta.properties.defaults.checkpointInterval": str(a.delta_ckpt_interval),
})
run_rate(spark, 1000, n, EXP_LAKE / f"e5_warm_c{n}", duration_s=15, trigger_s=a.trigger, warmup_batches=0, sink=a.sink)

rows, fails = [], 0
for r in [int(x) for x in a.rates.split(",")]:
    la = loadavg()
    res = run_rate(spark, r, n, EXP_LAKE / f"e5_c{n}", duration_s=a.duration, trigger_s=a.trigger, sink=a.sink)
    res.update(delta_ckpt_interval=a.delta_ckpt_interval, loadavg_before=round(la, 2), timestamp=time.strftime("%Y-%m-%dT%H:%M:%S"))
    rows.append(res)
    print(res, flush=True)
    fails = 0 if res["keeps_up"] else fails + 1
    if fails >= 2:
        break

append_rows(a.out, rows)
spark.stop()
