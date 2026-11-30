import argparse
import json
import os
import time

from experiments.common import LANDING, append_rows, cores, fresh_lake, hardware, warmup
from shopfast.metrics import loadavg
from shopfast.pipeline import run_batch, verify
from shopfast.spark_session import RESULTS, build_spark

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=["strong", "weak"], required=True)
ap.add_argument("--trials", type=int, default=3)
ap.add_argument("--shuffle-partitions", type=int, default=64)
ap.add_argument("--out", default=None, help="CSV name override (e.g. for control runs)")
a = ap.parse_args()

n = cores()
landing = LANDING / ("main_10m" if a.mode == "strong" else f"weak_{n}x")
spark = build_spark(cores=n, shuffle_partitions=a.shuffle_partitions, app=f"e_{a.mode}")
hw = hardware()
if not a.out:
    (RESULTS / "hardware.json").write_text(json.dumps(hw, indent=2))
print(hw, flush=True)
warmup(spark)

rows = []
for trial in range(1, a.trials + 1):
    lake = fresh_lake(f"{a.mode}_c{n}")
    la = loadavg()
    t = run_batch(spark, landing, lake, collect_stats=True)
    if trial == 1:
        v = verify(spark, lake)
        print(v, flush=True)
    s = t["summary"]
    rows.append(dict(mode=a.mode, cores=n, trial=trial, rows=v["unique_events"],
                     bronze_rows=v["bronze_rows"], shuffle_partitions=a.shuffle_partitions,
                     dim_s=round(t["dim_s"], 3), bronze_s=round(t["bronze_s"], 3), silver_s=round(t["silver_s"], 3),
                     gold_s=round(t["gold_s"], 3), total_s=round(t["total_s"], 3),
                     num_tasks=s["num_tasks"], executor_run_s=round(s["executor_run_ms"] / 1000, 2),
                     loadavg_before=round(la, 2), pinned_cpus=hw["pinned_cpus"],
                     jvm_opts=os.environ.get("SHOPFAST_JVM_OPTS", ""),
                     timestamp=time.strftime("%Y-%m-%dT%H:%M:%S")))
    print(rows[-1], flush=True)

append_rows(a.out or f"e{'1' if a.mode == 'strong' else '2'}_{a.mode}.csv", rows)
spark.stop()
