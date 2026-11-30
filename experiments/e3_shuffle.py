import argparse
import time
from pathlib import Path

from experiments.common import LANDING, append_rows, cores, fresh_lake, warmup
from shopfast.metrics import loadavg
from shopfast.pipeline import run_batch, tables
from shopfast.spark_session import build_spark

ap = argparse.ArgumentParser()
ap.add_argument("--trials", type=int, default=3)
ap.add_argument("--partitions", default="")
ap.add_argument("--aqe-coalesce", action="store_true", help="re-run the sweep with AQE coalescing on")
a = ap.parse_args()

n = cores()
parts = [int(p) for p in a.partitions.split(",")] if a.partitions else sorted({2 * n, 32, 64, 200, 500, 1000, 2000})
spark = build_spark(cores=n, coalesce=a.aqe_coalesce, app="e3_shuffle")
warmup(spark)

rows = []
for p in parts:
    spark.conf.set("spark.sql.shuffle.partitions", str(p))
    for trial in range(1, a.trials + 1):
        lake = fresh_lake(f"e3_c{n}")
        la = loadavg()
        t = run_batch(spark, LANDING / "main_10m", lake, collect_stats=True, quiet=True)
        s = t["summary"]
        silver_files = len(list(Path(tables(lake)["silver_sales"]).glob("*.parquet")))
        wall = t["total_s"]
        exec_s = s["executor_run_ms"] / 1000
        rows.append(dict(cores=n, shuffle_partitions=p, aqe_coalesce=a.aqe_coalesce, trial=trial,
                         total_s=round(wall, 3), silver_s=round(t["silver_s"], 3), gold_s=round(t["gold_s"], 3),
                         num_tasks=s["num_tasks"], executor_run_s=round(exec_s, 2),
                         overhead_ms_per_task=round(1000 * max(0.0, wall * n - exec_s) / s["num_tasks"], 2),
                         silver_files=silver_files, loadavg_before=round(la, 2),
                         timestamp=time.strftime("%Y-%m-%dT%H:%M:%S")))
        print(rows[-1], flush=True)

append_rows("e3_shuffle.csv", rows)
spark.stop()
