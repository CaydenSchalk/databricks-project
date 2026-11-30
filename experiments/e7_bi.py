import statistics
import time

from pyspark.sql import functions as F

from experiments.common import append_rows, cores, fresh_lake
from shopfast.generate import stores_df
from shopfast.spark_session import build_spark

DAYS, WINDOWS_PER_DAY = 90, 56
n = cores()
spark = build_spark(cores=n, app="e7_bi")
path = fresh_lake("e7_gold90") / "gold"

stores = stores_df(spark).select("store_id", "region")
rows = 500 * WINDOWS_PER_DAY * DAYS
g = (spark.range(rows)
     .withColumn("store_id", (F.col("id") % 500 + 1).cast("int"))
     .withColumn("slot", (F.col("id") / 500).cast("long"))
     .withColumn("window_start", F.expr("timestamp'2026-08-30 08:00:00'")
                 + F.make_dt_interval(F.floor(F.col("slot") / WINDOWS_PER_DAY).cast("int"),
                                      F.lit(0), (F.col("slot") % WINDOWS_PER_DAY * 15).cast("int"), F.lit(0)))
     .withColumn("sales_amount", (F.pmod(F.xxhash64("id"), F.lit(900000)) / 100 + 500).cast("decimal(18,2)"))
     .withColumn("txn_count", (F.pmod(F.xxhash64("id", F.lit(1)), F.lit(80)) + 5).cast("long"))
     .join(F.broadcast(stores), "store_id")
     .select("store_id", "region", "window_start", "sales_amount", "txn_count"))
spark.sql(f"CREATE TABLE delta.`{path}` (store_id INT, region STRING, window_start TIMESTAMP, "
          f"sales_amount DECIMAL(18,2), txn_count BIGINT) USING delta CLUSTER BY (store_id, window_start)")
g.write.format("delta").mode("append").save(str(path))
spark.sql(f"OPTIMIZE delta.`{path}`")
files = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").select("numFiles", "sizeInBytes").first()

T = f"delta.`{path}`"
QUERIES = {
    "region_by_day_90d": f"""SELECT region, date(window_start) d, sum(sales_amount) s, sum(txn_count) c
                             FROM {T} WHERE window_start >= timestamp'2026-11-28' - INTERVAL 90 DAYS
                             GROUP BY region, date(window_start) ORDER BY d, region""",
    "one_store_trend_90d": f"""SELECT date(window_start) d, sum(sales_amount) s FROM {T}
                               WHERE store_id = 42 GROUP BY d ORDER BY d""",
    "top10_stores_last_week": f"""SELECT store_id, sum(sales_amount) s FROM {T}
                                  WHERE window_start >= timestamp'2026-11-21' GROUP BY store_id
                                  ORDER BY s DESC LIMIT 10""",
}
out = []
for name, sql in QUERIES.items():
    t0 = time.perf_counter(); spark.sql(sql).collect(); cold = time.perf_counter() - t0
    warm = []
    for _ in range(5):
        t0 = time.perf_counter(); spark.sql(sql).collect(); warm.append(time.perf_counter() - t0)
    out.append(dict(cores=n, query=name, gold_rows=rows, files=files["numFiles"],
                    size_mb=round(files["sizeInBytes"] / 1e6, 1), cold_s=round(cold, 3),
                    warm_median_s=round(statistics.median(warm), 3), meets_3s=max(cold, max(warm)) <= 3.0))
    print(out[-1], flush=True)
append_rows("e7_bi.csv", out)
