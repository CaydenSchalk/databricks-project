# Databricks notebook source
# MAGIC %md
# MAGIC # shopfast pipeline
# MAGIC same code as the local version but on unity catalog, with a volume and auto loader

# COMMAND ----------

import os, sys
sys.path.insert(0, os.path.abspath(".."))

from pyspark.sql import functions as F
from shopfast import uc
from shopfast.generate import HOT_STORE

CATALOG, SCHEMA = "workspace", "shopfast"
ROWS = 1_000_000
FQ = f"{CATALOG}.{SCHEMA}"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.landing")
ROOT = uc.volume_path(CATALOG, SCHEMA)
T = uc.names(FQ)
print(ROOT, T)

# COMMAND ----------

dbutils.fs.rm(f"{ROOT}/_checkpoints", True); dbutils.fs.rm(f"{ROOT}/_schemas", True)
for t in T.values():
    spark.sql(f"DROP TABLE IF EXISTS {t}")
uc.generate_to_volume(spark, ROOT, ROWS)
display(dbutils.fs.ls(ROOT))

# COMMAND ----------

spark.read.parquet(f"{ROOT}/stores").write.mode("overwrite").saveAsTable(T["dim_stores"])
uc.autoload_bronze(spark, ROOT, FQ, "pos")
uc.autoload_bronze(spark, ROOT, FQ, "vendor")
# running it again on the same files should add nothing
before = spark.table(T["bronze_sales"]).count()
uc.autoload_bronze(spark, ROOT, FQ, "pos")
assert spark.table(T["bronze_sales"]).count() == before
print("bronze rows:", before)

# COMMAND ----------

uc.build_silver_gold(spark, FQ)
spark.sql(f"ALTER TABLE {T['silver_sales']} CLUSTER BY (sale_date, store_id)")
spark.sql(f"ALTER TABLE {T['gold_store_15m']} CLUSTER BY (store_id, window_start)")
spark.sql(f"OPTIMIZE {T['silver_sales']}")
spark.sql(f"OPTIMIZE {T['gold_store_15m']}")
print(uc.verify(spark, FQ))

# COMMAND ----------

display(spark.table(T["silver_sales"]).groupBy("store_id").count().orderBy(F.desc("count")).limit(5))
print("hot store:", HOT_STORE)
uc.classify(spark.table(T["bronze_sales"]), spark.table(T["dim_stores"])).explain("formatted")

# COMMAND ----------

bi = spark.sql(f"""
  SELECT region, date_trunc('HOUR', window_start) AS hour, SUM(sales_amount) AS sales, SUM(txn_count) AS txns
  FROM {T['gold_store_15m']}
  WHERE window_start >= TIMESTAMP'2026-11-27 00:00:00' - INTERVAL 90 DAYS
  GROUP BY ALL ORDER BY hour, region""")
bi.explain("formatted")
display(bi)

# COMMAND ----------

# firmware 2.1 sends people_count as a decimal or null, those land in _rescued_data
sensors_bronze = (spark.read.format("json")
    .schema("store_id INT, sensor_id STRING, reading_ts TIMESTAMP, fw_version STRING, people_count INT, _rescued_data STRING")
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"{ROOT}/sensors")
    .drop("fw"))
parsed = sensors_bronze.withColumn(
    "people_count_dec",
    F.coalesce(F.col("people_count").cast("decimal(8,2)"),
               F.expr("try_cast(get_json_object(_rescued_data, '$.people_count') AS DECIMAL(8,2))")))
display(parsed.groupBy("fw_version",
                       F.col("people_count").isNull().alias("int_parse_failed"),
                       F.col("people_count_dec").isNull().alias("quarantine")).count())
