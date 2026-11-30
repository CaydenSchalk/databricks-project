from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shopfast.generate import pos_sales_df, stores_df, vendor_sales_df, write_sensors
from shopfast.pipeline import WINDOW, check_invariants, classify, to_gold

TABLES = ("bronze_sales", "silver_sales", "quarantine_sales", "gold_store_15m", "dim_stores")


def names(schema):
    return {t: f"{schema}.{t}" for t in TABLES}


def volume_path(catalog, schema, volume="landing"):
    return f"/Volumes/{catalog}/{schema}/{volume}"


def generate_to_volume(spark, root, rows, hot_factor=20.0, sensors=True):
    pos_sales_df(spark, rows, hot_factor=hot_factor, partitions=8).write.mode("overwrite").parquet(f"{root}/pos")
    vendor_sales_df(spark, max(1, rows // 50)).write.mode("overwrite").parquet(f"{root}/vendor")
    stores_df(spark).coalesce(1).write.mode("overwrite").parquet(f"{root}/stores")
    if sensors:
        write_sensors(spark, f"{root}/sensors", minutes=10)


def autoload_bronze(spark, root, schema, sub):
    n = names(schema)
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{root}/_schemas/{sub}")
        .load(f"{root}/{sub}")
        .withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_bronze_ts", F.current_timestamp())
        .writeStream.option("checkpointLocation", f"{root}/_checkpoints/bronze_{sub}")
        .trigger(availableNow=True)
        .toTable(n["bronze_sales"])
        .awaitTermination())


def build_silver_gold(spark, schema):
    n = names(schema)
    c = classify(spark.table(n["bronze_sales"]), spark.table(n["dim_stores"]))
    c.filter("reject_reason IS NULL").drop("reject_reason").write.mode("overwrite") \
     .option("overwriteSchema", "true").saveAsTable(n["silver_sales"])
    c.filter("reject_reason IS NOT NULL").write.mode("overwrite") \
     .option("overwriteSchema", "true").saveAsTable(n["quarantine_sales"])
    to_gold(spark.table(n["silver_sales"])).write.mode("overwrite") \
     .option("overwriteSchema", "true").saveAsTable(n["gold_store_15m"])


def verify(spark, schema):
    n = names(schema)
    return check_invariants(*(spark.table(n[t]) for t in ("bronze_sales", "silver_sales", "quarantine_sales", "gold_store_15m")))


# merge fails if the new rows are missing columns like _rescued_data
def _align(df, target):
    have = set(df.columns)
    return df.select(*[(F.col(f.name) if f.name in have else F.lit(None)).cast(f.dataType).alias(f.name)
                       for f in target.fields])


def incremental_update(spark, schema, new_raw):
    n = names(schema)
    new_raw = _align(new_raw.withColumn("_bronze_ts", F.current_timestamp()), spark.table(n["bronze_sales"]).schema)
    new_raw.write.mode("append").saveAsTable(n["bronze_sales"])
    c = classify(new_raw, spark.table(n["dim_stores"]))
    valid = c.filter("reject_reason IS NULL").drop("reject_reason")
    (DeltaTable.forName(spark, n["silver_sales"]).alias("t")
        .merge(valid.alias("s"), "t.event_id = s.event_id").whenNotMatchedInsertAll().execute())
    (DeltaTable.forName(spark, n["quarantine_sales"]).alias("t")
        .merge(c.filter("reject_reason IS NOT NULL").alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll().execute())
    keys = valid.select("store_id", F.window("event_time", WINDOW).start.alias("window_start")).distinct()
    silver_hit = spark.table(n["silver_sales"]).join(F.broadcast(keys.select("store_id").distinct()), "store_id")
    fresh = to_gold(silver_hit).join(F.broadcast(keys), ["store_id", "window_start"])
    (DeltaTable.forName(spark, n["gold_store_15m"]).alias("t")
        .merge(fresh.alias("s"), "t.store_id = s.store_id AND t.window_start = s.window_start")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    return keys
