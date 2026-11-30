import argparse
import calendar
import datetime as dt
import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shopfast.spark_session import ROOT, build_spark

NUM_STORES = 500
REGISTERS = 12
HOT_STORE = 42
DAY_START = dt.datetime(2026, 11, 27, 8, 0, 0)
DAY_SECONDS = 14 * 3600
DAY_START_EPOCH = calendar.timegm(DAY_START.timetuple())
REGIONS = ["NORTHEAST", "SOUTHEAST", "MIDWEST", "SOUTHWEST", "WEST"]
WATERMARK_MIN = 10


def u(col, seed, mod=1_000_000):
    return F.pmod(F.xxhash64(col, F.lit(seed)), F.lit(mod)).cast("double") / F.lit(float(mod))


def stores_df(spark):
    return spark.range(1, NUM_STORES + 1).select(
        F.col("id").cast("int").alias("store_id"),
        F.format_string("ShopFast #%03d", F.col("id")).alias("store_name"),
        F.element_at(F.array(*[F.lit(r) for r in REGIONS]), (F.pmod(F.col("id"), F.lit(5)) + 1).cast("int")).alias("region"),
        (F.lit(20_000) + F.pmod(F.xxhash64("id", F.lit(3)), F.lit(60_000))).cast("int").alias("sq_ft"),
        F.lit(REGISTERS).alias("registers"),
    )


def _store_col(idcol, hot_factor, seed):
    hot_frac = hot_factor / (hot_factor + NUM_STORES - 1)
    k = F.pmod(F.xxhash64(idcol, F.lit(seed + 1)), F.lit(NUM_STORES - 1)) + 1
    other = F.when(k < HOT_STORE, k).otherwise(k + 1)
    return F.when(u(idcol, seed) < hot_frac, F.lit(HOT_STORE)).otherwise(other).cast("int")


def _amount(idcol, seed):
    items = (F.pmod(F.xxhash64(idcol, F.lit(seed)), F.lit(15)) + 1).cast("int")
    unit_cents = F.pmod(F.xxhash64(idcol, F.lit(seed + 1)), F.lit(3800)) + 199
    amount = ((items * unit_cents).cast("decimal(14,0)") / F.lit(100)).cast("decimal(12,2)")
    return items, amount


def pos_sales_df(spark, rows, hot_factor=20.0, dup_rate=0.02, late_rate=0.01,
                 very_late_rate=0.0005, invalid_rate=0.0005, partitions=None):
    partitions = partitions or max(8, rows // 500_000)
    base = spark.range(0, rows, 1, partitions)
    i = F.col("id")
    items, amount = _amount(i, 5)
    inv = u(i, 7)
    amount = (F.when(inv < invalid_rate / 2, F.lit(None).cast("decimal(12,2)"))
               .when(inv < invalid_rate, -amount)
               .otherwise(amount))
    pay = u(i, 8)
    payment = F.when(pay < 0.70, "CARD").when(pay < 0.90, "CASH").otherwise("MOBILE")
    event_ts = F.lit(DAY_START_EPOCH).cast("double") + F.floor(u(i, 4) * DAY_SECONDS) + u(i, 41, 1000)
    late = u(i, 9)
    lag_s = (F.when(late < very_late_rate, 24 * 3600 + u(i, 12) * 3600)
              .when(late < late_rate, 15 * 60 + u(i, 12) * 105 * 60)
              .otherwise(0.2 + u(i, 13) * 4.8))
    sales = base.select(
        i.alias("seq"),
        F.format_string("POS-%012d", i).alias("event_id"),
        _store_col(i, hot_factor, 1).alias("store_id"),
        (F.pmod(F.xxhash64(i, F.lit(3)), F.lit(REGISTERS)) + 1).cast("int").alias("register_id"),
        F.timestamp_seconds(event_ts).alias("event_time"),
        F.timestamp_seconds(event_ts + lag_s).alias("ingest_ts"),
        items.alias("item_count"),
        amount.alias("amount"),
        payment.alias("payment_type"),
        F.when(payment == "CARD", F.concat(F.lit("400000"), F.lpad(F.pmod(F.xxhash64(i, F.lit(14)), F.lit(10**10)).cast("string"), 10, "0")))
         .alias("card_number"),
        F.lit("pos").alias("source"),
    )
    dups = (sales.filter(u(F.col("seq"), 10) < dup_rate)
                 .withColumn("ingest_ts", F.timestamp_seconds(F.unix_micros("ingest_ts") / 1e6 + 1 + u(F.col("seq"), 11) * 599)))
    return sales.unionByName(dups).drop("seq")


def vendor_sales_df(spark, rows, partitions=4):
    base = spark.range(0, rows, 1, partitions)
    i = F.col("id")
    items, amount = _amount(i, 105)
    event_ts = F.lit(DAY_START_EPOCH).cast("double") + F.floor(u(i, 104) * DAY_SECONDS)
    lag_s = F.when(u(i, 109) < 0.01, 24 * 3600 + u(i, 112) * 3600).otherwise(5 * 60 + u(i, 112) * 115 * 60)
    return base.select(
        F.format_string("VND-%010d", i).alias("event_id"),
        _store_col(i, 1.0, 101).alias("store_id"),
        F.lit(0).alias("register_id"),
        F.timestamp_seconds(event_ts).alias("event_time"),
        F.timestamp_seconds(event_ts + lag_s).alias("ingest_ts"),
        items.alias("item_count"),
        amount.alias("amount"),
        F.lit("MARKETPLACE").alias("payment_type"),
        F.lit(None).cast("string").alias("card_number"),
        F.lit("vendor").alias("source"),
    )


def sensors_df(spark, minutes=60):
    readings_per_sensor = minutes * 6
    n = NUM_STORES * 4 * readings_per_sensor
    base = spark.range(0, n, 1, 8)
    i = F.col("id")
    sensor = F.floor(i / readings_per_sensor)
    k = F.pmod(i, F.lit(readings_per_sensor))
    v2 = k >= readings_per_sensor // 2
    count = F.pmod(F.xxhash64(i, F.lit(201)), F.lit(40))
    people = (F.when(~v2, count.cast("string"))
               .when(u(i, 202) < 0.01, F.lit(None))
               .otherwise(F.format_string("%.1f", count.cast("double") + u(i, 203))))
    df = base.select(
        (F.floor(sensor / 4) + 1).cast("int").alias("store_id"),
        F.format_string("S%03d-E%d", F.floor(sensor / 4) + 1, F.pmod(sensor, F.lit(4)) + 1).alias("sensor_id"),
        F.timestamp_seconds(F.lit(DAY_START_EPOCH) + k * 10).alias("reading_ts"),
        F.when(v2, "2.1").otherwise("1.4").alias("fw_version"),
        people.alias("people_count"),
    )
    resent = df.filter(u(F.col("reading_ts").cast("long") + F.length("sensor_id"), 204) < 0.01)
    return df.unionByName(resent)


def write_sensors(spark, path, minutes=60):
    df = sensors_df(spark, minutes)
    df.filter("fw_version = '1.4'").withColumn("people_count", F.col("people_count").cast("int")) \
      .write.mode("overwrite").json(f"{path}/fw=1.4")
    df.filter("fw_version = '2.1'").write.mode("overwrite").json(f"{path}/fw=2.1")


def generate(spark, out, rows, hot_factor=20.0, vendor_frac=0.02,
             with_sensors=False, **kw):
    out = Path(out)
    if out.exists():
        shutil.rmtree(out)
    pos_sales_df(spark, rows, hot_factor=hot_factor, **kw).write.parquet(str(out / "pos"))
    vendor_sales_df(spark, max(1, int(rows * vendor_frac))).write.parquet(str(out / "vendor"))
    stores_df(spark).coalesce(1).write.parquet(str(out / "stores"))
    if with_sensors:
        write_sensors(spark, str(out / "sensors"))
    return dict(out=str(out), rows=rows, hot_factor=hot_factor)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=10_000_000)
    ap.add_argument("--hot-factor", type=float, default=20.0)
    ap.add_argument("--out", default=str(ROOT / "data/landing/main_10m"))
    ap.add_argument("--with-sensors", action="store_true")
    a = ap.parse_args()
    spark = build_spark(app="generate")
    print(generate(spark, Path(a.out), a.rows, a.hot_factor, with_sensors=a.with_sensors))
    spark.stop()


if __name__ == "__main__":
    main()
