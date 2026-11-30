import os
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
RESULTS = ROOT / "results"
EVENT_LOG_DIR = ROOT / "logs" / "events"


def build_spark(
    cores=None,
    shuffle_partitions=None,
    aqe=True,
    skew_join=True,
    coalesce=True,
    app="shopfast",
    driver_memory="10g",
    extra=None,
):
    cores = cores or int(os.environ.get("SHOPFAST_CORES", "2"))
    shuffle_partitions = shuffle_partitions or max(2 * cores, 8)
    EVENT_LOG_DIR.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName(f"{app}-c{cores}")
        .master(f"local[{cores}]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.skewJoin.enabled", str(skew_join).lower())
        .config("spark.sql.adaptive.coalescePartitions.enabled", str(coalesce).lower())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", EVENT_LOG_DIR.as_uri())
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.retainedJobs", "5000")
        .config("spark.ui.retainedStages", "10000")
        .config("spark.sql.ui.retainedExecutions", "2000")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.databricks.delta.properties.defaults.checkpointInterval", "10")
    )
    jvm_opts = os.environ.get("SHOPFAST_JVM_OPTS")
    if jvm_opts:
        builder = builder.config("spark.driver.extraJavaOptions", jvm_opts)
    for k, v in (extra or {}).items():
        builder = builder.config(k, str(v))

    from delta import configure_spark_with_delta_pip

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
