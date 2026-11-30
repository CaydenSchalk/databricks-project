import json
import os
import statistics
import time
import urllib.request
from contextlib import contextmanager

from pyspark.sql import SparkSession


def time_action(label, action, quiet=False):
    t0 = time.perf_counter()
    out = action()
    elapsed = time.perf_counter() - t0
    if not quiet:
        print(f"{label}: {elapsed:.3f} s", flush=True)
    return out, elapsed


@contextmanager
def job_group(spark, name):
    sc = spark.sparkContext
    sc.setJobGroup(name, name, interruptOnCancel=False)
    try:
        yield
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)


def _get(url):
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read())


def stage_stats(spark, group, settle_s=1.0):
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    time.sleep(settle_s)
    jobs = [j for j in _get(f"{base}/jobs") if j.get("jobGroup") == group]
    stage_ids = sorted({s for j in jobs for s in j["stageIds"]})
    out = []
    for sid in stage_ids:
        for att in _get(f"{base}/stages/{sid}"):
            if att.get("status") != "COMPLETE":
                continue
            q = _get(f"{base}/stages/{sid}/{att['attemptId']}/taskSummary?quantiles=0.0,0.5,1.0")
            run = q["executorRunTime"]
            out.append(
                dict(
                    stage_id=sid,
                    name=att["name"][:80],
                    num_tasks=att["numTasks"],
                    executor_run_ms=att["executorRunTime"],
                    min_task_ms=run[0],
                    median_task_ms=run[1],
                    max_task_ms=run[2],
                    shuffle_read_bytes=att.get("shuffleReadBytes", 0),
                    shuffle_write_bytes=att.get("shuffleWriteBytes", 0),
                    input_bytes=att.get("inputBytes", 0),
                )
            )
    return out


def summarize_stages(stats):
    if not stats:
        return dict(num_stages=0, num_tasks=0, executor_run_ms=0)
    worst = max(stats, key=lambda s: s["max_task_ms"])
    return dict(
        num_stages=len(stats),
        num_tasks=sum(s["num_tasks"] for s in stats),
        executor_run_ms=sum(s["executor_run_ms"] for s in stats),
        worst_stage=worst["name"],
        worst_stage_tasks=worst["num_tasks"],
        worst_max_task_ms=worst["max_task_ms"],
        worst_median_task_ms=worst["median_task_ms"],
    )


def loadavg():
    return os.getloadavg()[0]


def median(xs):
    return statistics.median(xs)
