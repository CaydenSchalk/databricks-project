import csv
import os
import platform
import shutil
import subprocess
from pathlib import Path

from shopfast.spark_session import RESULTS, ROOT

LANDING = ROOT / "data" / "landing"
EXP_LAKE = ROOT / "data" / "exp"


def cores():
    return int(os.environ.get("SHOPFAST_CORES", "1"))


def append_rows(name, rows):
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / name
    new = not path.exists()
    keys = list(rows[0].keys())
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)
    print(f"appended {len(rows)} rows -> {path}", flush=True)


def fresh_lake(tag):
    p = EXP_LAKE / tag
    shutil.rmtree(p, ignore_errors=True)
    return p


def affinity():
    try:
        cpus = sorted(os.sched_getaffinity(0))
        return f"{cpus[0]}-{cpus[-1]}" if cpus == list(range(cpus[0], cpus[-1] + 1)) else ",".join(map(str, cpus))
    except AttributeError:
        return "n/a"


def hardware():
    cpu = subprocess.run(["lscpu"], capture_output=True, text=True).stdout
    model = next((l.split(":", 1)[1].strip() for l in cpu.splitlines() if l.startswith("Model name")), platform.processor())
    mem_kb = int(next(l.split()[1] for l in open("/proc/meminfo") if l.startswith("MemTotal")))
    return dict(cpu=model, logical_cpus=os.cpu_count(), mem_gb=round(mem_kb / 1024**2, 1),
                os=platform.platform(), python=platform.python_version(), pinned_cpus=affinity())


def warmup(spark):
    from shopfast.pipeline import run_batch
    smoke = LANDING / "smoke"
    if smoke.exists():
        run_batch(spark, smoke, fresh_lake(f"warmup_c{cores()}"), quiet=True)
