import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results"

STORES, REGISTERS = 500, 12
SALES_PER_REGISTER_HR = 60
LINE_ITEMS = 8
SALE_EVENT_KB = 4.0
SENSORS_PER_STORE, SENSOR_PERIOD_S = 4, 10
BURST_X, BURST_HOURS = 10, 3
RETENTION_YEARS = 2

ASSUMPTIONS = {
    "open_hours_per_day": 14,
    "avg_load_fraction_of_peak": 0.40,
    "holiday_burst_days_per_year": 30,
    "card_share_of_sales": 0.70,
    "card_event_kb": 1.0,
    "sensor_event_kb": 0.5,
    "employees_per_store": 60,
    "workforce_events_per_employee_day": 4,
    "workforce_peak_to_avg": 5,
    "workforce_burst_x": 2,
    "workforce_event_kb": 0.5,
    "vendor_share_of_pos_sales": 0.10,
    "vendor_event_kb": 2.0,
    "products": 100_000, "product_row_kb": 1.0,
    "parquet_compression_ratio": 4.0,
    "kafka_partition_mb_s": 1.0,
    "kafka_partition_events_s": 1_000,
    "kafka_headroom": 2.0,
    "hot_store_factor": 20,
    "serial_fraction_pred": 0.03,
}
A = ASSUMPTIONS
SECONDS_OPEN_YEAR = A["open_hours_per_day"] * 3600 * 365


def sources():
    pos_peak = STORES * REGISTERS * SALES_PER_REGISTER_HR / 3600
    wf_avg = STORES * A["employees_per_store"] * A["workforce_events_per_employee_day"] / (A["open_hours_per_day"] * 3600)
    rows = [
        dict(source="POS sales", key="store_id", peak_eps=pos_peak, burst_eps=pos_peak * BURST_X, kb=SALE_EVENT_KB,
             note=f"{STORES}x{REGISTERS} registers x {SALES_PER_REGISTER_HR}/h; {LINE_ITEMS} line items per event"),
        dict(source="Card authorizations", key="card_token", peak_eps=pos_peak * A["card_share_of_sales"],
             burst_eps=pos_peak * BURST_X * A["card_share_of_sales"], kb=A["card_event_kb"],
             note="1 auth per card sale (70% card)"),
        dict(source="Traffic sensors", key="store_id", peak_eps=STORES * SENSORS_PER_STORE / SENSOR_PERIOD_S,
             burst_eps=STORES * SENSORS_PER_STORE / SENSOR_PERIOD_S, kb=A["sensor_event_kb"],
             note="fixed 10 s cadence: burst raises counts, not readings (replays add backlog, see Part 4)"),
        dict(source="Workforce", key="store_id", peak_eps=wf_avg * A["workforce_peak_to_avg"],
             burst_eps=wf_avg * A["workforce_peak_to_avg"] * A["workforce_burst_x"], kb=A["workforce_event_kb"],
             note="60 staff/store x 4 events/day, 5x concentrated at shift change"),
        dict(source="Vendor feed", key="store_id", peak_eps=pos_peak * A["vendor_share_of_pos_sales"],
             burst_eps=pos_peak * BURST_X * A["vendor_share_of_pos_sales"], kb=A["vendor_event_kb"],
             note="settled marketplace sales, up to 2 h late"),
    ]
    for r in rows:
        r["peak_mb_s"] = r["peak_eps"] * r["kb"] / 1000
        r["burst_mb_s"] = r["burst_eps"] * r["kb"] / 1000
        per_s_bytes = r["peak_eps"] * r["kb"] * 1000
        r["tb_year_at_peak"] = per_s_bytes * SECONDS_OPEN_YEAR / 1e12
        r["tb_year_at_burst"] = r["tb_year_at_peak"] * (r["burst_eps"] / r["peak_eps"])
        extra_burst = (r["burst_eps"] - r["peak_eps"]) * r["kb"] * 1000 * A["holiday_burst_days_per_year"] * BURST_HOURS * 3600
        r["tb_year_realistic_raw"] = (A["avg_load_fraction_of_peak"] * per_s_bytes * SECONDS_OPEN_YEAR + extra_burst) / 1e12
        r["tb_year_realistic_delta"] = r["tb_year_realistic_raw"] / A["parquet_compression_ratio"]
    return rows


def reference_data():
    return dict(stores_mb=STORES * 1.0 / 1000, products_mb=A["products"] * A["product_row_kb"] / 1000,
                staffing_plan_mb=STORES * 7 * 96 * 0.2 / 1000,
                note="all < 200 MB -> broadcastable to every executor (Part 4 joins)")


def kafka_partitions(src, consumer_tasks_wanted):
    by_bytes = src["burst_mb_s"] / A["kafka_partition_mb_s"]
    by_events = src["burst_eps"] / A["kafka_partition_events_s"]
    need = max(by_bytes, by_events) * A["kafka_headroom"]
    p = max(math.ceil(need), consumer_tasks_wanted)
    p = int(math.ceil(p / 6) * 6)
    out = dict(source=src["source"], key=src["key"], burst_need=round(need, 2), partitions=p)
    if src["key"] == "store_id":
        hf = A["hot_store_factor"]
        hot_share = hf / (hf + STORES - 1)
        mean = 1 / p
        hot_part = hot_share + (1 - hot_share) / p
        out.update(hot_share=round(hot_share, 4), hot_partition_vs_mean=round(hot_part / mean, 2),
                   hot_partition_eps=round(src["burst_eps"] * hot_part, 1))
    return out


def amdahl(s, n):
    return 1 / (s + (1 - s) / n)


def gustafson(s, n):
    return n - s * (n - 1)


def serial_fraction_estimate():
    serial_s, t1_s = 1.5 + 4.0, 180.0
    return dict(serial_s=serial_s, t1_s=t1_s, s=round(serial_s / t1_s, 3))


def speedup_table(s, cores=(1, 2, 4, 8, 16, 32, 64)):
    return [dict(cores=n, amdahl=round(amdahl(s, n), 2), amdahl_eff=round(amdahl(s, n) / n, 3),
                 gustafson=round(gustafson(s, n), 2), amdahl_limit=round(1 / s, 1)) for n in cores]


def md_table(rows, cols):
    fmt = lambda v: f"{v:,.3g}" if isinstance(v, float) and abs(v) < 1 else (f"{v:,.2f}" if isinstance(v, float) else str(v))
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    out += ["| " + " | ".join(fmt(r.get(c, "")) for c in cols) + " |" for r in rows]
    return "\n".join(out)


def main():
    src = sources()
    totals = {k: sum(r[k] for r in src) for k in ["peak_eps", "burst_eps", "peak_mb_s", "burst_mb_s",
                                                   "tb_year_at_peak", "tb_year_at_burst",
                                                   "tb_year_realistic_raw", "tb_year_realistic_delta"]}
    wanted = {"POS sales": 24, "Card authorizations": 12, "Traffic sensors": 12, "Workforce": 3, "Vendor feed": 6}
    kafka = [kafka_partitions(r, wanted[r["source"]]) for r in src]
    sf = serial_fraction_estimate()
    s = A["serial_fraction_pred"]
    tbl = speedup_table(s)
    alt_pos = dict(note="ALT reading: 4 KB per *line item* -> 32 KB per sale",
                   burst_mb_s=src[0]["burst_eps"] * LINE_ITEMS * 4 / 1000,
                   tb_year_realistic_raw=src[0]["tb_year_realistic_raw"] * LINE_ITEMS)
    res = dict(assumptions=A, sources=src, totals=totals, retention_tb_delta=totals["tb_year_realistic_delta"] * RETENTION_YEARS,
               reference=reference_data(), kafka=kafka, serial_fraction=sf, speedup=tbl, alt_pos=alt_pos,
               gold_rows_per_day=STORES * A["open_hours_per_day"] * 4,
               gold_rows_90d=STORES * A["open_hours_per_day"] * 4 * 90)
    OUT.mkdir(exist_ok=True)
    (OUT / "sizing.json").write_text(json.dumps(res, indent=2))

    md = ["# Part 1 sizing (generated by analysis/sizing.py)", "",
          md_table(src, ["source", "key", "peak_eps", "burst_eps", "kb", "peak_mb_s", "burst_mb_s",
                         "tb_year_at_peak", "tb_year_at_burst", "tb_year_realistic_raw", "tb_year_realistic_delta"]),
          "", f"Totals: {json.dumps({k: round(v, 3) for k, v in totals.items()})}",
          f"2-year retention (Delta, realistic): {res['retention_tb_delta']:.2f} TB", "",
          "## Kafka partitions", md_table(kafka, ["source", "key", "burst_need", "partitions", "hot_share",
                                                  "hot_partition_vs_mean", "hot_partition_eps"]), "",
          f"## Speedup predictions (s = {s})", md_table(tbl, ["cores", "amdahl", "amdahl_eff", "gustafson", "amdahl_limit"]),
          "", f"Serial-fraction estimate: {sf}", f"Alt POS reading: {alt_pos}",
          f"Gold rows/day: {res['gold_rows_per_day']:,}; 90 days: {res['gold_rows_90d']:,}"]
    (OUT / "sizing.md").write_text("\n".join(md) + "\n")
    print("\n".join(md))


if __name__ == "__main__":
    main()
