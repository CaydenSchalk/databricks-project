import csv
import json
import math

from analysis.sizing import BURST_HOURS, sources
from shopfast.spark_session import RESULTS

COST_PER_CORE_HOUR = 0.10
HEADROOM = 2.0
MIN_CORES_HA = 4
AUTOSCALE_LAG_S = 300
OFFLINE_MIN = 30
INGEST_S = 0.10
SLO_MARGIN = 0.10
DASH_SLO_S, FRAUD_SLO_S = 5.0, 1.0
BRONZE_RECON_CORES = 2


def _csv(name):
    p = RESULTS / name
    return list(csv.DictReader(open(p))) if p.exists() else []


def _pct(xs, q):
    xs = sorted(xs)
    k = (len(xs) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def dashboard_latency(burst):
    serve = max(float(r["cold_s"]) for r in _csv("e7_bi.csv") if r["query"] == "one_store_trend_90d")
    out = []
    for fname, interval in (("e5_stream.csv", 10), ("e5_ckpt100.csv", 100)):
        rows = [r for r in _csv(fname) if r["sink"] == "merge"]
        for c in sorted({int(r["cores"]) for r in rows}):
            cand = sorted((int(r["target_rate"]), r) for r in rows if int(r["cores"]) == c and int(r["target_rate"]) >= burst)
            if not cand:
                continue
            r = cand[0][1]
            b = [float(x) for x in r["batch_s_list"].split(";")]
            p95 = _pct(b, 0.95)
            spark_s = max(float(r["trigger_s"]), p95) + p95
            total = INGEST_S + spark_s + serve
            out.append(dict(delta_ckpt_interval=interval, cores=c, rate=int(r["target_rate"]), batch_p95_s=round(p95, 2),
                            spark_freshness_p95_s=round(spark_s, 2), serve_s=serve, ingest_s=INGEST_S,
                            end_to_end_p95_s=round(total, 2), fits=total <= DASH_SLO_S * (1 - SLO_MARGIN)))
    ok = [o for o in out if o["fits"]]
    best = min(ok, key=lambda o: (o["cores"], -o["delta_ckpt_interval"])) if ok else None
    return dict(table=out, chosen=best)


def fraud_latency(card_burst):
    rows = [r for r in _csv("e8_fraud.csv") if int(r["rate"]) >= card_burst]
    out = [dict(cores=int(r["cores"]), rate=int(r["rate"]), p99_raw_s=float(r["p99_s"]), p99_adj_s=float(r["adj_p99_s"]),
                end_to_end_p99_s=round(INGEST_S + float(r["adj_p99_s"]), 3)) for r in rows]
    for o in out:
        o["fits"] = o["end_to_end_p99_s"] <= FRAUD_SLO_S * (1 - SLO_MARGIN)
    ok = sorted(o["cores"] for o in out if o["fits"] and o["rate"] == min(x["rate"] for x in out))
    return dict(table=out, cores=ok[0] if ok else None)


def per_core_rate():
    p = RESULTS / "e5_max_sustainable.json"
    if not p.exists():
        raise SystemExit("run experiments.plots first (needs results/e5_max_sustainable.json)")
    m = json.loads(p.read_text())
    merge = {int(k.split("_c")[1]): v["max_rate_meets_5s_slo"] for k, v in m.items()
             if k.startswith("merge_c") and v["max_rate_meets_5s_slo"] > 0}
    if not merge:
        raise SystemExit("no merge-sink run met the 5 s target; see results/e5_summary.csv")
    rate = min(v / n for n, v in merge.items())
    return rate, m


def scenario(peak, burst, rate_core, mult, floor=MIN_CORES_HA):
    cp = max(floor, math.ceil(peak * HEADROOM / rate_core))
    cb = max(floor, math.ceil(burst * HEADROOM / rate_core))
    backlog = max(0.0, (burst - cp * rate_core) * AUTOSCALE_LAG_S)
    spare = cb * rate_core - burst
    always_on = cb * 24 * 30
    autoscale = (cp * 14 + MIN_CORES_HA * 10) * 30 + (cb - cp) * BURST_HOURS * 30
    return dict(workload_x=mult, peak_eps=round(peak), burst_eps=round(burst), cores_peak=cp, cores_burst=cb,
                backlog_events=round(backlog), drain_s=round(backlog / spare, 1) if spare > 0 else None,
                core_hours_always_on=always_on, core_hours_autoscale=autoscale,
                autoscale_saving_pct=round(100 * (1 - autoscale / always_on), 1))


def main():
    rate_core, m = per_core_rate()
    src = sources()
    peak = sum(r["peak_eps"] for r in src)
    burst = sum(r["burst_eps"] for r in src)
    pos_burst = next(r for r in src if r["source"] == "POS sales")["burst_eps"]

    card_burst = next(r for r in src if r["source"] == "Card authorizations")["burst_eps"]
    dash = dashboard_latency(burst)
    fraud = fraud_latency(card_burst)
    latency_cores = dash["chosen"]["cores"] if dash["chosen"] else MIN_CORES_HA
    fraud_cores = max(MIN_CORES_HA, fraud["cores"] or MIN_CORES_HA)
    throughput_cores = burst * HEADROOM / rate_core
    cores_peak = max(MIN_CORES_HA, latency_cores, math.ceil(peak * HEADROOM / rate_core))
    cores_burst = max(MIN_CORES_HA, latency_cores, math.ceil(burst * HEADROOM / rate_core))
    cap_peak = cores_peak * rate_core
    cap_burst = cores_burst * rate_core

    backlog = max(0.0, (burst - cap_peak) * AUTOSCALE_LAG_S)
    drain_s = backlog / (cap_burst - burst) if cap_burst > burst else math.inf

    hot_share = 20 / (20 + 499)
    store_backlog = pos_burst * hot_share * OFFLINE_MIN * 60
    spare = cap_burst - burst
    store_drain_s = store_backlog / spare if spare > 0 else math.inf
    max_offsets_per_trigger = int(spare * 0.5 * 2)

    side = fraud_cores + BRONZE_RECON_CORES
    platform_burst = cores_burst + side
    always_on = platform_burst * 24 * 30
    autoscale = ((cores_peak + side) * 14 + (MIN_CORES_HA + side) * 10) * 30 + (cores_burst - cores_peak) * BURST_HOURS * 30
    res = dict(
        measured_per_core_rows_s=round(rate_core, 1), e5=m, headroom=HEADROOM,
        peak_eps=round(peak, 1), burst_eps=round(burst, 1),
        throughput_cores_needed=round(throughput_cores, 2), latency_cores_dashboard=latency_cores,
        cores_at_peak=cores_peak, cores_at_burst=cores_burst,
        fraud_job_cores=fraud_cores, bronze_recon_cores=BRONZE_RECON_CORES, platform_cores_at_burst=platform_burst,
        dashboard_latency=dash, fraud_latency=fraud,
        note_cores="size is set by the measured p95 latency budget, not throughput (throughput needs < 1 core)"
                   if throughput_cores < latency_cores else "",
        burst_backlog_events=round(backlog), burst_drain_s=round(drain_s, 1),
        offline_store_backlog_events=round(store_backlog), offline_store_drain_s=round(store_drain_s, 2),
        max_offsets_per_trigger=max_offsets_per_trigger,
        core_hours_month_always_on=always_on, core_hours_month_autoscale=autoscale,
        usd_month_always_on=round(always_on * COST_PER_CORE_HOUR, 2),
        usd_month_autoscale=round(autoscale * COST_PER_CORE_HOUR, 2),
        assumptions=dict(cost_per_core_hour=COST_PER_CORE_HOUR, autoscale_lag_s=AUTOSCALE_LAG_S,
                         min_cores_ha=MIN_CORES_HA, offline_minutes=OFFLINE_MIN, ingest_s=INGEST_S,
                         slo_margin=SLO_MARGIN),
    )
    res["growth_sensitivity"] = [scenario(peak * m, burst * m, rate_core, m, latency_cores)
                                 for m in (1, 10, 50, 100)]
    (RESULTS / "perf_calcs.json").write_text(json.dumps(res, indent=2))
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
