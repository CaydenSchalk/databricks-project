import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from analysis.sizing import ASSUMPTIONS, amdahl, gustafson, sources
from shopfast.spark_session import RESULTS

FONT = float(os.environ.get("SHOPFAST_PLOT_FONT", "10"))
FIGS = RESULTS / ("figs" if FONT == 10 else "figs_report")
C1, C2, C3 = "#257de0", "#f47230", "#00b894"
REF = "#9c9c9c"
TEXT, TEXT2 = "#191919", "#666666"
S_PRED = ASSUMPTIONS["serial_fraction_pred"]

plt.rcParams.update({
    "figure.dpi": 150, "savefig.dpi": 200, "font.size": FONT, "axes.titlesize": FONT + 1, "axes.titleweight": "bold",
    "axes.edgecolor": "#cccccc", "axes.labelcolor": TEXT2, "xtick.color": TEXT2, "ytick.color": TEXT2,
    "axes.grid": True, "axes.axisbelow": True, "grid.color": "#ececec", "grid.linewidth": 0.8, "axes.spines.top": False,
    "axes.spines.right": False, "lines.linewidth": 2, "lines.markersize": 7, "legend.frameon": False,
    "text.color": TEXT,
})


def save(fig, name):
    FIGS.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(FIGS / name, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote", FIGS / name)


def load(name):
    p = RESULTS / name
    return pd.read_csv(p) if p.exists() else None


def karp_flatt(S, N):
    return np.where(N > 1, (1 / S - 1 / N) / (1 - 1 / np.where(N > 1, N, 2)), np.nan)


def fit_amdahl_s(N, S):
    m = N > 1
    x, y = 1 - 1 / N[m], 1 / S[m] - 1 / N[m]
    return float((x * y).sum() / (x * x).sum())


def e1():
    df = load("e1_strong.csv")
    if df is None:
        return None
    g = df.groupby("cores").agg(total_s=("total_s", "median"), silver_s=("silver_s", "median"),
                                bronze_s=("bronze_s", "median"), gold_s=("gold_s", "median"),
                                runs=("trial", "count"), loadavg=("loadavg_before", "mean")).reset_index()
    t1 = g.loc[g.cores == 1, "total_s"].iloc[0]
    N = g.cores.to_numpy(float)
    g["speedup"] = t1 / g.total_s
    g["efficiency"] = g.speedup / g.cores
    g["karp_flatt_e"] = karp_flatt(g.speedup.to_numpy(), N)
    s_fit = fit_amdahl_s(N, g.speedup.to_numpy())
    g["amdahl_pred"] = [amdahl(S_PRED, n) for n in N]
    g["amdahl_fit"] = [amdahl(s_fit, n) for n in N]
    ctl = load("e1_g1_control.csv")
    t1_g1 = float(ctl.total_s.median()) if ctl is not None else None
    if t1_g1:
        g["speedup_g1_base"] = t1_g1 / g.total_s
        g.loc[g.cores == 1, "speedup_g1_base"] = 1.0
        g["karp_flatt_e_g1_base"] = karp_flatt(g.speedup_g1_base.to_numpy(), N)
        s_fit_g1 = fit_amdahl_s(N, g.speedup_g1_base.to_numpy())
    g.round(4).to_csv(RESULTS / "e1_summary.csv", index=False)

    nn = np.linspace(1, N.max(), 100)
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    ax.plot(nn, nn, "--", color=REF, lw=1.5, label="Ideal (S = N)")
    ax.plot(nn, [amdahl(S_PRED, n) for n in nn], color=C2, label=f"Part 1 prediction, Amdahl s = {S_PRED}")
    ax.plot(nn, [amdahl(s_fit, n) for n in nn], ":", color=C1, lw=1.5, label=f"Amdahl fit to measured, s = {s_fit:.3f}")
    ax.plot(N, g.speedup, "o-", color=C1, label="Measured (median of 3)", zorder=5)
    for n, s in list(zip(N, g.speedup))[1:]:
        ax.annotate(f"{s:.2f}x", (n, s), textcoords="offset points", xytext=(6, -12), color=TEXT2, fontsize=9)
    ax.set(xlabel="Cores (local[N], pinned E-cores)", ylabel="Speedup T1 / TN",
           title="E1 strong scaling, 10.2M events", xticks=N)
    ax.legend(loc="upper left")
    save(fig, "e1_speedup.png")

    fig, (a, b) = plt.subplots(1, 2, figsize=(9, 3.6))
    a.bar(g.cores.astype(str), g.efficiency, color=C1, width=0.6)
    a.axhline(1, color=REF, ls="--", lw=1.2)
    a.set(title="Parallel efficiency S/N", xlabel="Cores", ylim=(0, 1.15))
    for i, v in enumerate(g.efficiency):
        a.text(i, v + 0.02, f"{v:.2f}", ha="center", color=TEXT2, fontsize=9)
    m = g.cores > 1
    b.bar(g.cores[m].astype(str), g.karp_flatt_e[m], color=C1, width=0.6)
    b.axhline(S_PRED, color=C2, lw=1.5, label=f"predicted s = {S_PRED}")
    b.set(title="Karp-Flatt serial fraction e", xlabel="Cores")
    b.legend(loc="upper right")
    for i, v in enumerate(g.karp_flatt_e[m]):
        b.text(i, v, f"{v:.3f}", ha="center", va="bottom", color=TEXT2, fontsize=9)
    save(fig, "e1_efficiency_karpflatt.png")

    fig, ax = plt.subplots(figsize=(6.4, 3.8))
    x = np.arange(len(g))
    bottom = np.zeros(len(g))
    for col, c, lab in [("bronze_s", C1, "Bronze (scan + write)"), ("silver_s", C2, "Silver (dedup window, join)"),
                        ("gold_s", C3, "Gold (15-min aggregate)")]:
        ax.bar(x, g[col], bottom=bottom, color=c, width=0.6, label=lab, edgecolor="white", linewidth=2)
        bottom += g[col]
    ax.set(xticks=x, xticklabels=g.cores, xlabel="Cores", ylabel="Seconds (median)", title="E1 runtime by stage")
    ax.legend()
    save(fig, "e1_stage_breakdown.png")
    return dict(s_fit=s_fit, table=g)


def e2():
    df = load("e2_weak.csv")
    if df is None:
        return None
    g = df.groupby("cores").agg(total_s=("total_s", "median"), rows=("rows", "first")).reset_index()
    t1 = g.loc[g.cores == 1, "total_s"].iloc[0]
    ctl = load("e2_g1_control.csv")
    if ctl is not None:
        g["weak_efficiency_g1_base"] = float(ctl.total_s.median()) / g.total_s
    aux_t1 = load("e_aux_control_weak.csv")
    if aux_t1 is not None:
        g["weak_efficiency_aux_base"] = float(aux_t1.total_s.median()) / g.total_s
    g["weak_efficiency"] = t1 / g.total_s
    g["scaled_speedup"] = g.cores * g.weak_efficiency
    g["gustafson_pred"] = [gustafson(S_PRED, n) for n in g.cores]
    g["runtime_per_million_rows_per_core"] = g.total_s / (g.rows / 1e6 / g.cores)
    g.round(4).to_csv(RESULTS / "e2_summary.csv", index=False)

    fig, (a, b) = plt.subplots(1, 2, figsize=(9.5, 3.8))
    a.plot(g.cores, g.total_s, "o-", color=C1, label="Measured")
    a.axhline(t1, color=REF, ls="--", lw=1.5, label="Ideal (constant = T1)")
    aux = load("e_aux_control_weak.csv")
    if ctl is not None:
        a.plot([1], [ctl.total_s.median()], "s", color=C2, label="T1, forced G1 GC (control)")
    if aux is not None:
        a.plot([1], [aux.total_s.median()], "D", color=C3, label="T1, local[1] on 2 CPUs (control)")
    a.set(xlabel="Cores (data = 1.25M x N)", ylabel="Runtime (s)", title="E2 weak scaling runtime", xticks=g.cores,
          ylim=(0, max(g.total_s.max(), ctl.total_s.median() if ctl is not None else 0) * 1.15))
    a.legend(loc="lower right", fontsize=8)
    nn = np.linspace(1, g.cores.max(), 100)
    b.plot(nn, nn, "--", color=REF, lw=1.5, label="Ideal")
    b.plot(nn, [gustafson(S_PRED, n) for n in nn], color=C2, label=f"Gustafson, s = {S_PRED}")
    b.plot(g.cores, g.scaled_speedup, "o-", color=C1, label="Measured N*T1/TN")
    if aux_t1 is not None:
        b.plot(g.cores, g.cores * g.weak_efficiency_aux_base, "D-", color=C3,
               label="Measured, T1 from local[1] on 2 CPUs")
    b.set(xlabel="Cores", ylabel="Scaled speedup", title="Scaled speedup vs. Gustafson", xticks=g.cores)
    b.legend(loc="upper left", fontsize=8)
    save(fig, "e2_weak.png")
    return dict(table=g)


def e3():
    df = load("e3_shuffle.csv")
    if df is None:
        return None
    g = df.groupby(["shuffle_partitions", "aqe_coalesce"]).agg(
        total_s=("total_s", "median"), num_tasks=("num_tasks", "median"),
        overhead_ms_per_task=("overhead_ms_per_task", "median"), silver_files=("silver_files", "median"),
        cores=("cores", "first")).reset_index()
    g.round(3).to_csv(RESULTS / "e3_summary.csv", index=False)
    g = g[~g.aqe_coalesce]
    n = int(g.cores.iloc[0])
    fig, (a, b) = plt.subplots(1, 2, figsize=(9.5, 3.8))
    a.plot(g.shuffle_partitions, g.total_s, "o-", color=C1)
    a.set(xscale="log", xlabel=f"spark.sql.shuffle.partitions (N = {n} cores)", ylabel="Runtime (s)",
          title="E3 runtime vs. shuffle partitions", ylim=(0, None))
    slope, icept = np.polyfit(g.num_tasks, g.total_s, 1)
    b.plot(g.num_tasks, g.total_s, "o", color=C1, label="Measured")
    xx = np.linspace(0, g.num_tasks.max() * 1.05, 50)
    b.plot(xx, icept + slope * xx, "--", color=REF, lw=1.5,
           label=f"Fit: {1000 * slope:.1f} ms wall per task (x{n} slots = {1000 * slope * n:.0f} ms)")
    for p_, t_, k in [r for r in zip(g.shuffle_partitions, g.total_s, g.num_tasks) if r[0] >= 200]:
        b.annotate(f"{p_}", (k, t_), textcoords="offset points", xytext=(6, -12), color=TEXT2, fontsize=8)
    b.set(xlabel="Tasks launched (whole pipeline)", ylabel="Runtime (s)", title="Each extra task has a fixed cost",
          ylim=(0, None))
    b.legend(loc="upper left", fontsize=8)
    g = g.assign(marginal_ms_per_task=round(1000 * slope, 2))
    save(fig, "e3_shuffle.png")
    return dict(table=g)


def e4():
    df = load("e4_skew.csv")
    if df is None:
        return None
    g = df.groupby(["dataset", "variant"]).agg(
        wall_s=("wall_s", "median"), max_task_ms=("max_task_ms", "median"), median_task_ms=("median_task_ms", "median"),
        stage_tasks=("stage_tasks", "median"), shuffle_mb=("stage_shuffle_read_mb", "median")).reset_index()
    g["max_over_median"] = g.max_task_ms / g.median_task_ms.clip(lower=1)
    g.round(3).to_csv(RESULTS / "e4_summary.csv", index=False)
    order = ["baseline", "aqe", "salted", "broadcast"]
    labels = {"baseline": "Base-\nline", "aqe": "AQE", "salted": "Salt\nx16", "broadcast": "Broad-\ncast"}
    fig, axes = plt.subplots(1, 3, figsize=(12.5, 3.9))
    for ax, ds, title in [(axes[0], "main_10m", "Join stage task time, 20x hot store"),
                          (axes[1], "noskew_10m", "Control, no hot store")]:
        d = g[g.dataset == ds].set_index("variant").reindex(order)
        x = np.arange(len(order))
        ax.bar(x - 0.18, d.max_task_ms, 0.34, color=C1, label="Max task", edgecolor="white", linewidth=2)
        ax.bar(x + 0.18, d.median_task_ms, 0.34, color=C2, label="Median task", edgecolor="white", linewidth=2)
        for i, (mx, r, v) in enumerate(zip(d.max_task_ms, d.max_over_median, order)):
            if v != "broadcast":
                ax.text(i - 0.18, mx, f"{r:.1f}x", ha="center", va="bottom", color=TEXT2, fontsize=9)
        ax.set(xticks=x, xticklabels=[labels[v] for v in order], ylabel="ms", title=title)
        ax.legend(loc="upper right")
    ymax = max(a.get_ylim()[1] for a in axes[:2])
    for a in axes[:2]:
        a.set_ylim(0, ymax)
    x = np.arange(len(order))
    for off, ds, c, lab in [(-0.18, "main_10m", C1, "20x hot store"), (0.18, "noskew_10m", C3, "No hot store")]:
        d = g[g.dataset == ds].set_index("variant").reindex(order)
        axes[2].bar(x + off, d.wall_s, 0.34, color=c, label=lab, edgecolor="white", linewidth=2)
    axes[2].set(xticks=x, xticklabels=[labels[v] for v in order], ylabel="Seconds (median)", title="Query wall time")
    axes[2].set_ylim(0, axes[2].get_ylim()[1] * 1.25)
    axes[2].legend(loc="upper left", ncols=2)
    save(fig, "e4_skew.png")
    return dict(table=g)


def e5():
    df = load("e5_stream.csv")
    if df is None:
        return None
    df.drop(columns=["batch_s_list"], errors="ignore").round(3).to_csv(RESULTS / "e5_summary.csv", index=False)
    src = {r["source"]: r for r in sources()}
    pos_burst = src["POS sales"]["burst_eps"]
    all_burst = sum(r["burst_eps"] for r in src.values())
    sinks = [s for s in ["noop", "merge"] if s in set(df.sink)]
    fig, axes = plt.subplots(1, len(sinks), figsize=(5.2 * len(sinks), 4.0), squeeze=False)
    best = {}
    for ax, sink in zip(axes[0], sinks):
        d = df[df.sink == sink]
        lim = d.target_rate.max() * 1.3
        ax.plot([d.target_rate.min() * 0.8, lim], [d.target_rate.min() * 0.8, lim], "--", color=REF, lw=1.2,
                label="processed = input")
        for c, n in zip([C1, C2, C3], sorted(d.cores.unique())):
            dn = d[d.cores == n].sort_values("target_rate")
            ax.plot(dn.target_rate, dn.processed_rows_s, "-", color=c, label=f"{n} cores")
            slo = dn[dn.meets_5s_slo]
            ok = dn[dn.keeps_up & ~dn.meets_5s_slo]
            bad = dn[~dn.keeps_up]
            ax.plot(slo.target_rate, slo.processed_rows_s, "o", color=c, mec="white", mew=1.5, ms=8)
            ax.plot(ok.target_rate, ok.processed_rows_s, "o", color="white", mec=c, mew=2, ms=8)
            ax.plot(bad.target_rate, bad.processed_rows_s, "x", color=c, mew=2, ms=8)
            best[(sink, int(n))] = dict(
                max_rate_keeps_up=int(dn[dn.keeps_up].target_rate.max()) if dn.keeps_up.any() else 0,
                max_rate_meets_5s_slo=int(slo.target_rate.max()) if len(slo) else 0)
        ax.axvline(all_burst, color=TEXT2, lw=1, ls=":")
        ax.set(xscale="log", yscale="log", xlabel="Input rate (rows/s)", ylabel="Processed rows/s",
               title=("Engine capacity (noop sink)" if sink == "noop" else "End to end (Delta MERGE sink)"))
        ax.annotate(f"ShopFast burst\n{all_burst:,.0f} ev/s", (all_burst, ax.get_ylim()[1]), xytext=(4, -24),
                    textcoords="offset points", color=TEXT2, fontsize=8)
        ax.legend(loc="lower right", fontsize=8,
                  title="filled: keeps up and <=5 s fresh, hollow: keeps up only, x: falls behind", title_fontsize=7)
    save(fig, "e5_stream.png")

    fig, axes2 = plt.subplots(1, len(sinks), figsize=(5.2 * len(sinks), 3.6), squeeze=False)
    for ax, sink in zip(axes2[0], sinks):
        d = df[df.sink == sink]
        for c, n in zip([C1, C2, C3], sorted(d.cores.unique())):
            dn = d[d.cores == n].sort_values("target_rate")
            ax.plot(dn.target_rate, dn.freshness_p90_s, "o-", color=c, label=f"{n} cores")
        ax.axhline(5, color=TEXT2, lw=1, ls=":", label="dashboard target <= 5 s")
        ax.set(xscale="log", xlabel="Input rate (rows/s)", ylabel="p90 freshness (s)", ylim=(0, None),
               title=("Freshness, noop sink" if sink == "noop" else "Freshness, Delta MERGE sink"))
        ax.legend(loc="upper left", fontsize=8)
    save(fig, "e5_freshness.png")
    (RESULTS / "e5_max_sustainable.json").write_text(json.dumps(
        {f"{k[0]}_c{k[1]}": v for k, v in best.items()} | {"pos_burst_eps": pos_burst, "all_sources_burst_eps": all_burst},
        indent=2))
    return dict(best=best, pos_burst=pos_burst, all_burst=all_burst)


if __name__ == "__main__":
    out = {k: f() for k, f in [("e1", e1), ("e2", e2), ("e3", e3), ("e4", e4), ("e5", e5)]}
    if out["e1"]:
        print(out["e1"]["table"].round(3).to_string(index=False))
    for k in ["e2", "e3", "e4"]:
        if out[k]:
            print(out[k]["table"].round(3).to_string(index=False))
    if out["e5"]:
        print(out["e5"])
