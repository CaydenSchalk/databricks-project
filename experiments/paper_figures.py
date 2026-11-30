from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

RESULTS = Path(__file__).resolve().parents[1] / "results"
OUT = RESULTS / "figs_report"
BLUE, ORANGE, GREEN, PURPLE = "#2a78d6", "#eb6834", "#1baf7a", "#6250d6"
GRAY = "#52514e"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 8, "legend.fontsize": 7,
    "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#8a8984",
    "xtick.color": GRAY, "ytick.color": GRAY, "axes.labelcolor": "#1f1e1c",
    "axes.grid": True, "grid.color": "#e4e3df", "axes.axisbelow": True,
    "legend.frameon": False, "pdf.fonttype": 42, "lines.linewidth": 1.6,
    "lines.markersize": 5, "lines.markeredgecolor": "white", "lines.markeredgewidth": 0.6,
})


def save(fig, name):
    OUT.mkdir(exist_ok=True)
    fig.tight_layout(pad=0.4)
    fig.savefig(OUT / f"{name}.pdf")
    plt.close(fig)


def scaling():
    strong = pd.read_csv(RESULTS / "e1_summary.csv")
    fig, ax = plt.subplots(figsize=(3.45, 2.5))
    ax.plot(strong.cores, strong.cores, "--", color=GRAY, label="Ideal", lw=1)
    ax.plot(strong.cores, strong.amdahl_pred, color=ORANGE, label="Predicted")
    ax.plot(strong.cores, strong.amdahl_fit, ":", color=PURPLE, label="Fitted")
    ax.plot(strong.cores, strong.speedup, "o-", color=BLUE, label="Measured")
    ax.set(xlabel="Spark cores", ylabel="Speedup over one core", xticks=strong.cores)
    ax.legend()
    save(fig, "e1_speedup")

    weak = pd.read_csv(RESULTS / "e2_summary.csv")
    fig, (ax, speed) = plt.subplots(1, 2, figsize=(7.1, 2.45))
    ax.plot(weak.cores, weak.total_s, "o-", color=BLUE, label="Measured")
    ax.axhline(weak.total_s.iloc[0], color=GRAY, ls="--", lw=1)
    for file, marker, color, label in [
        ("e2_g1_control.csv", "s", ORANGE, "One slot, G1"),
        ("e_aux_control_weak.csv", "^", GREEN, "One slot, two CPUs"),
    ]:
        ax.plot(1, pd.read_csv(RESULTS / file).total_s.median(), marker, color=color, label=label)
    ax.set(xlabel="Spark cores", ylabel="Runtime (s)", xticks=weak.cores, ylim=(20, 41))
    ax.legend(loc="upper right")
    speed.plot(weak.cores, weak.gustafson_pred, "--", color=GRAY, label="Gustafson prediction")
    speed.plot(weak.cores, weak.scaled_speedup, "o-", color=BLUE, label="One-CPU baseline")
    speed.plot(weak.cores, weak.cores * weak.weak_efficiency_aux_base, "^:", color=GREEN,
               label="Two-CPU baseline")
    speed.set(xlabel="Spark cores", ylabel="Scaled speedup", xticks=weak.cores)
    speed.legend()
    save(fig, "e2_weak")


def shuffles():
    df = pd.read_csv(RESULTS / "e3_summary.csv")
    df = df.loc[~df.aqe_coalesce]
    fig, (ax, tasks) = plt.subplots(1, 2, figsize=(7.1, 2.25))
    ax.plot(df.shuffle_partitions, df.total_s, "o-", color=BLUE)
    ax.set(xscale="log", xlabel="Shuffle partitions", ylabel="Pipeline runtime (s)")
    ax.set_xticks([16, 64, 200, 500, 2000], labels=["16", "64", "200", "500", "2,000"])
    count = df.num_tasks
    slope, intercept = np.polyfit(count, df.total_s, 1)
    tasks.plot(count, intercept + count * slope, "--", color=GRAY, label="Linear fit")
    tasks.plot(count, df.total_s, "o", color=BLUE, label="Measured")
    tasks.set(xlabel="Tasks launched", ylabel="Pipeline runtime (s)")
    tasks.legend()
    save(fig, "e3_shuffle")

    df = pd.read_csv(RESULTS / "e4_summary.csv")
    fig, axes = plt.subplots(1, 3, figsize=(7.1, 2.35))
    order = ["baseline", "aqe", "salted", "broadcast"]
    x = np.arange(4)
    for ax, ds, label in zip(axes, ["main_10m", "noskew_10m"], ["Hot store", "Uniform stores"]):
        rows = df[df.dataset == ds].set_index("variant").loc[order]
        for shift, field, color, stat in [(-0.19, "max_task_ms", BLUE, "Max"),
                                          (0.19, "median_task_ms", ORANGE, "Median")]:
            ax.bar(x + shift, rows[field], width=0.36, color=color, label=stat)
        ax.set(ylabel=f"{label} task time (ms)", ylim=(0, 202))
        ax.legend()
    for shift, ds, color, label in [(-0.19, "main_10m", BLUE, "Hot store"),
                                    (0.19, "noskew_10m", GREEN, "Uniform")]:
        rows = df[df.dataset == ds].set_index("variant").loc[order]
        axes[2].bar(x + shift, rows.wall_s, width=0.36, color=color, label=label)
    axes[2].set(ylabel="Query runtime (s)", ylim=(0, 2.35))
    axes[2].legend(ncol=2, loc="upper center", columnspacing=0.7)
    for ax in axes:
        ax.grid(axis="x", visible=False)
        ax.set_xticks(x, labels=["Base", "AQE", "Salt", "Bcast"])
    save(fig, "e4_skew")


def streaming():
    df = pd.read_csv(RESULTS / "e5_summary.csv")
    fig, (throughput, axes) = plt.subplots(2, 2, figsize=(7.1, 4.65), sharey="row", sharex="col")
    for rate_ax, ax, sink, label in zip(throughput, axes, ["noop", "merge"], ["No-op sink", "Delta MERGE sink"]):
        rate_ax.plot([1, 320], [1, 320], "--", color=GRAY, linewidth=1)
        rate_ax.set(xscale="log", yscale="log")
        ax.axhline(5, color=GRAY, ls="--", lw=1)
        for cores, marker, color in [(2, "o", BLUE), (4, "s", ORANGE), (8, "^", GREEN)]:
            rows = df[(df.sink == sink) & (df.cores == cores)].sort_values("target_rate")
            rate = rows.target_rate / 1000
            ax.plot(rate, rows.freshness_p90_s, marker=marker, color=color, label=f"{cores} cores")
            failed = ~rows.keeps_up
            processed = rows.processed_rows_s / 1000
            rate_ax.plot(rate, processed, marker=marker, color=color, label=f"{cores} cores")
            rate_ax.plot(rate[failed], processed[failed], marker, mfc="white", mec=color, mew=1)
            ax.plot(rate[failed], rows.freshness_p90_s[failed], marker, mfc="white", mec=color, mew=1)
        ax.set(xscale="log", yscale="log", xlabel=f"{label} input (thousand rows/s)")
        ax.set_xticks([1, 5, 20, 80, 320], labels=["1", "5", "20", "80", "320"])
        rate_ax.legend(loc="upper left")
    throughput[0].set_ylabel("Processed (thousand rows/s)")
    axes[0].set_ylabel("Estimated stream freshness (s)")
    axes[0].minorticks_off()
    axes[0].set_yticks([2, 5, 10, 20], labels=["2", "5", "10", "20"])
    save(fig, "e5_freshness")


if __name__ == "__main__":
    scaling()
    shuffles()
    streaming()
