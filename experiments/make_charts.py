"""Turns experiments/results/timings.csv (scalability) and
results/spark_vs_mr_fair_times.csv (Spark vs MapReduce) into tables and charts for the report.

  python3 experiments/make_charts.py

Writes to experiments/results/:
  summary_sizes.csv, summary_workers.csv, summary_compare.csv   (mean, std, runs)
  time_vs_size.png, speedup_vs_workers.png, time_vs_workers.png, spark_vs_mapreduce.png
  report_numbers.md   the key numbers for the report, in plain sentences
"""
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "results")
CSV = os.path.join(OUT, "timings.csv")
COMPARE_CSV = os.path.join(HERE, "..", "results", "spark_vs_mr_fair_times.csv")

# Fixed colour per stage (colour follows the stage in every chart).
COLORS = {"clean": "#257de0", "features": "#f47230", "train": "#00b894", "total": "#191919",
          "spark": "#257de0", "mapreduce": "#f47230"}
STAGE_ORDER = ["clean", "features", "train"]
INK, INK2, GRID = "#191919", "#666666", "#e5e5e5"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
    "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "legend.frameon": False, "figure.dpi": 150,
})


def load():
    if not os.path.exists(CSV):
        sys.exit(f"No results yet: {CSV} not found. Run run_experiments.py first.")
    df = pd.read_csv(CSV)
    failed = df[df.status != "ok"]
    if len(failed):
        print(f"Note: ignoring {len(failed)} failed runs")
    return df[df.status == "ok"]


def load_compare():
    """Spark vs MapReduce times, written by features/time_spark_vs_mr_fair.sh."""
    if not os.path.exists(COMPARE_CSV):
        return pd.DataFrame(columns=["size_pct", "framework", "seconds"])
    d = pd.read_csv(COMPARE_CSV)
    d["size_pct"] = d.data_size.astype(str).str.rstrip("%").astype(int)
    return d


def add_total(df, keys):
    """Adds a "total" stage = features + train of the same run (cleaning is shown on its own,
    because it always processes all the raw data and may be timed in separate runs)."""
    run_keys = keys + ["repeat"]
    ft = df[df.stage.isin(["features", "train"])]
    complete = ft.groupby(run_keys).stage.nunique() == 2
    totals = ft.groupby(run_keys).seconds.sum()[complete].reset_index()
    totals["stage"] = "total"
    return pd.concat([df, totals], ignore_index=True)


def summarise(df, keys):
    s = df.groupby(keys).seconds.agg(["mean", "std", "count"]).reset_index()
    return s.rename(columns={"mean": "mean_s", "std": "std_s", "count": "runs"}).round(2)


def chart_sizes(df):
    d = df[df.experiment == "sizes"]
    if d.empty:
        return
    d = add_total(d, ["size_pct"])
    s = summarise(d, ["stage", "size_pct"])
    s.to_csv(os.path.join(OUT, "summary_sizes.csv"), index=False)
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for stage in STAGE_ORDER + ["total"]:
        g = s[s.stage == stage].sort_values("size_pct")
        if g.empty:
            continue
        ax.errorbar(g.size_pct, g.mean_s, yerr=g.std_s.fillna(0), marker="o", ms=5, lw=2,
                    capsize=3, color=COLORS[stage], label=("features + train" if stage == "total" else stage),
                    ls="--" if stage == "total" else "-")
    ax.set_xlabel("Data size (% of full dataset)")
    ax.set_ylabel("Run time (seconds)")
    ax.set_title("Run time vs data size (all workers)", loc="left", fontsize=11, color=INK)
    ax.set_xticks(sorted(s.size_pct.unique()))
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "time_vs_size.png"))
    print("wrote time_vs_size.png")


def chart_workers(df):
    d = df[df.experiment == "workers"]
    if d.empty:
        return
    fs = d[d.stage != "clean"].size_pct.unique()   # cleaning always uses all raw data
    pct = f"{int(fs[0])}%" if len(fs) == 1 else "mixed sizes"
    d = add_total(d, ["workers"])
    s = summarise(d, ["stage", "workers"])
    base = s[s.workers == s.workers.min()].set_index("stage").mean_s
    s["speedup"] = (s.stage.map(base) / s.mean_s).round(2)
    s["efficiency"] = (s.speedup / (s.workers / s.workers.min())).round(2)
    s.to_csv(os.path.join(OUT, "summary_workers.csv"), index=False)

    for kind in ["speedup", "time"]:
        fig, ax = plt.subplots(figsize=(6.4, 4))
        if kind == "speedup":
            w = sorted(s.workers.unique())
            ax.plot(w, [x / w[0] for x in w], color=INK2, lw=1, ls=":", label="ideal (linear)")
        for stage in STAGE_ORDER + ["total"]:
            g = s[s.stage == stage].sort_values("workers")
            if g.empty:
                continue
            y = g.speedup if kind == "speedup" else g.mean_s
            ax.plot(g.workers, y, marker="o", ms=5, lw=2, color=COLORS[stage], label=("features + train" if stage == "total" else stage),
                    ls="--" if stage == "total" else "-")
        ax.set_xlabel("Number of worker nodes")
        ax.set_xticks(sorted(s.workers.unique()))
        if kind == "speedup":
            ax.set_ylabel("Speed-up (time with 1 worker ÷ time with N)")
            ax.set_title(f"Speed-up vs number of workers ({pct} data)", loc="left", fontsize=11, color=INK)
            name = "speedup_vs_workers.png"
        else:
            ax.set_ylabel("Run time (seconds)")
            ax.set_title(f"Run time vs number of workers ({pct} data)", loc="left", fontsize=11, color=INK)
            name = "time_vs_workers.png"
        ax.set_ylim(bottom=0)
        ax.legend(loc="upper left" if kind == "speedup" else "upper right")
        fig.tight_layout()
        fig.savefig(os.path.join(OUT, name))
        print("wrote", name)


def chart_compare(d):
    if d.empty:
        return
    s = summarise(d, ["framework", "size_pct"])
    s.to_csv(os.path.join(OUT, "summary_compare.csv"), index=False)
    sizes = sorted(s.size_pct.unique())
    fig, ax = plt.subplots(figsize=(6.4, 4))
    width = 0.38
    for i, fw in enumerate(["spark", "mapreduce"]):
        g = s[s.framework == fw].set_index("size_pct").reindex(sizes)
        xs = [k + (i - 0.5) * (width + 0.02) for k in range(len(sizes))]
        bars = ax.bar(xs, g.mean_s, width, yerr=g.std_s.fillna(0), capsize=3,
                      color=COLORS[fw], label="Spark" if fw == "spark" else "MapReduce")
        ax.bar_label(bars, fmt="%.0fs", padding=2, fontsize=8, color=INK)
    ax.set_xticks(range(len(sizes)), [f"{x}%" for x in sizes])
    ax.set_xlabel("Data size (% of full dataset)")
    ax.set_ylabel("Run time (seconds)")
    ax.set_title("Same features in Spark vs MapReduce", loc="left", fontsize=11, color=INK)
    ax.set_ylim(top=ax.get_ylim()[1] * 1.25)   # room for the legend
    ax.legend(loc="upper left", ncol=2)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "spark_vs_mapreduce.png"))
    print("wrote spark_vs_mapreduce.png")


def report_numbers(df, compare):
    """Writes the handful of numbers the report needs."""
    lines = ["# Key numbers for the report", ""]
    d = df[df.experiment == "sizes"]
    if not d.empty:
        s = summarise(add_total(d, ["size_pct"]), ["stage", "size_pct"])
        t = s[s.stage == "total"].set_index("size_pct").mean_s
        if len(t) >= 2:
            lo, hi = t.index.min(), t.index.max()
            lines += [f"- Features + training (4 workers): {t[lo]:.0f} s at {lo}% of the data, "
                      f"{t[hi]:.0f} s at {hi}%. {hi / lo:g}x the data took {t[hi] / t[lo]:.1f}x the time."]
        for stage in STAGE_ORDER:
            g = s[s.stage == stage].set_index("size_pct").mean_s
            if len(g):
                lines += [f"  - {stage}: " + ", ".join(f"{k}% = {v:.0f} s" for k, v in g.items())]
    d = df[df.experiment == "workers"]
    if not d.empty:
        s = summarise(add_total(d, ["workers"]), ["stage", "workers"])
        base = s[s.workers == s.workers.min()].set_index("stage").mean_s
        top = s.workers.max()
        lines += ["", f"- Speed-up with {top} workers vs {s.workers.min()}:"]
        for stage in STAGE_ORDER + ["total"]:
            g = s[(s.stage == stage) & (s.workers == top)]
            if len(g) and stage in base:
                sp = base[stage] / g.mean_s.iloc[0]
                lines += [f"  - {stage}: {base[stage]:.0f} s -> {g.mean_s.iloc[0]:.0f} s, speed-up {sp:.2f}x "
                          f"(efficiency {sp / top * s.workers.min():.0%})"]
    d = compare
    if not d.empty:
        s = summarise(d, ["framework", "size_pct"]).pivot(index="size_pct", columns="framework", values="mean_s")
        lines += ["", "- Same 14 features, Spark vs MapReduce:"]
        for size, r in s.iterrows():
            if "spark" in r and "mapreduce" in r:
                fast, slow = sorted(["spark", "mapreduce"], key=lambda f: r[f])
                name = {"spark": "Spark", "mapreduce": "MapReduce"}[fast]
                lines += [f"  - {size}%: Spark {r['spark']:.0f} s, MapReduce {r['mapreduce']:.0f} s "
                          f"({name} {r[slow] / r[fast]:.2f}x faster)"]
    runs = len(df)
    lines += ["", f"Based on {runs} successful scalability runs and {len(compare)} Spark vs MapReduce runs; each number is the average of its repeats."]
    with open(os.path.join(OUT, "report_numbers.md"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("wrote report_numbers.md")


if __name__ == "__main__":
    data = load()
    chart_sizes(data)
    chart_workers(data)
    compare = load_compare()
    chart_compare(compare)
    report_numbers(data, compare)
    print("Tables and charts are in", OUT)
