"""Draw the charts for experiments E1-E5 from results.csv and e5_results.csv.

Only rows with the exact experiment labels are used, so runs marked "(machine busy)",
"(power saving mode)" or "(before restart)" are left out. Run from the repository root:

    docker compose run --rm spark sh -c "pip install -q matplotlib && python experiments/make_charts.py"
"""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = Path(__file__).resolve().parent
CHARTS = HERE / "charts"

BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
INK, MUTED, GRID, SURFACE = "#0b0b0b", "#52514e", "#e4e3df", "#fcfcfb"

plt.rcParams.update({
    "figure.figsize": (8, 4.8), "figure.dpi": 200, "figure.facecolor": SURFACE,
    "axes.facecolor": SURFACE, "axes.edgecolor": GRID, "axes.labelcolor": MUTED,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "axes.axisbelow": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "xtick.color": MUTED, "ytick.color": MUTED, "font.size": 11,
    "axes.titlesize": 14, "axes.titleweight": "bold", "axes.titlecolor": INK,
    "axes.titlelocation": "left", "legend.frameon": False,
})


def timings():
    """Return {(label, job, days): [seconds, ...]} from results.csv."""
    runs = defaultdict(list)
    with (HERE / "results.csv").open(newline="") as handle:
        for row in csv.DictReader(handle):
            runs[row["label"], row["job"], int(row["days"])].append(float(row["seconds"]))
    return runs


def line(axis, x, runs, color, label, marker="o"):
    """Plot the mean of each list of runs, with bars from the fastest to the slowest run."""
    means = [mean(r) for r in runs]
    below = [m - min(r) for m, r in zip(means, runs)]
    above = [max(r) - m for m, r in zip(means, runs)]
    axis.errorbar(x, means, yerr=[below, above], color=color, label=label, marker=marker,
                  markersize=8, markeredgecolor=SURFACE, linewidth=2, capsize=4)
    return means


def save(figure, name):
    CHARTS.mkdir(exist_ok=True)
    figure.tight_layout()
    figure.savefig(CHARTS / name)
    plt.close(figure)


def e1(runs):
    days = [1, 7, 14, 24]
    jobs = [("01_parse", "01 parse", BLUE), ("02_stop_events", "02 stop events", ORANGE),
            ("03_aggregate", "03 aggregate", AQUA)]
    figure, axis = plt.subplots()
    totals = [0] * len(days)
    for job, name, color in jobs:
        means = line(axis, days, [runs["E1", job, d] for d in days], color, name)
        totals = [t + m for t, m in zip(totals, means)]
        axis.annotate(name, (days[-1], means[-1]), xytext=(10, 0), textcoords="offset points",
                      va="center", color=INK)
    axis.set(title="E1: job 01 dominates the runtime as the data grows", xlabel="Days of data",
             ylabel="Runtime (s), 16 cores", xticks=days, ylim=(0, None), xlim=(0, 28))
    axis.legend(loc="upper left")
    save(figure, "e1_data_size.png")
    print("E1 total seconds:", {d: round(t) for d, t in zip(days, totals)})


def e2(runs):
    cores = [1, 2, 4, 8, 16]
    local = [runs[f"E2 local cores={c}", "01_parse", 1] for c in cores]
    base = mean(local[0])
    speedup = [[base / s for s in r] for r in local]
    cloud = [runs["E2-1workers", "01_parse", 1], runs["E2-2workers", "01_parse", 1]]
    cloud_base = mean(cloud[0])
    cloud_speedup = [[cloud_base / s for s in r] for r in cloud]

    figure, axis = plt.subplots()
    axis.plot(cores, cores, color=MUTED, linestyle="--", linewidth=1.5, label="Ideal (linear)")
    means = line(axis, cores, speedup, BLUE, "Local, cores")
    cloud_means = line(axis, [1, 2], cloud_speedup, ORANGE, "EMR, workers (4 vCPU each)", marker="s")
    axis.annotate(f"{means[-1]:.1f}×", (16, means[-1]), xytext=(0, 10), textcoords="offset points",
                  ha="center", color=INK)
    axis.set_xscale("log", base=2)
    axis.set_yscale("log", base=2)
    axis.set_xticks(cores, [str(c) for c in cores])
    axis.set_yticks(cores, [f"{c}×" for c in cores])
    axis.minorticks_off()
    axis.set(title="E2: adding cores stops helping after about 8", xlabel="Cores or workers",
             ylabel="Speedup vs 1 (job 01, 1 day)")
    axis.legend(loc="upper left")
    save(figure, "e2_speedup.png")
    print("E2 local speedup:", {c: round(m, 2) for c, m in zip(cores, means)})
    print("E2 EMR speedup:", round(cloud_means[1], 2))


def bars(names, values, colors, title, xlabel, filename, unit=" s"):
    figure, axis = plt.subplots(figsize=(8, 3))
    positions = range(len(names))
    axis.barh(positions, values, color=colors, height=0.5)
    axis.set_yticks(positions, names)
    axis.invert_yaxis()
    axis.grid(axis="y", visible=False)
    for position, value in zip(positions, values):
        axis.annotate(f"{value:.0f}{unit}", (value, position), xytext=(6, 0),
                      textcoords="offset points", va="center", color=INK)
    axis.set(title=title, xlabel=xlabel, xlim=(0, max(values) * 1.15))
    save(figure, filename)


def e3(runs):
    python = mean(runs["E3", "baseline_python", 1])
    spark = mean(runs["E4 partitions=32", "01_parse", 1]) + mean(runs["E1", "02_stop_events", 1])
    bars(["Plain Python, 1 process", "Spark, 16 cores"], [python, spark], [ORANGE, BLUE],
         "E3: Spark is 2.6× faster than one Python process",
         "Runtime for one day, raw to silver (s)",
         "e3_baseline.png")
    print("E3 python vs spark:", round(python), round(spark))


def e4(runs):
    values = [mean(runs["E4 partitions=0", "01_parse", 1]), mean(runs["E4 partitions=32", "01_parse", 1])]
    bars(["One task per day", "32 partitions"], values, [ORANGE, BLUE],
         "E4: 32 partitions make job 01 4× faster",
         "Runtime of job 01 for one day on 16 cores (s)", "e4_partitions.png")
    print("E4 seconds:", [round(v) for v in values])


def e5():
    results = defaultdict(list)
    with (HERE / "e5_results.csv").open(newline="") as handle:
        for row in csv.DictReader(handle):
            results[row["index"], int(row["users"])].append(float(row["p50_ms"]))
    users = [1, 10, 50]
    index_values = sorted({key[0] for key in results})
    on = next(v for v in index_values if v.lower() in ("on", "true", "with", "1"))
    off = next(v for v in index_values if v != on)

    figure, axis = plt.subplots()
    line(axis, users, [results[off, u] for u in users], ORANGE, "Without index", marker="s")
    line(axis, users, [results[on, u] for u in users], BLUE, "With index")
    axis.set_xscale("log")
    axis.set_yscale("log")
    axis.set_xticks(users, [str(u) for u in users])
    axis.minorticks_off()
    axis.set_yticks([10, 100, 1000], ["10 ms", "100 ms", "1 s"])
    axis.set(title="E5: the index keeps searches fast under load", xlabel="Users searching at once",
             ylabel="Median search time")
    axis.legend(loc="upper left")
    save(figure, "e5_latency.png")


def e6():
    with (HERE / "e6_results.csv").open(newline="") as handle:
        rows = [row for row in csv.DictReader(handle) if row["min_train_days"] == "1"]  # the two splits
    values = [mean(float(row[column]) for row in rows)
              for column in ("claimed_pct", "measured_pct", "average_departure_pct")]
    bars(["History says (train days)", "Picked departure, new days", "Average departure, new days"], values,
         [MUTED, BLUE, MUTED], "E6: the pick beats the average, but history oversells it",
         "On time (%), weekdays", "e6_holdout.png", unit="%")
    print("E6 claimed, measured, average:", [round(v, 1) for v in values])


def main():
    runs = timings()
    e1(runs)
    e2(runs)
    e3(runs)
    e4(runs)
    e5()
    e6()


if __name__ == "__main__":
    main()
