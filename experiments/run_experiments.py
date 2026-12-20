"""Scalability experiments (Huseyn): times the pipeline at different data sizes and
numbers of worker nodes, using the team's real jobs.

Run inside the client container, from /workspace, with 4 workers running
(PowerShell, in infra/:  docker compose --profile big up -d):

  python3 experiments/run_experiments.py sizes   --repeats 3
      features + training on 10%, 25%, 50% and 100% of the clean data, 4 workers

  python3 experiments/run_experiments.py workers --repeats 3
      cleaning + features + training with 1, 2, 3 and 4 workers
      (features and training on the 100% data; use --size 25 if that is too slow)

  python3 experiments/run_experiments.py workers --repeats 1 --stages clean
      only the cleaning job, with 1, 2, 3 and 4 workers

  add --dry-run to print the commands without running them,
  add --repeats 1 for a first quick test.

Each finished run is added to experiments/results/timings.csv at once, so nothing is lost
if you stop it. Then:  python3 experiments/make_charts.py

How "N workers" works: all 4 workers keep storing HDFS data; Spark gets N executors,
and each worker has room for exactly one executor (infra/conf/hadoop/yarn-site.xml),
so N executors = N workers doing the computing.

Training is timed with Logistic Regression only, no balancing and no tuning, so one
run takes minutes instead of hours. All outputs go to /tmp/experiments in HDFS and to
/tmp locally, so the team's real /data, /models and results/ are never touched.
"""
import argparse
import csv
import datetime as dt
import os
import shlex
import subprocess
import time

DATA = {10: "/data/samples/10", 25: "/data/samples/25", 50: "/data/samples/50", 100: "/data/clean"}
WORKERS = [1, 2, 3, 4]
CSV_PATH = "experiments/results/timings.csv"
FIELDS = ["timestamp", "experiment", "stage", "size_pct", "workers", "repeat", "seconds", "status"]
DRY = False


def stage_commands(stage, size, work):
    """The real team jobs, with outputs redirected to the scratch folder `work`."""
    if stage == "clean":      # always the full raw data (it does not take a sample)
        return ["data/clean.py", "--output", f"{work}/clean", "--samples", f"{work}/samples",
                "--results", f"/tmp/exp_local/{os.path.basename(work)}", "--hdfs-results", f"{work}/results"]
    if stage == "features":   # Basam
        return ["features/spark_features.py", "--input", DATA[size], "--output", f"{work}/features"]
    if stage == "train":      # Aftandil
        return ["ml/train.py", "--input", f"{work}/features", "--models", "lr", "--balance", "none",
                "--tune-fraction", "0", "--model-dir", f"{work}/models",
                "--results", f"/tmp/exp_local/{os.path.basename(work)}", "--hdfs-results", f"{work}/results"]
    raise ValueError(stage)


def run(cmd):
    print("$", " ".join(shlex.quote(c) for c in cmd), flush=True)
    if DRY:
        return True, 0.0
    start = time.perf_counter()
    ok = subprocess.run(cmd).returncode == 0
    return ok, time.perf_counter() - start


def hdfs_rm(path):
    run(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", path])


def record(**row):
    print(f">> {row['stage']:<9} size={row['size_pct']:>3}% workers={row['workers']} "
          f"repeat={row['repeat']}: {row['seconds']:.1f}s [{row['status']}]", flush=True)
    if DRY:
        return
    os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
    new = not os.path.exists(CSV_PATH)
    with open(CSV_PATH, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)


def next_repeat(experiment, size, workers):
    """1 + the highest repeat number already saved for this setting, so that a later session
    adds new repeats instead of using the number of an old run again."""
    if not os.path.exists(CSV_PATH):
        return 1
    with open(CSV_PATH, newline="") as f:
        used = [int(r["repeat"]) for r in csv.DictReader(f)
                if r["experiment"] == experiment and int(r["workers"]) == workers
                and (r["stage"] == "clean" or int(r["size_pct"]) == size)]
    return max(used, default=0) + 1


def run_pipeline(experiment, stages, size, workers):
    repeat = next_repeat(experiment, size, workers)
    work = f"/tmp/experiments/{experiment}_p{size}_w{workers}_r{repeat}"
    hdfs_rm(work)
    for stage in stages:
        cmd = ["spark-submit", "--num-executors", str(workers),
               "--name", f"exp-{stage}-p{size}-w{workers}-r{repeat}", *stage_commands(stage, size, work)]
        ok, secs = run(cmd)
        record(timestamp=dt.datetime.now().isoformat(timespec="seconds"), experiment=experiment,
               stage=stage, size_pct=size if stage != "clean" else 100, workers=workers,
               repeat=repeat, seconds=round(secs, 1), status="ok" if ok else "failed")
        if not ok:
            print("!! stage failed; skipping the rest of this run", flush=True)
            break
    hdfs_rm(work)


def main():
    global DRY
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("experiment", choices=["sizes", "workers"])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--sizes", type=int, nargs="*", choices=sorted(DATA), help="only these sizes")
    p.add_argument("--workers", type=int, nargs="*", choices=WORKERS, help="only these worker counts")
    p.add_argument("--size", type=int, default=100, choices=sorted(DATA),
                   help="data size for the workers experiment (default 100)")
    p.add_argument("--stages", nargs="*", choices=["clean", "features", "train"],
                   help="workers experiment: only these stages (default: clean features train)")
    p.add_argument("--dry-run", action="store_true", help="print the commands, run nothing")
    a = p.parse_args()
    DRY = a.dry_run

    if a.experiment == "sizes":
        for _ in range(a.repeats):
            for s in a.sizes or sorted(DATA):
                run_pipeline("sizes", ["features", "train"], s, 4)
    else:
        stages = a.stages or ["clean", "features", "train"]
        for _ in range(a.repeats):
            for w in a.workers or WORKERS:
                run_pipeline("workers", stages, a.size, w)

    if not DRY:
        run(["hdfs", "dfs", "-mkdir", "-p", "/results/scalability"])
        run(["hdfs", "dfs", "-put", "-f", CSV_PATH, "/results/scalability/"])
    print("Done. Results in", CSV_PATH, "- now run: python3 experiments/make_charts.py")


if __name__ == "__main__":
    main()
