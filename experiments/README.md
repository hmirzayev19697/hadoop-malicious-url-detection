# Scalability experiments

Times the team's real jobs (`data/clean.py`, `features/spark_features.py`, `ml/train.py`)
at different data sizes and numbers of worker nodes. Outputs go to scratch folders, so the
real `/data`, `/models` and `results/` are never changed.

Inside the client container, from `/workspace`, with 4 workers running
(`docker compose --profile big up -d` in `infra/`) and the clean data in HDFS:

```bash
python3 experiments/run_experiments.py sizes   --repeats 1 --sizes 10   # quick test first
python3 experiments/run_experiments.py sizes   --repeats 3              # 10/25/50/100% on 4 workers
python3 experiments/run_experiments.py workers --repeats 3              # 1/2/3/4 workers on 100%
python3 experiments/make_charts.py                                      # tables + charts
```

`--stages clean` times only the cleaning job; `--size 25` runs the workers experiment on the 25% sample if 100% is too slow;
`--dry-run` only prints the commands. Training is timed with Logistic Regression only.
Every run is saved to `results/timings.csv` immediately; charts and summary tables are
written to `results/`.
