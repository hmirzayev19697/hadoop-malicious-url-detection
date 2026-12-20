# Scalable Malicious URL Detection with Hadoop and Spark

Course project for INFT 4836 Intro to Big Data Analytics, Fall 2026.

## Overview

Phishing and malware are often delivered through links. This project classifies URLs as
benign or malicious using only the text of the URL, without visiting the website, and
does so with a distributed big-data pipeline built on the Hadoop ecosystem.

Several public URL datasets are combined and stored in HDFS. Spark jobs running on YARN
clean the data and extract lexical features (length, character counts, IP-based hosts,
suspicious keywords and similar). Part of the feature extraction is also implemented in
MapReduce to compare the two frameworks. Classification models are trained and compared
with Spark MLlib, and the final risk scores are stored in HBase for fast lookup. The
pipeline is evaluated for scalability on growing data sizes and on 1, 2 and 4 worker nodes.

## Architecture

```
 URL datasets ──> HDFS ──> Spark: clean ──> Spark: features ──> Spark MLlib: train ──> HBase: risk scores
                              (MapReduce: features, for comparison)

 ┌──────────────── Docker Compose ────────────────────────────────────────────┐
 │  namenode           HDFS metadata                         :9870            │
 │  resourcemanager    YARN scheduling                       :8088            │
 │  worker1..worker4   HDFS DataNode + YARN NodeManager, 1 CPU each           │
 │  client             job submission (spark-submit, hadoop, hbase shell)     │
 │  zookeeper, hbase-master, hbase-regionserver   HBase      :16010           │
 └────────────────────────────────────────────────────────────────────────────┘
```

| Component | Version |
|---|---|
| Hadoop (HDFS, YARN, MapReduce) | 3.3.6 |
| Spark (with MLlib) | 3.5.10 |
| HBase | 2.5.16 |
| ZooKeeper | 3.8 |
| Java / Python | 11 / 3.10 |

## Repository structure

```
infra/                 Cluster definition
  docker-compose.yml     Services and startup profiles
  docker/                Image (Dockerfile) and service entrypoint
  conf/                  Hadoop, YARN, MapReduce, Spark and HBase configuration
  scripts/               HDFS initialisation and cluster self-test
  examples/              Minimal Spark and Hadoop Streaming jobs
data/                  Data ingestion and cleaning jobs
features/              Spark feature extraction
mapreduce/             MapReduce (Hadoop Streaming) feature extraction
ml/                    Model training and evaluation
hbase/                 Scoring and HBase lookup
experiments/           Scalability experiments
results/               Metrics, timings and charts
```

## Getting started

**Requirements:** Docker Desktop (macOS or Windows with WSL 2) with at least 8 GB of memory
assigned to Docker, and about 10 GB of free disk space.

Start the cluster (the first build downloads Hadoop, Spark and HBase and takes 10-15 minutes):

```bash
cd infra
docker compose up -d --build
```

Open a shell in the client container, create the HDFS directories and run the self-test:

```bash
docker compose exec client bash
bash infra/scripts/init_hdfs.sh
bash infra/scripts/smoke_test.sh            # add --hbase when HBase is running
```

The self-test checks HDFS, YARN, MapReduce (Java and Python), Spark on YARN and,
optionally, HBase, and ends with `All checks passed.`

Web interfaces: HDFS at http://localhost:9870, YARN at http://localhost:8088,
the running Spark job at http://localhost:4040, HBase at http://localhost:16010.

### Startup profiles

| Command (in `infra/`) | Services |
|---|---|
| `docker compose up -d` | Core services and 2 workers |
| `docker compose --profile big up -d` | Core services and 4 workers (scalability experiments) |
| `docker compose --profile hbase up -d` | Core services, 2 workers and HBase |
| `docker compose --profile big --profile hbase up -d` | Core services, 4 workers and HBase (needs the most memory) |
| `docker compose stop` | Stop all services, keep HDFS data |
| `docker compose down -v` | Remove all services and HDFS data |

## Usage

The raw files go into `downloads/` in the repository root (see [Data](#data)). All commands run inside
the client container, where `/workspace` is this repository. The commands below
expect 4 workers and HBase, so start the cluster with both the `big` and `hbase` profiles.

```bash
# Data: upload to HDFS and clean
bash data/upload_raw.sh
spark-submit data/clean.py

# Features with Spark (one executor per worker)
spark-submit --num-executors 4 features/spark_features.py --input /data/clean --output /data/features

# Training and evaluation on a 3% sample
spark-submit --num-executors 4 ml/train.py --input /data/features --sample 0.03 --tune-fraction 0

# Score 1% of the URLs, load them into HBase and time the lookups
bash hbase/save_proof.sh 0.01
bash hbase/lookup.sh 'example.com/login'

# Spark vs MapReduce on the 10% sample, 2 runs
bash features/time_spark_vs_mr_fair.sh /data/samples/10 10% 2
```

The scalability experiments are described in [experiments/README.md](experiments/README.md).

## Data layout in HDFS

| Path | Contents | Format |
|---|---|---|
| `/data/raw/<source>/` | Original datasets | as downloaded |
| `/data/clean` | Cleaned, labelled URLs (`url`, `label`, `source`) | Parquet |
| `/data/samples/` | 10%, 25% and 50% samples for scalability tests | Parquet |
| `/data/features` | Feature vectors and labels | Parquet |
| `/models` | Trained models | MLlib |
| `/results` | Metrics, timings and charts | CSV / PNG |

Labels: `0` = benign, `1` = malicious.

## Data

The raw data is a snapshot from 2026-12-13 (about 1 GB unpacked). It is not stored in this repository
because of its size. The phishing feeds change every day, so downloading them again gives different data.

A new snapshot can be made with the script below. It takes about 2 hours, and the Kaggle and URLhaus
files must be downloaded by hand.

```bash
pip install pyarrow
bash data/download_sources.sh        # outside the cluster, saves everything to downloads/
```

| Source | Class | URLs after cleaning |
|---|---|---|
| Common Crawl CC-MAIN-2026-47 (120 of 300 index files, at most 20 URLs per domain) | benign | 11,659,518 |
| Phishing.Database (active links) | malicious | 702,475 |
| URLhaus | malicious | 57,544 |
| Kaggle malicious URLs (phishing, malware, defacement) | malicious | 190,383 |
| PhishTank (online, verified) | malicious | 21,591 |
| OpenPhish | malicious | 284 |
| Tranco top 1M | not a training source: used to protect shared platforms during cleaning, and for statistics | |

In total, 12,631,795 URLs: 92.3% benign, 7.7% malicious. The samples in `/data/samples/{10,25,50}`
are stratified by label. `/data/samples/small` has about 50,000 rows for quick tests.

`/data/clean` schema: `url` (string), `label` (int), `source` (string), `scheme` (string).

**Cleaning choices**

- URLs are stored without the scheme and a leading `www.`, e.g. `example.com/login?a=1`. These parts
  mostly show which source a URL came from, so `is_https` and `scheme` are not used by the models.
- Kaggle's benign URLs are left out because some of them are mislabelled.
- A URL labelled both benign and malicious is kept as malicious (25 cases).
- Benign URLs on a host that also serves a known malicious URL are removed, except on large shared
  platforms such as GitHub.
- Likely labelling mistakes on very popular sites are removed.
- At most 100 URLs per host are kept, so a few huge hosts do not dominate the data.

**Known limitation:** 7.3% of malicious URLs use an IP address as host, against almost none of the benign
ones, so the data overstates this signal.

**Warning:** many of these URLs are live phishing and malware links. They should never be opened in a browser.

## Results

Models on 71,793 test URLs from domains that were not seen in training:

| Model | Precision | Recall | F1 | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|
| **Gradient-Boosted Trees** | 0.764 | 0.618 | **0.683** | 0.946 | **0.769** |
| Random Forest | 0.925 | 0.484 | 0.635 | 0.934 | 0.744 |
| Logistic Regression | 0.655 | 0.527 | 0.584 | 0.914 | 0.647 |

These are the versions without class weights. All six versions are in `results/model_metrics.csv`.

| Workers | Data | Features | Training | Total |
|---|---|---|---|---|
| 1 | 10% | 187 s | 177 s | 364 s |
| 2 | 10% | 127 s | 143 s | 270 s |
| 4 | 10% | 113 s | 157 s | 270 s |
| 4 | 25% | 201 s | 200 s | 401 s |

- **Spark vs MapReduce:** both give identical values for 1,263,654 URLs. MapReduce was faster in two runs
  (53 s against 63 s on average) and Spark in a later one (33 s against 38 s).
- **HBase:** with 126,078 URLs loaded, one lookup takes 1.54 ms on average. The scores come from a model
  trained again with the same settings on a similar sample.

## Cluster configuration

Each worker is limited to 1 CPU core and offers 1664 MB of memory to YARN, which fits
exactly one Spark executor. Running a job with N executors therefore uses N workers, which
is how the scalability experiments vary the number of worker nodes. HDFS keeps 2 replicas
of every block. All nodes run on a single host, so they share its disk and memory bandwidth.

## Team

| Member | Responsibility |
|---|---|
| Huseyn Mirzayev | Cluster infrastructure and scalability evaluation |
| Ayla Ismayilzada | Data collection, cleaning and sampling |
| Basam Ismaeel | Feature engineering in Spark and MapReduce |
| Aftandil Aliyev | Model training, evaluation and HBase serving |
