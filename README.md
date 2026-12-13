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
pipeline is evaluated for scalability on growing data sizes and on 1 to 4 worker nodes.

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
| `docker compose stop` | Stop all services, keep HDFS data |
| `docker compose down -v` | Remove all services and HDFS data |

## Usage

All commands run inside the client container, where `/workspace` is this repository.

```bash
# HDFS
hdfs dfs -put downloads/urls.csv /data/raw/
hdfs dfs -ls /data

# Spark job on YARN
spark-submit features/spark_features.py --input /data/clean --output /data/features
spark-submit --num-executors 4 ...          # one executor per worker

# MapReduce with Python (Hadoop Streaming)
hadoop jar $HADOOP_STREAMING_JAR -files mapreduce/mapper.py \
  -mapper "python3 mapper.py" -input /data/clean_tsv -output /tmp/mr_out

# HBase
hbase shell
```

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

### Getting the data (teammates)

Everyone uses the same snapshot of the raw data (taken on 2026-12-13). The phishing feeds change
every day, so downloading them again gives different data. Download
`malicious-url-data-2026-12-13.zip` (251 MB) from the group's Google Drive (link: ask Ayla), then
run these from the repository root:

```bash
unzip malicious-url-data-2026-12-13.zip           # creates downloads/ (about 1 GB)
shasum -a 256 -c downloads/SHA256SUMS              # optional: every line should say OK
cd infra && docker compose exec client bash
bash data/upload_raw.sh                            # downloads/ -> /data/raw in HDFS
spark-submit data/clean.py                         # -> /data/clean and /data/samples (about 10 min)
```

Google Drive warns that it "can't scan this file for viruses". That is normal for large files.
The archive contains only text, but the malicious lists are live phishing and malware links:
never open them in a browser, and do not share the archive publicly.

### Rebuilding the data from scratch

Only needed for a new snapshot. It takes about 2 hours, and Kaggle and URLhaus must be downloaded by hand:

```bash
bash data/download_sources.sh        # on your laptop: lists and Common Crawl sample -> downloads/
bash data/upload_raw.sh              # in the client container: downloads/ -> /data/raw
spark-submit data/clean.py           # /data/raw -> /data/clean, /data/samples, results/data_*.csv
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

**Important for features and models:**
- `url` is stored **without the scheme and without a leading `www.`**, e.g. `example.com/login?a=1`.
  Kaggle URLs often have no scheme, and the other sources almost always have one, so a
  scheme-based feature would learn which source a URL came from instead of whether it is
  malicious. For that reason `is_https` is always 0 on this data and should be left out of
  the model. Do not use the `scheme` column as a feature either: it is kept for statistics only.
- Kaggle's benign URLs are not used by default (`--keep-kaggle-benign` adds them back).
  6.5% of them contain phishing words, against 1.2% for Common Crawl, so some are mislabelled.
- A URL that was labelled both benign and malicious is kept as malicious (25 cases).
- Benign URLs on a host that also serves a known malicious URL are removed, unless the domain is
  in the Tranco top 10k (shared platforms such as GitHub).
- Obvious label noise is removed: malicious entries that are a whole popular site
  (such as `amazon.com`), and Kaggle "malicious" URLs on the Tranco top 1000. Kaggle marks, for example,
  3,190 `tools.ietf.org` RFC pages as malicious.
- At most 100 URLs per host are kept (`--max-per-host`). Before this cap, `raw.githubusercontent.com` alone had
  153k malicious URLs, while no benign host has more than 20. Without the cap, the model learns
  "GitHub = malicious", and the domain-based train/test split becomes uneven.
- Known limitation: 7.3% of malicious hosts are IP addresses, against 0% of benign ones, because Common
  Crawl hardly crawls IP-address URLs. `is_ip` is still a real signal, but the data overstates it.
- Never open URLs from this dataset in a browser: the malicious ones are live phishing and malware links.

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