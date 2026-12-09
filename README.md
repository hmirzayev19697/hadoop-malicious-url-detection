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