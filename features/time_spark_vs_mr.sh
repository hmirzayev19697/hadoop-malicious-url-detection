#!/usr/bin/env bash
# Times the Spark feature job and the MapReduce feature job on the same data,
# a few times each, and saves the times to results/spark_vs_mr_times.csv
# (and to /results in HDFS). Run inside the client container:
#
#   bash features/time_spark_vs_mr.sh /data/samples/10 10%
#   bash features/time_spark_vs_mr.sh /data/clean 100%
#
# Arguments: input Parquet folder, a name for the data size, number of runs (default 3)
set -uo pipefail
cd /workspace

INPUT=$1
SIZE=${2:-$(basename "$INPUT")}
RUNS=${3:-3}
TMP=/tmp/experiments/spark_vs_mr
CSV=results/spark_vs_mr_times.csv

# MapReduce uses every worker by itself, so give Spark one executor per worker too (fair test)
WORKERS=$(yarn node -list 2>/dev/null | grep -c RUNNING)
echo "Running workers: $WORKERS"

mkdir -p results
[ -f "$CSV" ] || echo "data_size,workers,run,framework,seconds" > "$CSV"

# MapReduce needs text input, so convert once (not counted in the time)
spark-submit mapreduce/export_tsv.py --input "$INPUT" --output $TMP/input_tsv

for run in $(seq 1 "$RUNS"); do
  start=$(date +%s.%N)
  spark-submit --num-executors "$WORKERS" features/spark_features.py --input "$INPUT" --output $TMP/spark_out
  spark_s=$(awk "BEGIN {printf \"%.1f\", $(date +%s.%N) - $start}")
  echo "$SIZE,$WORKERS,$run,spark,$spark_s" >> "$CSV"

  start=$(date +%s.%N)
  bash mapreduce/run_mapreduce.sh $TMP/input_tsv $TMP/mr_out
  mr_s=$(awk "BEGIN {printf \"%.1f\", $(date +%s.%N) - $start}")
  echo "$SIZE,$WORKERS,$run,mapreduce,$mr_s" >> "$CSV"

  echo ">>> run $run on $SIZE: spark ${spark_s}s, mapreduce ${mr_s}s"
done

# check once that both give the same values
spark-submit features/compare_spark_mr.py --spark $TMP/spark_out --mr $TMP/mr_out

hdfs dfs -mkdir -p /results && hdfs dfs -put -f "$CSV" /results/
echo; echo "Times so far ($CSV):"; cat "$CSV"
