#!/usr/bin/env bash
# Runs the MapReduce feature job with Hadoop Streaming. Run inside the client container:
#   bash mapreduce/run_mapreduce.sh                          (uses /data/clean_tsv)
#   bash mapreduce/run_mapreduce.sh /data/clean_tsv /data/features_mr
set -euo pipefail
cd /workspace

INPUT=${1:-/data/clean_tsv}
OUTPUT=${2:-/data/features_mr}

hdfs dfs -rm -r -f -skipTrash "$OUTPUT" > /dev/null 2>&1

start=$(date +%s)
hadoop jar "$HADOOP_STREAMING_JAR" \
  -D mapreduce.job.name="mapreduce_features" \
  -D mapreduce.job.reduces=0 \
  -files mapreduce/features_mapper.py \
  -mapper "python3 features_mapper.py" \
  -input "$INPUT" \
  -output "$OUTPUT"
end=$(date +%s)

echo "[mapreduce_features] finished in $((end - start))s, output in $OUTPUT"
hdfs dfs -cat "$OUTPUT/part-*" 2>/dev/null | head -3 || true
