#!/usr/bin/env bash
# Fair Spark vs MapReduce race: both read the same text input, compute the same 14 features
# and write text, nothing else. Times each a few times and saves them to
# results/spark_vs_mr_fair_times.csv, then checks once that both outputs are identical.
# Run inside the client container:
#
#   bash features/time_spark_vs_mr_fair.sh /data/samples/10 10% 2
#
# Arguments: input Parquet folder, a name for the data size, number of runs (default 2)
set -uo pipefail
cd /workspace

INPUT=$1
SIZE=${2:-$(basename "$INPUT")}
RUNS=${3:-2}
TMP=/tmp/experiments/spark_vs_mr_fair
CSV=results/spark_vs_mr_fair_times.csv

WORKERS=$(yarn node -list 2>/dev/null | grep -c RUNNING)
echo "Running workers: $WORKERS"
mkdir -p results
[ -f "$CSV" ] || echo "data_size,workers,run,framework,seconds" > "$CSV"

# both frameworks read the same text file (made once, not timed)
spark-submit mapreduce/export_tsv.py --input "$INPUT" --output $TMP/input_tsv

for run in $(seq 1 "$RUNS"); do
  start=$(date +%s.%N)
  spark-submit --num-executors "$WORKERS" features/spark_features_subset.py --input $TMP/input_tsv --output $TMP/spark_out
  spark_s=$(awk "BEGIN {printf \"%.1f\", $(date +%s.%N) - $start}")
  echo "$SIZE,$WORKERS,$run,spark,$spark_s" >> "$CSV"

  start=$(date +%s.%N)
  bash mapreduce/run_mapreduce.sh $TMP/input_tsv $TMP/mr_out
  mr_s=$(awk "BEGIN {printf \"%.1f\", $(date +%s.%N) - $start}")
  echo "$SIZE,$WORKERS,$run,mapreduce,$mr_s" >> "$CSV"

  echo ">>> fair run $run on $SIZE: spark ${spark_s}s, mapreduce ${mr_s}s"
done

# check once that both outputs are identical (sorted line by line)
diff <(hdfs dfs -cat "$TMP/spark_out/part-*" | sort) <(hdfs dfs -cat "$TMP/mr_out/part-*" | sort) > /tmp/fair_diff.txt
if [ -s /tmp/fair_diff.txt ]; then
  echo "RESULT: outputs differ in $(grep -c '^<' /tmp/fair_diff.txt) lines (see /tmp/fair_diff.txt)"
else
  echo "RESULT: Spark and MapReduce outputs are identical"
fi

echo; echo "Fair times ($CSV):"; cat "$CSV"
