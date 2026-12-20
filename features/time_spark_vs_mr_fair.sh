#!/usr/bin/env bash
# Fair Spark vs MapReduce race: both read the same text input, compute the same 14 features
# and write text, nothing else. Times each a few times and saves them to
# results/spark_vs_mr_fair_times.csv, then checks once that both outputs are identical
# (the answer is saved to results/spark_vs_mr_identical.txt).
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

# continue after the last run number already saved for this data size
LAST=$(awk -F, -v s="$SIZE" '$1 == s && $3 + 0 > m {m = $3 + 0} END {print m + 0}' "$CSV")

# both frameworks read the same text file (made once, not timed)
spark-submit mapreduce/export_tsv.py --input "$INPUT" --output $TMP/input_tsv

for run in $(seq $((LAST + 1)) $((LAST + RUNS))); do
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
hdfs dfs -cat "$TMP/spark_out/part-*" | sort > /tmp/fair_spark.txt
hdfs dfs -cat "$TMP/mr_out/part-*" | sort > /tmp/fair_mr.txt
ROWS_SPARK=$(wc -l < /tmp/fair_spark.txt)
ROWS_MR=$(wc -l < /tmp/fair_mr.txt)
if [ "$ROWS_SPARK" -eq 0 ] || [ "$ROWS_MR" -eq 0 ]; then
  RESULT="RESULT: no output to compare, a job failed"
elif cmp -s /tmp/fair_spark.txt /tmp/fair_mr.txt; then
  RESULT="RESULT: Spark and MapReduce outputs are identical"
else
  RESULT="RESULT: outputs differ"
fi
{ echo "Data: $SIZE ($INPUT), 14 features"
  echo "Rows: Spark $ROWS_SPARK, MapReduce $ROWS_MR"
  echo "$RESULT"; } | tee results/spark_vs_mr_identical.txt
rm -f /tmp/fair_spark.txt /tmp/fair_mr.txt

echo; echo "Fair times ($CSV):"; cat "$CSV"
