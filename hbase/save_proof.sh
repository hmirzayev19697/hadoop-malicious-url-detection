#!/usr/bin/env bash
# Loads risk scores into HBase, looks up one malicious URL, times 1000 lookups, and saves
# everything that was printed to results/hbase_*.txt.
# Needs HBase running and /models/best_model in HDFS. Run inside the client container:
#
#   bash hbase/save_proof.sh 0.01     (score 1% of the URLs)
#   bash hbase/save_proof.sh 0.1      (score 10%)
set -euo pipefail
cd /workspace
SAMPLE=${1:-0.01}
FEATURES=${2:-/data/features}
mkdir -p results

echo ">>> 1/3 scoring and loading (sample $SAMPLE)"
bash hbase/load_to_hbase.sh "$FEATURES" "$SAMPLE" 2>&1 | tee results/hbase_load.txt

echo ">>> 2/3 looking up one URL that the model marked as malicious"
# columns of the loaded file: row key, url, score, label, model
hdfs dfs -cat '/tmp/hbase/url_risk/part-*' > /tmp/url_risk.tsv
URL=$(awk -F'\t' '$4 == 1 {print $2; exit}' /tmp/url_risk.tsv)
rm -f /tmp/url_risk.tsv
[ -n "$URL" ] || { echo "No malicious URL in the loaded sample, use a bigger one"; exit 1; }
bash hbase/lookup.sh "$URL" 2>&1 | tee results/hbase_lookup_example.txt

echo ">>> 3/3 timing 1000 lookups"
python3 hbase/lookup_demo.py -n 1000 2>&1 | tee results/hbase_lookup_times.txt

echo
echo "ALL DONE. Saved: results/hbase_load.txt, hbase_lookup_example.txt, hbase_lookup_times.txt"
