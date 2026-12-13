#!/usr/bin/env bash
# Scores all URLs with the best model and loads the scores into HBase.
# Needs HBase running (docker compose --profile hbase up -d). Run inside the client container:
#
#   bash hbase/load_to_hbase.sh                     (uses /data/features)
#   bash hbase/load_to_hbase.sh /data/features
set -euo pipefail
cd /workspace

FEATURES=${1:-/data/features}
SAMPLE=${2:-1.0}   # e.g. 0.1 = score only 10% of the URLs
TMP=/tmp/hbase

# 1. score every URL and write the rows as TSV in HDFS
spark-submit hbase/score_urls.py --features "$FEATURES" --sample "$SAMPLE" --out $TMP

# 2. create the tables (drops old ones)
hbase shell -n hbase/create_tables.hbase

# 3. load the TSV files with ImportTsv (a MapReduce job that ships with HBase).
#    Submitted with the cluster's own "hadoop jar": "hbase <class>" uses HBase's newer Hadoop
#    client, whose jobs fail on our Hadoop 3.3.6 YARN ("ADD_OPENS: No such file or directory"),
#    and it does not see the Hadoop config, so /tmp/hbase would be read from the local disk.
export HADOOP_CLASSPATH=$(hbase mapredcp 2>/dev/null):$HBASE_CONF_DIR
JAR=$(ls "$HBASE_HOME"/lib/hbase-mapreduce-*.jar | grep -v tests | head -1)

hadoop jar "$JAR" importtsv \
  -Dimporttsv.columns=HBASE_ROW_KEY,d:url,d:score,d:label,d:model \
  url_risk $TMP/url_risk

hadoop jar "$JAR" importtsv \
  -Dimporttsv.columns=HBASE_ROW_KEY,d:max_score,d:avg_score,d:num_urls,d:num_malicious,d:label,d:model \
  domain_risk $TMP/domain_risk

# 4. check the row counts (should match the numbers printed by score_urls.py)
echo "count 'url_risk', INTERVAL => 500000, CACHE => 10000
count 'domain_risk', INTERVAL => 500000, CACHE => 10000" | hbase shell -n

echo "[load_to_hbase] done. Try:  bash hbase/lookup.sh 'http://example.com/login'"
