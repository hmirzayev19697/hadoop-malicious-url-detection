#!/usr/bin/env bash
# Creates the shared HDFS folder layout. Run once, inside the client container:
#   bash infra/scripts/init_hdfs.sh
set -euo pipefail

echo "Waiting for HDFS to leave safe mode..."
hdfs dfsadmin -safemode wait

hdfs dfs -mkdir -p \
  /data/raw \
  /data/clean \
  /data/samples \
  /data/features \
  /models \
  /results \
  /tmp/experiments

echo
echo "HDFS layout:"
hdfs dfs -ls -R / | grep '^d' | awk '{print "  " $NF}' | grep -v -E '^  /(tmp/logs|hbase)'
