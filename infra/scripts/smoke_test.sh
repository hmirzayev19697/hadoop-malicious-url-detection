#!/usr/bin/env bash
# Checks that every part of the cluster works. Run inside the client container:
#   bash infra/scripts/smoke_test.sh            (HDFS, YARN, MapReduce, Spark)
#   bash infra/scripts/smoke_test.sh --hbase    (also HBase, if started with --profile hbase)
set -uo pipefail
cd /workspace

PASS=(); FAIL=()
step() { echo; echo "=================== $1 ==================="; }
ok()   { PASS+=("$1"); echo "PASS: $1"; }
bad()  { FAIL+=("$1"); echo "FAIL: $1"; }

step "1. HDFS: DataNodes and read/write"
hdfs dfsadmin -safemode wait >/dev/null
live=$(hdfs dfsadmin -report 2>/dev/null | grep -c '^Name:')
echo "Live DataNodes: $live"
printf 'https://example.com/a\t0\nhttp://login-verify.xyz/bank\t1\nhttp://10.0.0.1/x\t1\nhttps://wikipedia.org/wiki/URL\t0\n' > /tmp/urls.tsv
hdfs dfs -mkdir -p /tmp/smoke && hdfs dfs -put -f /tmp/urls.tsv /tmp/smoke/urls.tsv \
  && [ "$(hdfs dfs -cat /tmp/smoke/urls.tsv | wc -l)" -eq 4 ] && ok "HDFS write/read ($live DataNodes)" || bad "HDFS"

step "2. YARN: NodeManagers"
nodes=$(yarn node -list 2>/dev/null | grep -c RUNNING)
echo "Running NodeManagers: $nodes"
[ "$nodes" -ge 1 ] && ok "YARN ($nodes NodeManagers)" || bad "YARN"

step "3. MapReduce (Java): wordcount example"
hdfs dfs -rm -r -f -skipTrash /tmp/smoke/wc >/dev/null 2>&1
hadoop jar "$HADOOP_EXAMPLES_JAR" wordcount /tmp/smoke/urls.tsv /tmp/smoke/wc \
  && hdfs dfs -cat /tmp/smoke/wc/part-r-00000 | head -3 && ok "MapReduce wordcount" || bad "MapReduce wordcount"

step "4. MapReduce (Python, Hadoop Streaming): average URL length per label"
hdfs dfs -rm -r -f -skipTrash /tmp/smoke/streaming >/dev/null 2>&1
hadoop jar "$HADOOP_STREAMING_JAR" \
  -files infra/examples/url_length_mapper.py,infra/examples/avg_reducer.py \
  -mapper "python3 url_length_mapper.py" -reducer "python3 avg_reducer.py" \
  -input /tmp/smoke/urls.tsv -output /tmp/smoke/streaming \
  && hdfs dfs -cat /tmp/smoke/streaming/part-00000 && ok "Hadoop Streaming (Python)" || bad "Hadoop Streaming"

step "5. Spark on YARN: write and read Parquet in HDFS"
spark-submit infra/examples/hello_spark.py --output /tmp/smoke/hello \
  && ok "Spark on YARN" || bad "Spark on YARN"

if [ "${1:-}" = "--hbase" ]; then
  step "6. HBase: create, put, get, drop a table"
  out=$(hbase shell -n 2>&1 <<'EOF'
create 'smoke_test', 'cf'
put 'smoke_test', 'com.example.www', 'cf:score', '0.97'
get 'smoke_test', 'com.example.www'
disable 'smoke_test'
drop 'smoke_test'
EOF
)
  echo "$out" | tail -8
  echo "$out" | grep -q "value=0.97" && ok "HBase shell" || bad "HBase shell"

  step "7. HBase from Python (happybase via Thrift)"
  python3 - <<'EOF' && ok "happybase" || bad "happybase"
import time, happybase
c = happybase.Connection("hbase-master", 9090); c.open()
if b"smoke_py" in c.tables():
    c.delete_table("smoke_py", disable=True)
c.create_table("smoke_py", {"cf": dict()})
t = c.table("smoke_py")
t.put(b"com.example.www", {b"cf:score": b"0.97"})
s = time.perf_counter(); row = t.row(b"com.example.www"); ms = (time.perf_counter() - s) * 1000
print("row:", row, f"lookup took {ms:.1f} ms")
c.delete_table("smoke_py", disable=True)
assert row[b"cf:score"] == b"0.97"
EOF
fi

echo; echo "=================== SUMMARY ==================="
for p in "${PASS[@]}"; do echo "  PASS  $p"; done
for f in "${FAIL[@]:-}"; do [ -n "$f" ] && echo "  FAIL  $f"; done
[ ${#FAIL[@]} -eq 0 ] && echo "All checks passed." || { echo "Some checks failed: see the output above."; exit 1; }
