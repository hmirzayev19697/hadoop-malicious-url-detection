#!/usr/bin/env bash
# Starts one role of the cluster. The role is the container's command,
# set in docker-compose.yml: namenode, resourcemanager, worker,
# hbase-master, hbase-regionserver or client.
set -euo pipefail

# Copy the shared config files (mounted at /conf) into place, removing any
# Windows line endings on the way.
install_conf() {
  for f in /conf/hadoop/*.xml; do
    tr -d '\r' < "$f" > "$HADOOP_CONF_DIR/$(basename "$f")"
  done
  tr -d '\r' < /conf/spark/spark-defaults.conf > "$SPARK_HOME/conf/spark-defaults.conf"
  tr -d '\r' < /conf/hbase/hbase-site.xml > "$HBASE_CONF_DIR/hbase-site.xml"
}

# Wait until a host:port accepts connections.
wait_for() {
  local host=$1 port=$2
  echo "[entrypoint] waiting for $host:$port ..."
  until nc -z "$host" "$port" 2>/dev/null; do sleep 2; done
  echo "[entrypoint] $host:$port is up"
}

install_conf
role=${1:-client}
shift || true

case "$role" in
  namenode)
    if [ ! -d /hadoop/dfs/name/current ]; then
      echo "[entrypoint] first start: formatting HDFS"
      hdfs namenode -format -clusterid urlhadoop -nonInteractive
    fi
    exec hdfs namenode
    ;;
  resourcemanager)
    wait_for namenode 9000
    exec yarn resourcemanager
    ;;
  worker)
    # A worker is a DataNode (stores HDFS blocks) plus a NodeManager (runs YARN containers).
    wait_for namenode 9000
    wait_for resourcemanager 8031
    hdfs datanode &
    exec yarn nodemanager
    ;;
  hbase-master)
    wait_for namenode 9000
    wait_for zookeeper 2181
    hdfs dfsadmin -safemode wait
    # Thrift server on port 9090, used by Python (happybase) clients.
    hbase thrift start -p 9090 > /tmp/hbase-thrift.log 2>&1 &
    exec hbase master start
    ;;
  hbase-regionserver)
    wait_for hbase-master 16000
    exec hbase regionserver start
    ;;
  client)
    # The client is where you type commands and submit jobs from.
    echo "[entrypoint] client ready. Use: docker compose exec client bash"
    exec sleep infinity
    ;;
  *)
    exec "$role" "$@"
    ;;
esac
