# One image for every node of the cluster: Hadoop (HDFS + YARN + MapReduce),
# Spark and HBase. Each container picks its role from the command it is given
# (see entrypoint.sh). Building it the first time downloads about 1.4 GB.
FROM eclipse-temurin:11-jdk-jammy

ARG HADOOP_VERSION=3.3.6
ARG SPARK_VERSION=3.5.10
ARG HBASE_VERSION=2.5.16

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      python3 python3-pip curl procps netcat-openbsd less nano tini \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf /usr/bin/python3 /usr/bin/python

# Python libraries the team needs: numpy for MLlib, pandas/matplotlib for charts,
# happybase for the HBase lookup demo.
RUN pip3 install --no-cache-dir numpy pandas matplotlib happybase

# Hadoop, Spark and HBase from Apache's official download server (dlcdn.apache.org).
# It only keeps current releases; if a version was removed, the official archive
# (archive.apache.org, slow) is used instead. Downloads retry and resume if cut off.
# Each program is its own step, so a failed download does not redo the others.
RUN cd /tmp && f=hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
 && (curl -fL --retry 10 --retry-all-errors -C - -o pkg.tgz https://dlcdn.apache.org/$f \
     || curl -fL --retry 10 --retry-all-errors -C - -o pkg.tgz https://archive.apache.org/dist/$f) \
 && tar -xzf pkg.tgz -C /opt && rm pkg.tgz \
 && mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop && rm -rf /opt/hadoop/share/doc

RUN cd /tmp && f=spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
 && (curl -fL --retry 10 --retry-all-errors -C - -o pkg.tgz https://dlcdn.apache.org/$f \
     || curl -fL --retry 10 --retry-all-errors -C - -o pkg.tgz https://archive.apache.org/dist/$f) \
 && tar -xzf pkg.tgz -C /opt && rm pkg.tgz \
 && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark

RUN cd /tmp && f=hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz \
 && (curl -fL --retry 10 --retry-all-errors -C - -o pkg.tgz https://dlcdn.apache.org/$f \
     || curl -fL --retry 10 --retry-all-errors -C - -o pkg.tgz https://archive.apache.org/dist/$f) \
 && tar -xzf pkg.tgz -C /opt && rm pkg.tgz \
 && mv /opt/hbase-${HBASE_VERSION}-hadoop3 /opt/hbase && rm -rf /opt/hbase/docs

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_MAPRED_HOME=/opt/hadoop \
    SPARK_HOME=/opt/spark \
    HBASE_HOME=/opt/hbase \
    HBASE_CONF_DIR=/opt/hbase/conf \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$HBASE_HOME/bin \
    HADOOP_STREAMING_JAR=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-${HADOOP_VERSION}.jar \
    HADOOP_EXAMPLES_JAR=/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-${HADOOP_VERSION}.jar

# Everything runs as root inside the containers; Hadoop 3 refuses that unless told.
ENV HDFS_NAMENODE_USER=root HDFS_DATANODE_USER=root HDFS_SECONDARYNAMENODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root YARN_NODEMANAGER_USER=root \
    HADOOP_HEAPSIZE_MAX=512m \
    HBASE_MANAGES_ZK=false HBASE_HEAPSIZE=512m \
    HBASE_DISABLE_HADOOP_CLASSPATH_LOOKUP=true

RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/tmp

COPY entrypoint.sh /entrypoint.sh
# Strip Windows line endings in case the file was saved with CRLF.
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh

ENTRYPOINT ["/usr/bin/tini", "--", "/entrypoint.sh"]
CMD ["client"]
