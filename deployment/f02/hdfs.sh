#!/bin/sh
set -eu
export HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop}
# Isolated disposable F02 storage only; never formats a mounted project volume.
export HADOOP_CONF_DIR=/tmp/f02-conf
mkdir -p "$HADOOP_CONF_DIR" /tmp/f02-hdfs/name /tmp/f02-hdfs/data
cp "$HADOOP_HOME"/etc/hadoop/* "$HADOOP_CONF_DIR"/ 2>/dev/null || true
cat > "$HADOOP_CONF_DIR/core-site.xml" <<'EOF'
<configuration><property><name>fs.defaultFS</name><value>hdfs://hdfs:9000</value></property></configuration>
EOF
cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<'EOF'
<configuration>
<property><name>dfs.namenode.name.dir</name><value>/tmp/f02-hdfs/name</value></property>
<property><name>dfs.datanode.data.dir</name><value>/tmp/f02-hdfs/data</value></property>
<property><name>dfs.replication</name><value>1</value></property>
<property><name>dfs.permissions.enabled</name><value>false</value></property>
<property><name>dfs.datanode.hostname</name><value>hdfs</value></property>
<property><name>dfs.namenode.safemode.min.datanodes</name><value>1</value></property>
</configuration>
EOF
if [ ! -f /tmp/f02-hdfs/name/current/VERSION ]; then
  hdfs namenode -format -nonInteractive
fi
hdfs namenode > /tmp/f02-namenode.log 2>&1 &
nn=$!
hdfs datanode > /tmp/f02-datanode.log 2>&1 &
dn=$!
trap 'kill "$nn" "$dn" 2>/dev/null || true' TERM INT EXIT
while kill -0 "$nn" 2>/dev/null && kill -0 "$dn" 2>/dev/null; do sleep 2; done
cat /tmp/f02-namenode.log /tmp/f02-datanode.log
exit 1
