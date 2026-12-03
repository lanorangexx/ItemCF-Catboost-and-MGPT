#!/usr/bin/env bash
set -euo pipefail
role=$1
base=$2
address=$3
master=192.168.0.149
home="$base/flink-2.2.1"
conf="$base/conf"
test -x "$home/bin/flink"
mkdir -p "$conf" "$base/tmp"
cp -n "$home/conf/"*.properties "$conf/"
cat >"$conf/config.yaml" <<EOF
jobmanager.rpc.address: $master
jobmanager.rpc.port: 16623
jobmanager.bind-host: $master
blob.server.port: 16624
rest.address: $master
rest.bind-address: $master
rest.port: 18083
rest.bind-port: 18083
taskmanager.host: $address
taskmanager.bind-host: $address
taskmanager.rpc.port: 16625
taskmanager.data.port: 16626
taskmanager.numberOfTaskSlots: 2
jobmanager.memory.process.size: 1024m
taskmanager.memory.process.size: 3584m
taskmanager.memory.jvm-metaspace.size: 768m
io.tmp.dirs: $base/tmp
parallelism.default: 4
EOF
sed -n 's/^      all: /env.java.opts.all: /p' "$home/conf/config.yaml" >>"$conf/config.yaml"
export FLINK_HOME="$home" FLINK_CONF_DIR="$conf"
if test "$role" = master; then
  JAVA_HOME="${TAOBAO_SCALE_JAVA_HOME:-$base/jre17}"
  if ! test -x "$JAVA_HOME/bin/java" && test -z "${TAOBAO_SCALE_JAVA_HOME:-}"; then
    for java in "$base"/jre17-rpm/usr/lib/jvm/java-17-openjdk-*/bin/java; do
      if test -x "$java"; then JAVA_HOME=$(dirname "$(dirname "$java")"); break; fi
    done
  fi
  export JAVA_HOME HADOOP_CONF_DIR=/usr/local/hadoop/etc/hadoop
  HADOOP_CLASSPATH=$(/usr/local/hadoop/bin/hadoop classpath)
  export HADOOP_CLASSPATH
  test -x "$JAVA_HOME/bin/java"
  if ! curl -fsS --max-time 2 "http://$master:18083/overview" >/dev/null 2>&1; then "$home/bin/jobmanager.sh" start; fi
else
  if ! id hadoop >/dev/null 2>&1; then useradd -m -s /bin/bash hadoop; fi
  test -x "$base/venv/bin/python"
  JAVA_HOME=$(dirname "$(dirname "$(rpm -ql java-17-openjdk-headless | awk '/\/bin\/java$/ {print; exit}')")")
  export JAVA_HOME HADOOP_CONF_DIR="$base/hadoop-conf"
  HADOOP_CLASSPATH="$HADOOP_CONF_DIR:$base/hadoop-jars/*"
  export HADOOP_CLASSPATH
  java -version
  mkdir -p "$home/log" "$base/pids"
  chown hadoop:hadoop "$home/log" "$base/tmp" "$base/pids"
  if ! runuser -u hadoop -- jps -l 2>/dev/null | grep -Fq TaskManagerRunner &&
     ! ps -u hadoop -o args= | grep -q '[o]rg.apache.flink.runtime.taskexecutor.TaskManagerRunner'; then
    runuser -u hadoop -- env JAVA_HOME="$JAVA_HOME" HADOOP_CONF_DIR="$HADOOP_CONF_DIR" \
      HADOOP_CLASSPATH="$HADOOP_CLASSPATH" FLINK_CONF_DIR="$FLINK_CONF_DIR" FLINK_PID_DIR="$base/pids" \
      "$home/bin/taskmanager.sh" start
  fi
fi
