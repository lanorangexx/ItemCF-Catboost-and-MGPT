#!/usr/bin/env bash
project=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export JAVA_HOME
JAVA_HOME=$(dirname "$(dirname "$(rpm -ql java-17-openjdk-headless | awk '/\/bin\/java$/ {print; exit}')")")
export FLINK_HOME="$project/runtime/flink-2.2.1"
export FLINK_CONF_DIR="$project/runtime/flink-conf"
export HADOOP_CONF_DIR=/usr/local/hadoop/etc/hadoop
export TAOBAO_CONFIG="$project/etc/service.json"
HADOOP_CLASSPATH=$(/usr/local/hadoop/bin/hadoop classpath)
export HADOOP_CLASSPATH
