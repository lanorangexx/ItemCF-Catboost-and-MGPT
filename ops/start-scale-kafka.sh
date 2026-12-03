#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project=$PWD
master_addr=$1
[[ "$master_addr" =~ ^192\.168\.0\.[0-9]+$ ]]
export JAVA_HOME
JAVA_HOME=$(dirname "$(dirname "$(rpm -ql java-17-openjdk-headless | awk '/\/bin\/java$/ {print; exit}')")")
test -x "$JAVA_HOME/bin/java"
test -S runtime/mysql-access/mysql.sock
mkdir -p runtime logs
if test -r runtime/kafka-scale.pid; then
  process=$(cat runtime/kafka-scale.pid)
  if ps -p "$process" -o args= | grep -Fq 'kafka.Kafka etc/kafka-scale.properties'; then
    exit 0
  fi
fi
if test -r runtime/kafka.pid; then
  process=$(cat runtime/kafka.pid)
  if ps -p "$process" -o args= | grep -Fq 'kafka.Kafka etc/kafka.properties'; then
    kill -TERM "$process"
    for attempt in {1..25}; do
      if ! ps -p "$process" -o args= | grep -Fq 'kafka.Kafka etc/kafka.properties'; then break; fi
      sleep 1
    done
  fi
fi
if timeout 1 bash -c 'true </dev/tcp/127.0.0.1/19092' 2>/dev/null; then
  echo 'An existing Kafka listener is using 19092' >&2
  exit 2
fi
TAOBAO_SCALE_MASTER="$master_addr" .venv/bin/python - <<'PY'
import json
import os
from pathlib import Path

master = os.environ['TAOBAO_SCALE_MASTER']
path = Path('etc/kafka-scale.properties')
replacements = {
    'listeners': 'LOCAL://127.0.0.1:19092,CLUSTER://127.0.0.1:19094,CONTROLLER://127.0.0.1:19093',
    'advertised.listeners': f'LOCAL://127.0.0.1:19092,CLUSTER://{master}:19094',
    'listener.security.protocol.map': 'LOCAL:PLAINTEXT,CLUSTER:PLAINTEXT,CONTROLLER:PLAINTEXT',
    'inter.broker.listener.name': 'LOCAL',
}
lines = Path('etc/kafka.properties').read_text().splitlines()
properties = [line for line in lines if line.split('=', 1)[0] not in replacements]
properties.extend(f'{key}={value}' for key, value in replacements.items())
path.write_text('\n'.join(properties) + '\n')
current = json.loads(Path('etc/service.json').read_text())
current.update(flink='http://127.0.0.1:18083', kafka_source=f'{master}:19094',
               worker_database={'mysql_host': master, 'mysql_port': 13306})
file = os.open('etc/service-scale.json', os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(file, 'w') as stream:
    json.dump(current, stream)
PY
export KAFKA_HEAP_OPTS='-Xms256m -Xmx512m'
nohup "$project/runtime/kafka_2.13-4.1.2/bin/kafka-server-start.sh" etc/kafka-scale.properties \
  </dev/null > logs/kafka-scale.log 2>&1 &
echo $! >runtime/kafka-scale.pid
for attempt in {1..30}; do
  if timeout 1 bash -c 'true </dev/tcp/127.0.0.1/19094' 2>/dev/null; then exit 0; fi
  sleep 1
done
tail -20 logs/kafka-scale.log >&2
exit 2
