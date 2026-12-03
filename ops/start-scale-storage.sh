#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project=$PWD
export JAVA_HOME
JAVA_HOME=$(dirname "$(dirname "$(rpm -ql java-17-openjdk-headless | awk '/\/bin\/java$/ {print; exit}')")")
test -x "$JAVA_HOME/bin/java"
flink_home="$project/runtime/flink-2.2.1"
kafka_home="$project/runtime/kafka_2.13-4.1.2"
test -x "$flink_home/bin/flink"
test -x "$kafka_home/bin/kafka-server-start.sh"
test -x "$project/.venv/bin/python"
install -d -m 0700 "$project/etc" "$project/runtime/mysql-access"
mkdir -p "$project/logs" "$project/runtime/kafka-data" "$project/runtime/flink-conf"
socket="$project/runtime/mysql-access/mysql.sock"
datadir="$project/runtime/mysql-access/data"
if ! test -d "$datadir/mysql"; then
 mkdir -p "$datadir"
 mysqld --no-defaults --initialize-insecure --datadir="$datadir" > logs/mysql-initialize.log 2>&1
fi
if ! mysqladmin --no-defaults --socket="$socket" -uroot ping >/dev/null 2>&1; then
 nohup mysqld --no-defaults --skip-networking --mysqlx=OFF --skip-log-bin \
   --innodb-buffer-pool-size=256M --datadir="$datadir" --socket="$socket" \
   --pid-file="$project/runtime/mysql-access/server.pid" > logs/mysql.log 2>&1 < /dev/null &
 for attempt in $(seq 1 27); do
   mysqladmin --no-defaults --socket="$socket" -uroot ping >/dev/null 2>&1 && break
   sleep 1
 done
fi
mysqladmin --no-defaults --socket="$socket" -uroot ping
mysql --no-defaults --socket="$socket" -uroot < sql/schema.sql
TAOBAO_BOOTSTRAP_SOCKET="$socket" .venv/bin/python - <<'PY'
import json
import os
import secrets
import subprocess
from pathlib import Path

path = Path("etc/service.json")
socket = os.environ["TAOBAO_BOOTSTRAP_SOCKET"]
if path.exists():
    config = json.loads(path.read_text())
else:
    config = {
        "mysql_socket": socket, "mysql_password": secrets.token_hex(24),
        "kafka": "127.0.0.1:19092", "flink": "http://127.0.0.1:18082",
    }
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(config, stream)
password = config["mysql_password"]
sql = (
    f"CREATE USER IF NOT EXISTS 'taobao_app'@'localhost' IDENTIFIED BY '{password}';\n"
    "GRANT SELECT,INSERT,UPDATE,DELETE ON taobao_rec.* TO 'taobao_app'@'localhost';\n"
)
subprocess.run(["mysql", "--no-defaults", "--socket=" + socket, "-uroot"], input=sql, text=True, check=True)
PY
cat > etc/kafka.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=$project/runtime/kafka-data
default.replication.factor=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
num.partitions=2
log.retention.hours=72
log.retention.bytes=1073741824
log.segment.bytes=67108864
EOF
if ! test -f runtime/kafka-data/meta.properties; then
 cluster_id=$("$kafka_home/bin/kafka-storage.sh" random-uuid)
 "$kafka_home/bin/kafka-storage.sh" format --standalone -t "$cluster_id" -c etc/kafka.properties
fi
if ! timeout 5 "$kafka_home/bin/kafka-broker-api-versions.sh" --bootstrap-server 127.0.0.1:19092 >/dev/null 2>&1; then
 export KAFKA_HEAP_OPTS="-Xms256m -Xmx512m"
 nohup "$kafka_home/bin/kafka-server-start.sh" etc/kafka.properties > logs/kafka.log 2>&1 < /dev/null &
 echo $! > runtime/kafka.pid
fi
