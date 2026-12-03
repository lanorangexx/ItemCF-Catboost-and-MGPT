#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
master_addr=192.168.0.149
socket=/home/hadoop/taobao-recommendation/runtime/mysql-access/mysql.sock
start_forward() {
  local service=$1 direction=$2 forward=$3 pid file
  file="runtime/scale-service-bridge.$service.pid"
  if test -r "$file"; then
    pid=$(cat "$file")
    if ps -p "$pid" -o args= | grep -Fq -- "$direction $forward wsy0859"; then return; fi
  fi
  nohup ssh -N -T -o ExitOnForwardFailure=yes -o BatchMode=yes -o StrictHostKeyChecking=yes \
    -o ConnectTimeout=8 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
    "$direction" "$forward" wsy0859 </dev/null >"logs/scale-service-bridge.$service.log" 2>&1 &
  echo "$!" >"$file"
}

start_forward kafka -L "$master_addr:19094:127.0.0.1:19094"
start_forward mysql -L "$master_addr:13306:$socket"
start_forward flink -R "127.0.0.1:18083:$master_addr:18083"
sleep 2
for service in kafka mysql flink; do kill -0 "$(cat "runtime/scale-service-bridge.$service.pid")"; done
