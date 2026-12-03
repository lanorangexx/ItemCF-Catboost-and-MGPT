#!/usr/bin/env bash
set -euo pipefail
role=$1
runtime=$2
mkdir -p "$runtime" "$runtime/downloads" "$runtime/hadoop-jars"
cd "$runtime"

flink=flink-2.2.1-bin-scala_2.12.tgz
expected=9beb619520a9b9a94d71e165f51c2c2bf67d180fee2a6f88a85b05f23b513efd12897669b6b8b000a7f16c8c8835c3bdb1e7b83133ef63056dc98a2a67105f60
fetch() {
  curl -4 -fLsS --retry 2 --connect-timeout 10 --max-time 900 "$1" -o "$2"
}
if ! test -x flink-2.2.1/bin/flink; then
  for origin in https://repo.huaweicloud.com/apache/flink https://downloads.apache.org/flink https://archive.apache.org/dist/flink; do
    if fetch "$origin/flink-2.2.1/$flink" "downloads/$flink.part"; then break; fi
  done
  printf '%s  %s\n' "$expected" "downloads/$flink.part" | sha512sum -c -
  tar -xzf "downloads/$flink.part"
  rm -f -- "downloads/$flink.part"
fi
connector=flink-sql-connector-kafka-5.0.0-2.2.jar
connector_url="https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/$connector"
if ! test -s "flink-2.2.1/lib/$connector"; then
  fetch "$connector_url.sha1" "downloads/$connector.sha1"
  fetch "$connector_url" "downloads/$connector.part"
  printf '%s  %s\n' "$(awk 'NR==1{print $1}' "downloads/$connector.sha1")" "downloads/$connector.part" | sha1sum -c -
  mv -T "downloads/$connector.part" "flink-2.2.1/lib/$connector"
fi

if test "$role" = master; then
  if ! test -x jre17/bin/java; then
    fetch 'https://api.adoptium.net/v3/assets/latest/17/hotspot?architecture=x64&image_type=jre&os=linux&vendor=eclipse' downloads/jdk.json
    read -r url checksum < <(python3.8 -c 'import json; p=json.load(open("downloads/jdk.json"))[0]["binary"]["package"];print(p["link"],p["checksum"])')
    fetch "$url" downloads/jre17.tar.gz
    printf '%s  %s\n' "$checksum" downloads/jre17.tar.gz | sha256sum -c -
    mkdir -p jre17
    tar -xzf downloads/jre17.tar.gz --strip-components=1 -C jre17
    rm -f -- downloads/jre17.tar.gz
  fi
  "$PWD/jre17/bin/java" -version
else
  for part in api runtime; do
    jar="hadoop-client-$part-3.3.6.jar"
    url="https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-$part/3.3.6/$jar"
    if ! test -s "hadoop-jars/$jar"; then
      fetch "$url.sha1" "downloads/$jar.sha1"
      fetch "$url" "downloads/$jar.part"
      printf '%s  %s\n' "$(awk 'NR==1{print $1}' "downloads/$jar.sha1")" "downloads/$jar.part" | sha1sum -c -
      mv -T "downloads/$jar.part" "hadoop-jars/$jar"
    fi
  done
  test -x /usr/bin/python3.9
  if ! test -x venv/bin/python; then /usr/bin/python3.9 -m venv venv; fi
  venv/bin/python -m pip install --disable-pip-version-check --timeout 35 --retries 2 'apache-flink==2.2.1' catboost pymysql confluent-kafka
  venv/bin/python -c 'import catboost, confluent_kafka, pymysql, pyflink; print("PYTHON_WORKER_OK")'
fi
echo RUNTIME_READY
