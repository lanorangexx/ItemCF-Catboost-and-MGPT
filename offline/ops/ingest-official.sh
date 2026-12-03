#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project=$PWD
source_file="$project/input/UserBehavior.csv.part"
archive_file="$project/input/UserBehavior.csv.zip"
target=hdfs://master:9000/user/hadoop/taobao-rec/raw/official-2017-v1
staging=hdfs://master:9000/user/hadoop/taobao-rec/raw/.official-2017-v1-upload
hdfs=/usr/local/hadoop/bin/hdfs
mkdir -p logs
if "$hdfs" dfs -test -e "$target/_ingest.json"; then
 "$hdfs" dfs -cat "$target/_ingest.json"
 exit 0
fi
exec 9>input/.official-ingest.lock
flock -n 9
test "$(md5sum "$archive_file" | awk '{print $1}')" = 2c67e9b4e3908fd30a3f43ec95a7de8c
bytes=$(python3.8 -c 'from zipfile import ZipFile; from sys import argv; print(ZipFile(argv[1]).getinfo("UserBehavior.csv").file_size)' "$archive_file")
if ! test -f "$source_file" || test "$(stat -c %s "$source_file")" -ne "$bytes"; then
 unzip -p "$archive_file" UserBehavior.csv > "$source_file"
fi
test "$(stat -c %s "$source_file")" -eq "$bytes"
sha=$(sha256sum "$source_file" | awk '{print $1}')
if test -s input/UserBehavior.csv.sha256; then
 test "$(cat input/UserBehavior.csv.sha256)" = "$sha"
fi
printf '%s\n' "$sha" > input/UserBehavior.csv.sha256
rows=$(LC_ALL=C awk 'END {print NR}' "$source_file")
test "$rows" -eq 100150807
printf 'Official CSV verified: %s rows, %s bytes, SHA-256 %s\n' "$rows" "$bytes" "$sha"
parts="$project/input/official-parts"
if ! test -f "$parts/.ready"; then
 new=$(mktemp -d "$project/input/official-parts.XXXXXX")
 split -d -a 4 -l 1000000 --filter='gzip -6 > "$FILE.csv.gz"' -- "$source_file" "$new/part-"
 test "$(find "$new" -maxdepth 1 -type f -name 'part-*.csv.gz' | wc -l)" -eq 101
 touch "$new/.ready"
 mv -T -- "$new" "$parts"
fi
"$hdfs" dfs -mkdir -p "$staging"
mapfile -t existing < <("$hdfs" dfs -ls "$staging" | awk '/part-[0-9]+\.csv\.gz$/ {print $NF}' | sed 's@.*/@@')
declare -A complete=()
for file in "${existing[@]}"; do complete["$file"]=1; done
upload=()
for file in "$parts"/part-*.csv.gz; do
 name=$(basename "$file")
 if [[ -z "${complete[$name]:-}" ]]; then upload+=("$file"); fi
done
printf 'HDFS stage has %s validated names, %s remaining parts\n' "${#existing[@]}" "${#upload[@]}"
if test "${#upload[@]}" -gt 0; then
 "$hdfs" dfs -Ddfs.replication=2 -put -t 5 -q 10 "${upload[@]}" "$staging"
fi
count=$("$hdfs" dfs -ls "$staging" | awk '/part-[0-9]+\.csv\.gz$/ {n++} END {print n+0}')
test "$count" -eq 101
printf '{"official_zip_md5":"2c67e9b4e3908fd30a3f43ec95a7de8c","raw_sha256":"%s","rows":%s,"uncompressed_bytes":%s,"gzip_files":%s}\n' \
 "$sha" "$rows" "$bytes" "$count" > input/official-ingest.json
"$hdfs" dfs -Ddfs.replication=2 -put -f input/official-ingest.json "$staging/_ingest.json"
"$hdfs" dfs -mv "$staging" "$target"
"$hdfs" dfs -cat "$target/_ingest.json"
