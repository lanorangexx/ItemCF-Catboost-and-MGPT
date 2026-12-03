#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project=$PWD
export PYTHONPATH="$project/scale-v4${PYTHONPATH:+:$PYTHONPATH}"
export TAOBAO_CONFIG="${TAOBAO_CONFIG:-$project/etc/service.json}"
hdfs=/usr/local/hadoop/bin/hdfs
root=hdfs://master:9000/user/hadoop/taobao-rec
version=official-2017-v1
mkdir -p "results/$version" artifacts
py=.venv/bin/python
reports="results/$version"

download() {
 local directory=$1 file=$2
 if ! test -s "$file"; then
   "$hdfs" dfs -getmerge "$directory/part-*" "$file.part"
   test -s "$file.part"
   mv -T -- "$file.part" "$file"
 fi
}

if ! test -f "$reports/behavior-cvr.png"; then
 download "$root/export/$version/conversion" "$reports/conversion.jsonl"
 "$py" -m taobao_rec.replay import-report --table conversion --version "$version" --file "$reports/conversion.jsonl"
 "$py" -m taobao_rec.charts cvr "$reports/conversion.jsonl" "$reports"
fi
if test "${1:-all}" = conversion; then exit 0; fi

download "$root/export/$version/evaluation" "$reports/evaluation.jsonl"
"$py" -m taobao_rec.replay import-report --table evaluation --version "$version" --file "$reports/evaluation.jsonl"
"$py" -m taobao_rec.charts metrics "$reports/evaluation.jsonl" "$reports"

if ! test -s "$reports/selected.json"; then
 "$hdfs" dfs -get "$root/export/$version/selected.json" "$reports/selected.json"
fi
read -r chosen penalty low depth < <("$py" -c 'import json,sys; s=json.load(open(sys.argv[1]));print(s["model_version"],s["penalty"],s["low_rank"],s["ranker_depth"])' "$reports/selected.json")
index="artifacts/$chosen.sqlite"
if ! test -s "$index"; then "$hdfs" dfs -get "$root/models/$chosen/$chosen.sqlite" "$index"; fi
args=(--model "$chosen" --index "$index" --penalty "$penalty")
if test "$low" -eq 1; then args+=(--low-rank); fi
if test "$depth" -ne 0; then
 ranker="artifacts/$version-depth-$depth.cbm"
 if ! test -s "$ranker"; then "$hdfs" dfs -get "$root/models/$version-ranker/depth-$depth.cbm" "$ranker"; fi
 args+=(--ranker "$project/$ranker")
fi
if ! "$py" -c 'from taobao_rec.store import Store,config; import sys;s=Store(config());s.model(sys.argv[1]);s.close()' "$chosen" 2>/dev/null; then
 "$py" -m taobao_rec.replay publish-model "${args[@]}"
fi
