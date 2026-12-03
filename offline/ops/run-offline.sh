#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project=$PWD
hdfs=/usr/local/hadoop/bin/hdfs
spark=/usr/local/spark/bin/spark-submit
store=hdfs://master:9000/user/hadoop/taobao-rec
data_version=official-2017-v1
raw="$store/raw/$data_version"
data="$store/data/$data_version"
validation="$store/experiments/$data_version/validation"
cache="$store/experiments/$data_version/_cache"
test_output="$store/experiments/$data_version/test"
driver="$project/.venv/bin/python"
export HADOOP_CONF_DIR=/usr/local/hadoop/etc/hadoop
export PYSPARK_PYTHON=python3.8 PYSPARK_DRIVER_PYTHON=python3.8
export TZ=Asia/Shanghai
mkdir -p logs artifacts

stamp() {
 date -d "$1 00:00:00" +%s
}

submit() {
 local label=$1
 shift
 printf '%s %s\n' "$(date -Is)" "$label"
 "$spark" --master spark://master:7077 --deploy-mode client \
   --total-executor-cores "${TAOBAO_SPARK_CORES:-10}" \
   --driver-memory 1536m --executor-cores 2 --executor-memory 1536m \
   --conf "spark.sql.shuffle.partitions=${TAOBAO_SQL_PARTITIONS:-160}" \
   --conf "spark.pyspark.driver.python=$driver" --conf spark.hadoop.dfs.replication=2 \
   --py-files taobao_rec.zip "${rank_options[@]}" spark_job.py "$@" >"logs/$label.log" 2>&1
}

hdfs_has() {
 "$hdfs" dfs -test -e "$1"
}

rank_options=()
python3.8 -c 'from pathlib import Path; from zipfile import ZipFile,ZIP_DEFLATED; z=ZipFile("taobao_rec.zip","w",ZIP_DEFLATED); [z.write(p,p.as_posix()) for p in sorted(Path("taobao_rec").glob("*.py"))]; z.close()'
if test "${1:-all}" = wait; then
 while ! hdfs_has "$raw/_ingest.json"; do
  test -r runtime-ingest.pid
  pid=$(cat runtime-ingest.pid)
  if ! [[ "$pid" =~ ^[0-9]+$ ]] || ! kill -0 "$pid" 2>/dev/null ||
     test "$(ps -p "$pid" -o stat= | cut -c1)" = Z; then
    echo "Official ingestion stopped before publishing its HDFS manifest." >&2
    exit 3
  fi
  sleep 20
 done
fi
hdfs_has "$raw/_ingest.json"
sha=$("$hdfs" dfs -cat "$raw/_ingest.json" | python3.8 -c 'import sys,json; print(json.load(sys.stdin)["raw_sha256"])')
if ! hdfs_has "$data/quality/_SUCCESS"; then
 submit official-clean clean --input "$raw/part-*.csv.gz" --output "$data" --data-version "$data_version" --sha256 "$sha"
fi
if ! hdfs_has "$data/reports/daily_hot/_SUCCESS"; then
 submit official-behavior analyze --events "$data/events" --output "$data/reports"
fi
export_root="$store/export/$data_version"
if ! hdfs_has "$export_root/conversion/_SUCCESS"; then
 submit official-cvr-export export --input "$data/reports/conversion" --output "$export_root/conversion"
fi
if ! hdfs_has "$export_root/windows/window_coverage/_SUCCESS"; then
 submit official-window-coverage windows --events "$data/events" --output "$export_root/windows" \
   --start "$(stamp 2017-11-29)" --end "$(stamp 2017-12-02)"
fi
if test "${1:-all}" = reports; then exit 0; fi

prepare_model() {
 local name=$1 cutoff=$2
 local destination="$store/models/$name"
 if ! hdfs_has "$destination/manifest/_SUCCESS"; then
   submit "$name-train" train --events "$data/events" --output "$destination" \
     --data-version "$data_version" --model-version "$name" --cutoff "$cutoff"
 fi
 if ! hdfs_has "$destination/low_rank/_SUCCESS"; then
   submit "$name-low-rank" low-rank --model "$destination"
 fi
 if ! hdfs_has "$destination/$name.sqlite"; then
   submit "$name-pack" pack --model "$destination" --local-file "$project/artifacts/$name.sqlite" \
     --output "$destination/$name.sqlite"
 fi
}

model_train="$data_version-1129"
model_val="$data_version-1130"
model_test="$data_version-1202"
prepare_model "$model_train" "$(stamp 2017-11-29)"
prepare_model "$model_val" "$(stamp 2017-11-30)"
prepare_model "$model_test" "$(stamp 2017-12-02)"

evaluate_release() {
 local name=$1 model=$2 from=$3 until=$4 output=$5
 shift 5
 if ! hdfs_has "$output/metrics/_SUCCESS"; then
   submit "$name" evaluate --events "$data/events" --model "$store/models/$model" \
     --index "$store/models/$model/$model.sqlite" --start "$from" --end "$until" \
     --output "$output" "$@"
 fi
}

val_start=$(stamp 2017-11-30)
val_end=$(stamp 2017-12-02)
validation_opts=(--full-only --prepared-cache "$cache")
if test -n "${TAOBAO_LOCAL_INDEX_DIR:-}"; then
 validation_opts+=(--local-index "$TAOBAO_LOCAL_INDEX_DIR/$model_val.sqlite")
fi
for penalty in 0 10 20; do
 evaluate_release "validate-penalty-$penalty" "$model_val" "$val_start" "$val_end" "$validation/p$penalty" \
   --penalty "$penalty" "${validation_opts[@]}"
done

read_main() {
 local name=$1 uri=$2
 local destination="$validation/_summary/$name"
 if ! hdfs_has "$destination/_SUCCESS"; then
   submit "export-$name" export --input "$uri/metrics" --output "$destination"
 fi
 "$hdfs" dfs -cat "$destination/part-*" |
   python3.8 -c 'import json,sys;print(json.dumps(next(x for x in map(json.loads,sys.stdin) if x["window_seconds"]==7200 and x["algorithm"]=="full")))' \
   > "artifacts/$data_version-$name.json"
}
for penalty in 0 10 20; do read_main "val-p$penalty" "$validation/p$penalty"; done
chosen=$(python3.8 -c 'import sys,json; n=(0,10,20); rows=[json.load(open(p)) for p in sys.argv[1:]]; print(max(n,key=lambda i:(rows[n.index(i)]["ndcg"],rows[n.index(i)]["long_tail_recall"],-i)))' \
 "$project"/artifacts/"$data_version"-val-p{0,10,20}.json)

evaluate_release validate-low-rank "$model_val" "$val_start" "$val_end" "$validation/low" \
 --penalty "$chosen" --low-rank "${validation_opts[@]}"
read_main val-low "$validation/low"
use_low=$(python3.8 -c 'import sys,json; a,b=[json.load(open(p)) for p in sys.argv[1:]];print(int(b["ndcg"]>=a["ndcg"] and b["long_tail_candidate_recall"]>a["long_tail_candidate_recall"]))' \
 "artifacts/$data_version-val-p$chosen.json" "artifacts/$data_version-val-low.json")
candidate_opts=(--penalty "$chosen")
fixed_summary="artifacts/$data_version-val-p$chosen.json"
if test "$use_low" -eq 1; then
 candidate_opts+=(--low-rank)
 fixed_summary="artifacts/$data_version-val-low.json"
fi

ranker_root="$store/models/$data_version-ranker"
"$hdfs" dfs -mkdir -p "$ranker_root"
for depth in 4 6; do
 if ! hdfs_has "$ranker_root/depth-$depth.cbm"; then
  submit "$data_version-ranker-$depth" fit-ranker --events "$data/events" \
    --model "$store/models/$model_train" --index "$store/models/$model_train/$model_train.sqlite" \
    --start "$(stamp 2017-11-29)" --end "$val_start" --depth "$depth" \
    --local-file "$project/artifacts/$data_version-depth-$depth.cbm" \
    --output "$ranker_root/depth-$depth.cbm" --feature-cache "$cache" "${candidate_opts[@]}"
 fi
done

wheel_archive="$store/models/ranker-python38.tar.gz"
if ! hdfs_has "$wheel_archive"; then
 site=$("$driver" -c 'import site; print(site.getsitepackages()[0])')
 tar -C "$site" --exclude='__pycache__' --exclude='*.pyc' --exclude='pyspark' --exclude='py4j' \
   --exclude='faiss*' --exclude='pip*' --exclude='setuptools*' --exclude='wheel*' \
   -czf artifacts/ranker-python38.tar.gz .
 "$hdfs" dfs -Ddfs.replication=2 -put artifacts/ranker-python38.tar.gz "$wheel_archive"
fi
rank_options=(--archives "$wheel_archive#ranker_runtime" --conf spark.executorEnv.PYTHONPATH=./ranker_runtime)
for depth in 4 6; do
 evaluate_release "validate-ranker-$depth" "$model_val" "$val_start" "$val_end" "$validation/ranker-$depth" \
   "${candidate_opts[@]}" --ranker "$ranker_root/depth-$depth.cbm" "${validation_opts[@]}"
 read_main "val-ranker-$depth" "$validation/ranker-$depth"
done
ranker=$(python3.8 -c 'import json,sys; n=(0,4,6); r=[json.load(open(p)) for p in sys.argv[1:]]; print(n[max(range(3),key=lambda i:(r[i]["ndcg"],r[i]["long_tail_recall"],-i))])' \
 "$fixed_summary" "$project"/artifacts/"$data_version"-val-ranker-{4,6}.json)
if test "$ranker" -eq 0; then
 rank_options=()
else
 candidate_opts+=(--ranker "$ranker_root/depth-$ranker.cbm")
fi
printf '{"model_version":"%s","penalty":%s,"low_rank":%s,"ranker_depth":%s}\n' "$model_test" "$chosen" "$use_low" "$ranker" > "artifacts/$data_version-selected.json"
if ! hdfs_has "$export_root/selected.json"; then
 "$hdfs" dfs -put "artifacts/$data_version-selected.json" "$export_root/selected.json"
fi
evaluate_release official-test "$model_test" "$val_end" "$(stamp 2017-12-04)" "$test_output" "${candidate_opts[@]}"
if ! hdfs_has "$export_root/evaluation/_SUCCESS"; then
 submit official-metrics-export export --input "$test_output/metrics" --output "$export_root/evaluation"
fi
printf '%s Official offline outputs are ready in %s\n' "$(date -Is)" "$test_output"
