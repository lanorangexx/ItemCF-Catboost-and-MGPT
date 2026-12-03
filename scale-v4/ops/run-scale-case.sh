#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
code=$PWD
parent=$(dirname "$code")
source "$parent/ops/flink-env.sh"
export TAOBAO_CONFIG="$parent/etc/service-scale.json"
export TAOBAO_FREEZE_TIMEOUT_SECONDS=1800
py="$parent/.venv/bin/python"
flink="$FLINK_HOME/bin/flink"
http=http://127.0.0.1:18083
profile=$1
tag=$2
[[ "$tag" =~ ^[a-z0-9-]+$ ]]
case "$profile" in
 load500|load1000) input="$parent/artifacts/official-online"; rate=${profile#load} ;;
 load5000|load10000) input="$parent/artifacts/official-online-scale-capacity"; rate=${profile#load} ;;
 quality) input="$parent/artifacts/official-online-scale"; rate=${TAOBAO_QUALITY_REPLAY_RATE:-2000} ;;
 *) exit 2 ;;
esac
results="$parent/results/official-2017-v1/scale-$tag"
output="$results/$profile"
mkdir -p "$results"
mkdir "$output"
exec 9>"$parent/runtime/scale-flink.lock"
flock -n 9
run="scale-$profile-$tag"
model=official-2017-v1-1202
checkpoint="hdfs://master:9000/user/hadoop/taobao-rec/checkpoints/$run"
active= collector=

cleanup() {
  if test -n "$collector"; then kill -TERM "$collector" 2>/dev/null || :; wait "$collector" || :; fi
  if test -n "$active"; then "$flink" cancel -m 127.0.0.1:18083 "$active" >"$output/cancel.log" 2>&1 || :; fi
}
trap cleanup EXIT

ports=${TAOBAO_SCALE_PARTITIONS:-4}
[[ "$ports" =~ ^[24]$ ]]
bundle_ms=${TAOBAO_BUNDLE_TIME_MS:-50}
writer_concurrency=${TAOBAO_WRITE_CONCURRENCY:-4}
write_mode=${TAOBAO_WRITE_MODE:-call}
[[ "$bundle_ms" =~ ^[1-9][0-9]*$ && "$writer_concurrency" =~ ^[1-9][0-9]*$ ]]
[[ "$write_mode" == call || "$write_mode" == statements ]]
printf '{"bundle_time_ms":%s,"writer_concurrency_per_subtask":%s,"routing":"jvm","write_mode":"%s"}\n' \
  "$bundle_ms" "$writer_concurrency" "$write_mode" \
  >"$output/profile-settings.json"
read -r from until expected users < <("$py" - "$input/manifest.jsonl" "$profile" "$input" <<'PY'
import json,sys
from pathlib import Path
m=json.load(open(sys.argv[1]))
users=m['observed_users']
if sys.argv[2]=='quality':
    users=sorted({json.loads(l)['user_id'] for l in (Path(sys.argv[3])/'anchors.jsonl').read_text().splitlines()})
print(m['from_ts'],m['until_ts'],m['events'],*users)
PY
)
read -r -a observed <<<"$users"
cp "$input/manifest.jsonl" "$output/input-manifest.json"
test "$(wc -l < "$input/events.jsonl")" -eq "$expected"
for ((attempt=0; attempt<60; attempt++)); do
  if curl -fsS --max-time 3 "$http/overview" | "$py" -c \
    'import json,sys;r=json.load(sys.stdin);sys.exit(not (r["taskmanagers"]==2 and r["slots-available"]>=4 and r["jobs-running"]==0))'; then break; fi
  sleep 1
done
if ((attempt==60)); then echo 'Flink did not free four slots for the next replay' >&2; exit 1; fi
"$py" -m taobao_rec.replay create-run --run "$run" --model "$model" --mode history --partitions "$ports" \
  --start "$from" --end "$until" --rate "$rate" --users "${observed[@]}"
preload="$input/preload.jsonl"
flink_args=()
replay_args=()
if test "$profile" = quality; then
  preload="$input/quality-preload.jsonl"
  flink_args+=(--quality)
  replay_args+=(--anchors "$input/anchors.jsonl")
fi
"$py" - "$output/taobao_rec.zip" <<'PY'
import sys
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED
with ZipFile(sys.argv[1], 'w', ZIP_DEFLATED) as archive:
    for path in sorted(Path('taobao_rec').glob('*.py')): archive.write(path, path.as_posix())
PY
"$flink" run -d -m 127.0.0.1:18083 -py "$code/flink_job.py" -pyfs "$output/taobao_rec.zip" \
  -pyclientexec "$py" -pyexec /opt/taobao-flink/venv/bin/python --run "$run" --checkpoints "$checkpoint" \
  --parallelism 4 --heat-parallelism 4 --source-parallelism "$ports" --preload "$preload" \
  --stream-jar "$code/build/stream-inputs.jar" --index-file "/opt/taobao-flink/models/$model.sqlite" \
  --trace-dir /opt/taobao-flink/latency \
  --bundle-time-ms "$bundle_ms" --write-concurrency "$writer_concurrency" --write-mode "$write_mode" \
  "${flink_args[@]}" >"$output/submit.log" 2>&1
active=$(sed -n 's/^Job has been submitted with JobID //p' "$output/submit.log" | tail -1)
[[ "$active" =~ ^[a-f0-9]{32}$ ]]
for ((attempt=0; attempt<90; attempt++)); do
  if curl -fsS --max-time 4 "$http/jobs/$active" | "$py" -c \
    'import json,sys;d=json.load(sys.stdin);sys.exit(d["state"]!="RUNNING" or any(v["status"]!="RUNNING" for v in d["vertices"]))'; then break; fi
  sleep 1
done
((attempt<90))
curl -fsS --max-time 5 "$http/jobs/$active" >"$output/job-graph.json"
"$py" -m taobao_rec.official_stream_metrics telemetry --run "$run" --job "$active" --output "$output/throughput.csv" \
   >"$output/telemetry.log" 2>&1 & collector=$!
"$py" -m taobao_rec.replay replay --run "$run" --file "$input/events.jsonl" \
  --receipts "$output/receipts.csv" "${replay_args[@]}" | tee "$output/sent.json"
"$py" -m taobao_rec.official_stream_metrics verify --run "$run" --job "$active" --wait 1800 \
  | tee "$output/checkpoint-before-final.json"
if test "$profile" = quality; then
  "$py" -m taobao_rec.scale_quality --run "$run" --labels "$input/labels.jsonl" --receipts "$output/receipts.csv" \
    --output "$output" --wait-seconds 120
else
  "$py" -m taobao_rec.replay freeze-history --run "$run" | tee "$output/frozen.json"
  "$py" -m taobao_rec.engine_metrics latency --run "$run" --receipts "$output/receipts.csv" \
    --output "$output/recommendation-latency.csv" | tee "$output/latency.json"
  "$py" -m taobao_rec.official_stream_metrics hot-latency --run "$run" --receipts "$output/receipts.csv" \
    --output "$output/hot-latency.csv"
  "$py" -m taobao_rec.official_stream_metrics verify --run "$run" --job "$active" --wait 120 | tee "$output/checkpoint.json"
  baseline=${TAOBAO_HEAT_BASELINE_TAG-20261127b}
  if test -n "$baseline"; then
    "$py" -m taobao_rec.compare_heat --run "$run" --baseline "scale-$profile-$baseline" \
      --output "$output/heat-comparison.json"
  fi
fi
printf '%s COMPLETED\n' "$(date -Is)" | tee "$output/completed.log"
