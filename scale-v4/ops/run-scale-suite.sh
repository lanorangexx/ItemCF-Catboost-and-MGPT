#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
base=$(dirname "$PWD")
tag=$1
[[ "$tag" =~ ^[a-z0-9-]+$ ]]
results="$base/results/official-2017-v1/scale-$tag"
mkdir -p "$results"
exec 8>"$base/runtime/scale-suite.lock"
flock -n 8
shift
if (($#==0)); then set -- load500 load1000 load5000 load10000 quality; fi
status="$results/status.tsv"
for profile in "$@"; do
  printf '%s\t%s\tSTARTING\n' "$(date -Is)" "$profile" | tee -a "$status"
  if bash ops/run-scale-case.sh "$profile" "$tag" >"$results/$profile.log" 2>&1; then
    printf '%s\t%s\tCOMPLETE\n' "$(date -Is)" "$profile" | tee -a "$status"
  else
    exit_code=$?
    printf '%s\t%s\tFAILED(%s)\n' "$(date -Is)" "$profile" "$exit_code" | tee -a "$status"
  fi
done
"$base/.venv/bin/python" -m taobao_rec.scale_results "$results"
