#!/usr/bin/env bash
set -euo pipefail
cd /home/hadoop/taobao-recommendation
base=/user/hadoop/taobao-rec/export/official-2017-v1/online-scale-1202-1830-v1
hdfs=/usr/local/hadoop/bin/hdfs
files=artifacts/online-scale-transfer
dest=/home/hadoop/taobao-recommendation/artifacts/official-online-scale
mkdir -p "$files"
"$hdfs" dfs -test -e "$base/manifest/_SUCCESS"
for name in events preload quality-preload anchors labels manifest; do
  if ! test -s "$files/$name.jsonl.gz"; then
    "$hdfs" dfs -cat "$base/$name/part-*" | gzip -2 >"$files/$name.jsonl.gz.part"
    gzip -t "$files/$name.jsonl.gz.part"
    mv -T "$files/$name.jsonl.gz.part" "$files/$name.jsonl.gz"
  fi
done
(cd "$files"; sha256sum ./*.jsonl.gz > SHA256SUMS)
ssh -o BatchMode=yes -o StrictHostKeyChecking=yes wsy0859 "mkdir -p '$dest'"
scp -q -o BatchMode=yes -o StrictHostKeyChecking=yes "$files/"*.jsonl.gz "$files/SHA256SUMS" "wsy0859:$dest/"
ssh -o BatchMode=yes -o StrictHostKeyChecking=yes wsy0859 bash -s <<'WORKER'
set -euo pipefail
cd ~/taobao-recommendation/artifacts/official-online-scale
sha256sum -c SHA256SUMS
for archive in ./*.jsonl.gz; do
  online_output=${archive%.gz}
  gzip -dc "$archive" > "$online_output.part"
  mv -T "$online_output.part" "$online_output"
done
wc -l events.jsonl anchors.jsonl labels.jsonl
cat manifest.jsonl
touch READY
WORKER
