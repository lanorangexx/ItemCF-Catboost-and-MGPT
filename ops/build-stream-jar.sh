#!/usr/bin/env bash
set -euo pipefail
project=$(cd "$(dirname "$0")/.." && pwd)
flink_home=$(cd "${FLINK_HOME:-$project/runtime/flink-2.2.1}" && pwd)
flink_lib="$flink_home/lib"
test -d "$flink_lib"
if command -v cygpath >/dev/null 2>&1; then
  flink_lib=$(cygpath -am "$flink_lib")
fi
cd "$project/scale-v4"
mkdir -p build/java
javac --release 17 -cp "$flink_lib/*" -d build/java java/taobao/stream/StreamInputs.java
jar --create --file build/stream-inputs.jar -C build/java taobao/stream
