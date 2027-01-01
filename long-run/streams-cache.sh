#!/usr/bin/env bash
# Kafka Streams record cache: no cache, the original NamedCache, and two patched versions of it, on the same Kafka build.
# For the long-run workflow of opensource4you/clip, started in the root of this branch. Scratch branch, not for merging.
# One broker, one Streams app with one stream thread, all data in /dev/shm. Every run checks the final aggregates.
set -euo pipefail
here=$PWD/long-run
if ! command -v javac > /dev/null || ! javac -version 2>&1 | grep -q ' 21'; then
  sudo apt-get update -q > /dev/null; sudo apt-get install -y -q openjdk-21-jdk-headless > /dev/null
  export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64; export PATH=$JAVA_HOME/bin:$PATH
fi
echo "building $(git rev-parse --short HEAD)" | tee "$RESULTS_DIR/progress.md"
./gradlew -q --no-daemon :core:jar :streams:jar :tools:jar -PscalaVersion=2.13
./gradlew --stop > /dev/null; sleep 10   # nothing of the build may run beside the measurements
export KAFKA_DIST=$PWD KSC_HOME=$HOME/kscache
args=(--rounds 3)
if (( $(nproc) < 16 )); then   # a small machine only shows whether this works
  export KSC_BROKER_HEAP=1g KSC_APP_HEAP=2g
  args=(--rounds 1 --latency-rounds 1 --scale 0.05 --rate 5000 --warm-seconds 10 --seconds 15)
fi
python3 "$here/kscache.py" preflight
python3 "$here/kscache.py" setup
run=$KSC_HOME/results/long-run; mkdir -p "$run"
copy() {
  cp "$run"/{runs.jsonl,report.txt} "$RESULTS_DIR" 2> /dev/null || true
  cp "$run/summary.md" "$RESULTS_DIR/$1" 2> /dev/null || true
}
trap 'copy summary.md; cp -r "$run/logs" "$RESULTS_DIR" 2> /dev/null || true; python3 "$here/kscache.py" stop' EXIT
python3 "$here/kscache.py" run --name long-run "${args[@]}" &
pid=$!
while kill -0 $pid 2> /dev/null; do copy progress.md; sleep 20; done
wait $pid
! grep -q '"error"' "$run/runs.jsonl"
