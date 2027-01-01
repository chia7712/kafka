#!/usr/bin/env bash
# Kafka 效能測試，給 opensource4you/clip 的 long-run 用，在 repo 根目錄執行。
# 測的就是這個 branch 的程式：1 台 controller、3 台 broker 都在同一台機器，資料放 tmpfs，不受硬碟速度影響。
# 每輪都開全新的 cluster，所以輪和輪的差距就是這台機器的誤差，比這個小的差距不能當成變快或變慢。
set -euo pipefail
size=1024 partitions=12 rate=50000
if (( $(nproc) >= 16 )); then
  minutes=20 records=12000000 warmup=3000000 latency_records=$((rate * 20)) heap=4g tmpfs=70g
else
  # 小機器只用來確認 script 會動，數字沒有意義
  minutes=5 records=1000000 warmup=200000 rate=5000 latency_records=$((5000 * 10)) heap=1g tmpfs=5g
fi

if ! command -v javac > /dev/null; then
  sudo apt-get update -q > /dev/null; sudo apt-get install -y -q openjdk-21-jdk-headless > /dev/null
fi
echo "編譯 $(git rev-parse --short HEAD)" | tee "$RESULTS_DIR/progress.md"
./gradlew -q releaseTarGz
work=$(mktemp -d); data=$work/data kafka=$work/kafka
mkdir -p "$data" "$kafka"
tar xzf core/build/distributions/kafka_2.13-*[0-9T].tgz -C "$kafka" --strip-components=1
sudo mount -t tmpfs -o "size=$tmpfs,mode=1777" tmpfs "$data"

pids=()
stop_cluster() {
  (( ${#pids[@]} )) && { kill -KILL "${pids[@]}" 2> /dev/null; wait "${pids[@]}" 2> /dev/null; } || true
  pids=(); rm -rf "${data:?}"/*
}
trap 'cp "$work/cli.log" "$RESULTS_DIR" 2> /dev/null || true; stop_cluster; sudo umount "$data" || true' EXIT
export LOG_DIR=$work/logs
bs=localhost:19092

start_cluster() {
  local id=$("$kafka/bin/kafka-storage.sh" random-uuid 2> /dev/null) n role
  for n in 0 1 2 3; do
    (( n == 0 )) && role=controller || role=broker
    {
      echo "process.roles=$role"; echo "node.id=$n"; echo "log.dirs=$data/$n"
      echo "controller.quorum.voters=0@localhost:19090"; echo "controller.listener.names=CONTROLLER"
      echo "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
      if (( n == 0 )); then echo "listeners=CONTROLLER://localhost:19090"
      else echo "listeners=PLAINTEXT://localhost:1909$((n + 1))"; fi
      echo "num.network.threads=4"; echo "num.io.threads=8"; echo "num.replica.fetchers=2"
      echo "min.insync.replicas=2"; echo "offsets.topic.replication.factor=3"
    } > "$work/$n.properties"
    "$kafka/bin/kafka-storage.sh" format -t "$id" -c "$work/$n.properties" > "$work/format.log" 2>&1
    KAFKA_HEAP_OPTS="-Xms$heap -Xmx$heap" "$kafka/bin/kafka-server-start.sh" "$work/$n.properties" > "$work/node-$n.log" 2>&1 &
    pids+=($!)
  done
  for _ in $(seq 60); do
    [ "$(timeout 20 "$kafka/bin/kafka-broker-api-versions.sh" --bootstrap-server "$bs" 2> /dev/null | grep -c '^localhost')" = 3 ] && return
    sleep 1
  done
  echo "cluster 起不來"; tail -n 30 "$work"/node-*.log; cp "$work"/node-*.log "$RESULTS_DIR"; return 1
}

produce() {  # topic 筆數 速率(-1 是全速)，印出最後一行的統計
  "$kafka/bin/kafka-producer-perf-test.sh" --bootstrap-server "$bs" --topic "$1" --num-records "$2" --record-size "$size" \
    --throughput "$3" --command-property acks=all batch.size=131072 linger.ms=5 buffer.memory=134217728 2>> "$work/cli.log" | tail -n 1
}

summarize() {
  python3 -I - "$RESULTS_DIR/rounds.csv" "$1" <<'P'
import csv, statistics as s, sys
rows = list(csv.DictReader(open(sys.argv[1])))
print(f"{sys.argv[2]}，跑完 {len(rows)} 輪。每輪都是全新的 cluster，3 台 broker，RF 3，acks=all，每筆 1 KB\n")
print("| 項目 | 中位數 | 最小 | 最大 | 變異係數 |\n|---|---|---|---|---|")
for key, name in (("produce_mb", "producer 全速 (MB/s)"), ("consume_mb", "consumer 全速 (MB/s)"),
                  ("p50_ms", "固定速率延遲 p50 (ms)"), ("p99_ms", "固定速率延遲 p99 (ms)")):
    v = [float(r[key]) for r in rows]
    cv = f"{s.stdev(v) / s.mean(v) * 100:.1f}%" if len(v) > 1 and s.mean(v) else "-"
    print(f"| {name} | {s.median(v):g} | {min(v):g} | {max(v):g} | {cv} |")
P
}

what="Kafka trunk a8153bd130，$(nproc) 核"
echo "round,produce_mb,consume_mb,p50_ms,p99_ms" > "$RESULTS_DIR/rounds.csv"
end=$(( $(date +%s) + minutes * 60 )); (( end < DEADLINE )) || end=$DEADLINE
longest=0
for ((i = 1; ; i++)); do
  begin=$(date +%s); (( begin + longest <= end )) || break
  start_cluster
  for t in warm full steady; do
    "$kafka/bin/kafka-topics.sh" --bootstrap-server "$bs" --create --topic $t --partitions $partitions --replication-factor 3 > /dev/null 2>> "$work/cli.log"
  done
  produce warm "$warmup" -1 > /dev/null
  full=$(produce full "$records" -1)
  consumed=$("$kafka/bin/kafka-consumer-perf-test.sh" --bootstrap-server "$bs" --topic full --num-records "$records" --hide-header 2>> "$work/cli.log" | tail -n 1)
  steady=$(produce steady "$latency_records" "$rate")
  echo "第 $i 輪"; echo "  全速寫：$full"; echo "  全速讀：$consumed"; echo "  每秒 $rate 筆：$steady"
  p=$(sed -E 's/.*\(([0-9.]+) MB\/sec\).*/\1/' <<< "$full")
  c=$(awk -F', *' '{print $9}' <<< "$consumed")   # fetch.MB.sec，不含等 rebalance 的時間
  l=$(sed -E 's/.* ([0-9]+) ms 50th.* ([0-9]+) ms 99th.*/\1,\2/' <<< "$steady")
  echo "$i,$p,$c,$l" >> "$RESULTS_DIR/rounds.csv"
  cp "$work"/node-*.log "$RESULTS_DIR"
  stop_cluster
  summarize "$what" > "$RESULTS_DIR/progress.md"
  took=$(( $(date +%s) - begin )); (( took > longest )) && longest=$took
done
summarize "$what" > "$RESULTS_DIR/summary.md"
