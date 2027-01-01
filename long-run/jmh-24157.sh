#!/usr/bin/env bash
# 驗證 apache/kafka PR 24157：trunk 和「trunk 合併這個 PR」在同一台機器各跑一次 JMH，
# 看 ProduceRequestBenchmark 和 ListOffsetRequestBenchmark 的數字有沒有跟著 topicCount x partitionCount 變。
# 給 opensource4you/clip 的 long-run 用。
set -euo pipefail
trunk=ac768886bd19253811e32b097a4f41abda3c15e8
pr=af7c6b5bae75d311d533d791528dca0dd24066fc
merged_tree=0bbafad582b1e24af816bd9c4d175a463a2b6055   # git merge-tree trunk pr 的結果
here=$PWD/long-run
dir=jmh-benchmarks/src/main/java/org/apache/kafka/jmh/common
files=("$dir/ProduceRequestBenchmark.java" "$dir/ListOffsetRequestBenchmark.java")

if ! command -v javac > /dev/null; then
  sudo apt-get update -q > /dev/null; sudo apt-get install -y -q openjdk-17-jdk-headless > /dev/null
fi
java -version 2>&1 | head -1

work=$(mktemp -d); kafka=$work/kafka
git init -q "$kafka"; cd "$kafka"
git fetch -q --no-tags --depth=1 https://github.com/apache/kafka "$trunk" "$pr"
git checkout -q --detach "$trunk"

for side in trunk pr; do
  if [ "$side" = pr ]; then
    git checkout -q "$pr" -- "${files[@]}"   # PR 只改這兩個檔，trunk 沒動過，所以等於合併
    [ "$(git write-tree)" = "$merged_tree" ] || { echo "和合併後的內容不一樣"; exit 1; }
  fi
  echo "編譯和執行 $side" | tee "$RESULTS_DIR/progress.md"
  ./gradlew -q :jmh-benchmarks:shadowJar
  java -cp "$(ls jmh-benchmarks/build/libs/kafka-jmh-benchmarks-*.jar)" "$here/CheckBenchmarkRequest.java" \
    > "$RESULTS_DIR/$side.csv" 2> "$RESULTS_DIR/$side-sample.txt" || { cat "$RESULTS_DIR/$side-sample.txt"; exit 1; }
  # gc.alloc.rate.norm 是每次呼叫配置的 bytes，幾乎不受機器雜訊影響
  ./jmh-benchmarks/jmh.sh -f 1 -wi 5 -w 2s -i 10 -r 2s -prof gc -rf json -rff "$RESULTS_DIR/$side.json" \
    "(ProduceRequestBenchmark|ListOffsetRequestBenchmark)" > "$RESULTS_DIR/$side.log" 2>&1 \
    || { tail -n 60 "$RESULTS_DIR/$side.log"; exit 1; }
  [ -s "$RESULTS_DIR/$side.json" ] || { tail -n 60 "$RESULTS_DIR/$side.log"; exit 1; }
done

python3 -I - "$RESULTS_DIR" > "$RESULTS_DIR/summary.md" <<'P'
import csv, json, sys
d = sys.argv[1]; score = {}; check = {}
for side in ("trunk", "pr"):
    for r in json.load(open(f"{d}/{side}.json")):
        k = (r["benchmark"].split(".")[-2], int(r["params"]["topicCount"]), int(r["params"]["partitionCount"]))
        m = r["primaryMetric"]
        alloc = next(v for n, v in r["secondaryMetrics"].items() if n.endswith("gc.alloc.rate.norm"))
        score[side, k] = (m["score"] / 1000, m["scoreError"] / 1000, alloc["score"])
    for n, t, p, nt, np, wrong, size in csv.reader(open(f"{d}/{side}.csv")):
        check[side, (n, int(t), int(p))] = (int(nt), int(np), int(wrong), int(size))
for name in ("ProduceRequestBenchmark", "ListOffsetRequestBenchmark"):
    print(f"\n### {name}\n\n| topics x partitions | trunk (us) | PR (us) | PR 每個 partition (ns) | trunk 配置 (B) | PR 配置 (B) | trunk JSON 的 topic/partition | PR JSON 的 topic/partition/編號不對的 topic |")
    print("|---|---|---|---|---|---|---|---|")
    for k in sorted(k for s, k in score if s == "pr" and k[0] == name):
        a, b, ca, cb = score["trunk", k], score["pr", k], check["trunk", k], check["pr", k]
        print(f"| {k[1]} x {k[2]} | {a[0]:.3f} ± {a[1]:.3f} | {b[0]:.1f} ± {b[1]:.1f} | {b[0] * 1000 / k[1] / k[2]:.0f} | {a[2]:.0f} | {b[2]:.0f} | {ca[0]}/{ca[1]} | {cb[0]}/{cb[1]}/{cb[2]} |")
print()
for side in ("trunk", "pr"):
    print(f"{side} 的 JSON 開頭 (10 x 3)：\n\n```\n{open(f'{d}/{side}-sample.txt').read()}```\n")
P
echo "跑完了" > "$RESULTS_DIR/progress.md"
