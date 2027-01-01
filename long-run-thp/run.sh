#!/usr/bin/env bash
# 開和不開透明大頁 (transparent huge pages) 的比較，給 opensource4you/clip 的 long-run 用，在 repo 根目錄執行。
# 只差一個 JVM 參數 (-XX:+UseTransparentHugePages)，不改 Kafka，也不改系統設定。
#   1. log cleaner：compaction/，Kafka trunk 2c1505c4，兩邊輪流跑
#   2. produce、fetch、offset commit：kvbench/，Kafka 4.4.0 的 broker，client 固定
# 資料都放 /dev/shm，不受硬碟速度影響。這個 branch 本身的 Kafka 程式沒有用到。
set -uo pipefail
here=$PWD/long-run-thp
if (( $(nproc) >= 16 )); then
  crounds=3 kvargs="--rounds 5" big=1
else
  # 小機器只用來確認 script 會動，數字沒有意義
  crounds=1 kvargs="--rounds 1 --quick --scale 0.1" big=
fi
say() { echo "$(date '+%m-%d %H:%M:%S') $*"; }
fail() { say "FAILED: $*"; echo "失敗：$*" | tee "$RESULTS_DIR/progress.md" > "$RESULTS_DIR/summary.md"; exit 1; }

sudo apt-get update -q > /dev/null; sudo apt-get install -y -q openjdk-21-jdk-headless > /dev/null || fail "裝不了 JDK"
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64; export PATH=$JAVA_HOME/bin:$PATH
work=$(mktemp -d)
export KCOMPACT_HOME=$work/kcompact KVBENCH_HOME=$work/kvbench KVBENCH_DATA=/dev/shm/kvbench-data KVBENCH_DISK_GB=12 KVBENCH_JDK_21=$JAVA_HOME
C="python3 $here/compaction/kcompact.py" K="python3 $here/kvbench/kvbench.py --conf $here/kvbench/thp-matrix.conf"
watcher=
trap '[ -n "$watcher" ] && kill $watcher; $K stop > /dev/null 2>&1; $C stop > /dev/null 2>&1; rm -rf /dev/shm/kvbench-data /dev/shm/kcompact-data' EXIT
trap 'exit 143' TERM

vm() { grep -E '^(thp_fault_alloc|thp_fault_fallback|thp_collapse_alloc|compact_stall|compact_fail) ' /proc/vmstat | tr '\n' ' '; }
T="THP $(cat /sys/kernel/mm/transparent_hugepage/enabled), defrag $(cat /sys/kernel/mm/transparent_hugepage/defrag)"
say "$T"; java -version 2>&1 | head -1; echo "準備中" > "$RESULTS_DIR/progress.md"
grep -q '\[never\]' /sys/kernel/mm/transparent_hugepage/enabled && fail "系統把大頁設成 never，JVM 參數不會有作用"

$C setup > "$RESULTS_DIR/compaction-setup.log" 2>&1 || { tail -30 "$RESULTS_DIR/compaction-setup.log"; fail "compaction setup"; }
$K setup thp > "$RESULTS_DIR/kvbench-setup.log" 2>&1 && $K check thp >> "$RESULTS_DIR/kvbench-setup.log" 2>&1 \
  || { tail -30 "$RESULTS_DIR/kvbench-setup.log"; fail "kvbench setup"; }
tail -n 12 "$RESULTS_DIR/kvbench-setup.log"

# 每 10 秒記一次：哪一邊、最大 heap、常駐記憶體 MB、其中大頁 MB
( while sleep 10; do for p in $(pgrep -f 'kafka\.Kafka |CompactionBench'); do
    c=$(tr '\0' ' ' < /proc/$p/cmdline 2> /dev/null) || continue
    v=off; [[ $c == *+UseTransparentHugePages* ]] && v=thp
    k=broker; [[ $c == *CompactionBench* ]] && k=cleaner
    x=$(grep -o -- '-Xmx[0-9]*[a-zA-Z]' <<< "$c" | tail -1)
    awk -v h="$k${x:--} $v" '/^Rss:/{r=$2} /^AnonHugePages:/{a=$2} END{if(r)print h, int(r/1024), int(a/1024)}' /proc/$p/smaps_rollup 2> /dev/null
  done; done ) > "$RESULTS_DIR/memory.txt" & watcher=$!

compaction() {  # round side
  local f=-XX:-UseTransparentHugePages small=(--iters 5) large=(--iters 2); [ "$2" = thp ] && f=-XX:+UseTransparentHugePages
  [ -n "$big" ] || { small=(--quick --scale 0.1); large=(--quick --scale 0.1); }
  echo "log cleaner 第 $1 輪，$2" > "$RESULTS_DIR/progress.md"
  KCOMPACT_JVM_OPTS=$f $C run base steady size-100 --no-profile "${small[@]}" --name "$1-$2-a" > "$RESULTS_DIR/compaction-$1-$2-a.log" 2>&1 || say "FAILED compaction $1-$2-a"
  KCOMPACT_JVM_OPTS=$f $C run ${big:+keys-12m} broker --no-profile "${large[@]}" --name "$1-$2-b" > "$RESULTS_DIR/compaction-$1-$2-b.log" 2>&1 || say "FAILED compaction $1-$2-b"
  say "compaction $1-$2 done"
}
say "vmstat: $(vm)"
for ((i = 1; i <= crounds; i++)); do
  if (( i % 2 )); then compaction $i off; compaction $i thp; else compaction $i thp; compaction $i off; fi
done
say "vmstat: $(vm)"
python3 -I "$here/compare.py" cleaner "$RESULTS_DIR" | tee "$RESULTS_DIR/compaction.txt"

echo "produce、fetch、commit 的比較進行中，細節看 run.log" > "$RESULTS_DIR/progress.md"
$K run thp $kvargs --skip-done || say "FAILED: kvbench run ended with an error"
say "vmstat: $(vm)"
$K report thp --brief > "$RESULTS_DIR/kvbench-report.log" 2>&1
cp "$KVBENCH_HOME"/results/thp/kvbench-{brief,report}.txt "$RESULTS_DIR" || say "FAILED: no kvbench report"
{
  echo "$T，$(nproc) 核"; echo; echo '```'
  cat "$RESULTS_DIR/compaction.txt"; echo
  python3 -I "$here/compare.py" memory "$RESULTS_DIR"; echo
  cat "$RESULTS_DIR/kvbench-brief.txt"; echo '```'
} > "$RESULTS_DIR/summary.md"
echo "跑完了" > "$RESULTS_DIR/progress.md"
say "THP-RUN-DONE"
! grep -q 'FAILED' "$RESULTS_DIR/run.log"
