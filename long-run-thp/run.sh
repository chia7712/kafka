#!/usr/bin/env bash
# 開和不開透明大頁 (transparent huge pages) 的比較，給 opensource4you/clip 的 long-run 用，在 repo 根目錄執行。
# 只差一個 JVM 參數 (-XX:+UseTransparentHugePages)，不改 Kafka，也不改系統設定。
#   1. log cleaner：compaction/，Kafka trunk 2c1505c4，兩邊輪流跑
#   2. produce、fetch、offset commit：kvbench/，Kafka 4.4.0 的 broker，client 固定
# 資料預設放 /dev/shm，不受硬碟速度影響。MODE=disk (run-disk.sh) 時放硬碟：
#   produce 那些只量固定流量，流量是硬碟寫入速度的一半，所以資料真的寫得進硬碟；不量全速，那只會量到硬碟
#   cleaner 每次開始前把檔案寫回硬碟並趕出 page cache
# 這個 branch 本身的 Kafka 程式沒有用到。
set -uo pipefail
here=$PWD/long-run-thp
if (( $(nproc) >= 16 )); then
  crounds=3 kvargs="--rounds 5" big=1
  [ "${MODE:-}" = disk ] && kvargs="--rounds 7 --measure 90"
else
  # 小機器只用來確認 script 會動，數字沒有意義
  crounds=1 kvargs="--rounds 1 --quick --scale 0.1" big=
fi
say() { echo "$(date '+%m-%d %H:%M:%S') $*"; }
fail() { say "FAILED: $*"; echo "失敗：$*" | tee "$RESULTS_DIR/progress.md" > "$RESULTS_DIR/summary.md"; exit 1; }

sudo apt-get update -q > /dev/null; sudo apt-get install -y -q openjdk-21-jdk-headless > /dev/null || fail "裝不了 JDK"
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64; export PATH=$JAVA_HOME/bin:$PATH
work=$(mktemp -d)
export KCOMPACT_HOME=$work/kcompact KVBENCH_HOME=$work/kvbench KVBENCH_DATA=/dev/shm/kvbench-data KCOMPACT_DATA=/dev/shm/kcompact-data KVBENCH_DISK_GB=12 KVBENCH_JDK_21=$JAVA_HOME
C="python3 $here/compaction/kcompact.py" K="python3 $here/kvbench/kvbench.py --conf $here/kvbench/thp-matrix.conf"
watcher= disk= kvcases=
if [ "${MODE:-}" = disk ]; then
  disk=$PWD/../thp-data; mkdir -p "$disk"; disk=$(realpath "$disk")
  case $(stat -f -c %T "$disk") in tmpfs|ramfs) fail "$disk 不是硬碟";; esac
  export KVBENCH_DATA=$disk/kvbench KCOMPACT_DATA=$disk/kcompact KVBENCH_DISK_GB=40
  dev=$(findmnt -no MAJ:MIN -T "$disk" | tr -d ' ')
  lsblk -o NAME,MAJ:MIN,MODEL,SIZE,ROTA,SCHED,MOUNTPOINTS; cat /proc/sys/vm/dirty_background_ratio /proc/sys/vm/dirty_ratio | paste -sd' '
  # 先量硬碟寫多快 (MB/s)，避開 page cache
  speed=$(LC_ALL=C dd if=/dev/zero of="$disk/probe" bs=4M count=$(( big ? 2048 : 256 )) oflag=direct 2>&1 | awk '/copied/{b=$1; for(i=1;i<=NF;i++) if($i=="s,") t=$(i-1); printf "%d", b/t/1e6}')
  rm -f "$disk/probe"
  half=$(( speed * 1000000 / 2 / 1100 )); (( half > 1000000 )) && half=1000000
  say "硬碟 $dev 寫入 $speed MB/s，produce 固定每秒 $half 筆"
  (( half > 0 )) || fail "量不到硬碟速度"
  cat > "$work/cases.conf" <<C
produce-1k   produce size=1024 comp=none rate=$half
tail         tail    size=1024 rate=$half
produce-rf3  produce size=1024 comp=none brokers=3 rf=3 minisr=2 rate=$(( half / 3 ))
produce-lz4  produce size=1024 comp=lz4 payload=text rate=$(( half * 2 ))
commits      commits size=100 parts=50 consumers=400 rate=20000
C
  K="$K --cases-file $work/cases.conf"
  kvcases=${CASES:-produce-1k tail produce-rf3 produce-lz4 commits}
  [ -n "${CASES:-}" ] && crounds=0
fi
trap '[ -n "$watcher" ] && kill $watcher; $K stop > /dev/null 2>&1; $C stop > /dev/null 2>&1; rm -rf /dev/shm/kvbench-data /dev/shm/kcompact-data ${disk:+"$disk"}' EXIT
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
  done; [ -n "$disk" ] && awk -v d="$dev" -v t="$(date +%s)" '$1":"$2==d{print t, $6, $10, $13}' /proc/diskstats >> "$RESULTS_DIR/disk.txt"
  done ) > "$RESULTS_DIR/memory.txt" & watcher=$!

compaction() {  # round side
  local f=-XX:-UseTransparentHugePages small=(--iters 5) large=(--iters 2); [ "$2" = thp ] && f=-XX:+UseTransparentHugePages
  [ -n "$big" ] || { small=(--quick --scale 0.1); large=(--quick --scale 0.1); }
  echo "log cleaner 第 $1 輪，$2" > "$RESULTS_DIR/progress.md"
  KCOMPACT_JVM_OPTS=$f $C run base steady size-100 --no-profile "${small[@]}" --name "$1-$2-a" > "$RESULTS_DIR/compaction-$1-$2-a.log" 2>&1 || say "FAILED compaction $1-$2-a"
  KCOMPACT_JVM_OPTS=$f $C run $([ -n "$big" ] && [ -z "$disk" ] && echo keys-12m) broker --no-profile "${large[@]}" --name "$1-$2-b" > "$RESULTS_DIR/compaction-$1-$2-b.log" 2>&1 || say "FAILED compaction $1-$2-b"
  say "compaction $1-$2 done"
}
say "vmstat: $(vm)"
for ((i = 1; i <= crounds; i++)); do
  if (( i % 2 )); then compaction $i off; compaction $i thp; else compaction $i thp; compaction $i off; fi
done
say "vmstat: $(vm)"; date +%s > "$RESULTS_DIR/kvbench-start"
(( crounds )) && python3 -I "$here/compare.py" cleaner "$RESULTS_DIR" | tee "$RESULTS_DIR/compaction.txt" || echo "這次不跑 log cleaner" > "$RESULTS_DIR/compaction.txt"

echo "produce、fetch、commit 的比較進行中，細節看 run.log" > "$RESULTS_DIR/progress.md"
KVBENCH_FIXED_ONLY=${disk:+1} $K run thp $kvcases $kvargs --skip-done || say "FAILED: kvbench run ended with an error"
say "vmstat: $(vm)"
$K report thp --brief > "$RESULTS_DIR/kvbench-report.log" 2>&1
cp "$KVBENCH_HOME"/results/thp/kvbench-{brief,report}.txt "$RESULTS_DIR" || say "FAILED: no kvbench report"
{
  echo "$T，$(nproc) 核"; echo; echo '```'
  cat "$RESULTS_DIR/compaction.txt"; echo
  python3 -I "$here/compare.py" memory "$RESULTS_DIR"; echo
  [ -n "$disk" ] && { echo "硬碟寫入 $speed MB/s (dd)"; cat "$work/cases.conf"; python3 -I "$here/compare.py" disk "$RESULTS_DIR"; echo; }
  cat "$RESULTS_DIR/kvbench-brief.txt"; echo '```'
} > "$RESULTS_DIR/summary.md"
echo "跑完了" > "$RESULTS_DIR/progress.md"
say "THP-RUN-DONE"
! grep -q 'FAILED' "$RESULTS_DIR/run.log"
