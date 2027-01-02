# kvbench 在 clip long-run 上的共用部分，由 long-run/kv-*.sh source 進來。
# 裝 Zulu JDK、準備各個 Kafka 版本，再跑指定的實驗。資料放 /dev/shm（記憶體），量的是 CPU 和程式，不含硬碟。
# log 是公開的，所以最後把精簡報告整份印在 summary.md。
set -euo pipefail
here=$PWD/long-run/kvbench
# 各次執行要比同一份 trunk，所以固定 commit
TRUNK=${TRUNK:?}
export KVBENCH_HOME=$HOME/kvbench KVBENCH_DATA=/dev/shm/kvbench-data
mkdir -p "$KVBENCH_HOME" "$HOME/jdks"
# 留 20 分鐘寫報告
UNTIL=$(( DEADLINE - 1200 ))
say() { echo "$(date '+%m-%d %H:%M:%S') $*"; }

no_auto_update() {  # 只動這台用完就刪的機器：GCP 的 runner 曾在系統自動更新的時段被重啟，跑到一半就沒了
  command -v systemctl > /dev/null || return 0
  sudo -n systemctl disable --now apt-daily.timer apt-daily-upgrade.timer || true
  sudo -n mkdir -p /etc/needrestart/conf.d && echo "\$nrconf{restart} = 'l';" | sudo -n tee /etc/needrestart/conf.d/zz-list-only.conf > /dev/null || true
}

install_jdk() {  # 主版本：三個版本都用 Azul Zulu，不混發行商
  local major=$1 dir meta url sha
  dir=$HOME/jdks/zulu$major
  [ -x "$dir/bin/javac" ] && return
  meta=$(curl -fsSL --retry 5 "https://api.azul.com/metadata/v1/zulu/packages/?java_version=$major&os=linux-glibc&arch=x64&archive_type=tar.gz&java_package_type=jdk&javafx_bundled=false&crac_supported=false&latest=true&release_status=ga&availability_types=CA&page_size=1" | jq -r '.[0].package_uuid')
  read -r url sha < <(curl -fsSL --retry 5 "https://api.azul.com/metadata/v1/zulu/packages/$meta" | jq -r '"\(.download_url) \(.sha256_hash)"')
  say "JDK $major：$url"
  curl -fsSL --retry 5 -o "/tmp/zulu$major.tgz" "$url"
  echo "$sha  /tmp/zulu$major.tgz" | sha256sum -c -
  mkdir -p "$dir" && tar -xzf "/tmp/zulu$major.tgz" -C "$dir" --strip-components=1
  "$dir/bin/java" -version 2>&1 | head -2
}

prepare() {  # 實驗名稱...
  local m
  for m in 17 21 25; do install_jdk $m; done
  sed -i -E "s#^(17|21|25) = .*#\1 = $HOME/jdks/zulu\1#; /^11 = /d; s#^trunk = .*#trunk = git:$TRUNK#" "$here/matrix.conf"
  echo "準備 Kafka 各版本" > "$RESULTS_DIR/progress.md"
  python3 "$here/kvbench.py" setup "$@" || KVBENCH_GRADLE_MIRROR=1 python3 "$here/kvbench.py" setup "$@"
}

save() {  # 每分鐘把進度和結果放到 RESULTS_DIR，被停掉也看得到
  { echo '```'; tail -n 6 "$RESULTS_DIR/kvbench.log"; echo '```'; python3 "$here/table.py" "$KVBENCH_HOME/results" || true; } > "$RESULTS_DIR/progress.md.new"
  mv "$RESULTS_DIR/progress.md.new" "$RESULTS_DIR/progress.md"
  (cd "$KVBENCH_HOME" && tar -cf - $(find results -name 'result.json' -o -name 'run.json' -o -name 'calib.json' -o -name 'kvbench-*.txt' 2> /dev/null) 2> /dev/null) | tar -xf - -C "$RESULTS_DIR" 2> /dev/null || true
}

run() {  # run <結果名稱> <kvbench run 的參數...>
  local name=$1 rc=0; shift
  (( $(date +%s) < UNTIL )) || { say "沒有時間跑 $name"; return 0; }
  say "開始 $name"
  python3 "$here/kvbench.py" run "$@" --name "$name" --until "$UNTIL" --skip-done || rc=$?
  python3 "$here/kvbench.py" report "$name" --brief || rc=$?
  { echo "## $name"; echo; echo '```'; cat "$KVBENCH_HOME/results/$name/kvbench-brief.txt"; echo '```'; echo; } >> "$RESULTS_DIR/summary.md"
  return $rc
}

exec > >(tee "$RESULTS_DIR/kvbench.log") 2>&1
(while sleep 60; do save; done) & saver=$!
trap 'kill $saver 2> /dev/null || true; python3 "$here/kvbench.py" stop || true; save' EXIT
trap 'exit 143' TERM
no_auto_update
