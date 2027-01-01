#!/usr/bin/env bash
# 確認 long-run 的時限：故意不看 DEADLINE，收到 TERM 也不停，看 workflow 會不會把它停掉、結果有沒有留下來。
trap 'echo "$(date -Is) 收到 TERM，不理它"' TERM
sleep 1000000 &   # 底下開的程式也要一起被停掉
for ((i = 0; ; i++)); do
  (( i % 6 )) || { echo "$(date -Is) 已經跑 $((i * 10)) 秒"; echo "已經跑 $((i / 6)) 分鐘" > "$RESULTS_DIR/progress.md"; }
  sleep 10
done
