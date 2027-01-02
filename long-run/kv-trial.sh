#!/usr/bin/env bash
# 試跑 kvbench：只確認每個 Kafka 版本和 JDK 都跑得起來，數字沒有意義
TRUNK=7029963adce67a95e29bcaf08394d8e8d17e2898
source long-run/kvbench/lib.sh
prepare trial
run trial trial --quick --rounds 1
