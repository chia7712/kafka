#!/usr/bin/env bash
# 四個 broker 版本：其餘的負載
TRUNK=7029963adce67a95e29bcaf08394d8e8d17e2898
export KVBENCH_DISK_GB=24
source long-run/kvbench/lib.sh
prepare gcp-release
run gcp-release gcp-release --rounds 5
