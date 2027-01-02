#!/usr/bin/env bash
# 七個 broker 版本：offset commit、transaction、admin
TRUNK=7029963adce67a95e29bcaf08394d8e8d17e2898
export KVBENCH_DISK_GB=24
source long-run/kvbench/lib.sh
prepare gcp-versions
run gcp-versions gcp-versions --rounds 5
