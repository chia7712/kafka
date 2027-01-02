#!/usr/bin/env bash
# broker 用 JDK 17、21、25、25 加 compact headers
TRUNK=7029963adce67a95e29bcaf08394d8e8d17e2898
export KVBENCH_DISK_GB=24
source long-run/kvbench/lib.sh
prepare gcp-jdk
run gcp-jdk gcp-jdk --rounds 5
