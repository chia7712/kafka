#!/usr/bin/env bash
# client 換版本和 JDK，broker 固定 4.4.0
TRUNK=7029963adce67a95e29bcaf08394d8e8d17e2898
export KVBENCH_DISK_GB=24
source long-run/kvbench/lib.sh
prepare gcp-client-release gcp-client-jdk
run gcp-client-release gcp-client-release --rounds 5
run gcp-client-jdk gcp-client-jdk --rounds 5
