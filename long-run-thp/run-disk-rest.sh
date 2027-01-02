#!/usr/bin/env bash
# 資料放硬碟，只跑這三項 (long-run #19 中途機器被關掉，沒跑到的部分)
CASES="produce-rf3 produce-lz4 commits" MODE=disk exec bash "$PWD/long-run-thp/run.sh"
