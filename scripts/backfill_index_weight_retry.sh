#!/usr/bin/env bash
# index_weight 历史回补驱动：zer0share job 对单次 upstream_pool_exhausted 直接 raise 退出，
# 这里做外层重试（游标续跑、幂等），失败退避 60s，最多 40 轮。
LOG=/quantdata/zer0share/logs/backfill_index_weight_history.log
for i in $(seq 1 40); do
  echo "=== attempt $i $(date '+%F %T') ===" >> "$LOG"
  cd /git/zer0share && /miniconda3/envs/quant/bin/python -m zer0share.cli sync \
    --tables index_weight --start-date 20120101 --end-date 20261105 >> "$LOG" 2>&1
  rc=$?
  if [ $rc -eq 0 ]; then
    echo "=== SUCCESS at attempt $i $(date '+%F %T') ===" >> "$LOG"
    exit 0
  fi
  # 确认是真失败而非"已覆盖无需同步"（后者 rc=0，不会走到这）
  sleep 60
done
echo "=== GAVE UP after 40 attempts $(date '+%F %T') ===" >> "$LOG"
exit 1
