#!/bin/bash

# 快速清理脚本
# 功能：停止 Flink 任务、删除 Kafka topics、关闭 Flink

set -e

echo "========== Step 1: 查找并取消 Flink 任务 =========="
JOB_ID=$(curl -s http://localhost:8081/jobs | jq '.jobs[] | select(.status=="RUNNING") | .id' -r | head -1)
if [ -n "$JOB_ID" ]; then
    echo "找到运行中的任务: $JOB_ID"
    flink cancel "$JOB_ID"
    sleep 2
else
    echo "没有找到运行中的任务"
fi

echo ""
echo "========== Step 2: 删除 Kafka topics =========="
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --delete --topic reviews_cnt 2>/dev/null || echo "reviews_cnt topic 不存在或已删除"
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --delete --topic reviews_rate 2>/dev/null || echo "reviews_rate topic 不存在或已删除"
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --delete --topic reviews_warning 2>/dev/null || echo "reviews_warning topic 不存在或已删除"
sleep 2

echo ""
echo "========== Step 3: 关闭 Flink =========="
~/flink-1.17.1/bin/stop-cluster.sh
echo "Flink 已关闭"
