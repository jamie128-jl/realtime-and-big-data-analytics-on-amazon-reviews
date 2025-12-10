#!/bin/bash

# 重启 Flink 任务工作流脚本
# 功能：停止旧任务、清理 topics、重建 topics、重新编译、重新运行任务

set -e

echo "========== Step 1: 启动 Flink =========="
~/flink-1.17.1/bin/stop-cluster.sh && sleep 2 && ~/flink-1.17.1/bin/start-cluster.sh
sleep 3

echo ""
echo "========== Step 2: 查找并取消旧的 Flink 任务 =========="
JOB_ID=$(curl -s http://localhost:8081/jobs | jq '.jobs[] | select(.status=="RUNNING") | .id' -r | head -1)
if [ -n "$JOB_ID" ]; then
    echo "找到运行中的任务: $JOB_ID"
    flink cancel "$JOB_ID"
    sleep 2
else
    echo "没有找到运行中的任务"
fi

echo ""
echo "========== Step 3: 删除旧的 Kafka topics =========="
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --delete --topic reviews_cnt 2>/dev/null || echo "reviews_cnt topic 不存在或已删除"
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --delete --topic reviews_rate 2>/dev/null || echo "reviews_rate topic 不存在或已删除"
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --delete --topic reviews_warning 2>/dev/null || echo "reviews_warning topic 不存在或已删除"
sleep 2

echo ""
echo "========== Step 4: 创建新的 Kafka topics =========="
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --create --topic reviews_cnt --partitions 1 --replication-factor 1
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --create --topic reviews_rate --partitions 1 --replication-factor 1
kafka-topics.sh --bootstrap-server nyu-dataproc-w-0:9092 --create --topic reviews_warning --partitions 1 --replication-factor 1
echo "Topics 创建完成"

echo ""
echo "========== Step 5: 编译 JsonReviewConsumer =========="
mvn clean package -DskipTests -q
echo "编译完成"

echo ""
echo "========== Step 6: 重新运行 Flink 任务 (窗口: count=24h, avg=24h) =========="
flink run -d target/json-consumer-uber.jar reviewsstream_json 24 24 2>&1 | grep "Job has been submitted"

sleep 3

echo ""
echo "========== Step 7: 启动消费者监听 reviews_cnt topic =========="
echo "开始消费 reviews_cnt topic (按 Ctrl+C 停止):"

kafka-console-consumer.sh --bootstrap-server nyu-dataproc-w-1:9092 --topic reviews_warning --from-beginning
