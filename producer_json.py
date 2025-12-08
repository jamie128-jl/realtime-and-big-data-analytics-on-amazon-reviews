import argparse
import sys
import time
import json
import glob

from kafka import KafkaProducer


def read_output_files(output_dir: str):
    """从output目录读取所有part-m-*文件"""
    part_files = sorted(glob.glob(f"{output_dir}/part-m-*"))
    for part_file in part_files:
        try:
            with open(part_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        continue
        except Exception as e:
            print(f"Error reading {part_file}: {e}", file=sys.stderr)
            continue


def produce(output_dir: str,
            bootstrap_servers: str,
            topic: str,
            sleep_sec: float = 0.01):
    """从output目录读取数据并发送到Kafka（JSON格式）"""
    
    # 创建Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        compression_type=None,  # 不压缩，让Flink SimpleStringSchema能直接读取
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    sent = 0
    failed = 0
    last_log = time.time()

    for record in read_output_files(output_dir):
        # 确保必填字段存在
        if "rating" not in record:
            continue
        if "timestamp" not in record:
            record["timestamp"] = int(time.time() * 1000)
        if "category" not in record:
            record["category"] = "Unknown"

        try:
            # 用category作为key
            key = record.get("category", "Unknown").encode("utf-8")

            # 发送JSON到Kafka
            producer.send(topic, key=key, value=record)
            sent += 1

            # 定期打印进度
            now = time.time()
            if now - last_log >= 5:
                print(f"已发送 {sent} 条记录, 失败 {failed} 条", file=sys.stderr)
                last_log = now

            # 睡眠
            if sleep_sec > 0:
                time.sleep(sleep_sec)
        except Exception as e:
            print(f"Error processing record: {e}", file=sys.stderr)
            failed += 1
            continue

    producer.flush()
    print(f"完成: 已发送 {sent} 条记录, 失败 {failed} 条", file=sys.stderr)


def main():
    ap = argparse.ArgumentParser(description="从output目录读取数据并发送到Kafka（JSON格式）")
    ap.add_argument("--output-dir", required=True, help="output目录路径")
    ap.add_argument("--bootstrap-servers", required=True, help="Kafka broker地址")
    ap.add_argument("--topic", required=True, help="Kafka topic名称")
    ap.add_argument("--sleep", type=float, default=0.0, help="每条消息间的延迟(秒)")
    args = ap.parse_args()

    produce(
        output_dir=args.output_dir,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        sleep_sec=args.sleep,
    )


if __name__ == "__main__":
    main()
