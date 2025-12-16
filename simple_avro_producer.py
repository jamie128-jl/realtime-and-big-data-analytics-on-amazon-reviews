#!/usr/bin/env python3
"""
最简单的 Avro Producer 示例 - 单文件版本
演示如何将 sample.jsonl 中的 JSON 编码为 Avro 并发送到 Kafka
"""

from kafka import KafkaProducer
import avro.schema
import avro.io
import io
import json

# === 配置 ===
KAFKA_BROKER = 'nyu-dataproc-w-0:9092'
TOPIC = 'reviews_raw'
SCHEMA_FILE = 'src/main/resources/reviews.avsc'

def encode_avro(data, schema):
    """JSON dict -> Avro bytes"""
    writer = avro.io.DatumWriter(schema)
    bytes_io = io.BytesIO()
    encoder = avro.io.BinaryEncoder(bytes_io)
    writer.write(data, encoder)
    return bytes_io.getvalue()

# 加载 Schema
schema = avro.schema.parse(open(SCHEMA_FILE, 'rb').read())

# 创建 Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: v  # 发送原始字节
)

# 从 sample.jsonl 读取并发送
with open('sample.jsonl', 'r') as f:
    for line in f:
        # 解析 JSON
        review = json.loads(line.strip())
        
        # 编码为 Avro
        avro_data = encode_avro(review, schema)
        
        # 发送
        producer.send(TOPIC, value=avro_data)
        print(f"✓ 发送: {review.get('category', 'Unknown')} - {review.get('rating', 0)}")

producer.flush()
producer.close()
print(f"\n完成！")
