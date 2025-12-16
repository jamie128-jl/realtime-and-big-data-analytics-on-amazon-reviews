#!/usr/bin/env python3
"""
极简 Python Avro Producer 示例
将 JSON 数据编码为 Avro 格式并发送到 Kafka
"""

from kafka import KafkaProducer
import avro.schema
import avro.io
import io
import json

# Kafka 配置
BOOTSTRAP_SERVERS = ['nyu-dataproc-w-0:9092']
TOPIC = 'reviews_raw'

# 加载 Avro Schema
AVRO_SCHEMA = avro.schema.parse(open('src/main/resources/reviews.avsc', 'rb').read())

def json_to_avro(json_data):
    """
    将 JSON 数据编码为 Avro 二进制格式
    
    参数:
        json_data: dict 类型的 JSON 数据
    
    返回:
        bytes: Avro 二进制数据
    """
    # 创建内存缓冲区
    writer = avro.io.DatumWriter(AVRO_SCHEMA)
    bytes_writer = io.BytesIO()
    encoder = avro.io.BinaryEncoder(bytes_writer)
    
    # 写入数据
    writer.write(json_data, encoder)
    
    # 返回编码后的字节
    return bytes_writer.getvalue()

def main():
    # 创建 Kafka Producer（发送二进制数据）
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v  # 直接发送二进制数据，不需要额外序列化
    )
    
    # 示例数据（与 sample.jsonl 格式相同）
    sample_reviews = [
        {
            "rating": 4.0,
            "title": "Good",
            "text": "Works well",
            "asin": "B07EXAMPLE",
            "parent_asin": "B07EXAMPLE",
            "user_id": "USER123",
            "timestamp": 1700000000000,
            "helpful_vote": 2,
            "verified_purchase": True,
            "category": "Electronics"
        },
        {
            "rating": 5.0,
            "title": "Excellent!",
            "text": "Perfect product",
            "asin": "B08EXAMPLE",
            "parent_asin": "B08EXAMPLE",
            "user_id": "USER456",
            "timestamp": 1700001000000,
            "helpful_vote": 5,
            "verified_purchase": True,
            "category": "Books"
        },
        {
            "rating": 3.0,
            "title": "OK",
            "text": "Just average",
            "asin": "B09EXAMPLE",
            "parent_asin": "B09EXAMPLE",
            "user_id": "USER789",
            "timestamp": 1700002000000,
            "helpful_vote": 1,
            "verified_purchase": False,
            "category": "Home_and_Kitchen"
        }
    ]
    
    # 发送数据
    for review in sample_reviews:
        # 将 JSON 编码为 Avro 二进制格式
        avro_bytes = json_to_avro(review)
        
        # 发送到 Kafka
        producer.send(TOPIC, value=avro_bytes)
        print(f"发送: {review['category']} - Rating: {review['rating']}")
    
    # 确保所有消息都已发送
    producer.flush()
    print(f"\n成功发送 {len(sample_reviews)} 条 Avro 编码的消息到主题 '{TOPIC}'")
    
    # 关闭 producer
    producer.close()

if __name__ == '__main__':
    main()
