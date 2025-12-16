from kafka import KafkaConsumer
import sys

for topic in ['reviews_cnt', 'reviews_rate']:
    print(f"\n=== Checking topic: {topic} ===")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=['nyu-dataproc-w-0:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        max_poll_records=5,
        consumer_timeout_ms=5000
    )
    
    count = 0
    for message in consumer:
        count += 1
        print(f"{count}. {message.value.decode('utf-8')}")
        if count >= 3:
            break
    
    if count == 0:
        print("  (no messages yet)")
    
    consumer.close()
