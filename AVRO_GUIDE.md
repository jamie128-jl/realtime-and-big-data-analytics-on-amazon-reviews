# Avro 集成指南

本文档说明如何在项目中使用 Avro 格式进行数据序列化和反序列化。

## Avro Schema

Avro Schema 定义在 `src/main/resources/reviews.avsc`：

```json
{
  "type": "record",
  "name": "Review",
  "fields": [
    {"name": "rating", "type": "double"},
    {"name": "title", "type": ["null", "string"], "default": null},
    {"name": "text", "type": ["null", "string"], "default": null},
    {"name": "asin", "type": ["null", "string"], "default": null},
    {"name": "parent_asin", "type": ["null", "string"], "default": null},
    {"name": "user_id", "type": ["null", "string"], "default": null},
    {"name": "timestamp", "type": "long"},
    {"name": "helpful_vote", "type": ["null", "int"], "default": null},
    {"name": "verified_purchase", "type": "boolean", "default": false},
    {"name": "category", "type": "string", "default": "Unknown"}
  ]
}
```

## Java Consumer (Flink)

### 1. 编译项目生成 Avro 类

```bash
mvn clean compile
```

这会自动从 `reviews.avsc` 生成 `Review.java` 类到 `target/generated-sources/avro/` 目录。

### 2. 主要更改

- **导入 Avro 依赖**：添加了 `AvroDeserializationSchema`
- **Consumer 配置**：使用 `AvroDeserializationSchema.forSpecific(Review.class)` 而不是 `SimpleStringSchema`
- **数据转换**：新增 `fromAvroReview()` 方法将 Avro 对象转换为内部 `ReviewRecord`

### 3. 运行 Flink Job

```bash
# 编译并打包
mvn clean package

# 提交到 Flink 集群
flink run -c JsonReviewConsumer target/flink-consumer.jar reviews_raw 1 1
```

## Python Producer

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

需要的包：
- `kafka-python`: Kafka 客户端
- `avro-python3`: Avro 序列化库

### 2. 使用示例

```python
from kafka import KafkaProducer
import avro.schema
import avro.io
import io

# 加载 Schema
AVRO_SCHEMA = avro.schema.parse(open('src/main/resources/reviews.avsc', 'rb').read())

# 创建 Producer
producer = KafkaProducer(
    bootstrap_servers=['nyu-dataproc-w-0:9092'],
    value_serializer=lambda v: v
)

# JSON 数据
review_data = {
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
}

# 编码为 Avro
writer = avro.io.DatumWriter(AVRO_SCHEMA)
bytes_writer = io.BytesIO()
encoder = avro.io.BinaryEncoder(bytes_writer)
writer.write(review_data, encoder)
avro_bytes = bytes_writer.getvalue()

# 发送到 Kafka
producer.send('reviews_raw', value=avro_bytes)
producer.flush()
```

### 3. 运行完整示例

```bash
python3 avro_producer.py
```

## 数据流程

```
JSON 数据 (Python)
    ↓
Avro 编码 (avro-python3)
    ↓
Kafka Topic (reviews_raw)
    ↓
Avro 解码 (Flink AvroDeserializationSchema)
    ↓
ReviewRecord (Java)
    ↓
聚合处理
    ↓
输出到 reviews_cnt, reviews_rate, reviews_warning
```

## 优势

1. **类型安全**：Schema 强制类型检查
2. **压缩高效**：二进制格式比 JSON 更小
3. **向后兼容**：Schema evolution 支持字段添加/删除
4. **跨语言**：Java 和 Python 无缝互操作

## 故障排查

### Maven 编译失败

确保 `pom.xml` 中包含 Avro 插件配置：

```xml
<plugin>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro-maven-plugin</artifactId>
    <version>1.11.3</version>
    ...
</plugin>
```

### Python 导入错误

```bash
# 确保安装了正确版本
pip install avro-python3==1.11.3
```

### Flink 反序列化错误

检查 Kafka 消息是否真的是 Avro 格式：

```bash
# 使用 kafka-console-consumer 查看原始字节
kafka-console-consumer --bootstrap-server nyu-dataproc-w-0:9092 \
    --topic reviews_raw --from-beginning --max-messages 1
```
