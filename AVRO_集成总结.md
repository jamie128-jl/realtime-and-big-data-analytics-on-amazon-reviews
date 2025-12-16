# Avro 集成总结

## 完成的修改

### 1. Avro Schema (`src/main/resources/reviews.avsc`)
已存在的 Schema 完全符合 `sample.jsonl` 的格式，包含所有字段：
- `rating` (double)
- `title`, `text`, `asin`, `parent_asin`, `user_id` (可选字符串)
- `timestamp` (long)
- `helpful_vote` (可选整数)
- `verified_purchase` (布尔值)
- `category` (字符串，默认 "Unknown")

### 2. Java Consumer 更新 (`JsonReviewConsumer.java`)

**主要更改：**

1. **导入 Avro 类**
   ```java
   import org.apache.flink.formats.avro.AvroDeserializationSchema;
   ```

2. **使用 Avro 反序列化器**
   ```java
   FlinkKafkaConsumer<Review> kafkaConsumer = new FlinkKafkaConsumer<>(
       inputTopic,
       AvroDeserializationSchema.forSpecific(Review.class),
       props
   );
   ```

3. **新增转换方法**
   ```java
   private static ReviewRecord fromAvroReview(Review avroReview) {
       String category = avroReview.getCategory() != null ? 
           avroReview.getCategory().toString() : "Unknown";
       double rating = avroReview.getRating();
       long timestamp = avroReview.getTimestamp();
       return new ReviewRecord(category, rating, timestamp);
   }
   ```

### 3. Python Producer 示例

提供了两个版本：

#### 完整版 (`avro_producer.py`)
- 包含多条示例数据
- 详细注释
- 完整的错误处理

#### 极简版 (`simple_avro_producer.py`)
- 直接从 `sample.jsonl` 读取
- 最少代码量
- 核心功能演示

## 使用流程

### Step 1: 编译 Java 项目
```bash
mvn clean compile
```
这会从 `reviews.avsc` 自动生成 `Review.java` 类。

### Step 2: 打包 Flink Job
```bash
mvn clean package
```
生成 `target/flink-consumer.jar`。

### Step 3: 安装 Python 依赖
```bash
pip install -r requirements.txt
```

### Step 4: 运行 Python Producer
```bash
# 使用极简版本
python3 simple_avro_producer.py

# 或使用完整版本
python3 avro_producer.py
```

### Step 5: 运行 Flink Consumer
```bash
flink run -c JsonReviewConsumer target/flink-consumer.jar reviews_raw 1 1
```

## Python 核心代码解析

```python
import avro.schema
import avro.io
import io

# 1. 加载 Schema
schema = avro.schema.parse(open('src/main/resources/reviews.avsc', 'rb').read())

# 2. JSON 转 Avro 函数
def encode_avro(data, schema):
    writer = avro.io.DatumWriter(schema)  # 创建写入器
    bytes_io = io.BytesIO()               # 内存缓冲区
    encoder = avro.io.BinaryEncoder(bytes_io)  # 二进制编码器
    writer.write(data, encoder)           # 写入数据
    return bytes_io.getvalue()            # 返回字节

# 3. 发送到 Kafka
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['nyu-dataproc-w-0:9092'],
    value_serializer=lambda v: v  # 直接发送字节，不额外序列化
)

# 4. 编码并发送
review = {"rating": 4.0, "timestamp": 1700000000000, ...}
avro_bytes = encode_avro(review, schema)
producer.send('reviews_raw', value=avro_bytes)
```

## 关键点

1. **Schema 一致性**：Python 和 Java 都使用同一个 `.avsc` 文件
2. **二进制传输**：Kafka 传输的是 Avro 二进制格式，不是 JSON
3. **类型匹配**：
   - Python `int/float` → Avro `long/double`
   - Python `str` → Avro `string`
   - Python `bool` → Avro `boolean`
   - Python `None` → Avro `null`

4. **必填字段**：
   - `rating` (double)
   - `timestamp` (long)
   - 其他字段可以为 `null` 或使用默认值

## 数据流示意图

```
sample.jsonl
    ↓
simple_avro_producer.py (读取 JSON)
    ↓
avro.io.DatumWriter (编码为 Avro 二进制)
    ↓
KafkaProducer (发送到 reviews_raw topic)
    ↓
FlinkKafkaConsumer + AvroDeserializationSchema (解码 Avro)
    ↓
fromAvroReview() (转换为 ReviewRecord)
    ↓
Flink 处理管道 (聚合、窗口、告警)
    ↓
输出到 reviews_cnt, reviews_rate, reviews_warning
```

## 优势对比

| 特性 | JSON | Avro |
|------|------|------|
| 大小 | 大 | 小 (压缩率 ~40%) |
| 类型安全 | 否 | 是 |
| Schema 验证 | 否 | 是 |
| 跨语言 | 手动解析 | 自动生成代码 |
| 性能 | 较慢 | 较快 |

## 测试验证

```bash
# 1. 发送测试数据
python3 simple_avro_producer.py

# 2. 查看 Kafka 消息
kafka-console-consumer --bootstrap-server nyu-dataproc-w-0:9092 \
    --topic reviews_raw --from-beginning --max-messages 1

# 3. 启动 Flink Consumer
flink run -c JsonReviewConsumer target/flink-consumer.jar reviews_raw 1 1

# 4. 检查输出 topic
kafka-console-consumer --bootstrap-server nyu-dataproc-w-0:9092 \
    --topic reviews_cnt --from-beginning
```
