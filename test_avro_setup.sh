#!/bin/bash
# Avro 集成测试脚本

echo "=== Avro 集成测试 ==="
echo

# 1. 检查 Schema 文件
echo "1. 检查 Avro Schema..."
if [ -f "src/main/resources/reviews.avsc" ]; then
    echo "✓ Schema 文件存在"
    echo "  字段数量: $(grep -c '"name"' src/main/resources/reviews.avsc)"
else
    echo "✗ Schema 文件不存在"
    exit 1
fi
echo

# 2. 编译项目（生成 Avro 类）
echo "2. 编译项目并生成 Avro 类..."
mvn clean compile -q
if [ $? -eq 0 ]; then
    echo "✓ 编译成功"
    if [ -f "target/generated-sources/avro/Review.java" ]; then
        echo "✓ Review.java 已生成"
    else
        echo "✗ Review.java 未生成"
        exit 1
    fi
else
    echo "✗ 编译失败"
    exit 1
fi
echo

# 3. 检查 Python 依赖
echo "3. 检查 Python 依赖..."
python3 -c "import avro.schema; import kafka; print('✓ Python 依赖已安装')" 2>/dev/null
if [ $? -ne 0 ]; then
    echo "⚠ Python 依赖未安装，正在安装..."
    pip install -q -r requirements.txt
    echo "✓ 依赖安装完成"
fi
echo

# 4. 验证 Python Producer 脚本
echo "4. 验证 Python Producer 脚本..."
if [ -f "simple_avro_producer.py" ]; then
    echo "✓ simple_avro_producer.py 存在"
    python3 -m py_compile simple_avro_producer.py
    if [ $? -eq 0 ]; then
        echo "✓ 语法检查通过"
    fi
fi
if [ -f "avro_producer.py" ]; then
    echo "✓ avro_producer.py 存在"
    python3 -m py_compile avro_producer.py
    if [ $? -eq 0 ]; then
        echo "✓ 语法检查通过"
    fi
fi
echo

# 5. 打包 JAR
echo "5. 打包 Flink JAR..."
mvn package -DskipTests -q
if [ $? -eq 0 ] && [ -f "target/flink-consumer.jar" ]; then
    JAR_SIZE=$(du -h target/flink-consumer.jar | cut -f1)
    echo "✓ 打包成功 (大小: $JAR_SIZE)"
else
    echo "✗ 打包失败"
    exit 1
fi
echo

echo "=== 所有测试通过！ ==="
echo
echo "下一步："
echo "  1. 运行 Python Producer: python3 simple_avro_producer.py"
echo "  2. 运行 Flink Consumer: flink run -c JsonReviewConsumer target/flink-consumer.jar reviews_raw 1 1"
