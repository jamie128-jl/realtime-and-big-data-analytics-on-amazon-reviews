#!/bin/bash

# Restart Flink job workflow script for running on a YARN cluster
# Purpose: cancel old job, clean Kafka topics, recreate topics, rebuild, and submit the job to YARN

set -e

# Defaults: override here if needed; no pre-export required
KAFKA_BROKER="${KAFKA_BOOTSTRAP_SERVER:-nyu-dataproc-w-0:9092}"
FLINK_HOME="${FLINK_HOME:-~/flink-1.17.1}"

# Try to auto-derive HADOOP_HOME if not provided
if [ -z "$HADOOP_HOME" ]; then
    if command -v hadoop >/dev/null 2>&1; then
        HADOOP_BIN=$(command -v hadoop)
        HADOOP_HOME=${HADOOP_BIN%/bin/hadoop}
        echo "Derived HADOOP_HOME from hadoop binary: $HADOOP_HOME"
    else
        HADOOP_HOME=/usr/lib/hadoop
        echo "Using default HADOOP_HOME: $HADOOP_HOME"
    fi
fi

# Check required environment variables
echo "Step 1: Verify YARN environment"
if [ -z "$HADOOP_CLASSPATH" ]; then
    echo "Warning: HADOOP_CLASSPATH is not set; deriving via hadoop classpath"
    if [ ! -x "$HADOOP_HOME/bin/hadoop" ]; then
        echo "Error: hadoop binary not found at $HADOOP_HOME/bin/hadoop; set HADOOP_HOME in the script"
        exit 1
    fi
    export HADOOP_CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath)
fi
echo "HADOOP_CLASSPATH is set"

# Check YARN connectivity
echo "Checking YARN cluster connectivity..."
if ! yarn application -list &>/dev/null; then
    echo "Error: Unable to connect to YARN cluster; check network and HADOOP_HOME settings"
    exit 1
fi
echo "YARN cluster is reachable"
sleep 2

echo ""
echo "Step 2: Find and cancel any previous Flink job"
# Look for an existing Flink application on YARN
OLD_APP_ID=$(yarn application -list -appStates RUNNING | grep -i "flink" | awk '{print $1}' | head -1)
if [ -n "$OLD_APP_ID" ] && [ "$OLD_APP_ID" != "Application-Id" ]; then
    echo "Found running YARN application: $OLD_APP_ID"
    yarn application -kill "$OLD_APP_ID"
    echo "Application killed; waiting for cleanup..."
    sleep 5
else
    echo "No running Flink application found"
fi

echo ""
echo "Step 3: Delete old Kafka topics"
kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --delete --topic reviews_cnt 2>/dev/null || echo "reviews_cnt topic does not exist or was removed"
kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --delete --topic reviews_rate 2>/dev/null || echo "reviews_rate topic does not exist or was removed"
kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --delete --topic reviews_warning 2>/dev/null || echo "reviews_warning topic does not exist or was removed"
sleep 2

echo ""
echo "Step 4: Create new Kafka topics"
kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --create --topic reviews_cnt --partitions 1 --replication-factor 1
kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --create --topic reviews_rate --partitions 1 --replication-factor 1
kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --create --topic reviews_warning --partitions 1 --replication-factor 1
echo "Topics created"

echo ""
echo "Step 5: Build JsonReviewConsumer"
mvn clean package -DskipTests -q
echo "Build complete"

echo ""
echo "Step 6: Run Flink job on YARN (window: count=2h, avg=24h)"
# Submit job using YARN deployment mode
# Flags:
#  -m yarn-cluster : deploy to YARN cluster
#  -yjm            : YARN JobManager memory (MB)
#  -ytm            : YARN TaskManager memory (MB)
#  -p              : parallelism

FLINK_HOME="${FLINK_HOME:-~/flink-1.17.1}"

echo "Submitting Flink job to YARN (detached)..."
$FLINK_HOME/bin/flink run -d \
    -m yarn-cluster \
    -yjm 1024 \
    -ytm 1024 \
    -p 2 \
    target/json-consumer-uber.jar \
    reviewsstream_json 2 24

sleep 1

echo ""
echo "Step 7: Wait for job to start and fetch application ID"
# Attempt to find the recently submitted Flink application on YARN
for i in {1..15}; do
    APP_ID=$(yarn application -list -appStates RUNNING | grep -i "flink" | awk '{print $1}' | head -1)
    if [ -n "$APP_ID" ] && [ "$APP_ID" != "Application-Id" ]; then
        echo "Flink job is running on YARN"
        echo "Application ID: $APP_ID"
        echo "Web UI: http://localhost:8088/cluster (YARN ResourceManager)"
        break
    fi
    echo "Waiting for job to start... ($i/15)"
    sleep 2
done

sleep 3

echo ""
echo "Step 8: Start consumer listening to reviews_warning topic"
echo "Starting consumer for reviews_warning topic (press Ctrl+C to stop):"
echo "Using KAFKA_BROKER: $KAFKA_BROKER"
echo ""

kafka-console-consumer.sh --bootstrap-server "$KAFKA_BROKER" --topic reviews_warning --from-beginning
