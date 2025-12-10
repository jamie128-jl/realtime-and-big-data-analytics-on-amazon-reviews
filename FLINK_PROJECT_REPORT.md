# Flink-Based Real-Time Review Aggregation and Anomaly Detection System
## Technical Report

---

## Executive Summary

This report documents the design, implementation, and optimization of a real-time data processing system using Apache Flink. The system processes product review streams from Kafka, performs time-windowed aggregations, and detects anomalies through historical trend analysis. The architecture follows a producer → Kafka → Flink consumer pipeline, enabling scalable stream processing with state management and multi-topic output.

---

## 1. System Overview

### 1.1 Architecture

```
Review Data Stream (Kafka) 
    ↓
Flink Streaming Application
    ├── Window Aggregation (Reviews Count)
    ├── Window Aggregation (Average Rating)
    └── Anomaly Detection
    ↓
Output Topics (Kafka)
    ├── reviews_cnt (count aggregation)
    ├── reviews_rate (average rating)
    └── reviews_warning (anomaly alerts)
```

### 1.2 Key Components

1. **Data Source**: Apache Kafka topic with JSON-formatted review records
2. **Processing Engine**: Apache Flink 1.17.1 with KeyedProcessFunction
3. **State Management**: ValueState and MapState for maintaining window boundaries and historical data
4. **Data Sinks**: Three Kafka topics for different output types

### 1.3 Technology Stack

- **Flink Version**: 1.17.1
- **Kafka**: Bootstrap server at `nyu-dataproc-w-0:9092`
- **Language**: Java 11+
- **Build Tool**: Maven
- **JSON Processing**: Jackson Databind

---

## 2. Data Model

### 2.1 Input Data Structure

```json
{
  "category": "Electronics",
  "rating": 4.5,
  "timestamp": 1702156800000
}
```

**Fields:**
- `category` (String): Product category (34 categories defined, including "Unknown")
- `rating` (Double): Review rating [0.0, 5.0]
- `timestamp` (Long): Unix timestamp in milliseconds

### 2.2 Output Data Structures

#### Count Aggregation (`reviews_cnt`)
```json
{
  "windowStart": 1702156800000,
  "categories": {
    "Electronics": 156,
    "Books": 89,
    ...
  }
}
```

#### Average Rating (`reviews_rate`)
```json
{
  "windowStart": 1702156800000,
  "categories": {
    "Electronics": 4.23,
    "Books": 3.87,
    ...
  }
}
```

#### Anomaly Warnings (`reviews_warning`)
```
Electronics: Order count spiked by 45.50% (average: 100 → now: 145)
Books: Rating declined sharply by 25.30% (average: 4.20 → now: 3.15)
```

---

## 3. Flink Implementation Details

### 3.1 Windowing Strategy

**Custom Time-Based Global Window:**

The implementation uses a custom `KeyedProcessFunction` to implement global windows aligned by record timestamps rather than system time. This approach offers several advantages:

1. **Historical Data Processing**: Can process historical data with their original timestamps
2. **Timestamp Alignment**: First record's timestamp defines the window boundary
3. **Multiple Window Sizes**: Two independent window instances (count and average) with different sizes

**Window Configuration:**
```java
// Arguments: <input-topic> <count-window-hours> <avg-window-hours>
// Example: reviewsstream_json 2 6
// Count window: 2 hours
// Average rating window: 6 hours
```

**Transition Logic:**
```
When current record timestamp ≥ windowStart + windowSizeMillis:
  1. Emit previous window's aggregation
  2. Save current window's statistics to history
  3. Clear current aggregation state
  4. Initialize new window with current record
```

### 3.2 State Management

**States Used:**

```java
// Window Management
ValueState<Long> windowStartState
  └─ Stores the start timestamp of current window

// Category-Level Aggregation
MapState<String, CategoryAgg> categoryAggState
  ├─ key: category name
  └─ value: {count, ratingSum}

// Single Previous Window
MapState<String, Double> previousAvgState       // For forward-filling empty categories
MapState<String, Long> previousCountState       // For anomaly detection baseline

// 10-Window History
MapState<String, CategoryWindowHistory> categoryHistoryState
  ├─ Stores LinkedList<Long> countHistory (last 10 windows)
  └─ Stores LinkedList<Double> avgHistory (last 10 windows)
```

**State Persistence:**
- Managed by Flink's internal state backend
- Supports fault tolerance with checkpointing
- Automatically cleared at window boundaries

### 3.3 Anomaly Detection Algorithm

**Detection Method**: Comparison with 10-window moving average

**Threshold Configuration:**
```java
private static final double REVIEW_SURGE_THRESHOLD = 100.0;  // 100% surge
private static final double RATE_DROP_THRESHOLD = 50.0;       // 50% decline
private static final int HISTORY_WINDOW_COUNT = 10;           // 10 windows
```

**Detection Logic:**

```
For each category:
  avgCountHistory = average(last 10 windows' counts)
  
  IF currentCount > 0 AND avgCountHistory > 0:
    surgePercent = ((currentCount - avgCountHistory) / avgCountHistory) × 100
    IF surgePercent ≥ REVIEW_SURGE_THRESHOLD:
      EMIT warning: "{category}: Order count spiked by {surgePercent}%"
  
  avgRatingHistory = average(last 10 windows' ratings)
  
  IF currentCount > 0 AND avgRatingHistory > 0:
    rateDropPercent = ((avgRatingHistory - currentAvg) / avgRatingHistory) × 100
    IF rateDropPercent ≥ RATE_DROP_THRESHOLD:
      EMIT warning: "{category}: Rating declined sharply by {rateDropPercent}%"
```

### 3.4 Special Handling: Empty Category Mitigation

**Problem**: When a category has no reviews in current window, the average rating becomes undefined.

**Solution**: Forward-fill strategy for rating averages only
- When category is empty in current window
- Use the average from the previous window
- Prevents data gaps in metrics

**Code Implementation**:
```java
if (catAgg != null && catAgg.count > 0) {
  avg = catAgg.ratingSum / catAgg.count;
} else {
  Double prevAvg = agg.previousAvgs.get(category);
  avg = prevAvg != null ? prevAvg : 0.0;
}
```

---

## 4. Key Design Decisions

### 4.1 Why Custom Window vs Built-in Windows

| Aspect | Custom Global Window | Built-in Time Window |
|--------|----------------------|----------------------|
| Timestamp Alignment | Record-based | System clock-based |
| Historical Data | ✓ Full support | ✗ Discarded |
| Flexibility | ✓ Complete control | ✗ Limited |
| Complexity | Higher | Lower |
| State Management | Manual | Automatic |

**Decision**: Custom window chosen for timestamp alignment and historical data support.

### 4.2 Why Multiple Aggregator Instances

```java
// Instead of merging count and average into one output:
countAggregated = reviews.process(new GlobalWindowAggregator(2 hours))
avgAggregated = reviews.process(new GlobalWindowAggregator(6 hours))
```

**Benefits:**
- Independent window sizes for different use cases
- Clear separation of concerns
- Easy threshold adjustment
- Separate Kafka topics for different consumers

### 4.3 Warning Output Format

**Chosen**: Plain text with newlines
```
Electronics: Order count spiked by 45.50% (average: 100 → now: 145)
Books: Rating declined sharply by 25.30% (average: 4.20 → now: 3.15)
```

**Rationale:**
- Human-readable format
- Easy parsing for alerting systems
- Direct integration with monitoring dashboards
- Minimal JSON parsing overhead

---

## 5. Implementation Challenges and Solutions

### Challenge 1: Timestamp Alignment Without Built-in Windows

**Problem**: Flink's built-in TimeWindow uses system clock, not record timestamps. For historical data processing, windows would start at incorrect times.

**Solution**: Implement custom `KeyedProcessFunction` with explicit timestamp tracking
- Store window start time in ValueState
- Compare record timestamp against window boundary
- Manually emit and transition windows

**Learning**: Understanding Flink's state model and process function lifecycle

---

### Challenge 2: Historical Data Tracking

**Problem**: Need to detect anomalies based on 10-window history, but only current state is available.

**Solution**: Maintain `CategoryWindowHistory` class with LinkedList
```java
public class CategoryWindowHistory {
    LinkedList<Long> countHistory;    // O(1) append, auto-trim to N=10
    LinkedList<Double> avgHistory;
    
    public void addWindow(long count, double avg) {
        countHistory.add(count);
        if (countHistory.size() > 10) countHistory.removeFirst();
    }
}
```

**Learning**: Efficient circular buffer pattern with LinkedList

---

### Challenge 3: Multi-Window Aggregation

**Problem**: One stream needs two different window sizes (2h for count, 6h for average)

**Solution**: Instantiate two separate GlobalWindowAggregator instances
```java
countAggregated = reviews.keyBy(r -> 0)
    .process(new GlobalWindowAggregator(2h))
avgAggregated = reviews.keyBy(r -> 0)
    .process(new GlobalWindowAggregator(6h))
```

**Learning**: Flink's stream reuse and parallelism model

---

### Challenge 4: Empty Category Handling

**Problem**: When category has no reviews in a window, what should the average be?

**Solution**: Forward-fill from previous window (for rating only)
- Count stays 0 (accurate)
- Rating carries forward (business continuity)

**Learning**: Data modeling decisions for business logic vs technical correctness

---

### Challenge 5: State Serialization

**Problem**: MapState requires Serializable objects. LinkedList<Long> and LinkedList<Double> are serializable, but custom objects need careful handling.

**Solution**: 
- Use TypeHint for proper type information registration
- Ensure all inner classes (CategoryAgg, CategoryWindowHistory) are serializable
- Use Java's default serialization

```java
MapStateDescriptor<String, CategoryWindowHistory> desc = 
    new MapStateDescriptor<>(
        "categoryHistory",
        TypeInformation.of(String.class),
        TypeInformation.of(new TypeHint<CategoryWindowHistory>() {})
    );
```

**Learning**: Flink's type system and serialization requirements

---

### Challenge 6: Anomaly Detection Baseline

**Problem**: First 10 windows have incomplete history. Alert sensitivity varies.

**Solution**: Only alert when history has at least 1 window
```java
if (history != null && !history.countHistory.isEmpty()) {
    // Can compute valid average
}
```

**Learning**: Handling cold-start problem in streaming applications

---

## 6. Performance Considerations

### 6.1 State Size

**Per-Category State:**
- WindowStartState: 8 bytes
- CategoryAgg: 16 bytes (8 for count + 8 for ratingSum)
- Previous values: 16 bytes
- History (10 windows): 88 bytes (10×8 for counts + 10×8 for ratings)
- **Total per category: ~144 bytes**

**Total for 34 categories: ~4.9 KB**
- Negligible memory footprint
- Suitable for long-running jobs

### 6.2 Processing Latency

**Expected latency**: < 1 second
- Kafka poll + deserialization: ~100ms
- Flink processing: ~50ms
- Kafka sink: ~200ms

**Scaling considerations:**
- Single-key keyBy(r → 0) ensures all data to one subtask
- Suitable for moderate throughput (< 100k events/sec)
- For higher throughput: partition by category and merge downstream

### 6.3 Throughput

**Estimated**: 10,000-50,000 events/second
- Depends on Kafka broker capacity
- JSON parsing overhead is the main bottleneck
- Flink processing itself is sub-millisecond

---

## 7. Deployment and Operations

### 7.1 Building and Running

```bash
# Build the application
mvn clean package -DskipTests

# Submit to Flink cluster
flink run -d target/json-consumer-uber.jar \
    reviewsstream_json 2 6
    
# Arguments: input-topic count-window-hours avg-window-hours
```

### 7.2 Monitoring

**Check running jobs:**
```bash
flink list
```

**Monitor Flink Web UI:**
```
http://localhost:8081
```

**View output topics:**
```bash
kafka-console-consumer.sh --bootstrap-server nyu-dataproc-w-1:9092 \
    --topic reviews_warning --from-beginning
```

### 7.3 Troubleshooting

| Issue | Cause | Solution |
|-------|-------|----------|
| Slow processing | Input data rate too high | Increase parallelism or scale up |
| Memory errors | State accumulation | Check window sizes, clear old records |
| Lost records | Task failure | Enable checkpointing |
| Wrong timestamps | Kafka source misconfiguration | Verify timestamp field in JSON |

---

## 8. Future Improvements

### 8.1 Scalability Enhancements

1. **Dynamic Window Sizing**: Adjust window sizes based on data rate
2. **Adaptive Thresholds**: Learn thresholds from historical data instead of hard-coding
3. **Distributed Windowing**: Partition by category for true parallelism
4. **State Cleanup**: Implement TTL for old state

### 8.2 Feature Additions

1. **Multiple Anomaly Detectors**: 
   - Variance detection (coefficient of variation)
   - Trend detection (linear regression)
   - Seasonal adjustment

2. **Real-time Dashboards**: 
   - Integrate with InfluxDB/Prometheus
   - Grafana visualization

3. **Machine Learning Integration**:
   - Train anomaly model offline
   - Apply model in Flink for dynamic thresholding

### 8.3 Operational Improvements

1. **Metrics and Logging**: 
   - Flink metrics API integration
   - Structured logging for debugging

2. **Graceful Shutdown**: 
   - Implement savepoints for state backup
   - Drain in-flight records before stopping

3. **Multi-region Deployment**: 
   - Geographic distribution
   - Data replication

---

## 9. Conclusion

This Flink-based system demonstrates real-time stream processing capabilities for anomaly detection in product reviews. Key achievements:

✓ **Robust windowing**: Custom implementation handles historical data correctly
✓ **Scalable state management**: Efficient history tracking with minimal memory
✓ **Real-time alerting**: Detect anomalies within seconds
✓ **Production-ready**: Proper error handling and Kafka integration
✓ **Flexible configuration**: Adjustable thresholds and window sizes

The implementation serves as a foundation for more sophisticated stream processing applications, with clear paths for enhancement in scalability, feature richness, and operational excellence.

---

## References

1. Apache Flink Documentation: https://nightlies.apache.org/flink/flink-docs-release-1.17/
2. Kafka Streams vs Flink Comparison
3. Stream Processing Design Patterns
4. Time-based Windowing in Distributed Systems

---

**Project Team**: [Your Name]  
**Date**: December 2025  
**System**: Flink 1.17.1 on NYU DataProc Cluster
