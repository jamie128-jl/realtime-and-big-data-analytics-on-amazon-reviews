import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.apache.flink.formats.avro.AvroDeserializationSchema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.avro.specific.SpecificRecordBase;

import java.util.Map;
import java.util.Properties;
import java.util.Arrays;
import java.util.HashSet;

// 基于记录自带 timestamp 字段做"首条记录对齐"的滚动小时聚合，并把计数与均值写到两个 Kafka 主题
public class JsonReviewConsumer {

    private static final String BOOTSTRAP_SERVERS = "nyu-dataproc-w-0:9092";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    
    // Warning 阈值（百分比）
    private static final double REVIEW_SURGE_THRESHOLD = 100.0; // 评论激增阈值：相比前10个窗口的平均增长≥60%
    private static final double RATE_DROP_THRESHOLD = 50.0;    // 评分骤降阈值：相比前10个窗口的平均下降≥60%
    private static final int HISTORY_WINDOW_COUNT = 10;        // 保留前N个窗口的历史数据

    private static final String[] ALL_CATEGORIES = {
        "All_Beauty",
        "Amazon_Fashion",
        "Appliances",
        "Arts_Crafts_and_Sewing",
        "Automotive",
        "Baby_Products",
        "Beauty_and_Personal_Care",
        "Books",
        "CDs_and_Vinyl",
        "Cell_Phones_and_Accessories",
        "Clothing_Shoes_and_Jewelry",
        "Digital_Music",
        "Electronics",
        "Gift_Cards",
        "Grocery_and_Gourmet_Food",
        "Handmade_Products",
        "Health_and_Household",
        "Health_and_Personal_Care",
        "Home_and_Kitchen",
        "Industrial_and_Scientific",
        "Kindle_Store",
        "Magazine_Subscriptions",
        "Movies_and_TV",
        "Musical_Instruments",
        "Office_Products",
        "Patio_Lawn_and_Garden",
        "Pet_Supplies",
        "Software",
        "Sports_and_Outdoors",
        "Subscription_Boxes",
        "Tools_and_Home_Improvement",
        "Toys_and_Games",
        "Video_Games",
        "Unknown"
    };

    public static void main(String[] args) throws Exception {
        // args[0]: 输入 topic, args[1]: 计数聚合窗口大小（小时）, args[2]: 平均值聚合窗口大小（小时）
        if (args.length < 3) {
            System.err.println("Usage: JsonReviewConsumer <input-topic> <count-window-hours> <avg-window-hours>");
            return;
        }

        String inputTopic = args[0];
        long countWindowHours = Long.parseLong(args[1]);
        long avgWindowHours = Long.parseLong(args[2]);
        if (countWindowHours <= 0 || avgWindowHours <= 0) {
            throw new IllegalArgumentException("window-hours must be greater than 0");
        }

        long countWindowSizeMillis = Time.hours(countWindowHours).toMilliseconds(); // 计数窗口大小（毫秒）
        long avgWindowSizeMillis = Time.hours(avgWindowHours).toMilliseconds(); // 平均值窗口大小（毫秒）

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(); // 默认流执行环境
        env.setParallelism(1); // 设置并行度为1，避免资源不足

        // 使用 Avro 反序列化器
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", BOOTSTRAP_SERVERS);
        props.setProperty("group.id", "flink-avro-consumer");
        
        FlinkKafkaConsumer<Review> kafkaConsumer = new FlinkKafkaConsumer<>(
                inputTopic,
                AvroDeserializationSchema.forSpecific(Review.class),
                props
        );
        kafkaConsumer.setStartFromEarliest(); // 从最早的offset开始读取

        // 读取 Avro 记录 -> 转换成包含 category/rating/timestamp 的 ReviewRecord
        DataStream<ReviewRecord> reviews = env
                .addSource(kafkaConsumer, "Kafka Avro Source")
                .map(JsonReviewConsumer::fromAvroReview);

        // 基于记录里的 timestamp 字段进行滚动窗口聚合
        // 计数聚合：使用 countWindowSizeMillis
        DataStream<WindowAggregationOutput> countAggregated = reviews
                .keyBy(r -> 0) // 单一 key，确保全局窗口仅由时间驱动
                .process(new GlobalWindowAggregator(countWindowSizeMillis))
                .name("count aggregation");

        // 平均值聚合：使用 avgWindowSizeMillis，当品类为空时保持上一个窗口的平均值
        DataStream<WindowAggregationOutput> avgAggregated = reviews
                .keyBy(r -> 0) // 单一 key，确保全局窗口仅由时间驱动
                .process(new GlobalWindowAggregator(avgWindowSizeMillis))
                .name("average aggregation");

        // 向两个 output topics 输出聚合结果
        KafkaSink<String> countSink = buildSink("reviews_cnt");
        KafkaSink<String> rateSink = buildSink("reviews_rate");
        KafkaSink<String> warningSink = buildSink("reviews_warning");

        countAggregated
                .map(JsonReviewConsumer::toCountJson)
                .name("to reviews_cnt json")
                .sinkTo(countSink)
                .name("reviews_cnt sink");

        avgAggregated
                .map(JsonReviewConsumer::toAverageJson)
                .name("to reviews_rate json")
                .sinkTo(rateSink)
                .name("reviews_rate sink");

        // Warning 流：检测激增和骤降
        avgAggregated
                .map(JsonReviewConsumer::toWarningJson)
                .name("to reviews_warning json")
                .filter(w -> w != null) // 只输出有 warning 的记录
                .sinkTo(warningSink)
                .name("reviews_warning sink");

        env.execute("JSON Review Consumer with Timestamp Windows");
    }

    private static KafkaSink<String> buildSink(String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    private static ReviewRecord fromAvroReview(Review avroReview) {
        String category = avroReview.getCategory() != null ? avroReview.getCategory().toString() : "Unknown";
        double rating = avroReview.getRating();
        long timestamp = avroReview.getTimestamp();

        return new ReviewRecord(category, rating, timestamp);
    }

    // 保留 JSON 解析方法以备不时之需
    private static ReviewRecord parseReview(String json) throws Exception {
        JsonNode node = OBJECT_MAPPER.readTree(json);
        String category = node.has("category") ? node.get("category").asText("Unknown") : "Unknown";
        double rating = node.has("rating") ? node.get("rating").asDouble(0.0) : 0.0;
        long timestamp = node.has("timestamp") ? node.get("timestamp").asLong(0L) : 0L;

        return new ReviewRecord(category, rating, timestamp);
    }

    private static String toCountJson(WindowAggregationOutput agg) throws Exception {
        ObjectNode node = OBJECT_MAPPER.createObjectNode();
        node.put("windowStart", agg.windowStart);
        
        ObjectNode categories = OBJECT_MAPPER.createObjectNode();
        for (String category : ALL_CATEGORIES) {
            CategoryAgg catAgg = agg.categoryAggs.getOrDefault(category, new CategoryAgg(0L, 0.0));
            categories.put(category, catAgg.count);
        }
        node.set("categories", categories);
        
        return OBJECT_MAPPER.writeValueAsString(node);
    }

    private static String toAverageJson(WindowAggregationOutput agg) throws Exception {
        ObjectNode node = OBJECT_MAPPER.createObjectNode();
        node.put("windowStart", agg.windowStart);
        
        ObjectNode categories = OBJECT_MAPPER.createObjectNode();
        for (String category : ALL_CATEGORIES) {
            CategoryAgg catAgg = agg.categoryAggs.get(category);
            if (catAgg != null && catAgg.count > 0) {
                // 当前窗口有数据，计算平均值
                double avg = catAgg.ratingSum / catAgg.count;
                categories.put(category, avg);
            } else {
                // 当前窗口无数据，使用前一个窗口的平均值
                Double prevAvg = agg.previousAvgs != null ? agg.previousAvgs.get(category) : null;
                categories.put(category, prevAvg != null ? prevAvg : 0.0);
            }
        }
        node.set("categories", categories);
        
        return OBJECT_MAPPER.writeValueAsString(node);
    }

    private static String toWarningJson(WindowAggregationOutput agg) throws Exception {
        java.util.List<String> warnings = new java.util.ArrayList<>();
        
        // 检查每个品类是否有激增或骤降
        for (String category : ALL_CATEGORIES) {
            CategoryAgg currentAgg = agg.categoryAggs.get(category);
            long currentCount = currentAgg != null ? currentAgg.count : 0L;
            double currentAvg = currentAgg != null && currentAgg.count > 0 ? currentAgg.ratingSum / currentAgg.count : 0.0;
            
            // 获取前10个窗口的历史数据
            CategoryWindowHistory history = agg.categoryHistory != null ? agg.categoryHistory.get(category) : null;
            
            if (history != null && !history.countHistory.isEmpty()) {
                // 1. 检查评论激增：相比前10个窗口的平均增长超过阈值
                double avgCountHistory = history.getAverageCount();
                if (currentCount > 0 && avgCountHistory > 0) {
                    double surgePercent = ((currentCount - avgCountHistory) / avgCountHistory) * 100.0;
                    if (surgePercent >= REVIEW_SURGE_THRESHOLD) {
                        warnings.add(String.format("%s: Order count spiked by %.2f%% (average: %.0f → now: %d)",
                                category, surgePercent, avgCountHistory, currentCount));
                    }
                }
                
                // 2. 检查评分骤降：相比前10个窗口的平均下降超过阈值
                double avgRatingHistory = history.getAverageRating();
                if (currentCount > 0 && avgRatingHistory > 0) {
                    double rateDropPercent = ((avgRatingHistory - currentAvg) / avgRatingHistory) * 100.0;
                    if (rateDropPercent >= RATE_DROP_THRESHOLD) {
                        warnings.add(String.format("%s: Rating declined sharply by %.2f%% (average: %.2f → now: %.2f)",
                                category, rateDropPercent, avgRatingHistory, currentAvg));
                    }
                }
            }
        }
        
        // 如果有 warning，返回简单的字符串；否则返回 null
        if (!warnings.isEmpty()) {
            return String.join("\n", warnings);
        }
        
        return null;
    }

    public static class ReviewRecord {
        public String category;
        public double rating;
        public long timestamp;

        public ReviewRecord() {
        }

        public ReviewRecord(String category, double rating, long timestamp) {
            this.category = category;
            this.rating = rating;
            this.timestamp = timestamp;
        }
    }

    public static class WindowAggregationOutput {
        public long windowStart;
        public Map<String, CategoryAgg> categoryAggs;
        public Map<String, Double> previousAvgs; // 存储前一个窗口的平均值
        public Map<String, Long> previousCounts; // 存储前一个窗口的计数
        public Map<String, CategoryWindowHistory> categoryHistory; // 存储前10个窗口的历史数据

        public WindowAggregationOutput() {
        }

        public WindowAggregationOutput(long windowStart, Map<String, CategoryAgg> categoryAggs) {
            this.windowStart = windowStart;
            this.categoryAggs = categoryAggs;
            this.previousAvgs = new java.util.HashMap<>();
            this.previousCounts = new java.util.HashMap<>();
            this.categoryHistory = new java.util.HashMap<>();
        }

        public WindowAggregationOutput(long windowStart, Map<String, CategoryAgg> categoryAggs, Map<String, Double> previousAvgs) {
            this.windowStart = windowStart;
            this.categoryAggs = categoryAggs;
            this.previousAvgs = previousAvgs != null ? previousAvgs : new java.util.HashMap<>();
            this.previousCounts = new java.util.HashMap<>();
            this.categoryHistory = new java.util.HashMap<>();
        }

        public WindowAggregationOutput(long windowStart, Map<String, CategoryAgg> categoryAggs, 
                                       Map<String, Double> previousAvgs, Map<String, Long> previousCounts) {
            this.windowStart = windowStart;
            this.categoryAggs = categoryAggs;
            this.previousAvgs = previousAvgs != null ? previousAvgs : new java.util.HashMap<>();
            this.previousCounts = previousCounts != null ? previousCounts : new java.util.HashMap<>();
            this.categoryHistory = new java.util.HashMap<>();
        }

        public WindowAggregationOutput(long windowStart, Map<String, CategoryAgg> categoryAggs, 
                                       Map<String, Double> previousAvgs, Map<String, Long> previousCounts,
                                       Map<String, CategoryWindowHistory> categoryHistory) {
            this.windowStart = windowStart;
            this.categoryAggs = categoryAggs;
            this.previousAvgs = previousAvgs != null ? previousAvgs : new java.util.HashMap<>();
            this.previousCounts = previousCounts != null ? previousCounts : new java.util.HashMap<>();
            this.categoryHistory = categoryHistory != null ? categoryHistory : new java.util.HashMap<>();
        }
    }

    public static class CategoryAgg {
        public long count;
        public double ratingSum;

        public CategoryAgg() {
        }

        public CategoryAgg(long count, double ratingSum) {
            this.count = count;
            this.ratingSum = ratingSum;
        }
    }

    // 存储单个品类的窗口历史数据
    public static class CategoryWindowHistory {
        public java.util.LinkedList<Long> countHistory; // 前N个窗口的计数历史
        public java.util.LinkedList<Double> avgHistory;  // 前N个窗口的平均值历史

        public CategoryWindowHistory() {
            this.countHistory = new java.util.LinkedList<>();
            this.avgHistory = new java.util.LinkedList<>();
        }

        // 添加新窗口的数据，保持只有最近N个窗口
        public void addWindow(long count, double avg) {
            countHistory.add(count);
            avgHistory.add(avg);
            if (countHistory.size() > HISTORY_WINDOW_COUNT) {
                countHistory.removeFirst();
                avgHistory.removeFirst();
            }
        }

        // 计算平均计数
        public double getAverageCount() {
            if (countHistory.isEmpty()) return 0.0;
            return countHistory.stream().mapToLong(Long::longValue).average().orElse(0.0);
        }

        // 计算平均评分
        public double getAverageRating() {
            if (avgHistory.isEmpty()) return 0.0;
            return avgHistory.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        }
    }

    /**
     * 全局窗口按时间切分：首条记录 timestamp 为窗口起点，超过窗口长度则输出上一窗口全部 category 的聚合。
     * 每个窗口输出一个 WindowAggregationOutput，包含所有分类的统计。
     * 
     * 对于平均值聚合，当某个品类在当前窗口为空时，保持上一个窗口的平均值。
     */
    public static class GlobalWindowAggregator extends KeyedProcessFunction<Integer, ReviewRecord, WindowAggregationOutput> {
        private final long windowSizeMillis;
        private transient ValueState<Long> windowStartState; // 当前窗口起点
        private transient MapState<String, CategoryAgg> categoryAggState; // 窗口内各 category 的计数与评分和
        private transient MapState<String, Double> previousAvgState; // 上一个窗口各 category 的平均值
        private transient MapState<String, Long> previousCountState; // 上一个窗口各 category 的计数
        private transient MapState<String, CategoryWindowHistory> categoryHistoryState; // 前N个窗口的历史数据

        public GlobalWindowAggregator(long windowSizeMillis) {
            this.windowSizeMillis = windowSizeMillis;
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            ValueStateDescriptor<Long> windowStartDesc =
                    new ValueStateDescriptor<>("windowStart", Long.class);
            windowStartState = getRuntimeContext().getState(windowStartDesc);

            MapStateDescriptor<String, CategoryAgg> categoryAggDesc =
                    new MapStateDescriptor<>(
                            "categoryAgg",
                            TypeInformation.of(String.class),
                            TypeInformation.of(new TypeHint<CategoryAgg>() {}));
            categoryAggState = getRuntimeContext().getMapState(categoryAggDesc);
            
            MapStateDescriptor<String, Double> previousAvgDesc =
                    new MapStateDescriptor<>(
                            "previousAvg",
                            TypeInformation.of(String.class),
                            TypeInformation.of(Double.class));
            previousAvgState = getRuntimeContext().getMapState(previousAvgDesc);
            
            MapStateDescriptor<String, Long> previousCountDesc =
                    new MapStateDescriptor<>(
                            "previousCount",
                            TypeInformation.of(String.class),
                            TypeInformation.of(Long.class));
            previousCountState = getRuntimeContext().getMapState(previousCountDesc);
            
            MapStateDescriptor<String, CategoryWindowHistory> categoryHistoryDesc =
                    new MapStateDescriptor<>(
                            "categoryHistory",
                            TypeInformation.of(String.class),
                            TypeInformation.of(new TypeHint<CategoryWindowHistory>() {}));
            categoryHistoryState = getRuntimeContext().getMapState(categoryHistoryDesc);
        }

        @Override
        public void processElement(ReviewRecord value, Context ctx, Collector<WindowAggregationOutput> out) throws Exception {
            if (value == null) {
                return;
            }

            Long windowStart = windowStartState.value();
            if (windowStart == null) {
                // 首次读到任何记录，当前 timestamp 作为全局窗口起点
                windowStartState.update(value.timestamp);
                addToCategoryAgg(value.category, value.rating);
                return;
            }

            long windowEnd = windowStart + windowSizeMillis;
            if (value.timestamp < windowEnd) {
                // 仍在同一窗口内，累计计数与评分和
                addToCategoryAgg(value.category, value.rating);
            } else {
                // 超过窗口边界：输出上一窗口全部 category 聚合，开启新窗口
                emitWindow(out, windowStart);
                
                // 保存当前窗口的平均值作为前一个窗口的平均值
                savePreviousAverages();
                
                categoryAggState.clear();
                windowStartState.update(value.timestamp);
                addToCategoryAgg(value.category, value.rating);
            }
        }

        private void addToCategoryAgg(String category, double rating) throws Exception {
            CategoryAgg agg = categoryAggState.get(category);
            if (agg == null) {
                agg = new CategoryAgg(0L, 0.0);
            }
            agg.count += 1;
            agg.ratingSum += rating;
            categoryAggState.put(category, agg);
        }

        private void savePreviousAverages() throws Exception {
            // 保存当前窗口的平均值和计数供下一个窗口使用，并更新历史数据
            for (Map.Entry<String, CategoryAgg> entry : categoryAggState.entries()) {
                String category = entry.getKey();
                CategoryAgg agg = entry.getValue();
                double avg = agg.count > 0 ? agg.ratingSum / agg.count : 0.0;
                previousAvgState.put(category, avg);
                previousCountState.put(category, agg.count);
                
                // 更新历史数据
                CategoryWindowHistory history = categoryHistoryState.get(category);
                if (history == null) {
                    history = new CategoryWindowHistory();
                }
                history.addWindow(agg.count, avg);
                categoryHistoryState.put(category, history);
            }
        }

        private void emitWindow(Collector<WindowAggregationOutput> out, long windowStart) throws Exception {
            // 获取所有当前聚合的分类数据
            Map<String, CategoryAgg> allCategoryAggs = new java.util.HashMap<>();
            for (Map.Entry<String, CategoryAgg> entry : categoryAggState.entries()) {
                allCategoryAggs.put(entry.getKey(), entry.getValue());
            }
            
            // 获取前一个窗口的平均值
            Map<String, Double> prevAvgs = new java.util.HashMap<>();
            for (Map.Entry<String, Double> entry : previousAvgState.entries()) {
                prevAvgs.put(entry.getKey(), entry.getValue());
            }
            
            // 获取前一个窗口的计数
            Map<String, Long> prevCounts = new java.util.HashMap<>();
            for (Map.Entry<String, Long> entry : previousCountState.entries()) {
                prevCounts.put(entry.getKey(), entry.getValue());
            }
            
            // 获取历史数据
            Map<String, CategoryWindowHistory> history = new java.util.HashMap<>();
            for (Map.Entry<String, CategoryWindowHistory> entry : categoryHistoryState.entries()) {
                history.put(entry.getKey(), entry.getValue());
            }
            
            // 输出一个包含所有分类的聚合对象
            out.collect(new WindowAggregationOutput(windowStart, allCategoryAggs, prevAvgs, prevCounts, history));
        }
    }
}
