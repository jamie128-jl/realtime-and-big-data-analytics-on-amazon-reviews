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

public class JsonReviewConsumer {

    private static final String BOOTSTRAP_SERVERS = "nyu-dataproc-w-0:9092";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final double REVIEW_SURGE_THRESHOLD = 100.0;
    private static final double RATE_DROP_THRESHOLD = 50.0;
    private static final int HISTORY_WINDOW_COUNT = 10;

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

        long countWindowSizeMillis = Time.hours(countWindowHours).toMilliseconds();
        long avgWindowSizeMillis = Time.hours(avgWindowHours).toMilliseconds();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", BOOTSTRAP_SERVERS);
        props.setProperty("group.id", "flink-avro-consumer");

        FlinkKafkaConsumer<Review> kafkaConsumer = new FlinkKafkaConsumer<>(
                inputTopic,
                AvroDeserializationSchema.forSpecific(Review.class),
                props
        );
        kafkaConsumer.setStartFromEarliest();

        DataStream<ReviewRecord> reviews = env
                .addSource(kafkaConsumer, "Kafka Avro Source")
                .map(JsonReviewConsumer::fromAvroReview);

        DataStream<WindowAggregationOutput> countAggregated = reviews
                .keyBy(r -> 0)
                .process(new GlobalWindowAggregator(countWindowSizeMillis))
                .name("count aggregation");

        DataStream<WindowAggregationOutput> avgAggregated = reviews
                .keyBy(r -> 0)
                .process(new GlobalWindowAggregator(avgWindowSizeMillis))
                .name("average aggregation");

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

        avgAggregated
                .map(JsonReviewConsumer::toWarningJson)
                .name("to reviews_warning json")
                .filter(w -> w != null)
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
                double avg = catAgg.ratingSum / catAgg.count;
                categories.put(category, avg);
            } else {
                Double prevAvg = agg.previousAvgs != null ? agg.previousAvgs.get(category) : null;
                categories.put(category, prevAvg != null ? prevAvg : 0.0);
            }
        }
        node.set("categories", categories);

        return OBJECT_MAPPER.writeValueAsString(node);
    }

    private static String toWarningJson(WindowAggregationOutput agg) throws Exception {
        java.util.List<String> warnings = new java.util.ArrayList<>();

        for (String category : ALL_CATEGORIES) {
            CategoryAgg currentAgg = agg.categoryAggs.get(category);
            long currentCount = currentAgg != null ? currentAgg.count : 0L;
            double currentAvg = currentAgg != null && currentAgg.count > 0 ? currentAgg.ratingSum / currentAgg.count : 0.0;

            CategoryWindowHistory history = agg.categoryHistory != null ? agg.categoryHistory.get(category) : null;

            if (history != null && !history.countHistory.isEmpty()) {
                double avgCountHistory = history.getAverageCount();
                if (currentCount > 0 && avgCountHistory > 0) {
                    double surgePercent = ((currentCount - avgCountHistory) / avgCountHistory) * 100.0;
                    if (surgePercent >= REVIEW_SURGE_THRESHOLD) {
                        warnings.add(String.format("%s: Order count spiked by %.2f%% (average: %.0f → now: %d)",
                                category, surgePercent, avgCountHistory, currentCount));
                    }
                }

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
        public Map<String, Double> previousAvgs;
        public Map<String, Long> previousCounts;
        public Map<String, CategoryWindowHistory> categoryHistory;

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

    public static class CategoryWindowHistory {
        public java.util.LinkedList<Long> countHistory;
        public java.util.LinkedList<Double> avgHistory;

        public CategoryWindowHistory() {
            this.countHistory = new java.util.LinkedList<>();
            this.avgHistory = new java.util.LinkedList<>();
        }

        public void addWindow(long count, double avg) {
            countHistory.add(count);
            avgHistory.add(avg);
            if (countHistory.size() > HISTORY_WINDOW_COUNT) {
                countHistory.removeFirst();
                avgHistory.removeFirst();
            }
        }

        public double getAverageCount() {
            if (countHistory.isEmpty()) return 0.0;
            return countHistory.stream().mapToLong(Long::longValue).average().orElse(0.0);
        }

        public double getAverageRating() {
            if (avgHistory.isEmpty()) return 0.0;
            return avgHistory.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        }
    }

    public static class GlobalWindowAggregator extends KeyedProcessFunction<Integer, ReviewRecord, WindowAggregationOutput> {
        private final long windowSizeMillis;
        private transient ValueState<Long> windowStartState;
        private transient MapState<String, CategoryAgg> categoryAggState;
        private transient MapState<String, Double> previousAvgState;
        private transient MapState<String, Long> previousCountState;
        private transient MapState<String, CategoryWindowHistory> categoryHistoryState;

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
                windowStartState.update(value.timestamp);
                addToCategoryAgg(value.category, value.rating);
                return;
            }

            long windowEnd = windowStart + windowSizeMillis;
            if (value.timestamp < windowEnd) {
                addToCategoryAgg(value.category, value.rating);
            } else {
                emitWindow(out, windowStart);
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
            for (Map.Entry<String, CategoryAgg> entry : categoryAggState.entries()) {
                String category = entry.getKey();
                CategoryAgg agg = entry.getValue();
                double avg = agg.count > 0 ? agg.ratingSum / agg.count : 0.0;
                previousAvgState.put(category, avg);
                previousCountState.put(category, agg.count);

                CategoryWindowHistory history = categoryHistoryState.get(category);
                if (history == null) {
                    history = new CategoryWindowHistory();
                }
                history.addWindow(agg.count, avg);
                categoryHistoryState.put(category, history);
            }
        }

        private void emitWindow(Collector<WindowAggregationOutput> out, long windowStart) throws Exception {
            Map<String, CategoryAgg> allCategoryAggs = new java.util.HashMap<>();
            for (Map.Entry<String, CategoryAgg> entry : categoryAggState.entries()) {
                allCategoryAggs.put(entry.getKey(), entry.getValue());
            }

            Map<String, Double> prevAvgs = new java.util.HashMap<>();
            for (Map.Entry<String, Double> entry : previousAvgState.entries()) {
                prevAvgs.put(entry.getKey(), entry.getValue());
            }

            Map<String, Long> prevCounts = new java.util.HashMap<>();
            for (Map.Entry<String, Long> entry : previousCountState.entries()) {
                prevCounts.put(entry.getKey(), entry.getValue());
            }

            Map<String, CategoryWindowHistory> history = new java.util.HashMap<>();
            for (Map.Entry<String, CategoryWindowHistory> entry : categoryHistoryState.entries()) {
                history.put(entry.getKey(), entry.getValue());
            }

            out.collect(new WindowAggregationOutput(windowStart, allCategoryAggs, prevAvgs, prevCounts, history));
        }
    }
}
