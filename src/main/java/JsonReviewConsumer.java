import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class JsonReviewConsumer {

    public static void main(String[] args) throws Exception {
        // 设置执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 创建 Kafka Source（读取JSON字符串）
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("nyu-dataproc-w-0:9092")
                .setTopics("reviewsstream_json") /// 使用的topic
                .setGroupId("flink-json-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // 创建数据流
        DataStream<String> jsonStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka JSON Source"
        );

        // 解析JSON并转换为ReviewData
        DataStream<ReviewData> reviews = jsonStream.map(json -> {
            ObjectMapper mapper = new ObjectMapper();
            JsonNode node = mapper.readTree(json);
            return new ReviewData(
                    node.has("category") ? node.get("category").asText("Unknown") : "Unknown",
                    node.has("rating") ? node.get("rating").asDouble(0.0) : 0.0
            );
        });

        // 按 category 分组，使用 10 秒的滚动窗口进行聚合
        DataStream<String> result = reviews
                .keyBy(r -> r.category)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .apply(new ReviewWindowFunction());
        
        result.print();

        // 执行
        env.execute("JSON Review Consumer with Windowed Aggregation");
    }

    /**
     * 简单的Review数据类
     */
    public static class ReviewData {
        public String category;
        public double rating;

        public ReviewData() {}

        public ReviewData(String category, double rating) {
            this.category = category;
            this.rating = rating;
        }
    }

    /**
     * 窗口函数：计算并输出聚合结果
     */
    public static class ReviewWindowFunction implements WindowFunction<ReviewData, String, String, TimeWindow> {
        @Override
        public void apply(String category, TimeWindow window, Iterable<ReviewData> input, Collector<String> out) {
            long count = 0;
            double ratingSum = 0.0;
            
            // 迭代所有输入并聚合
            for (ReviewData review : input) {
                count++;
                ratingSum += review.rating;
            }
            
            double avgRating = count > 0 ? ratingSum / count : 0.0;
            
            String result = String.format(
                    "Category: %-40s | Count: %10d | Avg Rating: %.2f",
                    category,
                    count,
                    avgRating
            );
            out.collect(result);
        }
    }
}
