import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

/**
 * MapReduceCleaner
 *
 * 一个小型的 Hadoop map-only 作业，用于读取逐行 JSON（JSONL）记录，
 * 执行若干过滤操作，移除 `images` 字段，并根据输入文件名注入 `category` 字段。
 *
 * 行为说明：
 * - 期望每行是一个 JSON 对象（JSONL / NDJSON）。
 * - 在 Hadoop 提供相应 codec 时支持读取压缩输入（例如 `.jsonl.gz`）。
 * - 注意：gzip 压缩文件不可拆分（non-splittable），单个 `.gz` 文件将由一个 mapper 处理，
 *   对于非常大的文件这会限制并行度。
 */
public class MapReduceCleaner {

    /**
     * 保留记录的最小时间戳（含）。
     * 使用毫秒级 Unix 时间戳表示；此处设置为 2018-01-01。
     */
    public static final long MIN_TIMESTAMP = 1514764800000L;  // 2018-01-01 in epoch milliseconds

    /**
     * `text` 字段的最小字符长度要求。
     */
    public static final int MIN_TEXT_LEN = 10;  // minimum review text length

    /**
     * Mapper 实现：执行清洗和增强操作。
     *
     * 主要要点：
     * - 使用 Jackson 的 `ObjectMapper` 将每行 JSON 解析为树结构（JsonNode）。
     * - 应用过滤规则：时间戳阈值、最小文本长度、以及 `verified_purchase == true`。
     * - 移除 `images` 字段以减小输出体积。
     * - 从输入文件名前缀提取 `category` 字段并附加到每条记录（见 `setup`）。
     */
    public static class CleanMapper extends Mapper<Object, Text, NullWritable, Text> {
        private final ObjectMapper mapper = new ObjectMapper();

        // The category prefix derived from the input file's name (e.g., "Automotive").
        private String categoryPrefix = "";

        /**
         * setup(Context) 在每个 mapper 任务启动时调用一次。
         * 我们在这里通过 FileSplit 获取输入文件名，并去除常见后缀（如 `.jsonl.gz`、`.jsonl`、`.gz` 等）
         * 来计算一个简单的前缀（category）。
         *
         * 该前缀随后会附加到每条输出记录的 `category` 字段中。
         */
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            try {
                // 对于基于文件的输入，InputSplit 通常为 FileSplit；
                // 可以从中读取源文件名用于 enrichment（增强）。
                FileSplit split = (FileSplit) context.getInputSplit();
                String filename = split.getPath().getName();

                // 去除常见的压缩/格式后缀以获得前缀。
                // 正则为不区分大小写，覆盖多个可能的扩展名。
                categoryPrefix = filename.replaceFirst("(?i)\\.jsonl\\.gz$|\\.json\\.gz$|\\.jsonl$|\\.json$|\\.gz$|\\.tsv\\.gz$|\\.tsv$|\\.parquet$|\\.zip$", "");
            } catch (Exception e) {
                // 如果出现异常（例如输入不是基于文件的 split），
                // 则将前缀置为空并继续；则记录不会包含 category 字段。
                categoryPrefix = "";
            }
        }

        /**
         * map(): 针对每个输入记录（每行）调用。Mapper 执行：
         * - 跳过空行
         * - 解析 JSON 并验证必要字段/条件
         * - 移除 `images` 字段
         * - 附加 `category`（如果可用）
         * - 以单行 JSON 字符串形式输出清洗后的记录（使用 NullWritable 作为 key）
         */
        @Override
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return; // 忽略空白行

            try {
                JsonNode root = mapper.readTree(line);

                // --- 过滤：时间戳 >= MIN_TIMESTAMP ---
                long ts = 0L;
                if (root.hasNonNull("timestamp")) {
                    JsonNode tnode = root.get("timestamp");
                    if (tnode.isNumber()) ts = tnode.asLong();
                    else if (tnode.isTextual()) {
                        try { ts = Long.parseLong(tnode.asText()); } catch (NumberFormatException e) { ts = 0L; }
                    }
                }
                if (ts < MIN_TIMESTAMP) return; // 丢弃早于阈值的记录

                // --- 过滤：text 字段长度 >= MIN_TEXT_LEN ---
                String txt = "";
                if (root.hasNonNull("text")) txt = root.get("text").asText("");
                if (txt == null) txt = "";
                if (txt.trim().length() < MIN_TEXT_LEN) return; // 丢弃过短或空的文本

                // --- 过滤：verified_purchase 必须为 true ---
                if (root.hasNonNull("verified_purchase")) {
                    JsonNode vnode = root.get("verified_purchase");
                    boolean verified = false;
                    if (vnode.isBoolean()) verified = vnode.asBoolean();
                    else if (vnode.isTextual()) verified = vnode.asText().equalsIgnoreCase("true");
                    if (!verified) return; // 仅保留已验证购买的记录
                } else {
                    // 如果缺少该字段，则保守地丢弃该记录
                    return;
                }

                // --- 变更 JSON 对象：移除 `images`，添加 `category` ---
                if (root.isObject()) {
                    ObjectNode obj = (ObjectNode) root;
                    obj.remove("images"); // 移除可能体积很大的 images 数组
                    // 如果有可用的前缀则附加 category 字段
                    if (categoryPrefix != null && !categoryPrefix.isEmpty()) {
                        obj.put("category", categoryPrefix);
                    }
                    // 以单行字符串形式输出清洗后的 JSON
                    context.write(NullWritable.get(), new Text(obj.toString()));
                } else {
                    // 如果该行不是 JSON 对象，则按原样输出，便于下游检查或计数。
                    context.write(NullWritable.get(), new Text(line));
                }
            } catch (Exception e) {
                // 对解析失败或格式错误的行计数，便于后续检查
                context.getCounter("MapReduceCleaner", "MALFORMED_LINES").increment(1);
            }
        }
    }

    /**
     * main: 构建并运行一个仅包含 map 的 Hadoop 作业。
     *
     * 参数说明：需要至少两个参数，前面一个或多个为输入路径，最后一个为输出路径。
     * 示例：
     *   hadoop jar amazon-reviews-cleaner.jar edu.nyu.clean.MapReduceCleaner /input/*.jsonl.gz /output
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: MapReduceCleaner <input_path_or_pattern> [<input_path_or_pattern> ...] <output>");
            System.err.println("  input_path_or_pattern: file, folder, glob pattern (e.g., /path/*.jsonl), or regex");
            System.err.println("  output: output directory path");
            System.err.println("Examples:");
            System.err.println("  hadoop jar amzmr.jar MapReduceCleaner /input/folder /output");
            System.err.println("  hadoop jar amzmr.jar MapReduceCleaner /input/*.jsonl /output");
            System.err.println("  hadoop jar amzmr.jar MapReduceCleaner /input/file1.jsonl /input/file2.jsonl /output");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "amazon jsonl cleaner");
        job.setJarByClass(MapReduceCleaner.class);
        job.setMapperClass(CleanMapper.class);
        job.setNumReduceTasks(0); // map-only job

        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        // Add all input paths except the last argument (which is output)
        for (int i = 0; i < args.length - 1; i++) {
            String inputPath = args[i];
            System.out.println("Adding input path: " + inputPath);
            FileInputFormat.addInputPath(job, new Path(inputPath));
        }

        // Last argument is output path
        String outputPath = args[args.length - 1];
        System.out.println("Setting output path: " + outputPath);
        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
