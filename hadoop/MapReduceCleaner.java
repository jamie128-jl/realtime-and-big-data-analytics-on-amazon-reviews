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

public class MapReduceCleaner {

    public static final long MIN_TIMESTAMP = 1514764800000L;
    public static final int MIN_TEXT_LEN = 10;

    public static class CleanMapper extends Mapper<Object, Text, NullWritable, Text> {
        private final ObjectMapper mapper = new ObjectMapper();
        private String categoryPrefix = "";

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            try {
                FileSplit split = (FileSplit) context.getInputSplit();
                String filename = split.getPath().getName();
                categoryPrefix = filename.replaceFirst("(?i)\\.jsonl\\.gz$|\\.json\\.gz$|\\.jsonl$|\\.json$|\\.gz$|\\.tsv\\.gz$|\\.tsv$|\\.parquet$|\\.zip$", "");
            } catch (Exception e) {
                categoryPrefix = "";
            }
        }

        @Override
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;

            try {
                JsonNode root = mapper.readTree(line);

                long ts = 0L;
                if (root.hasNonNull("timestamp")) {
                    JsonNode tnode = root.get("timestamp");
                    if (tnode.isNumber()) ts = tnode.asLong();
                    else if (tnode.isTextual()) {
                        try { ts = Long.parseLong(tnode.asText()); } catch (NumberFormatException e) { ts = 0L; }
                    }
                }
                if (ts < MIN_TIMESTAMP) return;

                String txt = "";
                if (root.hasNonNull("text")) txt = root.get("text").asText("");
                if (txt == null) txt = "";
                if (txt.trim().length() < MIN_TEXT_LEN) return;

                if (root.hasNonNull("verified_purchase")) {
                    JsonNode vnode = root.get("verified_purchase");
                    boolean verified = false;
                    if (vnode.isBoolean()) verified = vnode.asBoolean();
                    else if (vnode.isTextual()) verified = vnode.asText().equalsIgnoreCase("true");
                    if (!verified) return;
                } else {
                    return;
                }

                if (root.isObject()) {
                    ObjectNode obj = (ObjectNode) root;
                    obj.remove("images");
                    if (categoryPrefix != null && !categoryPrefix.isEmpty()) {
                        obj.put("category", categoryPrefix);
                    }
                    context.write(NullWritable.get(), new Text(obj.toString()));
                } else {
                    context.write(NullWritable.get(), new Text(line));
                }
            } catch (Exception e) {
                context.getCounter("MapReduceCleaner", "MALFORMED_LINES").increment(1);
            }
        }
    }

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
        job.setNumReduceTasks(0);

        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        for (int i = 0; i < args.length - 1; i++) {
            String inputPath = args[i];
            System.out.println("Adding input path: " + inputPath);
            FileInputFormat.addInputPath(job, new Path(inputPath));
        }

        String outputPath = args[args.length - 1];
        System.out.println("Setting output path: " + outputPath);
        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
