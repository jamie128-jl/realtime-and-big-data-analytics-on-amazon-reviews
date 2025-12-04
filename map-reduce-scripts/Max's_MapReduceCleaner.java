package edu.nyu.clean;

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
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

public class MapReduceCleaner {

    public static final long MIN_TIMESTAMP = 1514764800000L;  // 2018-01-01 in epoch milliseconds
    public static final int MIN_TEXT_LEN = 10;  // minimum review text length

    public static class CleanMapper extends Mapper<Object, Text, NullWritable, Text> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;

            try {
                JsonNode root = mapper.readTree(line);

                // Filter: timestamp >= 2018-01-01
                long ts = 0L;
                if (root.hasNonNull("timestamp")) {
                    JsonNode tnode = root.get("timestamp");
                    if (tnode.isNumber()) ts = tnode.asLong();
                    else if (tnode.isTextual()) {
                        try { ts = Long.parseLong(tnode.asText()); } catch (NumberFormatException e) { ts = 0L; }
                    }
                }
                if (ts < MIN_TIMESTAMP) return;

                // Filter: text length >= 10 characters
                String txt = "";
                if (root.hasNonNull("text")) txt = root.get("text").asText("");
                if (txt == null) txt = "";
                if (txt.trim().length() < MIN_TEXT_LEN) return;

                // Filter: verified_purchase must be true
                if (root.hasNonNull("verified_purchase")) {
                    JsonNode vnode = root.get("verified_purchase");
                    boolean verified = false;
                    if (vnode.isBoolean()) verified = vnode.asBoolean();
                    else if (vnode.isTextual()) verified = vnode.asText().equalsIgnoreCase("true");
                    if (!verified) return;
                } else {
                    return;
                }

                // Remove only images field; keep asin and other fields
                if (root.isObject()) {
                    ObjectNode obj = (ObjectNode) root;
                    obj.remove("images");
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
        if (args.length != 2) {
            System.err.println("Usage: MapReduceCleaner <input> <output>");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "amazon jsonl cleaner");
        job.setJarByClass(MapReduceCleaner.class);
        job.setMapperClass(CleanMapper.class);
        job.setNumReduceTasks(0);

        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
