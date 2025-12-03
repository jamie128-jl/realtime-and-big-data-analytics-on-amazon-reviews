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
import java.time.Instant;
import java.time.format.DateTimeFormatter;

public class MapReduceCleaner {

    public static final long MIN_TIMESTAMP = 1514764800000L;
    public static final int MIN_TEXT_LEN = 20;

    public static class CleanMapper extends Mapper<Object, Text, NullWritable, Text> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;

            try {
                JsonNode root = mapper.readTree(line);

                    //Parse the timestamp field into long ts in milliseconds.
                    long ts = 0L;
                if (root.hasNonNull("timestamp")) {
                    JsonNode tnode = root.get("timestamp");
                    if (tnode.isNumber()) ts = tnode.asLong();
                    else if (tnode.isTextual()) {
                        try { ts = Long.parseLong(tnode.asText()); } catch (NumberFormatException e) { ts = 0L; }
                    }
                }

                    //filter out reviews older than the minimum timestamp (before 2018-01-01).
                    if (ts < MIN_TIMESTAMP) return;

                    String txt = "";
                if (root.hasNonNull("text")) txt = root.get("text").asText("");
                if (txt == null) txt = "";

                    //skip short reviews that don't contain meaningful content.
                    if (txt.trim().length() < MIN_TEXT_LEN) return;

                    //validate the rating field and discard records with out-of-range values.
                    if (root.hasNonNull("rating")) {
                        JsonNode rnode = root.get("rating");
                        double rating = Double.NaN;
                        if (rnode.isNumber()) rating = rnode.asDouble();
                        else if (rnode.isTextual()) {
                            try { rating = Double.parseDouble(rnode.asText()); } catch (NumberFormatException ignored) {}
                        }
                        // If rating is parseable, enforce 0.0 <= rating <= 5.0
                        if (!Double.isNaN(rating)) {
                            if (rating < 0.0 || rating > 5.0) return;
                        }
                    }

                    //We only want verified purchases records.
                    if (root.hasNonNull("verified_purchase")) {
                        JsonNode vnode = root.get("verified_purchase");
                        boolean verified = false;
                        if (vnode.isBoolean()) verified = vnode.asBoolean();
                        else if (vnode.isTextual()) verified = vnode.asText().equalsIgnoreCase("true");
                        if (!verified) return;
                    } else {
                        return;
                    }

                    //Make a new field, human-readable timestamp
                    if (root.isObject()) {
                        ObjectNode obj = (ObjectNode) root;
                        if (ts > 0) {
                            String readable = DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochMilli(ts));                         
                            obj.put("timestamp_readable", readable);
                        }
                        // Remove images, asin field to reduce output size
                        obj.remove("asin");
                        context.write(NullWritable.get(), new Text(obj.toString()));
                    } else {
                        // If the JSON node is not an object, emit the original line as a fallback.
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
