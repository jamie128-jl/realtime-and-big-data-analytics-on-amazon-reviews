MapReduce Cleaner
=================

This small Maven project contains a Hadoop MapReduce job that filters Amazon JSONL review files.

Filters applied:
- Remove records with `timestamp` earlier than 2018-01-01 (epoch millis 1514764800000).
- Remove records where the `text` field trimmed length is less than 20 characters.

Build
-----
You need Maven installed. From `/home/zl5618_nyu_edu/final-proj` run:

```bash
mvn clean package
```

This creates a shaded jar in `target/amazon-cleaner-0.1.0.jar`.

Run (on Hadoop)
---------------
Run with Hadoop (replace input/output with HDFS paths):

```bash
hadoop jar target/amazon-cleaner-0.1.0.jar edu.nyu.clean.MapReduceCleaner /input/path /output/path
```

Run locally (no Hadoop cluster) using Hadoop installed in local mode; example with local files:

```bash
# create output directory (must not exist)
rm -rf /tmp/clean_out && hadoop jar target/amazon-cleaner-0.1.0.jar edu.nyu.clean.MapReduceCleaner file:///home/zl5618_nyu_edu/final-proj/current file:///tmp/clean_out

# results will be in /tmp/clean_out/part-m-*
```

Notes
-----
- This is a map-only job (no reducers). It emits the original JSON line for lines that pass filters.
- The code uses Jackson for robust JSON parsing; malformed lines are skipped and counted.