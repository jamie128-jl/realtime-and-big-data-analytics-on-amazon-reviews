# Real-Time Review Pipeline

This repo holds the reproducible pieces of the Amazon reviews project: a Flink streaming consumer, a Hadoop map-only cleaner, and Python Avro producers that feed Kafka.

## Layout
- `src/main/java/JsonReviewConsumer.java` — Flink job for windowed counts/averages and anomaly warnings (Avro schema in `src/main/resources/reviews.avsc`).
- `hadoop/MapReduceCleaner.java` — map-only Hadoop job to filter/enrich JSONL reviews before streaming or warehousing.
- `hive/Cat_level_analysis.hql` — Hive query for category-level batch analysis.
- `python/` — Avro producers (`avro_producer.py`, `simple_avro_producer.py`), topic checker, and `requirements.txt`.
- `scripts/` — operational helpers (`cleanup_flink.sh`, `restart_flink_job.sh`, `test_avro_setup.sh`).
- `data/sample.jsonl` — small sample payload for local testing.
- `diagrams/` — final Mermaid sources for data flow/class/process views.
- `docs/` — final report and PDF deliverables.
- `pom.xml` — Maven build for the Flink job (shade/uber jar at `target/json-consumer-uber.jar`).

## Build and Run
Flink job (requires Java 8+, Maven, Flink/Kafka available):
```bash
mvn clean package -DskipTests
flink run -c JsonReviewConsumer target/json-consumer-uber.jar <input-topic> <count-window-hours> <avg-window-hours>
# Outputs to Kafka topics: reviews_cnt, reviews_rate, reviews_warning
```

MapReduce cleaner (requires Hadoop on path):
```bash
# Compile
mkdir -p hadoop/target
javac -classpath "$(hadoop classpath)" -d hadoop/target hadoop/MapReduceCleaner.java
jar -cvf hadoop/mapreduce-cleaner.jar -C hadoop/target .

# Run (map-only job)
hadoop jar hadoop/mapreduce-cleaner.jar MapReduceCleaner /input/*.jsonl.gz /output/cleaned
```

Python Avro producer (Kafka broker required):
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r python/requirements.txt
python python/simple_avro_producer.py  # or python/avro_producer.py
```

The repository is organized so source code, batch SQL, scripts, diagrams, and example data are separated into dedicated folders. This keeps the root directory limited to the Maven build file and top-level project documentation.

## Useful scripts
- `scripts/test_avro_setup.sh` — sanity-checks Avro schema generation, Python deps, and Flink packaging.
- `scripts/restart_flink_job.sh` — rebuilds and submits the Flink job to YARN, recreating Kafka topics.
- `scripts/cleanup_flink.sh` — cancels running Flink job and drops result topics.
