# Real-Time and Big Data Analytics on Amazon Reviews

This repository contains a course final project on large-scale Amazon review analytics. The project combines batch data cleaning, stream processing, and category-level analysis to support both offline and real-time insights from review data.

## Project Overview

The goal of this project is to build an end-to-end review analytics pipeline that can:

- clean raw Amazon review records before downstream use
- stream review events through Kafka for real-time processing
- compute category-level review counts and average ratings in Apache Flink
- detect unusual behavior such as review surges or rating drops
- support batch analysis through Hive queries and project documentation

The project is organized around three major components:

- `MapReduceCleaner` for batch data cleaning and enrichment
- `JsonReviewConsumer` for Flink-based real-time aggregation and anomaly detection
- Python Avro producers for feeding review events into Kafka

## Architecture

The pipeline follows this high-level flow:

1. Raw review data is cleaned with Hadoop MapReduce.
2. Cleaned review records are serialized with Avro and produced to Kafka.
3. Apache Flink consumes the stream and computes:
   - per-category review counts
   - per-category average ratings
   - anomaly warnings based on historical trends
4. Results are written back to Kafka topics for downstream dashboards or analysis.
5. Hive is used for category-level batch exploration on cleaned data.

## Repository Structure

- `src/main/java/JsonReviewConsumer.java`: Flink streaming job
- `src/main/resources/reviews.avsc`: Avro schema shared by producers and consumer
- `hadoop/MapReduceCleaner.java`: Hadoop map-only cleaner for raw review data
- `hive/Cat_level_analysis.hql`: Hive query for category-level review analysis
- `python/`: Python producers, Kafka topic checker, and requirements
- `scripts/`: helper scripts for setup, restart, cleanup, and validation
- `data/sample.jsonl`: sample input data for local producer testing
- `diagrams/`: Mermaid diagrams for data flow, processing flow, class structure, and anomaly detection
- `docs/`: project report and PDF deliverables
- `pom.xml`: Maven build configuration for the Flink job

## Core Outputs

The streaming job publishes results to Kafka topics:

- `reviews_cnt`: review count aggregation by category
- `reviews_rate`: average rating aggregation by category
- `reviews_warning`: anomaly alerts for abnormal review patterns

## Build and Run

Flink job:

```bash
mvn clean package -DskipTests
flink run -c JsonReviewConsumer target/json-consumer-uber.jar <input-topic> <count-window-hours> <avg-window-hours>
```

MapReduce cleaner:

```bash
mkdir -p hadoop/target
javac -classpath "$(hadoop classpath)" -d hadoop/target hadoop/MapReduceCleaner.java
jar -cvf hadoop/mapreduce-cleaner.jar -C hadoop/target .
hadoop jar hadoop/mapreduce-cleaner.jar MapReduceCleaner /input/*.jsonl.gz /output/cleaned
```

Python Avro producer:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r python/requirements.txt
python python/simple_avro_producer.py
```

## Useful Scripts

- `scripts/test_avro_setup.sh`: validates schema generation, Python dependencies, and Flink packaging
- `scripts/restart_flink_job.sh`: rebuilds and redeploys the Flink job on YARN
- `scripts/cleanup_flink.sh`: cancels the running Flink job and removes output topics

## Notes

- The repository is organized by function so code, scripts, SQL, docs, diagrams, and sample data are separated cleanly.
- `data/sample.jsonl` is included for local testing, while large production datasets are intentionally excluded from version control.
- The full report is available in `docs/FLINK_PROJECT_REPORT.md` and `docs/RBDA Final Project.pdf`.
