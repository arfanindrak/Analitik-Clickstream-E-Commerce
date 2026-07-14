# Real-Time E-Commerce Clickstream Analytics Pipeline

A robust, end-to-end real-time streaming pipeline designed to ingest, process, store, and visualize e-commerce clickstream data. This project simulates live user events and implements real-time analytical calculations with a latency of under 5 seconds.

## Architecture

```mermaid
graph LR
    A["Python Producer\n(Faker Simulator)"] -->|JSON Clickstream| B["Apache Kafka\n(Ingestion/Buffer)"]
    B -->|Topic: ecommerce_clickstream| C["Spark Structured Streaming\n(Processing ETL)"]
    C -->|Valid Aggregates| D["Elasticsearch\n(Sink/Storage)"]
    C -->|Invalid JSON / Corrupt fields| E["Kafka Topic: ecommerce_dlq\n(Dead Letter Queue)"]
    E -->|Consumer ETL| F["Elasticsearch\n(DLQ Store)"]
    D -->|Real-time Query| G["Kibana\n(Visualization Dashboard)"]
    F -->|Real-time Monitor| G
    
    style A fill:#4CAF50,color:#fff
    style B fill:#FF9800,color:#fff
    style C fill:#2196F3,color:#fff
    style D fill:#9C27B0,color:#fff
    style E fill:#f44336,color:#fff
    style F fill:#E91E63,color:#fff
    style G fill:#00BCD4,color:#fff
```

## Features

1. **Windowing Aggregation:** 
   - **Tumbling Window:** Groups and rolls up metrics (event counts, unique users, average product prices) every 1 minute.
   - **Sliding Window:** Computes product category popularity, cart additions, and conversion funnels over a 5-minute window, sliding every 10 seconds.
2. **Data Schema Enforcement & DLQ:** Catches invalid schema fields and malformed JSON payloads. Valid data is processed directly; invalid records are routed to `ecommerce_dlq` topic and saved to a dedicated index for troubleshooting.
3. **Fault Tolerance (Checkpointing):** Utilizes Spark checkpointing to enable microbatch restart recovery. If the Spark container dies or is restarted, it resumes from its exact offset in Kafka without data loss.
4. **Low-Latency Processing:** Optimized microbatches write data to Elasticsearch bulk APIs, driving Kibana dashboard refreshes every 5 seconds.

---

## Quick Start Guide

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) with at least **8 GB RAM** allocated.
- [Python 3.8+](https://www.python.org/downloads/) installed locally.

### Step 1: Start the Infrastructure Stack
Spin up Zookeeper, Kafka, Spark (Master & Worker), Elasticsearch, and Kibana:
```bash
docker-compose up -d
```

Check container statuses and ensure all services are healthy:
```bash
docker-compose ps
```

### Step 2: Initialize Elasticsearch Index Templates
Setup Elasticsearch schemas, data types, and index patterns:
```bash
# Install environment helper
pip install python-dotenv

# Run the setup script
python elasticsearch/setup_indices.py
```

### Step 3: Run the Clickstream Producer
Install Python requirements for the producer:
```bash
pip install -r producer/requirements.txt
```

Start generating mock clickstream traffic (streams ~30 events/sec by default):
```bash
python producer/clickstream_producer.py
```

*To simulate high traffic / flash sale load, use the burst flag:*
```bash
python producer/clickstream_producer.py --burst
```

### Step 4: Submit Spark Streaming ETL Job
Run the Spark job inside the Spark master container:
```bash
docker exec -it clickstream-spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark/apps/streaming_etl.py
```

### Step 5: Visualize on Kibana
1. Open your browser and navigate to Kibana: `http://localhost:5601`
2. Go to **Stack Management** > **Saved Objects**.
3. Click **Import** and select the file `kibana/dashboards.ndjson`.
4. Go to **Dashboard** and open `[Dashboard] Real-Time Clickstream Analytics`.
5. Sit back and watch the charts refresh every 5 seconds!

---

## Verifying Pipeline Robustness

### 1. Fault Tolerance Demonstration
To verify Spark checkpointing and offset recovery:
1. Make sure Spark is running and writing events.
2. Force kill the worker container: `docker kill clickstream-spark-worker`
3. Notice that the producer continues sending data, accumulating events in Kafka.
4. Start the worker back up: `docker start clickstream-spark-worker`
5. Watch Spark pick up right where it left off, catching up on the queued messages with no data loss!

### 2. Testing Dead Letter Queue (DLQ)
Run the corrupt data injector script to verify schema enforcement:
```bash
python producer/data_quality_injector.py --count 100 --error-rate 0.4
```
This sends 100 events where ~40% are deliberately corrupted (malformed JSON, missing timestamps, null user IDs, string prices). Observe the **Dead Letter Queue Monitor** table in Kibana capture the exact parsing errors in real-time.
