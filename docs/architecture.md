# Pipeline Architecture & System Design

This document details the architectural choices, schema designs, and operational mechanics behind the **Real-Time Clickstream Analytics Pipeline**.

---

## 1. Design Philosophy

To build a production-grade streaming pipeline, the architecture is decoupled into separate layers:
- **Decoupled Producer & Consumer:** The Python simulator writes to Kafka and doesn't know about Spark or Elasticsearch. This guarantees that if the downstream consumers crash, the front-end application/producer is unaffected.
- **Log-based Message Broker:** Apache Kafka acts as our commit log buffer. It retains records for a set period (e.g., 7 days), allowing multiple downstream apps (like a data lake archiver, real-time alert system, and our Spark aggregator) to consume from the same topic independently.
- **Micro-Batch Processing:** Apache Spark Structured Streaming was chosen for its high throughput, exact-once processing guarantees, and direct support for event-time processing and watermarking.
- **NoSQL Document Database:** Elasticsearch is used because aggregating time-series data at high speeds is computationally expensive for relational databases. Elasticsearch index templates allow dynamic mappings and scale horizontally for high-throughput writes.

---

## 2. In-Depth Component Specifications

### 2.1 Ingestion & Buffering: Apache Kafka
- **Topic:** `ecommerce_clickstream`
  - **Partitions:** 2 (allows parallel processing by up to 2 Spark executors).
  - **Replication Factor:** 1 (configured for local dev; would be 3 in production).
- **Topic:** `ecommerce_dlq`
  - **Partitions:** 1 (retains corrupt records for forensic debugging).

### 2.2 Processing: Spark Structured Streaming
- **Processing Time Trigger:** Spark reads from Kafka and processes microbatches every **5 seconds** for tumbling windows and **10 seconds** for sliding windows. This strikes a balance between low latency and resource consumption.
- **Watermarking:** 
  - Watermarks tell Spark how long to wait for late/delayed events.
  - Tumbling window uses a **30-second** watermark (handles event arrival delays of up to 30s).
  - Sliding window uses a **1-minute** watermark.
  - Data older than the watermark is discarded from memory state, keeping memory overhead constant and preventing OutOfMemory (OOM) errors.
- **State Store:** Spark maintains state in memory during processing. Checkpoints are written to a shared directory (`/opt/spark/checkpoints`) to save metadata and offsets.

### 2.3 Storage: Elasticsearch Indices
- **Index Lifecycle Management (ILM):** To manage storage costs, indices are structured by date (e.g. `clickstream-tumbling-{YYYY-MM-DD}`). An ILM policy rolls over indices to "warm" or "cold" storage as they age.
- **Idempotent Writes:** To prevent duplicate records if a batch is reprocessed, the bulk Elasticsearch writer generates deterministic document IDs:
  - For tumbling window: `[window_start]-[event_type]`
  - For sliding window: `[window_start]-[product_category]`
  If the same time window is written twice due to a recovery scenario, Elasticsearch updates the document instead of creating a duplicate.

---

## 3. Schema Definitions

### 3.1 Raw Stream Event Schema

| Field Name | Data Type | Nullable | Description | Example |
|------------|-----------|----------|-------------|---------|
| `event_id` | String (UUID) | No | Unique event identifier | `"c53641b7-99df-4158..."` |
| `user_id` | String | No | User identifier | `"user_8492"` |
| `session_id` | String | Yes | Session ID | `"sess_8f23ad84f"` |
| `event_type` | String | No | Interaction type | `"add_to_cart"` |
| `product_id` | String | Yes | Product catalog ID | `"prod_ele_482"` |
| `product_category` | String | Yes | Product category | `"electronics"` |
| `product_price` | Double | Yes | Price of the item | `199.99` |
| `page_url` | String | Yes | Event source URL | `"https://tokoonline.com..."` |
| `referrer` | String | Yes | Traffic referrer | `"google.com"` |
| `device_type` | String | Yes | Device classification | `"mobile"` |
| `geo_location` | String | Yes | Geographical location | `"Jakarta, ID"` |
| `timestamp` | Timestamp | No | Event creation time | `"2026-07-14T19:50:00.12Z"` |

### 3.2 Dead Letter Queue (DLQ) Schema

| Field Name | Data Type | Description |
|------------|-----------|-------------|
| `failed_at` | Timestamp | The exact time Spark attempted to process and failed the record. |
| `raw_event` | String (JSON) | The raw message read from the Kafka broker. |
| `error_reason` | String | The reason for failure (e.g., "Missing user_id", "Malformed JSON"). |

---

## 4. Latency Analysis & Optimization

To achieve **< 5 seconds** end-to-end latency:
1. **Disabled Security overhead (local dev):** Disabling Elasticsearch X-Pack HTTP basic auth and TLS limits encryption handshake overhead.
2. **Spark Parallelism:** Set `spark.sql.shuffle.partitions` to `2` to match the Kafka partition size. Setting it too high creates massive scheduling overhead for micro-tasks.
3. **HTTP Bulk Operations:** The Elasticsearch writer compiles documents into bulk operations rather than sending individual POST requests. This dramatically cuts TCP round-trip delays.
4. **Optimized Kafka Consumer Configs:** Spark utilizes consumer settings like `fetch.min.bytes = 1` and `heartbeat.interval.ms = 3000` to fetch data immediately.
