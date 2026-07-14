#!/bin/bash

# Ensure script stops on errors
set -e

echo "=========================================================="
echo "🚀 E-Commerce Clickstream Analytics Pipeline Demo Starter"
echo "=========================================================="

# Step 1: Start Docker containers
echo -e "\n📦 1. Starting all Docker services..."
docker-compose up -d

echo -e "\n⏳ Waiting for services to initialize..."
sleep 15

# Step 2: Setup Elasticsearch Index Templates
echo -e "\n🔍 2. Setting up Elasticsearch Index Templates..."
if command -v python3 &>/dev/null; then
    python3 elasticsearch/setup_indices.py
elif command -v python &>/dev/null; then
    python elasticsearch/setup_indices.py
else
    echo "⚠️ Python is not installed. Trying to initialize index templates using curl..."
    curl -X PUT "http://localhost:9200/_index_template/clickstream-tumbling" \
         -H 'Content-Type: application/json' -d @elasticsearch/index_templates.json
fi

# Step 3: Setup Python Environment and Start Producer
echo -e "\n🐍 3. Setting up Python environment..."
if [ -d "venv" ]; then
    echo "Using existing virtual environment (venv)..."
    source venv/Scripts/activate || source venv/bin/activate
else
    echo "Creating python virtual environment..."
    python -m venv venv
    source venv/Scripts/activate || source venv/bin/activate
    pip install --upgrade pip
    pip install -r producer/requirements.txt
fi

echo -e "\n📡 4. Starting Clickstream Producer (in background)..."
python producer/clickstream_producer.py --rate 25 &
PRODUCER_PID=$!
echo "Producer running with PID: $PRODUCER_PID"

# Step 4: Run Spark Job
echo -e "\n⚡ 5. Submitting Spark Streaming ETL Job..."
echo "Press Ctrl+C to stop the Spark job and shut down the pipeline."
echo "--------------------------------------------------------"

# Trap exit to kill producer and docker-compose down
cleanup() {
    echo -e "\n🧹 Cleaning up processes..."
    kill $PRODUCER_PID 2>/dev/null || true
    echo "Stopping Docker containers..."
    docker-compose down
    echo "Demo completed."
}
trap cleanup EXIT

docker exec -it clickstream-spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark/apps/streaming_etl.py
