#!/bin/bash

# Ensure script stops on errors
set -e

echo "=========================================================="
echo "⚡ Fault Tolerance & Checkpoint Recovery Demonstration"
echo "=========================================================="

echo -e "\n1. Checking pipeline status..."
if [ "$(docker ps -q -f name=clickstream-spark-worker)" ]; then
    echo "✅ Spark worker container is running."
else
    echo "❌ Error: clickstream-spark-worker is not running. Please start the demo first."
    exit 1
fi

echo -e "\n💥 2. Simulating sudden Worker node crash..."
echo "Running: docker kill clickstream-spark-worker"
docker kill clickstream-spark-worker

echo -e "\n⏳ 3. Waiting 15 seconds..."
echo "During this time, the Python producer is still sending events to Kafka."
echo "Since Kafka buffers the data, no clickstream event will be lost."
sleep 15

echo -e "\n🚀 4. Recovering Spark Worker node..."
echo "Running: docker start clickstream-spark-worker"
docker start clickstream-spark-worker

echo -e "\n✨ 5. Verification instructions:"
echo "--------------------------------------------------------"
echo "Spark will automatically reconnect to the Master, read the checkpoint offsets,"
echo "and fetch all events accumulated in Kafka during the crash."
echo ""
echo "Open Kibana (http://localhost:5601) and observe the dashboard charts."
echo "You will notice that all metrics catch up completely, with no gaps or missing data!"
echo "=========================================================="
