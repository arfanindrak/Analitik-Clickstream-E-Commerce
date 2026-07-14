# PowerShell script to start clickstream demo on Windows

Write-Host "==========================================================" -ForegroundColor Green
Write-Host "E-Commerce Clickstream Analytics Pipeline Demo (Windows)" -ForegroundColor Green
Write-Host "==========================================================" -ForegroundColor Green

# Step 1: Start Docker Containers
Write-Host "1. Starting all Docker services..." -ForegroundColor Cyan
docker-compose up -d

Write-Host "Waiting for services to initialize (15 seconds)..." -ForegroundColor Yellow
Start-Sleep -Seconds 15

# Step 2: Setup Elasticsearch Index Templates
Write-Host "2. Setting up Elasticsearch Index Templates..." -ForegroundColor Cyan
python elasticsearch/setup_indices.py

# Step 3: Setup Python dependencies for producer
Write-Host "3. Installing dependencies for Producer..." -ForegroundColor Cyan
pip install -r producer/requirements.txt

# Step 4: Start Clickstream Producer in a new process/window
Write-Host "4. Launching Clickstream Producer in a separate window..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "python producer/clickstream_producer.py --rate 25"

# Step 5: Start Spark job in current window
Write-Host "5. Submitting Spark Streaming ETL Job..." -ForegroundColor Cyan
Write-Host "Running Spark Streaming... Press Ctrl+C to exit." -ForegroundColor Yellow
Write-Host "--------------------------------------------------------"

# Submit job
docker exec -it clickstream-spark-master spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
  /opt/spark/apps/streaming_etl.py
