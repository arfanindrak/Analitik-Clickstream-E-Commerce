# PowerShell script to demonstrate fault tolerance on Windows

Write-Host "==========================================================" -ForegroundColor Green
Write-Host "Fault Tolerance and Checkpoint Recovery Demo (Windows)" -ForegroundColor Green
Write-Host "==========================================================" -ForegroundColor Green

Write-Host "1. Checking pipeline status..." -ForegroundColor Cyan
$workerId = docker ps -q -f name=clickstream-spark-worker
if ($workerId) {
    Write-Host "Spark worker container is running." -ForegroundColor Green
} else {
    Write-Host "Error: clickstream-spark-worker is not running. Please start the demo first." -ForegroundColor Red
    Exit
}

Write-Host "2. Simulating sudden Worker node crash..." -ForegroundColor Cyan
Write-Host "Running: docker kill clickstream-spark-worker" -ForegroundColor Yellow
docker kill clickstream-spark-worker

Write-Host "3. Waiting 15 seconds..." -ForegroundColor Cyan
Write-Host "During this time, the Python producer is still sending events to Kafka." -ForegroundColor Yellow
Write-Host "Since Kafka buffers the data, no clickstream event will be lost." -ForegroundColor Yellow
Start-Sleep -Seconds 15

Write-Host "4. Recovering Spark Worker node..." -ForegroundColor Cyan
Write-Host "Running: docker start clickstream-spark-worker" -ForegroundColor Yellow
docker start clickstream-spark-worker

Write-Host "5. Verification instructions:" -ForegroundColor Green
Write-Host "--------------------------------------------------------" -ForegroundColor White
Write-Host "Spark will automatically reconnect to the Master, read the checkpoint offsets," -ForegroundColor White
Write-Host "and fetch all events accumulated in Kafka during the crash." -ForegroundColor White
Write-Host "" -ForegroundColor White
Write-Host "Open Kibana (http://localhost:5601) and observe the dashboard charts." -ForegroundColor White
Write-Host "You will notice that all metrics catch up completely, with no gaps or missing data!" -ForegroundColor White
Write-Host "==========================================================" -ForegroundColor Green
