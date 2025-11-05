Write-Host "🚀 Setting up Real-time Log Processing System..."

# Wait for Kafka to be ready
# Wait for Kafka
Write-Host "⏳ Checking Kafka readiness..."
./scripts/wait-for-kafka.ps1

# Create Kafka topic for logs
Write-Host "📝 Creating Kafka topic..."
docker exec -it kafka kafka-topics --create `
  --topic web-logs `
  --bootstrap-server localhost:9092 `
  --partitions 3 `
  --replication-factor 1

# Create DLQ topic
Write-Host "📝 Creating Dead Letter Queue topic..."
docker exec -it kafka kafka-topics --create `
  --topic web-logs-dlq `
  --bootstrap-server localhost:9092 `
  --partitions 1 `
  --replication-factor 1

# List topics
Write-Host "📋 Listing Kafka topics..."
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

Write-Host "✅ Setup complete!"
Write-Host ""
Write-Host "🌐 Access the services:"
Write-Host "   Flask App: http://localhost:5000"
Write-Host "   Health Check: http://localhost:5000/health"
Write-Host ""
Write-Host "📊 Monitoring commands:"
Write-Host "   Kafka messages:"
Write-Host "     docker exec -it kafka kafka-console-consumer --topic web-logs --bootstrap-server localhost:9092 --from-beginning"
Write-Host ""
Write-Host "   Database:"
Write-Host "     docker exec -it postgres psql -U admin -d logdb -c 'SELECT * FROM application_logs ORDER BY timestamp DESC LIMIT 5;'"
Write-Host ""
Write-Host "   Consumer group:"
Write-Host "     docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group log-processor-group --describe"
