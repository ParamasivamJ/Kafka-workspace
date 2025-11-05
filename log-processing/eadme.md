# Real-time Log Processing with Kafka

Production-ready pipeline for real-time log processing using Flask, Kafka, PostgreSQL, and Docker.

## Architecture
```
Flask App → Kafka → Consumer → PostgreSQL
```

## Quick Start
```bash
docker-compose up -d
./scripts/setup.ps1
```

Access: http://localhost:5000

## Components
- **Flask App**: Generates logs on port 5000
- **Kafka**: Message broker on ports 9092/29092
- **Consumer**: Processes logs to PostgreSQL
- **PostgreSQL**: Stores logs on port 5432

## API Endpoints
- `GET /` - Web UI
- `POST /api/action` - Log user actions
- `POST /api/error` - Log errors
- `GET /health` - Health check

## Log Format
```json
{
  "level": "INFO",
  "message": "User action",
  "service": "flask-app",
  "user_id": "user_123",
  "timestamp": "2025-11-05 10:30:00"
}
```

## Monitoring
```bash
# Check topics
docker exec kafka kafka-topics --list --bootstrap-server kafka:29092

# View logs
docker exec postgres psql -U admin -d logdb -c "SELECT * FROM application_logs;"
```

## Production Features
- Retry logic & error handling
- Dead letter queue support
- Scalable consumer groups
- Health monitoring
- Persistent storage

Cleanup: `docker-compose down -v`