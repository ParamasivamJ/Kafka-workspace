Write-Host "⏳ Waiting for Kafka to be ready..."

$maxRetries = 40
$retry = 0

while ($retry -lt $maxRetries) {
    try {
        docker exec kafka bash -c "echo > /dev/tcp/localhost/9092" | Out-Null
        Write-Host "✅ Kafka is ready!"
        exit 0
    }
    catch {
        Write-Host "Kafka not ready... retry $retry/$maxRetries"
        Start-Sleep -Seconds 2
        $retry++
    }
}

Write-Host "❌ Kafka did not become ready in time."
exit 1
