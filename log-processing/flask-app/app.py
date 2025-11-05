from flask import Flask, render_template, request, jsonify
import json
import time
from kafka import KafkaProducer
import os
import logging

app = Flask(__name__)

# Configure Kafka Producer
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC_NAME = 'web-logs'

# Initialize Kafka Producer with error handling
def create_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            retries=5,
            request_timeout_ms=30000
        )
        logging.info(f"Connected to Kafka at {KAFKA_BROKER}")
        return producer
    except Exception as e:
        logging.error(f"Failed to create Kafka producer: {e}")
        return None

producer = create_kafka_producer()

def send_log_to_kafka(log_data):
    """Send log data to Kafka topic with error handling"""
    if producer is None:
        logging.error("Kafka producer not available")
        return False
    
    try:
        # Add timestamp to log data
        log_data['timestamp'] = time.strftime('%Y-%m-%d %H:%M:%S')
        
        # Send to Kafka
        future = producer.send(TOPIC_NAME, value=log_data)
        
        # Wait for confirmation (for production reliability)
        result = future.get(timeout=10)
        logging.info(f"Log sent to Kafka: {log_data['message']}")
        return True
    except Exception as e:
        logging.error(f"Failed to send log to Kafka: {e}")
        return False

@app.route('/')
def index():
    # Log page visit
    log_data = {
        'level': 'INFO',
        'message': 'Home page visited',
        'service': 'flask-app',
        'user_agent': request.headers.get('User-Agent', 'Unknown'),
        'ip_address': request.remote_addr
    }
    send_log_to_kafka(log_data)
    
    return render_template('index.html')

@app.route('/api/action', methods=['POST'])
def handle_action():
    """Handle user actions and log them"""
    user_data = request.json
    
    # Create log entry
    log_data = {
        'level': 'INFO',
        'message': f"User action: {user_data.get('action', 'unknown')}",
        'service': 'flask-app',
        'user_id': user_data.get('user_id', 'anonymous'),
        'action': user_data.get('action'),
        'details': user_data.get('details', {}),
        'ip_address': request.remote_addr
    }
    
    # Send to Kafka
    success = send_log_to_kafka(log_data)
    
    return jsonify({
        'status': 'success' if success else 'error',
        'message': 'Action processed'
    })

@app.route('/api/error', methods=['POST'])
def simulate_error():
    """Simulate an error for testing"""
    error_data = request.json
    
    log_data = {
        'level': 'ERROR',
        'message': f"Simulated error: {error_data.get('error_message')}",
        'service': 'flask-app',
        'user_id': error_data.get('user_id', 'anonymous'),
        'stack_trace': error_data.get('stack_trace', 'No stack trace'),
        'ip_address': request.remote_addr
    }
    
    success = send_log_to_kafka(log_data)
    
    return jsonify({
        'status': 'success' if success else 'error',
        'message': 'Error logged'
    })

@app.route('/health')
def health_check():
    """Health check endpoint"""
    kafka_status = "connected" if producer else "disconnected"
    return jsonify({
        'status': 'healthy',
        'service': 'flask-app',
        'kafka': kafka_status
    })

@app.route('/log')
def test_log():
    """Simple test log endpoint"""
    log_data = {
        'level': 'INFO',
        'message': 'Test log endpoint hit',
        'service': 'flask-app',
        'ip_address': request.remote_addr
    }

    success = send_log_to_kafka(log_data)

    return jsonify({
        'status': 'sent' if success else 'failed',
        'data': log_data
    })


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    app.run(host='0.0.0.0', port=5000, debug=True)