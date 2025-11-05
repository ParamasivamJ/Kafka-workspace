import json
import psycopg2
from kafka import KafkaConsumer
import os
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

class LogProcessor:
    def __init__(self):
        self.setup_database()
        self.setup_kafka_consumer()
    
    def setup_database(self):
        """Initialize database connection"""
        try:
            self.conn = psycopg2.connect(
                host=os.getenv('DB_HOST', 'localhost'),
                database=os.getenv('DB_NAME', 'logdb'),
                user=os.getenv('DB_USER', 'admin'),
                password=os.getenv('DB_PASSWORD', 'password'),
                port=5432
            )
            self.cursor = self.conn.cursor()
            logging.info("Connected to database successfully")
        except Exception as e:
            logging.error(f"Database connection failed: {e}")
            raise
    
    def setup_kafka_consumer(self):
        """Initialize Kafka consumer with production settings"""
        try:
            self.consumer = KafkaConsumer(
                'web-logs',
                bootstrap_servers=[os.getenv('KAFKA_BROKER', 'localhost:9092')],
                group_id='log-processor-group',  # Consumer group for scaling
                auto_offset_reset='earliest',    # Start from beginning if no offset
                enable_auto_commit=True,         # Automatically commit offsets
                auto_commit_interval_ms=5000,    # Commit every 5 seconds
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                session_timeout_ms=30000,        # 30 seconds session timeout
                heartbeat_interval_ms=10000      # 10 seconds heartbeat
            )
            logging.info("Kafka consumer initialized successfully")
        except Exception as e:
            logging.error(f"Kafka consumer setup failed: {e}")
            raise
    
    def validate_log_data(self, log_data):
        """Validate log data structure"""
        required_fields = ['level', 'message', 'service']
        for field in required_fields:
            if field not in log_data:
                logging.warning(f"Missing required field: {field} in log data")
                return False
        return True
    
    def process_log(self, log_data):
        """Process and validate log data before saving to database"""
        if not self.validate_log_data(log_data):
            return False
            
        try:
            # Prepare data for database
            insert_query = """
            INSERT INTO application_logs 
            (log_level, message, service, user_id, action, ip_address, timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """
            
            self.cursor.execute(insert_query, (
                log_data.get('level'),
                log_data.get('message'),
                log_data.get('service'),
                log_data.get('user_id'),
                log_data.get('action'),
                log_data.get('ip_address'),
                log_data.get('timestamp')
            ))
            
            self.conn.commit()
            logging.info(f"Log processed: {log_data.get('message')}")
            return True
            
        except Exception as e:
            logging.error(f"Error processing log: {e}")
            self.conn.rollback()
            return False
    
    def start_consuming(self):
        """Start consuming messages from Kafka"""
        logging.info("Starting to consume logs from Kafka...")
        
        try:
            for message in self.consumer:
                logging.info(f"Received message from partition {message.partition}")
                
                # Process the log message
                success = self.process_log(message.value)
                
                if not success:
                    logging.error("Failed to process message, but continuing...")
                    
        except KeyboardInterrupt:
            logging.info("Shutting down consumer...")
        except Exception as e:
            logging.error(f"Error in consumer loop: {e}")
        finally:
            self.close_connections()
    
    def close_connections(self):
        """Clean up connections"""
        try:
            if hasattr(self, 'consumer'):
                self.consumer.close()
            if hasattr(self, 'cursor'):
                self.cursor.close()
            if hasattr(self, 'conn'):
                self.conn.close()
            logging.info("All connections closed successfully")
        except Exception as e:
            logging.error(f"Error closing connections: {e}")

if __name__ == "__main__":
    logging.info("Starting Log Processor...")
    processor = LogProcessor()
    processor.start_consuming()