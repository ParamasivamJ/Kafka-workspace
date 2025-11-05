from kafka import KafkaProducer
import json

def main():
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print("👋 Chat Producer started! Type your messages (Ctrl+C to quit):")
    username = input("Enter your name: ")

    try:
        while True:
            msg = input("You: ")
            data = {"user": username, "message": msg}
            producer.send('chat-room', value=data)
            producer.flush()
    except KeyboardInterrupt:
        print("\n🚪 Exiting chat...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
