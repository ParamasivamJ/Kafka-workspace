from kafka import KafkaConsumer
import json

def main():
    consumer = KafkaConsumer(
        'chat-room',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='chat-group',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

    print("👂 Chat Consumer started. Listening for messages...\n")
    try:
        for msg in consumer:
            data = msg.value
            print(f"[{data['user']}] {data['message']}")
    except KeyboardInterrupt:
        print("\n👋 Exiting listener...")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
