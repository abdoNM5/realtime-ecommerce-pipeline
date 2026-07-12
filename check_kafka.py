from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    bootstrap_servers='localhost:9092',  # Try localhost instead of kafka:29092
    auto_offset_reset='earliest',
    consumer_timeout_ms=5000,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

topics = ["products_raw", "categories_raw", "users_raw", "orders_raw"]
consumer.subscribe(topics)

print("Checking Kafka topics...")
counts = {t: 0 for t in topics}

for msg in consumer:
    counts[msg.topic] += 1

for t, c in counts.items():
    print(f"Topic {t}: {c} messages available")

consumer.close()
