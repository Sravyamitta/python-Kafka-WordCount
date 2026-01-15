from kafka import KafkaProducer
import time
import json

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🔥 Sending test messages to Kafka topic 'wordcount'...")

messages = [
    "hello world",
    "kafka streaming is fun",
    "hello kafka",
    "big data real time processing",
    "stream processing with python"
]

while True:
    for msg in messages:
        producer.send('wordcount', {"text": msg})
        print("➡️ Sent:", msg)
        time.sleep(1)
