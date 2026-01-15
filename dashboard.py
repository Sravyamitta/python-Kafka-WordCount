from flask import Flask, jsonify, render_template
from kafka import KafkaConsumer
import json
from collections import Counter

app = Flask(__name__)

consumer = KafkaConsumer(
    "topic2",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="latest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

entity_counter = Counter()

@app.route("/")
def home():
    return render_template("index.html")

@app.route("/data")
def data():
    return jsonify({
        "entities": list(entity_counter.keys()),
        "counts": list(entity_counter.values())
    })

def consume_kafka():
    for msg in consumer:
        entity = msg.value["entity_name"]
        count = msg.value["count"]
        entity_counter[entity] += count

if __name__ == "__main__":
    from threading import Thread
    t = Thread(target=consume_kafka)
    t.daemon = True
    t.start()

    app.run(host="0.0.0.0", port=5050)
