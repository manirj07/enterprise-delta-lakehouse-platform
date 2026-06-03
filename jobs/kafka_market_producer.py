from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

symbols = ["AAPL", "MSFT", "GOOG"]

while True:

    event = {
        "symbol": random.choice(symbols),
        "price": round(random.uniform(100, 500), 2),
        "volume": random.randint(1000, 10000)
    }

    producer.send("market-data", event)

    print("Produced:", event)

    time.sleep(2)