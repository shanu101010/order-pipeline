import json, random, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode(),
)

try:
    while True:
        order = {
            "order_id": str(uuid.uuid4()),
            "product": random.choice(["phone", "laptop", "headphones", "watch"]),
            "quantity": random.randint(1, 5),
            "price": round(random.uniform(10, 1000), 2),
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        # about 5% bad records, so the cleaning step has work to do
        if random.random() < 0.05:
            order["price"] = -1
        producer.send("orders", order)
        print(order)
        time.sleep(1)
except KeyboardInterrupt:
    producer.flush()
    print("Stopped")
