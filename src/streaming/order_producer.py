
# ============================================================
# FILE: order_producer.py
# PURPOSE: Generate sample e-commerce orders and send to Kafka
# ============================================================

import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

# 1. Connect Python to our local Kafka broker
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8")
)

# 2. Kafka topic name
TOPIC_NAME = "olist_orders"

print("Connected to Kafka. Generating orders...")

# 3. Generate and send 5 sample orders
for i in range(1, 6):

    order = {
        "order_id": f"STREAM_ORDER_{i:04d}",
        "customer_id": f"CUSTOMER_{random.randint(100, 999)}",
        "product_id": f"PRODUCT_{random.randint(1, 50)}",
        "order_amount": round(random.uniform(100, 2500), 2),
        "payment_type": random.choice(["credit_card", "UPI", "debit_card"]),
        "order_status": "created",
        "order_timestamp": datetime.now().astimezone().isoformat()
    }

    # 4. Send order event to Kafka
    producer.send(
        TOPIC_NAME,
        key=order["order_id"],
        value=order
    ).get(timeout=10)

    print("Order sent:", order)

    time.sleep(2)

# 5. Ensure all messages are delivered
producer.flush()
producer.close()

print("All 5 orders sent successfully!")
