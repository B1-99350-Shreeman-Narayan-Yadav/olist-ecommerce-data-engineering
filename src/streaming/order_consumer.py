
"""
PROJECT: E-Commerce Data Engineering Pipeline
STAGE: Kafka Consumer to AWS S3 Streaming Layer

1. Read orders from Kafka.
2. Collect 5 orders.
3. Save them as one JSONL file in AWS S3.
"""

import json
import boto3
import uuid

from datetime import datetime, timezone
from kafka import KafkaConsumer

# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

AWS_PROFILE = "shreeman"
AWS_REGION = "ap-south-1"

BUCKET_NAME = "olist-ecommerce-data-lake-project"

S3_PREFIX = "ecommerce-data-engineering/streaming/orders"

TOPIC_NAME = "olist_orders"
BATCH_SIZE = 5


# --------------------------------------------------
# 2. CONNECT TO AWS S3
# --------------------------------------------------

session = boto3.Session(
    profile_name=AWS_PROFILE,
    region_name=AWS_REGION
)

s3 = session.client("s3")

print("AWS S3 connection ready.")


# --------------------------------------------------
# 3. CONNECT TO KAFKA
# --------------------------------------------------

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="olist_order_consumer",
    value_deserializer=lambda data: json.loads(data.decode("utf-8"))
)

print("Kafka Consumer connected.")
print("Waiting for new orders...")


# --------------------------------------------------
# 4. COLLECT ORDERS AND UPLOAD TO S3
# --------------------------------------------------

order_batch = []


def upload_to_s3(orders):

    # Convert each order into one JSON line.
    jsonl_data = "\n".join(
        json.dumps(order) for order in orders
    )

    # Create a unique S3 file name.
    file_name = (
        datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        + "_"
        + uuid.uuid4().hex[:8]
        + ".jsonl"
    )

    s3_key = f"{S3_PREFIX}/{file_name}"

    # Upload the JSONL data to S3.
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=jsonl_data.encode("utf-8"),
        ContentType="application/x-ndjson"
    )

    print(f"Uploaded {len(orders)} orders to S3:")
    print(f"s3://{BUCKET_NAME}/{s3_key}")


# --------------------------------------------------
# 5. PROCESS KAFKA MESSAGES
# --------------------------------------------------

try:

    for message in consumer:

        order = message.value

        order_batch.append(order)

        print("Order received:", order["order_id"])

        # Upload when 5 orders are collected.
        if len(order_batch) >= BATCH_SIZE:

            upload_to_s3(order_batch)

            # Commit Kafka offsets only after successful upload.
            consumer.commit()

            order_batch.clear()


except KeyboardInterrupt:

    print("\nConsumer stopping...")

    # Upload remaining orders before stopping.
    if order_batch:

        upload_to_s3(order_batch)
        consumer.commit()

        print("Remaining orders uploaded.")


finally:

    consumer.close()

    print("Kafka Consumer closed.")

