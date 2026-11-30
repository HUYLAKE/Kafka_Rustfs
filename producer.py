import json
import random
import time
import uuid

try:
    from confluent_kafka import Producer as ConfluentProducer

    KAFKA_CLIENT = "confluent-kafka"
except ImportError:
    try:
        from kafka import KafkaProducer

        KAFKA_CLIENT = "kafka-python"
    except ImportError:
        print("Install one Kafka client library:")
        print("  python -m pip install confluent-kafka")
        print("  uv pip install confluent-kafka")
        print("Or use kafka-python:")
        print("  python -m pip install kafka-python")
        print("  uv pip install kafka-python")
        raise SystemExit(1)


BOOTSTRAP_SERVERS = "localhost:29092"
TOPIC = "ecommerce-orders"
DELAY_SECONDS = 2

PRODUCTS = [
    {"product_id": "P1001", "product_name": "Wireless Headphones", "price": 79.99},
    {"product_id": "P1002", "product_name": "Coffee Maker", "price": 49.50},
    {"product_id": "P1003", "product_name": "Running Shoes", "price": 89.00},
    {"product_id": "P1004", "product_name": "Desk Lamp", "price": 29.95},
    {"product_id": "P1005", "product_name": "Backpack", "price": 54.25},
]


def create_order():
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 4)
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"C{random.randint(1, 1000):04d}",
        "product_id": product["product_id"],
        "product_name": product["product_name"],
        "quantity": quantity,
        "total_amount": round(product["price"] * quantity, 2),
        "timestamp_ms": int(time.time() * 1000),
    }


def print_delivery(error, message):
    if error:
        print(f"Delivery failed: {error}")
    else:
        print(f"Order sent to {message.topic()} [{message.partition()}]: {message.value().decode('utf-8')}")


def main():
    if KAFKA_CLIENT == "confluent-kafka":
        producer = ConfluentProducer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    else:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

    print(f"Streaming orders to '{TOPIC}' at {BOOTSTRAP_SERVERS} using {KAFKA_CLIENT}. Press Ctrl+C to stop.")

    try:
        while True:
            order = create_order()

            if KAFKA_CLIENT == "confluent-kafka":
                producer.produce(
                    TOPIC,
                    key=order["order_id"],
                    value=json.dumps(order),
                    callback=print_delivery,
                )
                producer.poll(0)
            else:
                metadata = producer.send(
                    TOPIC,
                    key=order["order_id"],
                    value=order,
                ).get(timeout=10)
                print(
                    f"Order sent to {metadata.topic} [{metadata.partition}]: "
                    f"{json.dumps(order)}"
                )

            time.sleep(DELAY_SECONDS)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        if KAFKA_CLIENT == "confluent-kafka":
            remaining = producer.flush(10)
            if remaining:
                print(f"Warning: {remaining} message(s) were not delivered before shutdown.")
        else:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    main()
