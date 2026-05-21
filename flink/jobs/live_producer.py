from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

print("Starting Real-Time E-Commerce Producer...")

producer = KafkaProducer(
    bootstrap_servers=[
        'broker-1:9092',
        'broker-2:9092',
        'broker-3:9092'
    ],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = [
    "Laptop",
    "Phone",
    "Tablet",
    "Monitor",
    "Keyboard",
    "Mouse",
    "Headphones",
    "Camera"
]

categories = [
    "Electronics",
    "Accessories",
    "Gaming",
    "Office"
]

cities = [
    "Dublin",
    "London",
    "Berlin",
    "Paris",
    "New York",
    "Toronto"
]

payment_methods = [
    "Credit Card",
    "UPI",
    "PayPal",
    "Debit Card"
]

statuses = [
    "paid",
    "pending",
    "failed"
]

order_id = 1000

while True:

    quantity = random.randint(1, 5)
    price = random.randint(100, 2500)

    event = {
        "order_id": order_id,
        "customer_id": random.choice([11111, 22222, 33333]),
        "product": random.choice(products),
        "category": random.choice(categories),
        "city": random.choice(cities),
        "quantity": quantity,
        "price": price,
        "total_amount": quantity * price,
        "payment_method": random.choice(payment_methods),
        "status": random.choice(statuses),
        "timestamp": datetime.utcnow().isoformat()
    }

    try:
        producer.send("raw-orders", value=event)
        producer.flush()

        print(f"Produced: {event}")

    except Exception as e:
        print(f"Error sending message: {e}")

    order_id += 1

    time.sleep(2)
