from kafka import KafkaConsumer

import json


BOOTSTRAP_SERVERS = [
    'localhost:29092',
    'localhost:39092'
]


TOPICS = [
    'revenue-metrics',
    'city-revenue-metrics',
    'product-revenue-metrics',
    'category-metrics'
]


consumer = KafkaConsumer(
    *TOPICS,

    bootstrap_servers=BOOTSTRAP_SERVERS,

    auto_offset_reset='earliest',

    enable_auto_commit=False,

    value_deserializer=lambda x:
        json.loads(x.decode('utf-8'))
)


print("Dashboard backend running...")


for message in consumer:

    topic = message.topic

    data = message.value


    filename = f"{topic}.json"


    with open(filename, "w") as f:

        json.dump(data, f)


    print(f"Updated: {filename}")

    print(data)