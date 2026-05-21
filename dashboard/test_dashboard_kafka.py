from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'revenue-metrics',

    bootstrap_servers=[
        'localhost:29092',
        'localhost:39092'
    ]
)

print("CONNECTED")

for msg in consumer:

    print(msg.value)