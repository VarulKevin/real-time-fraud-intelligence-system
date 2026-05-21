from kafka import KafkaProducer

print("Creating producer...")

producer = KafkaProducer(
    bootstrap_servers="broker-1:9092",
    api_version=(3,7,0)
)

