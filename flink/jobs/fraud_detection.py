from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy

import json

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)

source = KafkaSource.builder() \
    .set_bootstrap_servers("broker-1:9092,broker-2:9092,broker-3:9092") \
    .set_topics("raw-orders") \
    .set_group_id("fraud-detection-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# Convert JSON string into Python dictionary
parsed_stream = ds.map(lambda x: json.loads(x))

# Detect suspicious orders
fraud_stream = parsed_stream.filter(
    lambda x: x["total_amount"] > 8000
)

# Format output
formatted_stream = fraud_stream.map(
    lambda x:
    f"""
🚨 FRAUD ALERT 🚨

Order ID: {x['order_id']}
Customer ID: {x['customer_id']}
Product: {x['product']}
City: {x['city']}
Amount: {x['total_amount']}
Payment: {x['payment_method']}
Status: {x['status']}
"""
)

formatted_stream.print()

env.execute("Fraud-Detection")
