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
    .set_group_id("high-value-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# Convert JSON string to Python dictionary
parsed_stream = ds.map(lambda x: json.loads(x))

# Filter high-value orders
high_value_orders = parsed_stream.filter(
    lambda x: x["total_amount"] > 5000
)

# Print only high-value orders
high_value_orders.print()

env.execute("High-Value-Orders")
