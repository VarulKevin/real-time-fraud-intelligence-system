from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy

import json

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)

source = KafkaSource.builder() \
    .set_bootstrap_servers("broker-1:9092") \
    .set_topics("raw-orders") \
    .set_group_id("city-revenue-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# Convert JSON string into dictionary
parsed_stream = ds.map(lambda x: json.loads(x))

# Create:
# (city, revenue)

city_stream = parsed_stream.map(
    lambda x: (
        x["city"],
        x["total_amount"]
    )
)

# Aggregate revenue by city
city_revenue_stream = city_stream.key_by(lambda x: x[0]) \
    .reduce(
        lambda a, b: (
            a[0],
            a[1] + b[1]
        )
    )

# Format output
formatted_stream = city_revenue_stream.map(
    lambda x: f"City: {x[0]} | Revenue: {x[1]}"
)

formatted_stream.print()

env.execute("City-Revenue-Analytics")
