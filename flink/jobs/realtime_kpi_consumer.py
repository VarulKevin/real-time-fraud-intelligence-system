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
    .set_group_id("realtime-kpi-group") \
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

# Create:
# (key, total_orders, total_revenue)

metric_stream = parsed_stream.map(
    lambda x: (1, 1, x["total_amount"])
)

# Running aggregation
kpi_stream = metric_stream.key_by(lambda x: x[0]) \
    .reduce(
        lambda a, b: (
            1,
            a[1] + b[1],   # total orders
            a[2] + b[2]    # total revenue
        )
    )

# Format output nicely
formatted_stream = kpi_stream.map(
    lambda x: f"Total Orders: {x[1]} | Total Revenue: {x[2]}"
)

# Print KPIs
formatted_stream.print()

env.execute("Realtime-KPI-Consumer")
