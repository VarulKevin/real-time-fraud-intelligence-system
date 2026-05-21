from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy

from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.common.time import Time

import json

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)

source = KafkaSource.builder() \
    .set_bootstrap_servers("broker-1:9092,broker-2:9092,broker-3:9092") \
    .set_topics("raw-orders") \
    .set_group_id("window-revenue-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# Convert JSON string to dictionary
parsed_stream = ds.map(lambda x: json.loads(x))

# Extract revenue
revenue_stream = parsed_stream.map(
    lambda x: (
        "revenue",
        x["total_amount"]
    )
)

# 1-minute tumbling window
window_stream = revenue_stream \
    .key_by(lambda x: x[0]) \
    .window(TumblingProcessingTimeWindows.of(Time.minutes(1))) \
    .reduce(
        lambda a, b: (
            a[0],
            a[1] + b[1]
        )
    )

# Format output
formatted_stream = window_stream.map(
    lambda x: f"1-Minute Revenue: {x[1]}"
)

formatted_stream.print()

env.execute("Window-Revenue-Analytics")
