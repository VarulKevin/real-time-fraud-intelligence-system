from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer

from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.typeinfo import Types

import json

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)

source = KafkaSource.builder() \
    .set_bootstrap_servers("broker-1:9092,broker-2:9092,broker-3:9092") \
    .set_topics("raw-orders") \
    .set_group_id("live-kpi-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# Parse JSON
parsed_stream = ds.map(
    lambda x: json.loads(x)
)

# ---------------- TOTAL ORDERS ----------------

orders_stream = parsed_stream.map(
    lambda x: ("Total Orders", 1),
    output_type=Types.TUPLE([Types.STRING(), Types.INT()])
)

orders_kpi = orders_stream \
    .key_by(lambda x: x[0]) \
    .reduce(lambda a, b: (a[0], a[1] + b[1]))

# ---------------- TOTAL REVENUE ----------------

revenue_stream = parsed_stream.map(
    lambda x: ("Total Revenue", x["total_amount"]),
    output_type=Types.TUPLE([Types.STRING(), Types.INT()])
)

revenue_kpi = revenue_stream \
    .key_by(lambda x: x[0]) \
    .reduce(lambda a, b: (a[0], a[1] + b[1]))

# ---------------- FAILED PAYMENTS ----------------

failed_stream = parsed_stream.filter(
    lambda x: x["status"] == "failed"
)

failed_kpi_stream = failed_stream.map(
    lambda x: ("Failed Payments", 1),
    output_type=Types.TUPLE([Types.STRING(), Types.INT()])
)

failed_kpi = failed_kpi_stream \
    .key_by(lambda x: x[0]) \
    .reduce(lambda a, b: (a[0], a[1] + b[1]))

# ---------------- HIGH VALUE ORDERS ----------------

high_value_stream = parsed_stream.filter(
    lambda x: x["total_amount"] > 8000
)

high_value_kpi_stream = high_value_stream.map(
    lambda x: ("High Value Orders", 1),
    output_type=Types.TUPLE([Types.STRING(), Types.INT()])
)

high_value_kpi = high_value_kpi_stream \
    .key_by(lambda x: x[0]) \
    .reduce(lambda a, b: (a[0], a[1] + b[1]))

# ---------------- PRINT RESULTS ----------------

orders_kpi.print()
revenue_kpi.print()
failed_kpi.print()
high_value_kpi.print()

env.execute("Live-KPI-Dashboard")
