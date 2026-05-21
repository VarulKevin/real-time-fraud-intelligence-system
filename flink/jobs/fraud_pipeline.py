from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaSink
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer

from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.typeinfo import Types

import json

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)

# ---------------- SOURCE ----------------

source = KafkaSource.builder() \
    .set_bootstrap_servers("broker-1:9092,broker-2:9092,broker-3:9092") \
    .set_topics("raw-orders") \
    .set_group_id("fraud-pipeline-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

# ---------------- PARSE JSON ----------------

parsed_stream = ds.map(
    lambda x: json.loads(x)
)

# ---------------- DETECT FRAUD ----------------

fraud_stream = parsed_stream.filter(
    lambda x: x["total_amount"] > 8000
)

# ---------------- CONVERT BACK TO JSON STRING ----------------

json_stream = fraud_stream.map(
    lambda x: json.dumps(x),
    output_type=Types.STRING()
)

# ---------------- KAFKA SINK ----------------

sink = KafkaSink.builder() \
    .set_bootstrap_servers("broker-1:9092,broker-2:9092,broker-3:9092") \
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder()
        .set_topic("fraud-orders")
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    ) \
    .build()

# ---------------- WRITE TO KAFKA ----------------

json_stream.sink_to(sink)

# Optional console print
json_stream.print()

env.execute("Fraud-Pipeline")
