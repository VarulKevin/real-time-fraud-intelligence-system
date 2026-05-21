from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema
)

from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.typeinfo import Types

import json


# -----------------------------------
# ENVIRONMENT
# -----------------------------------

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)


# -----------------------------------
# KAFKA SOURCE
# -----------------------------------

source = KafkaSource.builder() \
    .set_bootstrap_servers(
        "broker-1:9092,broker-2:9092,broker-3:9092"
    ) \
    .set_topics("raw-orders") \
    .set_group_id("high-value-sink-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()


stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)


# -----------------------------------
# FILTER HIGH VALUE ORDERS
# -----------------------------------

def high_value_filter(order):

    try:

        data = json.loads(order)

        if float(data["total_amount"]) > 4000:

            return True

        return False

    except:

        return False


high_value_stream = stream.filter(
    high_value_filter
)


# -----------------------------------
# KAFKA SINK
# -----------------------------------

sink = KafkaSink.builder() \
    .set_bootstrap_servers(
        "broker-1:9092,broker-2:9092,broker-3:9092"
    ) \
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder()
        .set_topic("high-value-orders")
        .set_value_serialization_schema(
            SimpleStringSchema()
        )
        .build()
    ) \
    .build()


# -----------------------------------
# WRITE TO KAFKA
# -----------------------------------

high_value_stream.sink_to(sink)


# -----------------------------------
# DEBUG PRINT
# -----------------------------------

high_value_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("High-Value-Sink-Pipeline")
