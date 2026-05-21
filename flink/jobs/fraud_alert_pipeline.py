from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema
)

from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy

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
    .set_group_id("fraud-alert-pipeline-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()


stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)


# -----------------------------------
# FRAUD FILTER
# -----------------------------------

def fraud_filter(order):

    try:

        data = json.loads(order)

        total_amount = float(
            data["total_amount"]
        )

        quantity = int(
            data["quantity"]
        )

        status = data["status"]


        # -----------------------------
        # FRAUD CONDITIONS
        # -----------------------------

        if (
            total_amount > 4000
            or quantity >= 4
            or status == "failed"
        ):

            return True

        return False

    except:

        return False


fraud_stream = stream.filter(
    fraud_filter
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
        .set_topic("fraud-alerts")
        .set_value_serialization_schema(
            SimpleStringSchema()
        )
        .build()
    ) \
    .build()


# -----------------------------------
# WRITE TO KAFKA
# -----------------------------------

fraud_stream.sink_to(sink)


# -----------------------------------
# DEBUG PRINT
# -----------------------------------

fraud_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Fraud-Alert-Pipeline")
