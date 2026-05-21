from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.common.time import Time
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
    .set_group_id("velocity-analytics-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()


stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)


# -----------------------------------
# PARSE JSON
# -----------------------------------

def parse_order(order):

    try:

        data = json.loads(order)

        return (
            str(data["customer_id"]),
            1
        )

    except Exception as e:

        print("Error:", e)

        return ("unknown", 0)


parsed_stream = stream.map(
    parse_order,
    output_type=Types.TUPLE([
        Types.STRING(),
        Types.INT()
    ])
)


# -----------------------------------
# WINDOW FUNCTION
# -----------------------------------

class VelocityWindow(ProcessWindowFunction):

    def process(self, key, context, elements):

        total_orders = 0

        for element in elements:

            total_orders += element[1]

        if total_orders > 5:

            result = f"""
========================
HIGH VELOCITY ALERT
========================

Customer: {key}

Orders in Window: {total_orders}

Possible Suspicious Activity

========================
"""

            yield result


# -----------------------------------
# VELOCITY ANALYTICS
# -----------------------------------

velocity_stream = parsed_stream \
    .key_by(lambda x: x[0]) \
    .window(
        TumblingProcessingTimeWindows.of(
            Time.seconds(30)
        )
    ) \
    .process(
        VelocityWindow(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

velocity_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Velocity-Analytics")
