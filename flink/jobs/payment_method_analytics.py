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
    .set_group_id("payment-method-group") \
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
            data["payment_method"],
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

class PaymentAnalyticsWindow(ProcessWindowFunction):

    def process(self, key, context, elements):

        total_orders = 0

        for element in elements:

            total_orders += element[1]

        result = f"""
Payment Method: {key}

Orders: {total_orders}
"""

        yield result


# -----------------------------------
# PAYMENT ANALYTICS
# -----------------------------------

payment_analytics = parsed_stream \
    .key_by(lambda x: x[0]) \
    .window(
        TumblingProcessingTimeWindows.of(
            Time.seconds(30)
        )
    ) \
    .process(
        PaymentAnalyticsWindow(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

payment_analytics.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Payment-Method-Analytics")
