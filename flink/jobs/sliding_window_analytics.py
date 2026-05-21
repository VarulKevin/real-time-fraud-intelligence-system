from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.window import SlidingProcessingTimeWindows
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
    .set_group_id("sliding-window-group") \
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
            "global_revenue",
            float(data["total_amount"])
        )

    except Exception as e:

        print("Error:", e)

        return ("global_revenue", 0.0)


parsed_stream = stream.map(
    parse_order,
    output_type=Types.TUPLE([
        Types.STRING(),
        Types.FLOAT()
    ])
)


# -----------------------------------
# WINDOW FUNCTION
# -----------------------------------

class SlidingRevenueWindow(ProcessWindowFunction):

    def process(self, key, context, elements):

        total_revenue = 0
        total_orders = 0

        for element in elements:

            total_revenue += element[1]
            total_orders += 1


        result = f"""
========================
SLIDING WINDOW ANALYTICS
========================

Orders: {total_orders}

Revenue: {total_revenue}

Window Size: 30 sec
Slide: 10 sec

========================
"""

        yield result


# -----------------------------------
# SLIDING WINDOW ANALYTICS
# -----------------------------------

sliding_analytics = parsed_stream \
    .key_by(lambda x: x[0]) \
    .window(
        SlidingProcessingTimeWindows.of(
            Time.seconds(30),
            Time.seconds(10)
        )
    ) \
    .process(
        SlidingRevenueWindow(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

sliding_analytics.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Sliding-Window-Analytics")
