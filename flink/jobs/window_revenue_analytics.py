from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.common.time import Time
from pyflink.datastream.functions import ProcessWindowFunction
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
    .set_group_id("window-revenue-group") \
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
            "global",
            float(data["total_amount"])
        )

    except Exception as e:

        print("Error:", e)

        return ("global", 0.0)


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

class RevenueWindowFunction(ProcessWindowFunction):

    def process(self, key, context, elements):

        total_orders = 0
        total_revenue = 0

        for element in elements:

            total_orders += 1

            total_revenue += element[1]

        avg_order = (
            total_revenue / total_orders
            if total_orders > 0 else 0
        )

        result = f"""

========================
30 SECOND KPI WINDOW
========================

Orders: {total_orders}

Revenue: {total_revenue}

Average Order Value: {avg_order:.2f}

========================
"""

        yield result


# -----------------------------------
# WINDOW ANALYTICS
# -----------------------------------

window_stream = parsed_stream \
    .key_by(lambda x: x[0]) \
    .window(
        TumblingProcessingTimeWindows.of(
            Time.seconds(30)
        )
    ) \
    .process(
        RevenueWindowFunction(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

window_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Window-Revenue-Analytics")
