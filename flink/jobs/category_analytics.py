from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema
)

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
    .set_group_id("category-analytics-group") \
    .set_value_only_deserializer(
        SimpleStringSchema()
    ) \
    .build()


stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)


# -----------------------------------
# PARSE CATEGORY DATA
# -----------------------------------

def parse_order(order):

    try:

        data = json.loads(order)

        return (
            data["category"],
            float(data["total_amount"]),
            int(data["quantity"])
        )

    except:

        return ("unknown", 0.0, 0)


parsed_stream = stream.map(
    parse_order,
    output_type=Types.TUPLE([
        Types.STRING(),
        Types.FLOAT(),
        Types.INT()
    ])
)


# -----------------------------------
# WINDOW FUNCTION
# -----------------------------------

class CategoryAnalyticsWindow(
    ProcessWindowFunction
):

    def process(
        self,
        key,
        context,
        elements
    ):

        total_orders = 0

        total_quantity = 0

        total_revenue = 0


        for element in elements:

            total_orders += 1

            total_quantity += element[2]

            total_revenue += element[1]


        avg_order_value = 0

        if total_orders > 0:

            avg_order_value = (
                total_revenue / total_orders
            )


        result = {

            "category": key,

            "total_orders": total_orders,

            "total_quantity": total_quantity,

            "total_revenue": round(
                total_revenue,
                2
            ),

            "avg_order_value": round(
                avg_order_value,
                2
            )
        }

        yield json.dumps(result)


# -----------------------------------
# WINDOW ANALYTICS
# -----------------------------------

category_metrics_stream = parsed_stream \
    .key_by(lambda x: x[0]) \
    .window(
        SlidingProcessingTimeWindows.of(
            Time.seconds(30),
            Time.seconds(10)
        )
    ) \
    .process(
        CategoryAnalyticsWindow(),
        output_type=Types.STRING()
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
        .set_topic("category-metrics")
        .set_value_serialization_schema(
            SimpleStringSchema()
        )
        .build()
    ) \
    .build()


# -----------------------------------
# WRITE TO KAFKA
# -----------------------------------

category_metrics_stream.sink_to(sink)


# -----------------------------------
# DEBUG PRINT
# -----------------------------------

category_metrics_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute(
    "Category-Analytics"
)
