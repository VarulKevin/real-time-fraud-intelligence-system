from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.datastream.functions import ProcessAllWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows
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
    .set_group_id("top3-products-group") \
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
            data["product"],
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
# GLOBAL WINDOW FUNCTION
# -----------------------------------

class TopProductsWindow(ProcessAllWindowFunction):

    def process(self, context, elements):

        product_counts = {}

        for element in elements:

            product = element[0]

            count = element[1]

            if product not in product_counts:

                product_counts[product] = 0

            product_counts[product] += count


        sorted_products = sorted(
            product_counts.items(),
            key=lambda x: x[1],
            reverse=True
        )


        result = "\n========================\n"
        result += "TOP 3 PRODUCTS\n"
        result += "========================\n\n"


        rank = 1

        for product, count in sorted_products[:3]:

            result += f"{rank}. {product} → {count} orders\n"

            rank += 1


        result += "\n========================\n"


        yield result


# -----------------------------------
# WINDOW RANKING
# -----------------------------------

top_products = parsed_stream \
    .window_all(
        TumblingProcessingTimeWindows.of(
            Time.seconds(30)
        )
    ) \
    .process(
        TopProductsWindow(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

top_products.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Top3-Products-Analytics")
