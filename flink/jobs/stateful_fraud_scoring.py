from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.common.typeinfo import Types
from pyflink.datastream.state import ValueStateDescriptor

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
    .set_group_id("stateful-fraud-group") \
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

        return data

    except Exception as e:

        print("Error:", e)

        return {}


parsed_stream = stream.map(
    parse_order,
    output_type=Types.PICKLED_BYTE_ARRAY()
)


# -----------------------------------
# STATEFUL FRAUD FUNCTION
# -----------------------------------

class FraudScoringFunction(KeyedProcessFunction):

    def open(self, runtime_context):

        descriptor = ValueStateDescriptor(
            "fraud_score",
            Types.INT()
        )

        self.fraud_score_state = runtime_context.get_state(
            descriptor
        )


    def process_element(self, value, ctx):

        current_score = self.fraud_score_state.value()

        if current_score is None:

            current_score = 0


        fraud_increment = 0


        # -----------------------------
        # FRAUD RULES
        # -----------------------------

        total_amount = float(
            value.get("total_amount", 0)
        )

        quantity = int(
            value.get("quantity", 0)
        )

        status = value.get("status", "")


        if total_amount > 4000:

            fraud_increment += 3


        if status == "failed":

            fraud_increment += 2


        if quantity >= 4:

            fraud_increment += 1


        # -----------------------------
        # UPDATE STATE
        # -----------------------------

        updated_score = (
            current_score + fraud_increment
        )

        self.fraud_score_state.update(
            updated_score
        )


        # -----------------------------
        # FRAUD ALERT
        # -----------------------------

        if updated_score >= 5:

            result = f"""
========================
STATEFUL FRAUD ALERT
========================

Customer: {ctx.get_current_key()}

Fraud Score: {updated_score}

High Risk Customer Detected

========================
"""

            yield result


# -----------------------------------
# KEY BY CUSTOMER
# -----------------------------------

fraud_stream = parsed_stream \
    .key_by(
        lambda x: str(x.get("customer_id", "unknown"))
    ) \
    .process(
        FraudScoringFunction(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

fraud_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("Stateful-Fraud-Scoring")
