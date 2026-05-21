from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.common.typeinfo import Types

import json
import time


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
    .set_group_id("cep-fraud-group") \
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

        return json.loads(order)

    except Exception as e:

        print("Error:", e)

        return {}


parsed_stream = stream.map(
    parse_order,
    output_type=Types.PICKLED_BYTE_ARRAY()
)


# -----------------------------------
# CEP FRAUD DETECTOR
# -----------------------------------

class CEPFraudDetector(KeyedProcessFunction):

    def open(self, runtime_context):

        descriptor = ValueStateDescriptor(
            "failed_payment_state",
            Types.BOOLEAN()
        )

        self.failed_payment_state = runtime_context.get_state(
            descriptor
        )


    def process_element(self, value, ctx):

        status = value.get("status", "")

        total_amount = float(
            value.get("total_amount", 0)
        )


        # -----------------------------
        # STEP 1
        # FAILED PAYMENT DETECTED
        # -----------------------------

        if status == "failed":

            self.failed_payment_state.update(True)

            print(
                f"Failed payment detected for customer "
                f"{ctx.get_current_key()}"
            )


        # -----------------------------
        # STEP 2
        # EXPENSIVE ORDER AFTER FAILURE
        # -----------------------------

        failed_before = self.failed_payment_state.value()


        if failed_before and total_amount > 4000:

            result = f"""
========================
CEP FRAUD ALERT
========================

Customer: {ctx.get_current_key()}

Failed payment followed by
high-value transaction

Amount: {total_amount}

========================
"""

            yield result

            # reset state after alert
            self.failed_payment_state.clear()


# -----------------------------------
# KEY BY CUSTOMER
# -----------------------------------

fraud_stream = parsed_stream \
    .key_by(
        lambda x: str(x.get("customer_id", "unknown"))
    ) \
    .process(
        CEPFraudDetector(),
        output_type=Types.STRING()
    )


# -----------------------------------
# PRINT RESULTS
# -----------------------------------

fraud_stream.print()


# -----------------------------------
# EXECUTE
# -----------------------------------

env.execute("CEP-Fraud-Detection")
