from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.watermark_strategy import WatermarkStrategy

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(2)

source = KafkaSource.builder() \
    .set_bootstrap_servers(
        "broker-1:29092,"
        "broker-2:39092,"
        "broker-3:49092"
    ) \
    .set_topics("orders") \
    .set_group_id("flink-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

ds.print()

env.execute("Kafka-Flink-Streaming")