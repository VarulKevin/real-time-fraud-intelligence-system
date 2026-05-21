from kafka import KafkaConsumer

import json
import csv
import os


# -----------------------------------
# KAFKA CONFIG
# -----------------------------------

BOOTSTRAP_SERVERS = [

    'localhost:29092',

    'localhost:39092'
]


TOPIC = 'fraud-predictions'


# -----------------------------------
# OUTPUT CSV
# -----------------------------------

BASE_DIR = os.path.dirname(
    os.path.abspath(__file__)
)


CSV_DIR = os.path.join(
    BASE_DIR,
    '..',
    'datasets',
    'predictions'
)


os.makedirs(
    CSV_DIR,
    exist_ok=True
)


CSV_FILE = os.path.join(
    CSV_DIR,
    'fraud_predictions.csv'
)


# -----------------------------------
# CREATE CONSUMER
# -----------------------------------

consumer = KafkaConsumer(

    TOPIC,

    bootstrap_servers=BOOTSTRAP_SERVERS,

    api_version=(3, 7, 0),

    auto_offset_reset='earliest',

    enable_auto_commit=True,

    value_deserializer=lambda x:
        json.loads(x.decode('utf-8'))
)


print(
    "Fraud Predictions Exporter Running..."
)


# -----------------------------------
# OPEN CSV
# -----------------------------------

csv_file = open(

    CSV_FILE,

    mode='a',

    newline='',

    encoding='utf-8'
)


writer = None


# -----------------------------------
# STREAM LOOP
# -----------------------------------

for message in consumer:

    data = message.value


    if writer is None:

        writer = csv.DictWriter(

            csv_file,

            fieldnames=data.keys()
        )


        if os.stat(CSV_FILE).st_size == 0:

            writer.writeheader()


    writer.writerow(data)

    csv_file.flush()


    print(
        "Exported Prediction:",
        data
    )