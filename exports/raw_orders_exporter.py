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


TOPIC = 'raw-orders'


# -----------------------------------
# DATASET DIRECTORY
# -----------------------------------

BASE_DIR = os.path.dirname(
    os.path.abspath(__file__)
)


DATASET_DIR = os.path.join(
    BASE_DIR,
    '..',
    'datasets',
    'raw'
)


os.makedirs(
    DATASET_DIR,
    exist_ok=True
)


CSV_FILE = os.path.join(
    DATASET_DIR,
    'raw_orders.csv'
)


# -----------------------------------
# CREATE CONSUMER
# -----------------------------------

consumer = KafkaConsumer(

    TOPIC,

    bootstrap_servers=BOOTSTRAP_SERVERS,

    api_version=(3, 7, 0),

    auto_offset_reset='latest',

    enable_auto_commit=True,

    value_deserializer=lambda x:
        json.loads(x.decode('utf-8'))
)


print(
    "Raw Orders CSV Exporter Running..."
)


print(
    f"Exporting to:\n{CSV_FILE}"
)


# -----------------------------------
# OPEN CSV FILE
# -----------------------------------

csv_file = open(

    CSV_FILE,

    mode='a',

    newline='',

    encoding='utf-8'
)


writer = None


# -----------------------------------
# STREAM EXPORT LOOP
# -----------------------------------

for message in consumer:

    data = message.value


    # -------------------------------
    # CREATE WRITER
    # -------------------------------

    if writer is None:

        writer = csv.DictWriter(

            csv_file,

            fieldnames=data.keys()
        )


        # ---------------------------
        # WRITE HEADER IF FILE EMPTY
        # ---------------------------

        if os.stat(CSV_FILE).st_size == 0:

            writer.writeheader()


    # -------------------------------
    # WRITE ROW
    # -------------------------------

    writer.writerow(data)


    # -------------------------------
    # FORCE SAVE
    # -------------------------------

    csv_file.flush()


    print(
        "Exported:",
        data
    )