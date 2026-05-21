from kafka import KafkaConsumer

import mysql.connector

import json

import uuid


# -----------------------------------
# MYSQL CONFIG
# -----------------------------------

MYSQL_CONFIG = {

    'host': 'localhost',

    'user': 'root',

    'password': 'TakeshiSendo7@',

    'database': 'ecommerce_fraud_db'
}


# -----------------------------------
# CONNECT MYSQL
# -----------------------------------

connection = mysql.connector.connect(

    **MYSQL_CONFIG
)


cursor = connection.cursor()


print(
    "Connected To MySQL!"
)


# -----------------------------------
# KAFKA CONFIG
# -----------------------------------

BOOTSTRAP_SERVERS = [

    'localhost:29092',

    'localhost:39092'
]


TOPIC = 'fraud-predictions'


GROUP_ID = f"mysql-exporter-{uuid.uuid4()}"


# -----------------------------------
# CREATE KAFKA CONSUMER
# -----------------------------------

consumer = KafkaConsumer(

    TOPIC,

    bootstrap_servers=BOOTSTRAP_SERVERS,

    api_version=(3, 7, 0),

    group_id=GROUP_ID,

    auto_offset_reset='latest',

    enable_auto_commit=True,

    value_deserializer=lambda x:
        json.loads(x.decode('utf-8'))
)


print(
    "MySQL Exporter Running..."
)


# -----------------------------------
# INSERT QUERY
# -----------------------------------

insert_query = """

INSERT INTO fraud_predictions (

    order_id,

    customer_id,

    product,

    category,

    city,

    quantity,

    price,

    total_amount,

    payment_method,

    status,

    fraud_prediction,

    fraud_probability,

    risk_level,

    timestamp

)

VALUES (

    %s, %s, %s, %s, %s,

    %s, %s, %s, %s, %s,

    %s, %s, %s, %s
)
"""


# -----------------------------------
# STREAM LOOP
# -----------------------------------

for message in consumer:

    data = message.value


    try:

        values = (

            data['order_id'],

            data['customer_id'],

            data['product'],

            data['category'],

            data['city'],

            data['quantity'],

            data['price'],

            data['total_amount'],

            data['payment_method'],

            data['status'],

            data['fraud_prediction'],

            data['fraud_probability'],

            data['risk_level'],

            data['timestamp']
        )


        cursor.execute(

            insert_query,

            values
        )


        connection.commit()


        print(
            "Inserted Into MySQL:",
            data['order_id']
        )


    except Exception as e:

        print(
            "MySQL Insert Error:",
            e
        )