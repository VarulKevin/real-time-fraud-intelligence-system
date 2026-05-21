from kafka import KafkaConsumer
from kafka import KafkaProducer
import traceback
import pandas as pd

import json
import os
import joblib


# -----------------------------------
# LOAD TRAINED MODEL
# -----------------------------------

BASE_DIR = os.path.dirname(
    os.path.abspath(__file__)
)


MODEL_PATH = os.path.join(
    BASE_DIR,
    'models',
    'fraud_model.pkl'
)


model = joblib.load(
    MODEL_PATH
)


print(
    "Fraud Detection Model Loaded!"
)


# -----------------------------------
# KAFKA CONFIG
# -----------------------------------

BOOTSTRAP_SERVERS = [

    'localhost:29092',

    'localhost:39092'
]


INPUT_TOPIC = 'raw-orders'

OUTPUT_TOPIC = 'fraud-predictions'


# -----------------------------------
# CREATE CONSUMER
# -----------------------------------

consumer = KafkaConsumer(

    INPUT_TOPIC,

    bootstrap_servers=BOOTSTRAP_SERVERS,

    api_version = (3,7,0),

    auto_offset_reset='latest',

    enable_auto_commit=True,

    value_deserializer=lambda x:
        json.loads(x.decode('utf-8'))
)


# -----------------------------------
# CREATE PRODUCER
# -----------------------------------

producer = KafkaProducer(

    bootstrap_servers=BOOTSTRAP_SERVERS,

    api_version=(3,7,0),

    value_serializer=lambda x:
        json.dumps(x).encode('utf-8')
)


print(
    "Real-Time Fraud Predictor Running..."
)


# -----------------------------------
# LABEL ENCODING MAPS
# -----------------------------------

product_map = {

    'Laptop': 0,
    'Phone': 1,
    'Tablet': 2,
    'Monitor': 3,
    'Keyboard': 4,
    'Mouse': 5,
    'Camera': 6,
    'Headphones': 7
}


category_map = {

    'Electronics': 0,
    'Accessories': 1,
    'Gaming': 2,
    'Office': 3
}


city_map = {

    'London': 0,
    'Toronto': 1,
    'Berlin': 2,
    'Dublin': 3,
    'Paris': 4,
    'New York': 5
}


payment_method_map = {

    'Credit Card': 0,
    'Debit Card': 1,
    'PayPal': 2,
    'UPI': 3
}


status_map = {

    'paid': 0,
    'pending': 1,
    'failed': 2
}


# -----------------------------------
# STREAM PREDICTIONS
# -----------------------------------

for message in consumer:

    order = message.value


    try:

        # ---------------------------
        # PREPARE FEATURES
        # ---------------------------

        features = pd.DataFrame([{

            'quantity':
                order['quantity'],

            'price':
                order['price'],

            'total_amount':
                order['total_amount'],

            'product':
                product_map.get(
                    order['product'],
                    0
                ),

            'category':
                category_map.get(
                    order['category'],
                    0
                ),

            'city':
                city_map.get(
                    order['city'],
                    0
                ),

            'payment_method':
                payment_method_map.get(
                    order['payment_method'],
                    0
                ),

            'status':
                status_map.get(
                    order['status'],
                    0
                ),

            'hour':
                pd.to_datetime(
                    order['timestamp']
                ).hour
        }])


        # ---------------------------
        # PREDICTION
        # ---------------------------

        prediction = model.predict(
            features
        )[0]


        # ---------------------------
        # PROBABILITY SCORE
        # ---------------------------

        probability = model.predict_proba(
            features
        )[0][1]


        fraud_probability = round(

            probability * 100,

            2
        )


        # ---------------------------
        # RISK LEVELS
        # ---------------------------

        if fraud_probability >= 85:

            risk_level = 'CRITICAL'


        elif fraud_probability >= 70:

            risk_level = 'HIGH'


        elif fraud_probability >= 40:

            risk_level = 'MEDIUM'


        else:

            risk_level = 'LOW'


        # ---------------------------
        # ADD AI FIELDS
        # ---------------------------

        order['fraud_prediction'] = int(
            prediction
        )


        order['fraud_probability'] = fraud_probability


        order['risk_level'] = risk_level


        # ---------------------------
        # SEND TO KAFKA
        # ---------------------------

        producer.send(

            OUTPUT_TOPIC,

            value=order
        )


        producer.flush()


        print(
            "AI Fraud Prediction:",
            order
        )


    except Exception as e:

        traceback.print_exc()