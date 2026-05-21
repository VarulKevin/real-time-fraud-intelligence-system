import pymysql


connection = pymysql.connect(

    host='localhost',

    user='root',

    password='TakeshiSendo7@',

    database='ecommerce_fraud_db'
)


print(
    "MySQL Connected Successfully!"
)