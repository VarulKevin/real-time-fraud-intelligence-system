import streamlit as st

import pandas as pd

import plotly.express as px

from streamlit_autorefresh import st_autorefresh

import pymysql

import warnings


# -----------------------------------
# IGNORE WARNINGS
# -----------------------------------

warnings.filterwarnings("ignore")


# -----------------------------------
# PAGE CONFIG
# -----------------------------------

st.set_page_config(

    page_title="Enterprise AI Fraud Dashboard",

    layout="wide"
)


# -----------------------------------
# AUTO REFRESH
# -----------------------------------

st_autorefresh(

    interval=2000,

    key="mysql_dashboard_refresh"
)


# -----------------------------------
# TITLE
# -----------------------------------

st.title(
    "Enterprise Real-Time AI Fraud Intelligence Dashboard"
)

st.markdown("---")


# -----------------------------------
# MYSQL CONFIG
# -----------------------------------

MYSQL_HOST = 'localhost'

MYSQL_USER = 'root'

MYSQL_PASSWORD = 'TakeshiSendo7@'

MYSQL_DATABASE = 'ecommerce_fraud_db'


# -----------------------------------
# MYSQL CONNECTION
# -----------------------------------

try:

    connection = pymysql.connect(

        host=MYSQL_HOST,

        user=MYSQL_USER,

        password=MYSQL_PASSWORD,

        database=MYSQL_DATABASE
    )


    # -----------------------------------
    # GLOBAL KPI QUERY
    # -----------------------------------

    global_query = """

    SELECT *

    FROM fraud_predictions

    """


    # -----------------------------------
    # LIVE STREAM QUERY
    # -----------------------------------

    live_query = """

    SELECT *

    FROM fraud_predictions

    ORDER BY timestamp DESC

    LIMIT 300

    """


    # -----------------------------------
    # LOAD DATAFRAMES
    # -----------------------------------

    full_df = pd.read_sql(

        global_query,

        connection
    )


    live_df = pd.read_sql(

        live_query,

        connection
    )


    connection.close()


except Exception as e:

    st.error(
        f"MySQL Connection Error: {e}"
    )

    st.stop()


# -----------------------------------
# EMPTY CHECK
# -----------------------------------

if full_df.empty:

    st.warning(
        "Waiting for fraud prediction data..."
    )

    st.stop()


# -----------------------------------
# TIMESTAMP CONVERSION
# -----------------------------------

full_df['timestamp'] = pd.to_datetime(
    full_df['timestamp']
)


live_df['timestamp'] = pd.to_datetime(
    live_df['timestamp']
)


# -----------------------------------
# SORT DATA
# -----------------------------------

full_df = full_df.sort_values(
    by='timestamp'
)


live_df = live_df.sort_values(
    by='timestamp'
)


# -----------------------------------
# CREATE HOUR FEATURE
# -----------------------------------

live_df['hour'] = live_df['timestamp'].dt.hour


# -----------------------------------
# LIVE ORDER INDICATOR
# -----------------------------------

latest_order = live_df.iloc[-1]['order_id']


st.success(
    f"Live Latest Order ID: {latest_order}"
)


# -----------------------------------
# GLOBAL KPI CALCULATIONS
# -----------------------------------

total_orders = len(full_df)


fraud_orders = len(

    full_df[
        full_df['fraud_prediction'] == 1
    ]
)


safe_orders = len(

    full_df[
        full_df['fraud_prediction'] == 0
    ]
)


fraud_rate = round(

    (fraud_orders / total_orders) * 100,

    2
)


total_revenue = round(

    full_df['total_amount'].sum(),

    2
)


fraud_revenue = round(

    full_df[
        full_df['fraud_prediction'] == 1
    ]['total_amount'].sum(),

    2
)


average_fraud_amount = round(

    full_df[
        full_df['fraud_prediction'] == 1
    ]['total_amount'].mean(),

    2
)


highest_fraud = full_df[

    full_df['fraud_prediction'] == 1

]['total_amount'].max()


# -----------------------------------
# KPI SECTION
# -----------------------------------

st.subheader(
    "Executive Fraud KPIs"
)


col1, col2, col3, col4 = st.columns(4)


col1.metric(
    "Total Historical Orders",
    total_orders
)


col2.metric(
    "Total Fraud Orders",
    fraud_orders
)


col3.metric(
    "Global Fraud Rate %",
    fraud_rate
)


col4.metric(
    "Total Safe Orders",
    safe_orders
)


# -----------------------------------
# KPI ROW 2
# -----------------------------------

col5, col6, col7, col8 = st.columns(4)


col5.metric(
    "Total Revenue",
    f"${total_revenue}"
)


col6.metric(
    "Fraud Revenue",
    f"${fraud_revenue}"
)


col7.metric(
    "Average Fraud Amount",
    f"${average_fraud_amount}"
)


col8.metric(
    "Highest Fraud Transaction",
    f"${highest_fraud}"
)


st.markdown("---")


# -----------------------------------
# LIVE WINDOW ANALYTICS
# -----------------------------------

st.subheader(
    "Live Stream Window Analytics"
)


live_total = len(live_df)


live_fraud = len(

    live_df[
        live_df['fraud_prediction'] == 1
    ]
)


live_fraud_rate = round(

    (live_fraud / live_total) * 100,

    2
)


col9, col10, col11 = st.columns(3)


col9.metric(
    "Live Window Orders",
    live_total
)


col10.metric(
    "Live Fraud Orders",
    live_fraud
)


col11.metric(
    "Live Fraud Rate %",
    live_fraud_rate
)


st.markdown("---")


# -----------------------------------
# AI RISK DISTRIBUTION
# -----------------------------------

st.subheader(
    "AI Risk Intelligence"
)


risk_chart = px.pie(

    names=live_df['risk_level'].value_counts().index,

    values=live_df['risk_level'].value_counts().values,

    title='Live Risk Level Distribution'
)


st.plotly_chart(
    risk_chart,
    use_container_width=True
)


# -----------------------------------
# FRAUD BY CITY
# -----------------------------------

st.subheader(
    "Fraud By City"
)


city_chart = px.bar(

    live_df.groupby(
        'city'
    )['fraud_prediction'].sum().reset_index(),

    x='city',

    y='fraud_prediction',

    title='Live Fraud Predictions By City'
)


st.plotly_chart(
    city_chart,
    use_container_width=True
)


# -----------------------------------
# FRAUD BY PAYMENT METHOD
# -----------------------------------

st.subheader(
    "Fraud By Payment Method"
)


payment_chart = px.bar(

    live_df.groupby(
        'payment_method'
    )['fraud_prediction'].sum().reset_index(),

    x='payment_method',

    y='fraud_prediction',

    title='Live Fraud By Payment Method'
)


st.plotly_chart(
    payment_chart,
    use_container_width=True
)


# -----------------------------------
# FRAUD BY CATEGORY
# -----------------------------------

st.subheader(
    "Fraud By Category"
)


category_chart = px.bar(

    live_df.groupby(
        'category'
    )['fraud_prediction'].sum().reset_index(),

    x='category',

    y='fraud_prediction',

    title='Live Fraud By Category'
)


st.plotly_chart(
    category_chart,
    use_container_width=True
)


# -----------------------------------
# FRAUD TIMELINE
# -----------------------------------

st.subheader(
    "Fraud Activity Timeline"
)


timeline = live_df.groupby(
    'hour'
)['fraud_prediction'].sum().reset_index()


timeline_chart = px.line(

    timeline,

    x='hour',

    y='fraud_prediction',

    markers=True,

    title='Live Fraud Activity Timeline'
)


st.plotly_chart(
    timeline_chart,
    use_container_width=True
)

# -----------------------------------
# FRAUD PROBABILITY DISTRIBUTION
# -----------------------------------

st.subheader(
    "Fraud Probability Distribution"
)


histogram = px.histogram(

    live_df,

    x='fraud_probability',

    nbins=20,

    title='Fraud Probability Spread'
)


st.plotly_chart(
    histogram,
    use_container_width=True
)

# -----------------------------------
# FRAUD TREEMAP
# -----------------------------------

st.subheader(
    "Fraud Concentration Treemap"
)


treemap = px.treemap(

    live_df,

    path=['category', 'city'],

    values='total_amount',

    color='fraud_probability',

    title='Fraud Concentration Analysis'
)


st.plotly_chart(
    treemap,
    use_container_width=True
)

# -----------------------------------
# HIGH RISK TRANSACTION SCATTER
# -----------------------------------

st.subheader(
    "High-Risk Transaction Analysis"
)


scatter = px.scatter(

    live_df,

    x='total_amount',

    y='fraud_probability',

    size='quantity',

    color='risk_level',

    hover_data=[

        'product',

        'city',

        'payment_method'
    ],

    title='Suspicious Transaction Clusters'
)


st.plotly_chart(
    scatter,
    use_container_width=True
)

# -----------------------------------
# FRAUD HEATMAP
# -----------------------------------

st.subheader(
    "Fraud Heatmap By Hour And City"
)


heatmap_data = live_df.pivot_table(

    index='city',

    columns='hour',

    values='fraud_prediction',

    aggfunc='sum',

    fill_value=0
)


heatmap = px.imshow(

    heatmap_data,

    aspect='auto',

    title='Fraud Activity Heatmap'
)


st.plotly_chart(
    heatmap,
    use_container_width=True
)

# -----------------------------------
# FRAUD TREND AREA ANALYSIS
# -----------------------------------

st.subheader(
    "Live Fraud Trend Analysis"
)


# -----------------------------------
# CREATE MINUTE COLUMN
# -----------------------------------

live_df['minute'] = live_df['timestamp'].dt.strftime('%H:%M')


# -----------------------------------
# GROUP BY MINUTE
# -----------------------------------

area_data = live_df.groupby(
    'minute'
)['fraud_prediction'].sum().reset_index()


# -----------------------------------
# AREA CHART
# -----------------------------------

area_chart = px.area(

    area_data,

    x='minute',

    y='fraud_prediction',

    title='Live Fraud Trend Over Time'
)


st.plotly_chart(
    area_chart,
    use_container_width=True
)
# -----------------------------------
# DONUT CHART
# -----------------------------------

st.subheader(
    "AI Risk Intelligence"
)


donut_chart = px.pie(

    names=live_df['risk_level'].value_counts().index,

    values=live_df['risk_level'].value_counts().values,

    hole=0.5,

    title='Live Risk Distribution'
)


st.plotly_chart(
    donut_chart,
    use_container_width=True
)
# -----------------------------------
# MOST SUSPICIOUS CUSTOMERS
# -----------------------------------

st.subheader(
    "Most Suspicious Customers"
)


customer_risk = live_df.groupby(

    'customer_id'

)['fraud_prediction'].sum().reset_index()


customer_risk = customer_risk.sort_values(

    by='fraud_prediction',

    ascending=False
)


st.dataframe(
    customer_risk.head(10)
)


# -----------------------------------
# CRITICAL ALERTS
# -----------------------------------

st.subheader(
    "Critical Fraud Alerts"
)


critical_alerts = live_df[

    live_df['risk_level'] == 'CRITICAL'
]


st.dataframe(

    critical_alerts[[

        'order_id',

        'customer_id',

        'product',

        'city',

        'payment_method',

        'total_amount',

        'fraud_probability',

        'risk_level'
    ]]
)


# -----------------------------------
# HIGH VALUE FRAUDS
# -----------------------------------

st.subheader(
    "High Value Fraud Transactions"
)


high_value_fraud = live_df[

    (live_df['fraud_prediction'] == 1)

    &

    (live_df['total_amount'] > 5000)
]


st.dataframe(

    high_value_fraud[[

        'order_id',

        'customer_id',

        'product',

        'city',

        'total_amount',

        'fraud_probability',

        'risk_level'
    ]]
)


# -----------------------------------
# LIVE INVESTIGATION TABLE
# -----------------------------------

st.subheader(
    "Live AI Fraud Investigation Table"
)


investigation_table = live_df.sort_values(

    by='fraud_probability',

    ascending=False
)


st.dataframe(

    investigation_table[[

        'order_id',

        'customer_id',

        'product',

        'category',

        'city',

        'quantity',

        'price',

        'total_amount',

        'payment_method',

        'status',

        'fraud_prediction',

        'fraud_probability',

        'risk_level'
    ]]
)