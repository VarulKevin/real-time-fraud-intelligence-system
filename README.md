# Enterprise Real-Time AI Fraud Detection & Analytics Platform

A real-time AI-powered fraud detection and analytics platform built using Apache Kafka, Apache Flink, Machine Learning, MySQL, Streamlit, Docker, and Python.

The platform simulates live e-commerce transactions, processes streaming events in real time, applies machine learning fraud detection, stores predictions in MySQL, and visualizes fraud intelligence through a live enterprise dashboard.

---

# Architecture

```text
Live Producer
      ↓
Apache Kafka
      ↓
Apache Flink
      ↓
Real-Time ML Fraud Predictor
      ↓
Kafka Fraud Prediction Topic
      ↓
MySQL Database
      ↓
Enterprise Streamlit Dashboard
```

---

# Features

## Real-Time Streaming
- Live e-commerce transaction generation
- Kafka-based event streaming
- Distributed streaming architecture

## AI Fraud Detection
- Machine learning fraud prediction
- Fraud probability scoring
- Risk-level classification

## Enterprise Dashboard
- Live KPI monitoring
- Rolling live analytics windows
- Fraud trend analysis
- Investigation dashboards
- Real-time fraud intelligence visualizations

## Advanced Analytics
- Fraud heatmaps
- Treemaps
- Scatter plots
- Fraud probability analysis
- SQL fraud intelligence queries

## Persistent Storage
- MySQL integration
- Historical fraud analytics
- Real-time data persistence

---

# Tech Stack

| Category | Technologies |
|---|---|
| Streaming | Apache Kafka |
| Stream Processing | Apache Flink |
| Machine Learning | Scikit-learn |
| Backend | Python |
| Dashboard | Streamlit |
| Database | MySQL |
| Data Processing | Pandas |
| Visualization | Plotly |
| Containerization | Docker |
| Analytics | SQL |

---

# Project Structure

```text
Ecom_Pipeline/
│
├── dashboard/
│   └── live_dashboard.py
│
├── datasets/
│   ├── predictions/
│   └── raw/
│
├── exporters/
│   ├── mysql_exporter.py
│   ├── fraud_predictions_exporter.py
│   └── raw_orders_exporter.py
│
├── flink/
│   ├── docker-compose.yml
│   └── jobs/
│       └── live_producer.py
│
├── kafka/
│   └── docker-compose.yml
│
├── ml/
│   ├── notebooks/
│   ├── models/
│   ├── train_model.ipynb
│   ├── realtime_fraud_predictor.py
│   └── eda.ipynb
│
├── screenshots/
│
├── requirements.txt
│
├── README.md
│
└── .gitignore
```

---

# Available Components

## `live_producer.py`

Generates synthetic live e-commerce transactions in real time.

### Generated Fields
- Order ID
- Customer ID
- Product
- Category
- City
- Quantity
- Price
- Total Amount
- Payment Method
- Transaction Status
- Timestamp

---

## `realtime_fraud_predictor.py`

Consumes Kafka transaction streams and applies machine learning fraud prediction.

### Outputs
- Fraud Prediction
- Fraud Probability
- Risk Level

---

## `mysql_exporter.py`

Consumes fraud prediction events from Kafka and stores them into MySQL.

---

## `live_dashboard.py`

Displays:
- Live fraud KPIs
- Fraud trends
- Investigation tables
- Enterprise fraud analytics
- Fraud heatmaps
- Risk distributions
- Fraud concentration analytics

---

# Machine Learning Model

## Model Used
- Random Forest Classifier

## Features Used
- Transaction Amount
- Product Category
- City
- Quantity
- Payment Method
- Transaction Status

## AI Outputs
- Fraud Prediction
- Fraud Probability
- Risk Classification

---

# Risk Levels

| Risk Level | Description |
|---|---|
| LOW | Safe Transaction |
| MEDIUM | Suspicious Activity |
| HIGH | High Fraud Risk |
| CRITICAL | Immediate Investigation Required |

---

# Available Scripts

In the project directory, you can run:

---

## Start Kafka Cluster

```bash
docker compose up -d
```

---

## Start Flink Cluster

```bash
docker compose up -d
```

---

## Run Live Producer

```bash
python live_producer.py
```

---

## Run Real-Time Fraud Predictor

```bash
python realtime_fraud_predictor.py
```

---

## Run MySQL Exporter

```bash
python mysql_exporter.py
```

---

## Launch Streamlit Dashboard

```bash
streamlit run live_dashboard.py
```

---

# SQL Fraud Analytics

The platform supports advanced SQL analytics including:
- Fraud revenue analysis
- Risky city detection
- Fraud trend monitoring
- Suspicious customer analysis
- Payment fraud intelligence
- Temporal fraud patterns
- Fraud category analytics

---

# Dashboard Visualizations

The dashboard includes:
- KPI Monitoring Cards
- Donut Charts
- Fraud Heatmaps
- Treemaps
- Scatter Plots
- Area Charts
- Fraud Investigation Tables
- Fraud Trend Analysis

---

# Learning Outcomes

This project demonstrates practical experience in:
- Real-time data streaming
- Distributed systems
- Machine learning inference pipelines
- Data engineering
- Fraud analytics
- Dashboard engineering
- SQL analytics
- Docker-based infrastructure

---

# Challenges Solved

During development, several real-world engineering challenges were addressed:
- Kafka networking and listeners
- Docker container orchestration
- Stream synchronization
- Real-time dashboard updates
- MySQL integration
- Streaming analytics windows
- Dependency management
- SQLAlchemy compatibility issues

---

# Future Improvements

Planned future upgrades include:
- XGBoost / LightGBM integration
- Anomaly detection systems
- SHAP explainability
- MLOps pipelines
- Drift monitoring
- Airflow orchestration
- Kubernetes deployment
- Redis/WebSocket streaming
- Cloud deployment

---

# Screenshots

## Enterprise Dashboard
(Add screenshot here)

---

## Kafka Streaming
(Add screenshot here)

---

## MySQL Fraud Records
(Add screenshot here)

---

# Author

Varul Demta

---

# Keywords

Kafka • Flink • Python • Machine Learning • Fraud Detection • Data Engineering • Streamlit • MySQL • Docker • Real-Time Analytics • Big Data • Streaming Systems
