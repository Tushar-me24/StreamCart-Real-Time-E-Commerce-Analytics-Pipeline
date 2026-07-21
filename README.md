# 🛒 StreamCart — Real-Time E-Commerce Analytics Pipeline

An end-to-end, production-style data engineering pipeline that generates, streams, processes, transforms, orchestrates, and visualizes e-commerce transactions in real time — fully containerized and automated with zero manual intervention.

## 📌 Overview

StreamCart simulates the data infrastructure behind a modern e-commerce platform. Every second, a fake transaction is generated, pushed onto a Kafka topic, consumed and parsed by a Spark Structured Streaming job, landed in Postgres, transformed into business-ready tables with dbt, scheduled to refresh hourly via Airflow, and visualized on a live Metabase dashboard.

The goal was to build (and genuinely debug) a realistic, multi-tool data stack — not a toy tutorial clone — including the environment, networking, and version-compatibility issues that show up when running Spark, Kafka, and Airflow together locally.

## 🏗️ Architecture

```
Python (Faker) — fake transaction generator
        │
        ▼
   Apache Kafka  (KRaft mode, no Zookeeper)
        │
        ▼
Apache Spark Structured Streaming  (schema-on-read JSON parsing)
        │
        ▼
     PostgreSQL  (raw orders table)
        │
        ▼
        dbt  (staging → marts transformation layer)
        │
        ▼
  Apache Airflow  (hourly orchestration of dbt runs)
        │
        ▼
      Metabase  (live business dashboard)
```

Everything above runs as a single Docker Compose stack.

## 🛠️ Tech Stack

| Layer | Tool |
|---|---|
| Data generation | Python, Faker |
| Message streaming | Apache Kafka (KRaft mode) |
| Stream processing | Apache Spark Structured Streaming (PySpark) |
| Data warehouse | PostgreSQL |
| Transformation | dbt (dbt-postgres) |
| Orchestration | Apache Airflow 3.x (LocalExecutor) |
| Visualization | Metabase |
| Containerization | Docker & Docker Compose |

## 📊 Business Questions Answered (dbt marts)

- **`daily_revenue_by_city`** — revenue and order volume by city, per day
- **`top_products_by_revenue`** — best-selling products by revenue and units sold
- **`revenue_by_payment_method`** — revenue split across payment types
- **`average_order_value_trends`** — AOV trend over time
- **`discount_impact`** — gross vs. net revenue, total revenue lost to discounts, average discount %

## 📁 Project Structure

```
real_time_e_commerce/
├── data_generator.py            # Kafka producer — simulates live transactions
├── spark/
│   └── stream_processor.py      # Spark Structured Streaming: Kafka → Postgres
├── ecommerce_dbt/
│   ├── models/
│   │   ├── staging/              # Raw data cleaning
│   │   └── marts/                # Business-ready tables
│   ├── profiles.yml
│   └── dbt_project.yml
├── dags/
│   └── dbt_dags.py               # Airflow DAG: hourly dbt run
├── Dockerfile.airflow            # Custom Airflow image with dbt installed
├── docker-compose.yml            # Full stack: Kafka, Postgres, Airflow, Metabase
└── requirements.txt
```

## 🚀 Running It

```bash
docker compose up -d --build
python data_generator.py
python spark/stream_processor.py
```

- **Airflow UI:** http://localhost:8080
- **Metabase dashboard:** http://localhost:3000
- **Kafka:** localhost:9092
- **Postgres:** localhost:5433

## 🧩 Notable Engineering Challenges Solved

- Configured Kafka in KRaft mode (no Zookeeper) inside Docker
- Resolved Spark-on-Windows blockers: missing `winutils.exe`/Hadoop bindings, JDBC driver registration, and a JVM timezone bug (`Asia/Calcutta` not recognized) fixed via `-Duser.timezone=UTC`
- Diagnosed a native Windows Postgres service silently conflicting with Docker's Postgres on port 5432
- Built a custom Airflow Docker image to make dbt available inside Airflow's execution environment
- Adapted to several Airflow 3.x breaking changes (removed `users create` CLI, `webserver` renamed to `api-server`, DAG parsing split into a separate `dag-processor` service)
- Solved container-to-container networking (service names vs. `localhost`) across Spark, dbt, and Airflow

## 📈 Status

Core pipeline (generation → streaming → transformation → orchestration → visualization) is fully functional end-to-end.

## 🔭 Possible Extensions

- Swap Postgres for Snowflake as the warehouse
- Add data quality tests (dbt tests, Great Expectations)
- Add Slack/email alerting on pipeline failure
