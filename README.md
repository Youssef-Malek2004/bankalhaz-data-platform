# Stock Portfolio Analytics — Data Platform

<!-- BADGES -->
<p align="left">
  <img src="https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/Apache%20Airflow-017CEE?style=flat-square&logo=apacheairflow&logoColor=white" alt="Apache Airflow"/>
  <img src="https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Apache Kafka"/>
  <img src="https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="Apache Spark"/>
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/Streamlit-FF4B4B?style=flat-square&logo=streamlit&logoColor=white" alt="Streamlit"/>
  <img src="https://img.shields.io/badge/LangChain-1C3C3C?style=flat-square&logo=langchain&logoColor=white" alt="LangChain"/>
  <img src="https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white" alt="Docker"/>
</p>


An end-to-end **data-engineering platform** for stock-trading portfolio analytics: a five-stage **Airflow**-orchestrated pipeline that cleans and integrates raw trade data into a **PostgreSQL** warehouse, streams transactions through **Kafka**, runs distributed analytics on **Spark**, and surfaces everything through a **Streamlit** dashboard with a natural-language **LLM SQL agent** — all containerized with Docker Compose.

> **Authorship.** A 2-person university data-engineering project. This is a cleaned standalone showcase; I co-built it with a teammate and focused on the **Airflow orchestration (the DAG)**, the **Docker Compose platform**, the **Kafka streaming** path, and the **ETL scripts**. Student-specific identifiers have been removed.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
      RAW[(Raw CSVs<br/>trades · prices · customer · stock · date)]
    end

    subgraph "Airflow DAG (5 stages)"
      direction TB
      S1[Stage 1<br/>clean → outliers → integrate → load]
      S2[Stage 2<br/>prepare stream + base-95 encoding]
      S3[Stage 3<br/>Kafka produce → consume → persist]
      S4[Stage 4<br/>Spark analytics]
      S5[Stage 5<br/>serve dashboard]
      S1 --> S2 --> S3 --> S4 --> S5
    end

    RAW --> S1
    S1 --> PG[(PostgreSQL<br/>warehouse)]
    S3 -. stream .-> KAFKA{{Kafka}}
    KAFKA --> PG
    S4 --> SPARK[Spark master + worker]
    SPARK --> PG
    S5 --> APP[Streamlit dashboard<br/>+ LLM SQL agent]
    APP --> PG
```

### The pipeline (Airflow TaskGroups)

| Stage | Tasks | What happens |
|---|---|---|
| **1 — Cleaning & Integration** | `clean_missing_values` → `detect_outliers` → `integrate_datasets` → `load_to_postgres` | Clean nulls, handle outliers, join the trade fact with customer/stock/date dimensions, load to the warehouse |
| **2 — Encoding** | `prepare_streaming_data` → `encode_categorical_data` | Split a historical vs. streaming slice; build a base-95 categorical encoding + lookup table |
| **3 — Kafka Streaming** | `start_kafka_producer` → `consume_and_process_stream` → `save_final_to_postgres` | Producer streams transactions to a Kafka topic; the consumer encodes each row against the lookup, assembles the final record, and persists it |
| **4 — Spark Analytics** | `initialize_spark_session` → `run_spark_analytics` | Distributed aggregate analytics over the integrated dataset |
| **5 — Visualization** | `prepare_visualization` → `start_visualization_service` | Launch the Streamlit dashboard + chatbot |

### LLM SQL agent

The dashboard ships a natural-language analytics chatbot: a **LangChain SQL agent** (`StockPortfolioAgent`) backed by **Groq `llama-3.3-70b`** that introspects the warehouse schema and answers questions like *"what are the trading sectors we have?"* by generating and running SQL — no SQL knowledge required from the user.

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Orchestration** | Apache Airflow (Celery executor + Redis) |
| **Streaming** | Apache Kafka + Zookeeper |
| **Distributed compute** | Apache Spark (master + worker) |
| **Warehouse** | PostgreSQL (+ pgAdmin) |
| **Processing** | pandas, NumPy |
| **App / BI** | Streamlit, Plotly |
| **LLM agent** | LangChain SQL agent, Groq (`llama-3.3-70b`) |
| **Packaging** | Docker, Docker Compose |

---

## Repository layout

| Path | What's there |
|---|---|
| `dags/` | The Airflow DAG — five TaskGroups wiring the whole pipeline |
| `src/scripts/` | ETL stages — `clean_missing`, `handle_outliers`, `integrate_data`, `encoding`, `producer`, `stream_consumer`, `run_spark_analytics` |
| `src/ai_agent.py` | The LangChain text-to-SQL `StockPortfolioAgent` |
| `src/streamlit_dashboard.py` · `src/streamlit_chatbot.py` | BI dashboard + NL chatbot |
| `src/notebooks/` | EDA / cleaning / integration / Spark notebooks |
| `data/raw/` · `data/final/` | Source CSVs and processed outputs |
| `docker-compose.yml` · `Dockerfile*` | The full containerized platform |
| `init.sql` | Warehouse bootstrap |

---

## Quick start

```bash
cp .env.example .env        # set GROQ_API_KEY and Postgres credentials
docker compose up --build   # Airflow + Kafka + Spark + Postgres + pgAdmin
```

Then:
- Airflow UI → `http://localhost:8080` (trigger the `stock_portfolio_pipeline_bankalhaz` DAG)
- Analytics dashboard → `http://localhost:8502`
- NL chatbot → `http://localhost:8501`
- pgAdmin → `http://localhost:5050`

---

## License

[MIT](LICENSE).
