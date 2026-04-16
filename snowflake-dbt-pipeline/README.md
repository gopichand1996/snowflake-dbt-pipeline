# 🚀 Modern Data Pipeline: Python + Airflow + dbt + Snowflake

[![CI/CD Pipeline](https://github.com/yourusername/snowflake-dbt-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/yourusername/snowflake-dbt-pipeline/actions)
[![dbt Tests](https://img.shields.io/badge/dbt-tested-green)](https://www.getdbt.com/)
[![Snowflake](https://img.shields.io/badge/Snowflake-integrated-blue)](https://www.snowflake.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A production-grade, end-to-end data pipeline using **Python**, **Apache Airflow**, **dbt Core**, and **Snowflake** — built on the NYC TLC Trip Record public dataset.

---

## 📐 Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA FLOW                                │
│                                                                 │
│  NYC TLC API  ──▶  Python Ingestor  ──▶  Snowflake RAW         │
│                         │                      │               │
│                    Airflow DAG           dbt Models             │
│                         │                      │               │
│                    Orchestration    staging → intermediate      │
│                                            → marts             │
│                                              │                 │
│                                       BI / Analytics           │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Tech Stack

| Layer         | Tool                  | Purpose                            |
|---------------|-----------------------|------------------------------------|
| Ingestion     | Python 3.11           | Fetch & load raw data to Snowflake |
| Orchestration | Apache Airflow 2.8    | Schedule & monitor pipelines       |
| Transformation| dbt Core 1.7          | Modular SQL transformations        |
| Warehouse     | Snowflake             | Cloud data warehouse               |
| CI/CD         | GitHub Actions        | Automated testing & linting        |
| Testing       | dbt tests + pytest    | Data quality & unit tests          |

---

## 📁 Project Structure

```
snowflake-dbt-pipeline/
├── airflow/
│   ├── dags/
│   │   └── nyc_taxi_pipeline.py       # Main orchestration DAG
│   └── plugins/
│       └── snowflake_hooks.py         # Custom Snowflake hooks
├── dbt/
│   ├── models/
│   │   ├── staging/                   # Raw → cleaned models
│   │   ├── intermediate/              # Business logic models
│   │   └── marts/                     # Final analytical models
│   ├── tests/                         # Custom dbt tests
│   ├── macros/                        # Reusable SQL macros
│   ├── seeds/                         # Static reference data
│   ├── dbt_project.yml
│   └── profiles.yml.example
├── scripts/
│   ├── ingest_nyc_taxi.py             # Python ingestion script
│   └── setup_snowflake.sql            # Snowflake setup DDL
├── tests/
│   └── test_ingestion.py              # Pytest unit tests
├── .github/
│   └── workflows/
│       ├── ci.yml                     # CI pipeline
│       └── dbt_slim_ci.yml            # dbt Slim CI
├── docker-compose.yml                 # Local Airflow setup
├── requirements.txt
├── .env.example
└── README.md
```

---

## ⚡ Quick Start

### 1. Prerequisites
- Python 3.11+
- Docker & Docker Compose
- Snowflake account
- dbt Core installed

### 2. Clone & Setup
```bash
git clone https://github.com/yourusername/snowflake-dbt-pipeline.git
cd snowflake-dbt-pipeline

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Configure Environment
```bash
cp .env.example .env
# Fill in your Snowflake credentials in .env

cp dbt/profiles.yml.example dbt/profiles.yml
# Fill in your dbt profile credentials
```

### 4. Setup Snowflake
```bash
# Run the setup script to create databases, schemas, roles, warehouses
snowsql -f scripts/setup_snowflake.sql
```

### 5. Start Airflow Locally
```bash
docker-compose up -d
# Access Airflow UI at http://localhost:8080
# Username: admin | Password: admin
```

### 6. Run dbt
```bash
cd dbt
dbt deps
dbt seed
dbt run
dbt test
dbt docs generate && dbt docs serve
```

---

## 🗃️ Dataset

This project uses the **NYC TLC Yellow Taxi Trip Records** — a real-world public dataset with millions of records covering:
- Pickup/dropoff timestamps and locations
- Trip distances and fares
- Payment types and passenger counts

📎 Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

---

## 🧪 Testing Strategy

| Layer        | Tool         | What's Tested                          |
|--------------|--------------|----------------------------------------|
| Ingestion    | pytest       | API calls, data loading, schema checks |
| Staging      | dbt tests    | Not null, unique, accepted values      |
| Intermediate | dbt tests    | Referential integrity, custom tests    |
| Marts        | dbt tests    | Business logic, row count anomalies    |

Run all tests:
```bash
# Python unit tests
pytest tests/ -v

# dbt tests
cd dbt && dbt test
```

---

## 🔄 CI/CD Pipeline

Every pull request triggers:
1. ✅ Python linting (flake8) & formatting (black)
2. ✅ Unit tests (pytest)
3. ✅ dbt Slim CI (only runs changed models)
4. ✅ dbt test on changed models

---

## 📊 dbt Lineage

```
raw.nyc_taxi
    └── stg_nyc_taxi__trips          (staging)
            └── int_trips_enriched   (intermediate)
                    ├── mart_trips_daily_summary   (mart)
                    └── mart_trips_by_zone         (mart)
```

---

## 🤝 Contributing

1. Fork the repo
2. Create a feature branch (`git checkout -b feature/your-feature`)
3. Commit changes (`git commit -m 'Add your feature'`)
4. Push & open a Pull Request

---

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.
