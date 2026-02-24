# 🏗️ E-Commerce Databricks Lakehouse — Medallion Architecture

[![CI/CD](https://github.com/saiteja13101310/databricks-lakehouse-ecommerce/actions/workflows/ci.yml/badge.svg)](https://github.com/saiteja13101310/databricks-lakehouse-ecommerce/actions)
[![Python](https://img.shields.io/badge/Python-3.11-blue.svg)](https://python.org)
[![Databricks](https://img.shields.io/badge/Databricks-14.3%20LTS-orange)](https://databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.1-blue)](https://delta.io)
[![dbt](https://img.shields.io/badge/dbt-1.8-green)](https://getdbt.com)

> **Author:** Sai Teja — Senior Databricks Data Engineer  
> **Certifications:** Databricks Certified Data Engineer Professional · Microsoft Azure Data Engineer Associate

---

## 📐 Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    DATA SOURCES                                 │
│   CSV (S3/ADLS) │  JSON (Kafka/API)  │  Parquet (DB Export)    │
└──────────┬──────────────┬────────────────────┬──────────────────┘
           │              │                    │
           ▼              ▼                    ▼
┌─────────────────────────────────────────────────────────────────┐
│              🥉 BRONZE LAYER  (Raw / Append-Only)               │
│   • Auto Loader (Structured Streaming)                          │
│   • Schema inference & evolution                                │
│   • Metadata columns (_ingestion_ts, _source, _batch_date)     │
│   • Unity Catalog: ecommerce_lakehouse.bronze                   │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│             🥈 SILVER LAYER  (Cleansed & Conformed)             │
│   • Type casting, null handling, deduplication                  │
│   • PII masking (email, phone) via Unity Catalog policies       │
│   • SCD Type 2 for slowly changing dimensions                   │
│   • DLT Expectations for automated data quality                 │
│   • Unity Catalog: ecommerce_lakehouse.silver                   │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│               🥇 GOLD LAYER  (Business-Ready)                   │
│   • fact_sales            — Core analytical fact table          │
│   • agg_daily_revenue     — Daily KPIs for BI dashboards        │
│   • agg_customer_ltv      — LTV tiers + churn risk scores       │
│   • agg_product_performance — Product ranking & margins         │
│   • Z-ORDER + Photon for sub-second Databricks SQL queries      │
│   • Unity Catalog: ecommerce_lakehouse.gold                     │
└─────────────────────────────────────────────────────────────────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
          Power BI     Tableau    Databricks SQL
```

---

## 📁 Project Structure

```
databricks-lakehouse-ecommerce/
├── notebooks/
│   ├── bronze/
│   │   └── 01_ingest_raw_data.py        # Multi-source ingestion (CSV/JSON/Parquet)
│   ├── silver/
│   │   └── 01_transform_silver.py       # Cleansing, SCD2, PII masking
│   └── gold/
│       └── 01_aggregate_gold.py         # Fact tables, LTV, revenue aggregations
│
├── dlt/
│   └── pipeline.py                      # Delta Live Tables streaming pipeline
│
├── dbt/
│   ├── dbt_project.yml                  # dbt project config
│   ├── profiles.yml                     # Databricks connection profiles
│   ├── models/
│   │   ├── staging/                     # stg_orders, stg_customers, stg_products
│   │   ├── intermediate/                # int_order_enriched (joined model)
│   │   └── marts/                       # mart_revenue_daily, mart_customer_ltv
│   └── tests/                           # Custom dbt data quality tests
│
├── scripts/
│   ├── setup_unity_catalog.py           # RBAC, column masking, RLS setup
│   └── data_generator.py                # Synthetic data generator (50K+ rows)
│
├── config/
│   ├── cluster_config.json              # Databricks cluster config (Photon)
│   └── dlt_pipeline_config.json         # DLT pipeline definition
│
├── data/sample/                         # Generated sample data (gitignored)
│
├── .github/workflows/
│   └── ci.yml                           # CI/CD: lint → test → dbt → deploy
│
└── docs/
    └── architecture.md                  # Extended architecture documentation
```

---

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- Databricks workspace (DBR 14.3 LTS or above)
- Unity Catalog enabled
- Azure Data Lake Storage Gen2 or AWS S3

### 1. Clone & Set Up

```bash
git clone https://github.com/saiteja13101310/databricks-lakehouse-ecommerce.git
cd databricks-lakehouse-ecommerce

# Install Python dependencies
pip install pyspark==3.5.0 delta-spark==3.1.0 dbt-databricks pandas pyarrow
```

### 2. Generate Sample Data

```bash
python scripts/data_generator.py
# Outputs 50,000 orders + 5,000 customers + 500 products to data/sample/
```

### 3. Run Notebooks (in order)

| Step | Notebook | Description |
|------|----------|-------------|
| 1 | `notebooks/bronze/01_ingest_raw_data.py` | Ingest raw data into Bronze Delta tables |
| 2 | `notebooks/silver/01_transform_silver.py` | Cleanse, type, validate → Silver |
| 3 | `notebooks/gold/01_aggregate_gold.py` | Build Gold aggregations for BI |

### 4. Deploy DLT Pipeline

```bash
databricks pipelines deploy --settings config/dlt_pipeline_config.json
databricks pipelines start --pipeline-id <pipeline-id>
```

### 5. Run dbt Models

```bash
cd dbt
export DATABRICKS_HOST="https://<workspace>.azuredatabricks.net"
export DATABRICKS_TOKEN="<token>"
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/<warehouse-id>"

dbt deps
dbt run --target dev
dbt test
dbt docs generate && dbt docs serve
```

---

## 🔑 Key Features

| Feature | Implementation |
|---------|----------------|
| **Medallion Architecture** | Bronze → Silver → Gold with clear data contracts |
| **Delta Live Tables** | Streaming pipeline with DLT Expectations (auto quarantine) |
| **Unity Catalog RBAC** | Group-based permissions: engineers / analysts / BI consumers |
| **Column Masking** | Email PII masked for non-engineers via Unity Catalog policies |
| **Row-Level Security** | Country-based RLS on Gold fact tables |
| **SCD Type 2** | MERGE-based slowly changing dimension for customer history |
| **dbt Integration** | Modular SQL transformations with incremental loads |
| **Auto Loader** | Schema inference + evolution for new source files |
| **Photon + Z-ORDER** | Sub-second BI queries on terabyte-scale Delta tables |
| **CI/CD Pipeline** | GitHub Actions: lint → unit test → dbt compile → Databricks deploy |

---

## 📊 Data Model

### Gold Layer Tables

#### `fact_sales` — Core Fact Table
| Column | Type | Description |
|--------|------|-------------|
| `order_id` | STRING | Unique order identifier |
| `order_date` | DATE | Order placed date |
| `customer_id` | STRING | FK → dim_customers |
| `product_id` | STRING | FK → dim_products |
| `quantity` | INT | Units ordered |
| `line_total` | DOUBLE | quantity × unit_price |
| `order_status` | STRING | completed / cancelled / pending |
| `is_completed` | BOOLEAN | Derived completion flag |

#### `agg_customer_ltv` — Customer Lifetime Value
| Column | Type | Description |
|--------|------|-------------|
| `lifetime_value` | DOUBLE | Total revenue from customer |
| `ltv_tier` | STRING | Platinum / Gold / Silver / Bronze |
| `churn_risk` | STRING | High / Medium / Low |
| `purchase_frequency` | DOUBLE | Orders per month |

---

## 🔐 Security Architecture

```
Unity Catalog RBAC:
  data_engineers  → ALL PRIVILEGES (Bronze + Silver + Gold)
  data_analysts   → SELECT (Silver + Gold, country-filtered)
  bi_consumers    → SELECT (Gold only)
  data_scientists → SELECT (Silver + Gold)

PII Protection:
  email column    → Column Masking (engineers see full, others see masked)
  phone column    → Masked in Silver transformation

Row-Level Security:
  fact_sales.country → Filtered by analyst's allowed countries
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Compute | Databricks (Photon Runtime) |
| Storage | Delta Lake 3.1 |
| Orchestration | Databricks Workflows + Delta Live Tables |
| Streaming | Auto Loader + Structured Streaming |
| Transformation | PySpark, dbt-databricks |
| Governance | Unity Catalog (RBAC, RLS, Column Masking) |
| Cloud | Azure (ADLS Gen2, ADF, Key Vault) / AWS (S3) |
| BI | Power BI, Tableau, Databricks SQL |
| CI/CD | GitHub Actions |
| Languages | Python 3.11, SQL (Spark SQL), Scala |

---

## 👨‍💻 Author

**Sai Teja** — Senior Databricks Data Engineer

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-blue)](https://www.linkedin.com/in/teja-v-b51169a8/)
[![GitHub](https://img.shields.io/badge/GitHub-Follow-black)](https://github.com/saiteja13101310)
[![HackerRank](https://img.shields.io/badge/HackerRank-Profile-green)](https://www.hackerrank.com/profile/saiteja_tech)

> 📧 vsteja.de@gmail.com | 📍 Austin, TX | ☎️ (512) 571-3479

---

*Built with ❤️ using Databricks, Delta Lake, Unity Catalog, dbt, and GitHub Actions*
