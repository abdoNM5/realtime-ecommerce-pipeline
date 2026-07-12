# 🛒 E-Commerce Real-Time Data Pipeline

> A production-grade, end-to-end data engineering pipeline that streams live e-commerce events from a REST API all the way through to an interactive Power BI dashboard — powered by Apache Kafka, Apache Airflow, Snowflake, and dbt.

---

## 🏗️ Architecture

![Architecture Diagram](ArchitectureProjet.png)

The pipeline flows through **6 layers**:

1. **REST API** — Live e-commerce data source (users, products, categories, orders)
2. **Apache Airflow Producer DAG** — Fetches from the API and publishes JSON messages to Kafka topics
3. **Apache Kafka** — 4 topics act as the message buffer (`users_raw`, `products_raw`, `categories_raw`, `orders_raw`)
4. **Airflow Consumer DAG + Python** — Reads from Kafka and upserts records into Snowflake using a `MERGE INTO` strategy
5. **Snowflake + dbt** — Raw data lands in the `RAW` schema; dbt transforms and deduplicates it into clean `DIM_*` and `FCT_*` tables in the `ANALYTICS` schema
6. **Power BI** — Connects directly to Snowflake ANALYTICS, implements a Star Schema, and renders the final dashboard

---

## 🗄️ Data Model

![Data Model](dataModel.png)

The warehouse follows a classic **Star Schema**:

| Table | Schema | Description |
|---|---|---|
| `RAW_USERS` | `RAW` | Raw ingestion from `/users` API |
| `RAW_PRODUCTS` | `RAW` | Raw ingestion from `/products` API |
| `RAW_CATEGORIES` | `RAW` | Raw ingestion from `/categories` API |
| `RAW_ORDERS` | `RAW` | Raw ingestion from `/orders` API |
| `DIM_USERS` | `ANALYTICS` | Clean, deduplicated customer dimension (216 rows) |
| `DIM_PRODUCTS` | `ANALYTICS` | Clean, deduplicated product+category dimension (69 rows) |
| `FCT_ORDERS` | `ANALYTICS` | Central fact table of all transactions (39 rows) |

**Relationships:**
```
DIM_USERS (1) ──────▶ (*) FCT_ORDERS (*) ◀────── (1) DIM_PRODUCTS
```

All staging models use Snowflake's `QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ingested_at DESC) = 1` to guarantee uniqueness in the dimension tables.

---

## 📊 Power BI Dashboard

![Power BI Dashboard](PowerBIDahbaord.png)

The dashboard connects directly to `ECOMMERCE_DW.ANALYTICS` and features:

**🔢 KPI Cards:**
- **Total Revenue** — Sum of all order amounts
- **Total Orders** — Count of unique transactions
- **Average Order Value (AOV)** — Revenue ÷ Orders
- **Active Purchasers** — Distinct customers who placed at least one order

**📈 Visuals:**
- **Smooth Area Chart** — Revenue trend over time
- **Scatter Plot** — Product performance (Orders vs Revenue per product)
- **Ribbon Chart** — Revenue breakdown by category over time
- **VIP Customer Leaderboard** — Table with live avatars, Lifetime Value, spend by category, and Favorite Category
- **Customer Loyalty Funnel** — Active Purchasers → Repeat Customers → At-Risk Customers (60-day churn warning)

**🧮 Key DAX Measures:** `Total Revenue`, `Average Order Value`, `Active Purchasers`, `Repeat Customers`, `Customers at Risk (60 Days)`, `Avg Items Per Cart`, `Revenue Per User`, `Running Total Revenue (Pareto)`, `Spend on Clothes`, `Spend on Electronics`, `Favorite Category`.

---

## 🗂️ Project Structure

```
dbtProj/
├── docker-compose.yml              # Spins up Kafka, Zookeeper, and Airflow
├── requirements_airflow.txt        # Python dependencies for Airflow workers
├── .env                            # ⚠️ Snowflake credentials — NOT committed to Git
├── ArchitectureProjet.png          # Architecture diagram
├── dataModel.png                   # Data model diagram
├── PowerBIDahbaord.png             # Dashboard screenshot
│
├── dags/                           # Airflow DAG definitions
│   ├── ecommerce_producer_dag.py   # REST API → Kafka
│   └── ecommerce_consumer_dag.py   # Kafka → Snowflake
│
├── producer/                       # REST API client
│   └── api_client.py
│
├── consumer/                       # Kafka consumer & Snowflake loader
│   ├── kafka_consumer.py           # Reads from Kafka topics
│   └── snowflake_loader.py         # MERGE/upsert logic for Snowflake
│
└── ecommerce_dbt/                  # dbt transformation project
    ├── dbt_project.yml             # dbt config (materialized: table)
    └── models/
        ├── staging/                # Raw → cleaned & deduplicated
        │   ├── sources.yml
        │   ├── stg_users.sql
        │   ├── stg_products.sql
        │   ├── stg_categories.sql
        │   └── stg_orders.sql
        └── marts/                  # Business-ready Star Schema tables
            ├── dim_users.sql
            ├── dim_products.sql
            └── fct_orders.sql
```

---

## 🚀 How to Run

### Prerequisites
- Docker Desktop
- Python 3.9+
- Snowflake Account
- Power BI Desktop

### 1. Clone & Configure
```bash
git clone <your-repo-url>
cd dbtProj
```

Create a `.env` file in the project root (this is gitignored — never commit it):
```env
SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=your_account_id
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=ECOMMERCE_DW
SNOWFLAKE_SCHEMA=RAW
```

### 2. Start the Infrastructure
```bash
docker-compose up -d
```
This starts **Zookeeper**, **Kafka**, and the full **Airflow** stack (webserver + scheduler + worker).

### 3. Run the Pipeline
1. Open Airflow at `http://localhost:8080`
2. Trigger **`ecommerce_producer_dag`** — fetches API data and publishes to Kafka topics.
3. Trigger **`ecommerce_snowflake_consumer`** — reads from Kafka and loads into Snowflake RAW tables.

### 4. Run dbt Transformations
```bash
cd ecommerce_dbt
dbt run
```
This rebuilds all `STG_*`, `DIM_*`, and `FCT_*` tables in Snowflake `ANALYTICS` schema.

### 5. Connect Power BI
- Go to **Home → Get Data → Snowflake**
- **Server:** `your-account.snowflakecomputing.com`
- **Database:** `ECOMMERCE_DW`
- **Schema:** `ANALYTICS`
- Load `DIM_USERS`, `DIM_PRODUCTS`, and `FCT_ORDERS`
- In Model View, create relationships:
  - `DIM_USERS[USER_ID] (1) → FCT_ORDERS[USER_ID] (*)`
  - `DIM_PRODUCTS[PRODUCT_ID] (1) → FCT_ORDERS[PRODUCT_ID] (*)`

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow |
| Message Broker | Apache Kafka + Zookeeper |
| Containerization | Docker & Docker Compose |
| Data Warehouse | Snowflake |
| Data Transformation | dbt (data build tool) |
| Analytics & BI | Microsoft Power BI |
| Language | Python 3.9 |
