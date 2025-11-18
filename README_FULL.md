# Snowpark Churn Prediction Project - Complete Guide

## Overview

End-to-end **customer churn prediction** system built on **Snowflake** using **Snowpark Python** for programmatic data transformation, machine learning model training with **Snowpark ML**, and production deployment. This project demonstrates:

- **Data Transformation** with Snowpark DataFrames (lazy/eager execution, aggregations, joins)
- **Feature Engineering** with server-side RFM (Recency, Frequency, Monetary) analysis
- **Machine Learning** with XGBoost via Snowpark ML, model registry, and evaluation
- **Forecasting** with Auto-ARIMA for revenue/orders/churn rate predictions
- **Visualization** with Streamlit dashboard for KPIs and model insights
- **Production Automation** with Tasks, Streams, and Python Stored Procedures

**Use Case:** A data scientist needs to build a customer churn prediction model. This project uses Snowpark to create the complete data pre-processing pipeline, train/evaluate/register ML models, and deploy predictions—all within Snowflake's secure environment.

---

## Table of Contents

1. [Learning Objectives](#learning-objectives)
2. [Quick Start Guide](#quick-start-guide)
3. [Architecture Overview](#architecture-overview)
4. [Snowpark Fundamentals](#snowpark-fundamentals)
5. [Project Structure & Learning Path](#project-structure--learning-path)
6. [Snowpark DataFrame API Reference](#snowpark-dataframe-api-reference)
7. [Teaching Notes](#teaching-notes)
8. [Troubleshooting](#troubleshooting)
9. [Production Deployment](#production-deployment)

---

## Learning Objectives

This project covers key Snowpark concepts from foundational to advanced:

### 1. **Snowpark Fundamentals & Data Transformation**

**Core Concepts:**
- **Snowpark Architecture**: Client vs. Server execution model
- **DataFrame API**: Programmatic data manipulation (Select, Filter, Join, GroupBy)
- **Lazy vs. Eager Execution**: Understanding `.collect()`, `.show()`, and server-side pushdown
- **Aggregations**: Complex aggregations with Window functions and server-side compute

**Hands-on Labs:**
1. Set up a Python environment with Snowpark library (`00_setup/`)
2. Connect to Snowflake and create Snowpark DataFrames from tables
3. Use DataFrame operations to find top 10 selling products (e.g., sales analysis)
4. Join sales data with product/customer dimension DataFrames
5. Build data pre-processing script for ML model (RFM feature engineering)

**Example Use Case:** Analyze transaction data from `SNOWFLAKE_RAW_DATA` table:
- Filter high-value transactions (QUANTITY > 100)
- Group by customer and calculate total revenue
- Join with customer dimension to enrich data
- Identify top 10 customers by revenue

### 2. **Feature Engineering with Snowpark**

**Core Concepts:**
- Server-side RFM analysis with Window functions and aggregations
- Churn label creation with behavioral rules
- Schema validation and defensive data quality checks
- Production-grade JSON sanitization (NaN/Inf handling)

**Hands-on Labs:**
1. Compute RFM metrics (Recency, Frequency, Monetary) from transaction data
2. Create ML-focused aggregations (MAX_ORDER_VALUE, AVG_ITEMS_PER_ORDER, etc.)
3. Generate churn labels with simple + behavioral rules
4. Validate feature distributions and detect missing values

**Example Use Case:** Build customer RFM features for churn prediction:
- Recency: Days since last purchase
- Frequency: Number of orders in timeframe
- Monetary: Total revenue per customer
- Derived features: Average order value, revenue per day, items per order

### 3. **Machine Learning with Snowpark ML**

**Core Concepts:**
- XGBoost model training with Snowpark ML XGBClassifier
- Model evaluation with classification metrics and business impact analysis
- Model registry with semantic versioning and metadata tagging
- Production hardening: schema validation, error handling, smoke tests

**Hands-on Labs:**
1. Train XGBoost churn model with server-side data
2. Evaluate model performance (accuracy, precision, recall, F1, ROC-AUC)
3. Calculate business metrics (net benefit, ROI, cost savings)
4. Register model to Snowflake Model Registry with versioning

**Example Use Case:** Build customer churn prediction model:
- Training: 4,611 samples with 19 RFM features
- Evaluation: Accuracy ~69%, F1 ~66%, Recall ~100%
- Business impact: $151K net benefit, 394% ROI
- Registry: Semantic versioning (v1.0.0 → v1.1.0 → v1.2.0)

### 4. **Production Deployment**

**Core Concepts:**
- Python Stored Procedures for batch predictions and retraining
- Snowflake Tasks and Streams for automation
- Streamlit dashboard integration with Snowpark
- Forecasting with Auto-ARIMA and time series analysis

**Example Use Case:** Automate churn prediction pipeline:
- Stored Procedure: Batch predict on 10K customers
- Task: Schedule daily retraining and prediction
- Stream: Trigger predictions on new customer data
- Dashboard: Visualize churn risk and model performance

---

## Quick Start Guide

### Prerequisites
- Python 3.11+ installed
- Snowflake account with appropriate privileges (USAGE on warehouse/database/schema, CREATE TABLE/STAGE)
- Dataset: Online Retail II (Excel/CSV format in `data/` folder)

### Step-by-Step Setup

```powershell
# Navigate to project root
Set-Location D:\snowpark_churn_project

# 1) Create Python virtual environment and install dependencies
python -m venv .\00_setup\snowpark_env_311
.\00_setup\snowpark_env_311\Scripts\Activate.ps1
pip install -r .\requirements.txt

# 2) Configure Snowflake connection
# Edit config\connection_config.json with your credentials:
# {
#   "account": "your_account",
#   "user": "your_user",
#   "password": "your_password",
#   "role": "your_role",
#   "warehouse": "your_warehouse",
#   "database": "CHURN_DB",
#   "schema": "CHURN_SCHEMA"
# }
python .\src\00_setup\verify_setup.py

# 3) Data Ingestion: Load raw transaction data
# Option A: Excel (single sheet - default)
python .\src\01_data_ingestion\load_dataset_snowpark.py

# Option B: Excel (merge multiple sheets)
python .\src\01_data_ingestion\load_dataset_snowpark.py --merge-sheets

# Option C: CSV directly
python .\src\01_data_ingestion\load_dataset_snowpark.py --input-file .\data\online_retail_II.csv

# 4) Feature Engineering: Compute RFM features and churn labels
python .\src\02_feature_engineering\compute_rfm_snowpark.py
python .\src\02_feature_engineering\create_churn_labels.py

# 5) Model Training & Evaluation: Train XGBoost model, evaluate, and register
python .\src\03_ml_model\train_churn_model.py
python .\src\03_ml_model\evaluate_model.py
python .\src\03_ml_model\register_model.py --force

# 6) Forecasting (Optional): Build time series and train forecasts
python .\src\06_forecasting\build_timeseries.py

# Fast forecasting (recommended - exponential smoothing, ~5 sec per series)
python .\src\06_forecasting\train_forecast_fast.py --series revenue --granularity weekly --horizon 8
python .\src\06_forecasting\train_forecast_fast.py --series orders --granularity weekly --horizon 8
python .\src\06_forecasting\train_forecast_fast.py --series churn_rate --granularity weekly --horizon 8

# OR: Advanced forecasting (auto_arima, ~5-10 min per series)
# python .\src\06_forecasting\train_forecast.py --series revenue --granularity weekly --horizon 12

# 7) Launch Streamlit Dashboard
streamlit run .\src\05_visualization\streamlit_dashboard.py
```

### Expected Results
- ✅ Raw transaction data loaded (~806K rows)
- ✅ RFM features computed (~5.8K customers with 26 features)
- ✅ Churn labels created with behavioral rules
- ✅ XGBoost model trained (~4.6K training samples, 19 features)
- ✅ Model registered to Snowflake (v1.4.0 with real data, 69% accuracy, 100% recall)
- ✅ Forecasts generated (8 periods × 3 series = 24 records, ~10 seconds total)
- ✅ Dashboard accessible at `http://localhost:8501`

---

## Architecture Overview

### High-Level Data Flow
```
Raw Data (Excel/CSV)
    ↓
[01_data_ingestion] → SNOWFLAKE_RAW_DATA (stage + table)
    ↓
[02_feature_engineering] → RFM_FEATURES + CHURN_LABELS
    ↓
[03_ml_model] → XGBoost Model (Snowpark ML) → MODEL_REGISTRY
    ↓
[05_visualization] → Streamlit Dashboard
    ↓
[04_automation_pipeline] → Tasks + Streams + Stored Procedures (Production)
```

### Key Technologies
- **Snowpark Python**: Client-side SDK for server-side data processing
- **Snowpark ML**: XGBoost training and model registry
- **Snowflake Features**: Stages, COPY INTO, Window functions, Tasks, Streams, Stored Procedures
- **Visualization**: Streamlit with Snowpark connector
- **Forecasting**: Auto-ARIMA with pmdarima library

### Snowpark Architecture: Client vs. Server

**Client-side** (your Python environment):
- Snowpark DataFrame operations are constructed as a DAG (Directed Acyclic Graph)
- No data transfers until `.collect()`, `.show()`, or materialization
- Lazy evaluation: DataFrames represent query plans, not actual data
- Lightweight SDK: Only query plan is sent to Snowflake

**Server-side** (Snowflake warehouse):
- Query plan executed when triggered (`.collect()`)
- All aggregations, joins, Window functions run in Snowflake's compute
- Only final results returned to client
- Massive scalability with warehouse compute (X-Small to 6X-Large)
- No data egress until explicitly requested

**Visual Diagram:**
```
┌─────────────────────────────────────────────────────────────┐
│  CLIENT (Python Environment)                                │
│                                                              │
│  df = session.table("SALES")           ← Lazy (no query)    │
│  df_filtered = df.filter(...)          ← Lazy (no query)    │
│  df_agg = df_filtered.group_by(...)    ← Lazy (no query)    │
│                                                              │
│  results = df_agg.collect()            ← EAGER! Sends query │
│         │                                                    │
└─────────┼────────────────────────────────────────────────────┘
          │
          │ SQL Query Plan (optimized)
          ▼
┌─────────────────────────────────────────────────────────────┐
│  SERVER (Snowflake Warehouse)                               │
│                                                              │
│  ┌────────────────────────────────────────────────────┐    │
│  │ 1. Parse query plan                                │    │
│  │ 2. Optimize execution (pushdown, pruning)          │    │
│  │ 3. Execute on distributed compute                  │    │
│  │ 4. Return final results (only!)                    │    │
│  └────────────────────────────────────────────────────┘    │
│         │                                                    │
└─────────┼────────────────────────────────────────────────────┘
          │
          │ Final Results (small)
          ▼
┌─────────────────────────────────────────────────────────────┐
│  CLIENT                                                      │
│  results = [Row(CUSTOMER_ID=1, TOTAL=5000), ...]           │
└─────────────────────────────────────────────────────────────┘
```

**Example:**
```python
# Client: Build query plan (lazy)
df = session.table("RFM_FEATURES")  # No query executed
df_filtered = df.filter(col("MONETARY") > 1000)  # Still lazy
df_agg = df_filtered.group_by("CUSTOMER_ID").agg(sum("MONETARY"))  # Still lazy

# Server: Execute query and return results (eager)
results = df_agg.collect()  # NOW query executes in Snowflake
# Only final aggregated results returned to client (not all raw data!)
```

**Benefits:**
- ✅ Minimal data transfer (only final results)
- ✅ Leverage Snowflake's distributed compute
- ✅ Automatic query optimization
- ✅ No need to manage infrastructure
- ✅ Scale compute independently from storage

See detailed diagrams in `docs/ARCHITECTURE.md` (Mermaid: pipeline, client/server, forecasting, registry, Streamlit).

---

## Snowpark Fundamentals

### 1. Creating a Snowpark Session

```python
from snowflake.snowpark import Session
import json

# Load connection config
with open('config/connection_config.json') as f:
    conn_params = json.load(f)

# Create session
session = Session.builder.configs(conn_params).create()

# Verify connection
print(session.sql("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()").collect())
```

### 2. Snowpark DataFrame Basics

#### Creating DataFrames
```python
# From existing table
df = session.table("SNOWFLAKE_RAW_DATA")

# From SQL query
df = session.sql("SELECT * FROM SNOWFLAKE_RAW_DATA WHERE QUANTITY > 0")

# From pandas (upload to Snowflake)
import pandas as pd
pdf = pd.DataFrame({'A': [1, 2, 3], 'B': [4, 5, 6]})
df = session.create_dataframe(pdf)
df.write.mode("overwrite").save_as_table("MY_TABLE")
```

#### Selection & Filtering
```python
from snowflake.snowpark.functions import col, lit

# Select columns
df.select("INVOICE", "CUSTOMER_ID", "QUANTITY", "PRICE")
df.select(col("INVOICE"), col("CUSTOMER_ID"))

# Filter rows
df.filter(col("QUANTITY") > 10)
df.filter((col("PRICE") > 100) & (col("COUNTRY") == "UK"))
df.where(col("INVOICE_DATE") >= "2010-01-01")  # where() is alias for filter()

# Add/modify columns
df.with_column("TOTAL", col("QUANTITY") * col("PRICE"))
df.with_column("DISCOUNT_PRICE", col("PRICE") * lit(0.9))
```

#### Joins
```python
# Inner join
df_sales = session.table("SALES")
df_products = session.table("PRODUCTS")
df_joined = df_sales.join(df_products, df_sales["STOCK_CODE"] == df_products["STOCK_CODE"])

# Left outer join
df_customers = session.table("CUSTOMERS")
df_orders = session.table("ORDERS")
df_left = df_customers.join(df_orders, "CUSTOMER_ID", how="left")

# Multiple join conditions
df1.join(df2, (df1["KEY1"] == df2["KEY1"]) & (df1["KEY2"] == df2["KEY2"]))
```

#### Aggregations
```python
from snowflake.snowpark.functions import sum, avg, count, max, min

# Simple aggregation
df.agg(sum("REVENUE"), avg("QUANTITY"), count("INVOICE"))

# Group by
df.group_by("CUSTOMER_ID").agg(
    sum("REVENUE").alias("TOTAL_REVENUE"),
    count("INVOICE").alias("ORDER_COUNT"),
    max("INVOICE_DATE").alias("LAST_PURCHASE_DATE")
)

# Multiple grouping columns
df.group_by("COUNTRY", "YEAR").agg(sum("REVENUE"))
```

#### Window Functions
```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import row_number, lag, sum, datediff

# Partition by customer, order by date
w = Window.partition_by("CUSTOMER_ID").order_by("INVOICE_DATE")

# Row number within partition
df.with_column("ROW_NUM", row_number().over(w))

# Running total
df.with_column("RUNNING_TOTAL", sum("REVENUE").over(w))

# Days since previous purchase
df.with_column("DAYS_SINCE_PREV", 
    datediff("day", lag("INVOICE_DATE", 1).over(w), col("INVOICE_DATE")))

# Rank customers by revenue
w_rank = Window.partition_by("COUNTRY").order_by(col("REVENUE").desc())
df.with_column("REVENUE_RANK", row_number().over(w_rank))
```

### 3. Lazy vs. Eager Execution

**Lazy Execution** (default):
```python
# Build query plan (no data transfer)
df1 = session.table("SALES")  # Lazy
df2 = df1.filter(col("REVENUE") > 1000)  # Lazy
df3 = df2.group_by("CUSTOMER_ID").agg(sum("REVENUE"))  # Lazy
# No query executed yet! Only a query plan is constructed.

# Query plan is optimized by Snowflake before execution
```

**Eager Execution** (triggers query):
```python
# 1. .collect() - Return all rows as list
results = df3.collect()  # Returns: [Row(CUSTOMER_ID=1, SUM=5000), ...]
for row in results:
    print(row["CUSTOMER_ID"], row["SUM"])

# 2. .show() - Print first N rows (default 10)
df3.show(20)  # Print first 20 rows to console

# 3. .count() - Return row count
num_rows = df3.count()  # Returns: int

# 4. .save_as_table() - Create table in Snowflake
df3.write.mode("overwrite").save_as_table("CUSTOMER_REVENUE")  # Materialized in Snowflake

# 5. .to_pandas() - Convert to pandas DataFrame (download all data)
pdf = df3.to_pandas()  # Returns: pandas DataFrame
```

**Best Practice:**
- Use lazy operations to build complex transformations
- Only call eager operations when you need results
- Minimize `.collect()` calls with large datasets
- Use `.show(10)` for debugging instead of `.collect()`

### 4. Practical Example: Top 10 Selling Products

```python
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, sum, count, desc
import json

# 1. Create session
with open('config/connection_config.json') as f:
    conn_params = json.load(f)
session = Session.builder.configs(conn_params).create()

# 2. Load sales data
df_sales = session.table("SNOWFLAKE_RAW_DATA")

# 3. Filter for last month (example: December 2011)
df_last_month = df_sales.filter(
    (col("INVOICE_DATE") >= "2011-12-01") & 
    (col("INVOICE_DATE") < "2012-01-01")
)

# 4. Calculate total quantity sold per product
df_product_sales = df_last_month.group_by("STOCK_CODE", "DESCRIPTION").agg(
    sum(col("QUANTITY")).alias("TOTAL_QUANTITY"),
    count("INVOICE").alias("NUM_ORDERS"),
    sum(col("QUANTITY") * col("PRICE")).alias("TOTAL_REVENUE")
)

# 5. Sort by quantity and get top 10
top_10_products = df_product_sales.order_by(col("TOTAL_QUANTITY").desc()).limit(10)

# 6. Execute query and display results
print("Top 10 Selling Products (Last Month):")
top_10_products.show()

# 7. Join with product dimension (if exists)
df_products = session.table("DIM_PRODUCTS")  # Assuming you have this
df_enriched = top_10_products.join(
    df_products, 
    "STOCK_CODE", 
    how="left"
).select(
    "STOCK_CODE",
    "DESCRIPTION",
    "TOTAL_QUANTITY",
    "TOTAL_REVENUE",
    df_products["CATEGORY"],
    df_products["SUPPLIER"]
)

df_enriched.show()

# 8. Save results to table for later use
df_enriched.write.mode("overwrite").save_as_table("TOP_10_PRODUCTS_LAST_MONTH")
print("✅ Results saved to TOP_10_PRODUCTS_LAST_MONTH")

# Close session
session.close()
```

---

## Project Structure & Learning Path

### Module 1: Environment Setup (`00_setup/`)

**Purpose:** Configure Python environment and verify Snowflake connectivity

**Key Files:**
- `connection_config.json` — Snowflake credentials
- `verify_setup.py` — Connection test and dependency validation

**Learning Concepts:**
- Snowpark Session creation
- Connection parameter management
- Environment validation

**How to run:**
```powershell
python .\src\00_setup\verify_setup.py
```

---

### Module 2: Data Ingestion (`01_data_ingestion/`)

**Purpose:** Load raw transaction data from Excel/CSV into Snowflake

**Key Files:**
- `load_dataset_snowpark.py` — Main ingestion script with PUT/COPY INTO
- `upload_to_snowflake.sql` — Stage, file format, and table DDL

**Learning Concepts:**
- **Snowpark file staging** (PUT command)
- **COPY INTO** for bulk loading
- **File format specifications** (CSV, Excel)
- **Data quality validation** with Snowpark DataFrames

**Code Example:**
```python
# Stage file (local → Snowflake internal stage)
session.file.put("data/online_retail_II.csv", "@MY_STAGE", auto_compress=False)

# Create file format
session.sql("""
    CREATE OR REPLACE FILE FORMAT CSV_FORMAT
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    NULL_IF = ('NULL', '')
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
""").collect()

# Copy into table (stage → table)
session.sql("""
    COPY INTO SNOWFLAKE_RAW_DATA
    FROM @MY_STAGE/online_retail_II.csv
    FILE_FORMAT = CSV_FORMAT
    ON_ERROR = 'CONTINUE'
""").collect()

# Validate data
df = session.table("SNOWFLAKE_RAW_DATA")
print(f"✅ Loaded {df.count()} rows")
df.describe().show()
```

**How to run:**
```powershell
# Single sheet (default)
python .\src\01_data_ingestion\load_dataset_snowpark.py

# Merge all sheets
python .\src\01_data_ingestion\load_dataset_snowpark.py --merge-sheets
```

**Expected Output:**
- ✅ ~806K rows loaded into `SNOWFLAKE_RAW_DATA`
- ✅ Data quality report (nulls, duplicates, value ranges)
- ✅ Execution time: ~15-30 seconds

---

### Module 3: Feature Engineering (`02_feature_engineering/`)

**Purpose:** Compute ML-ready RFM features using server-side aggregations

**Key Files:**
- `compute_rfm_snowpark.py` — RFM (Recency, Frequency, Monetary) feature computation
- `create_churn_labels.py` — Churn label generation with behavioral rules

**Learning Concepts:**
- **Snowpark Window functions** for time-based calculations
- **Complex aggregations** with GroupBy
- **Lazy vs. Eager execution** patterns
- **DataFrame schema validation**

**RFM Feature Engineering Code:**
```python
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, sum, count, max, min, avg, datediff, current_date, lit, when
from snowflake.snowpark.window import Window

# Load raw data
df_raw = session.table("SNOWFLAKE_RAW_DATA")

# Filter valid transactions (positive quantity, non-null customer)
df_valid = df_raw.filter(
    (col("QUANTITY") > 0) & 
    (col("PRICE") > 0) & 
    (col("CUSTOMER_ID").isNotNull())
)

# Calculate revenue
df_with_revenue = df_valid.with_column("REVENUE", col("QUANTITY") * col("PRICE"))

# Get analysis date (latest invoice date + 1 day)
latest_date = df_with_revenue.agg(max("INVOICE_DATE")).collect()[0][0]
analysis_date = latest_date + timedelta(days=1)

# Calculate Recency (days since last purchase)
df_recency = df_with_revenue.group_by("CUSTOMER_ID").agg(
    datediff("day", max("INVOICE_DATE"), lit(analysis_date)).alias("RECENCY")
)

# Calculate Frequency (number of unique orders)
df_frequency = df_with_revenue.group_by("CUSTOMER_ID").agg(
    count(col("INVOICE").distinct()).alias("FREQUENCY")
)

# Calculate Monetary (total revenue)
df_monetary = df_with_revenue.group_by("CUSTOMER_ID").agg(
    sum("REVENUE").alias("MONETARY")
)

# Join RFM metrics
df_rfm = df_recency \
    .join(df_frequency, "CUSTOMER_ID") \
    .join(df_monetary, "CUSTOMER_ID")

# Add ML-focused aggregations
df_agg = df_with_revenue.group_by("CUSTOMER_ID").agg(
    max("REVENUE").alias("MAX_ORDER_VALUE"),
    min("REVENUE").alias("MIN_ORDER_VALUE"),
    avg("REVENUE").alias("AVG_ORDER_VALUE"),
    sum("QUANTITY").alias("TOTAL_ITEMS_PURCHASED"),
    count("INVOICE").alias("NUM_ORDERS")
)

# Derived features
df_rfm_enhanced = df_rfm.join(df_agg, "CUSTOMER_ID")
df_rfm_enhanced = df_rfm_enhanced.with_column(
    "AVG_ITEMS_PER_ORDER", 
    col("TOTAL_ITEMS_PURCHASED") / col("NUM_ORDERS")
)
df_rfm_enhanced = df_rfm_enhanced.with_column(
    "REVENUE_PER_DAY",
    when(col("RECENCY") > 0, col("MONETARY") / col("RECENCY")).otherwise(lit(0))
)

# Save to table (server-side materialization)
df_rfm_enhanced.write.mode("overwrite").save_as_table("RFM_FEATURES")
print("✅ RFM features saved to RFM_FEATURES table")
```

**How to run:**
```powershell
python .\src\02_feature_engineering\compute_rfm_snowpark.py
python .\src\02_feature_engineering\create_churn_labels.py
```

**Expected Output:**
- ✅ ~5.8K customers with 26 RFM features in `RFM_FEATURES` table
- ✅ Churn labels in `CHURN_LABELS` table
- ✅ Execution time: ~25-40 seconds
- ✅ Features include: RECENCY, FREQUENCY, MONETARY, MAX_ORDER_VALUE, MIN_ORDER_VALUE, TOTAL_ITEMS_PURCHASED, AVG_ITEMS_PER_ORDER, REVENUE_PER_TRANSACTION, AVG_DAYS_BETWEEN_PURCHASES, etc.

---

### Module 4: Machine Learning (`03_ml_model/`)

**Purpose:** Train, evaluate, and register XGBoost churn prediction model

**Key Files:**
- `train_churn_model.py` — XGBoost training with Snowpark ML
- `evaluate_model.py` — Model evaluation with classification metrics
- `register_model.py` — Model registry with semantic versioning

**Learning Concepts:**
- **Snowpark ML XGBClassifier** API
- **Server-side model training**
- **Model serialization** (joblib) and conversion (`to_xgboost()`, `to_sklearn()`)
- **Model registry** with metadata and tags
- **Production hardening**: schema validation, JSON sanitization, smoke tests

**Training Code Example:**
```python
from snowflake.ml.modeling.xgboost import XGBClassifier
import joblib

# Load training data (already split in Snowflake)
df_train = session.table("CHURN_TRAINING_DATA")
df_test = session.table("CHURN_TEST_DATA")

# Define features and target
feature_cols = [
    "RECENCY", "FREQUENCY", "MONETARY", 
    "AVG_ORDER_VALUE", "MAX_ORDER_VALUE", 
    "TOTAL_ITEMS_PURCHASED", "AVG_ITEMS_PER_ORDER",
    # ... more features
]
target_col = "CHURNED"

# Train XGBoost model (server-side execution)
model = XGBClassifier(
    n_estimators=100,
    max_depth=6,
    learning_rate=0.1,
    scale_pos_weight=2.0,  # Handle class imbalance
    random_state=42
)

print("Training model on Snowflake...")
model.fit(df_train, feature_cols, target_col)
print("✅ Model trained successfully")

# Save model locally
model_dir = Path("models") / f"churn_model_{timestamp}"
model_dir.mkdir(parents=True, exist_ok=True)
joblib.dump(model, model_dir / "model.joblib")

# Save metadata
metadata = {
    'model_type': 'XGBClassifier',
    'n_features': len(feature_cols),
    'feature_names': feature_cols,
    'train_samples': df_train.count(),
    'test_samples': df_test.count(),
    'hyperparameters': {
        'n_estimators': 100,
        'max_depth': 6,
        'learning_rate': 0.1,
        'scale_pos_weight': 2.0
    }
}
with open(model_dir / "metadata.json", 'w') as f:
    json.dump(metadata, f, indent=2)

print(f"✅ Model artifacts saved to {model_dir}")
```

**Evaluation Code Example:**
```python
# Load model
model = joblib.load("models/latest/model.joblib")

# Predict on test set
df_test = session.table("CHURN_TEST_DATA")
predictions = model.predict(df_test, feature_cols)

# Calculate metrics (server-side)
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score

y_true = df_test.select(target_col).to_pandas()[target_col]
y_pred = predictions.to_pandas()["PREDICTION"]

metrics = {
    'accuracy': accuracy_score(y_true, y_pred),
    'precision': precision_score(y_true, y_pred),
    'recall': recall_score(y_true, y_pred),
    'f1_score': f1_score(y_true, y_pred)
}

print(f"Accuracy:  {metrics['accuracy']:.4f}")
print(f"Precision: {metrics['precision']:.4f}")
print(f"Recall:    {metrics['recall']:.4f}")
print(f"F1-Score:  {metrics['f1_score']:.4f}")

# Calculate business metrics
# Assume: $100 to retain churned customer, $500 cost if churn undetected
retention_cost = 100
churn_cost = 500

tn, fp, fn, tp = confusion_matrix(y_true, y_pred).ravel()
cost_without_model = (tp + fn) * churn_cost  # All churns undetected
cost_with_model = (tp * retention_cost) + (fn * churn_cost)  # Detect and retain
net_benefit = cost_without_model - cost_with_model
roi = (net_benefit / cost_with_model) * 100

print(f"\n💰 Business Impact:")
print(f"Net Benefit: ${net_benefit:,.0f}")
print(f"ROI: {roi:.1f}%")
```

**How to run:**
```powershell
python .\src\03_ml_model\train_churn_model.py
python .\src\03_ml_model\evaluate_model.py
python .\src\03_ml_model\register_model.py --force
```

**Expected Output:**
- ✅ Model trained: ~4.6K training samples, 19 features, ~212 seconds
- ✅ Evaluation metrics: Accuracy ~0.69, F1 ~0.66, Recall ~1.0
- ✅ Business impact: $151,550 net benefit, 394% ROI
- ✅ Model registered: v1.0.0 → v1.1.0 → v1.2.0 (semantic versioning)
- ✅ Artifacts saved: `model.joblib`, `scaler.joblib`, `features.json`, `metadata.json`
- ✅ Plots generated: confusion matrix, ROC curve, PR curve, feature importance

---

### Module 5: Visualization (`05_visualization/`)

**Purpose:** Interactive Streamlit dashboard for KPIs and model insights

**Key Files:**
- `streamlit_dashboard.py` — Main dashboard with Snowpark integration

**How to run:**
```powershell
streamlit run .\src\05_visualization\streamlit_dashboard.py
```

**Dashboard Features:**
- 📊 KPI Cards: Total customers, churned customers, churn rate, revenue at risk
- 📈 Model Performance: Confusion matrix, ROC curve, feature importance
- 🔮 Forecasts: Revenue, orders, and churn rate predictions
- 🎯 Customer Segmentation: RFM analysis and risk scoring

---

### Module 6: Production Automation (`04_automation_pipeline/`) [Optional]

**Purpose:** Automate predictions and retraining with Snowflake Tasks/Streams/Stored Procedures

**Key Files:**
- `sp_predict_churn.py` — Python Stored Procedure for batch predictions
- `sp_retrain_model.py` — Python Stored Procedure for model retraining

**How to run:**
```powershell
# Deploy stored procedures
python .\src\04_automation_pipeline\sp_predict_churn.py

# Call in Snowflake
-- CALL SP_PREDICT_CHURN(10000);
```

---

## Snowpark DataFrame API Reference

### Selection & Filtering
```python
# Select columns
df.select("COL1", "COL2", "COL3")
df.select(col("COL1"), col("COL2"))

# Filter rows
df.filter(col("QUANTITY") > 10)
df.filter((col("PRICE") > 100) & (col("COUNTRY") == "UK"))
df.where(col("INVOICE_DATE") >= "2010-01-01")

# Add/rename columns
df.with_column("NEW_COL", col("COL1") + col("COL2"))
df.with_column_renamed("OLD_NAME", "NEW_NAME")
```

### Joins
```python
# Inner join
df1.join(df2, df1["KEY"] == df2["KEY"])
df1.join(df2, "KEY")  # Shorthand for same column name

# Outer joins
df1.join(df2, "KEY", how="left")
df1.join(df2, "KEY", how="right")
df1.join(df2, "KEY", how="outer")
```

### Aggregations
```python
from snowflake.snowpark.functions import sum, avg, count, max, min

# Simple aggregation
df.agg(sum("REVENUE"), avg("QUANTITY"))

# Group by
df.group_by("CUSTOMER_ID").agg(
    sum("REVENUE").alias("TOTAL"),
    count("*").alias("ORDERS")
)
```

### Window Functions
```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import row_number, lag, sum

# Define window
w = Window.partition_by("CUSTOMER_ID").order_by("DATE")

# Apply functions
df.with_column("ROW_NUM", row_number().over(w))
df.with_column("PREV_VALUE", lag("VALUE", 1).over(w))
df.with_column("RUNNING_TOTAL", sum("AMOUNT").over(w))
```

### Execution
```python
# Lazy (no query execution)
df_lazy = session.table("MY_TABLE").filter(col("X") > 10)

# Eager (execute query)
df_lazy.collect()  # Return all rows
df_lazy.show(10)  # Print first 10 rows
df_lazy.count()  # Return row count
df_lazy.to_pandas()  # Convert to pandas
df_lazy.write.save_as_table("OUTPUT_TABLE")  # Save to Snowflake
```

---

## Teaching Notes

### Where to Learn Each Concept

#### Snowpark Basics
- **Session & Connection**: `src/00_setup/verify_setup.py`
- **DataFrames (lazy/eager)**: `src/01_data_ingestion/load_dataset_snowpark.py`
- **Staging & File Loading**: `src/01_data_ingestion/` (PUT, COPY INTO)

#### Advanced Snowpark
- **Window Functions**: `src/02_feature_engineering/compute_rfm_snowpark.py` (lines 245-281)
- **Complex Aggregations**: `src/02_feature_engineering/compute_rfm_snowpark.py` (25+ features)
- **Schema Validation**: `src/03_ml_model/train_churn_model.py` (lines 183-221)

#### Snowpark ML
- **Model Training**: `src/03_ml_model/train_churn_model.py` (XGBClassifier API)
- **Model Registry**: `src/03_ml_model/register_model.py` (semantic versioning, VARIANT tags)
- **Model Evaluation**: `src/03_ml_model/evaluate_model.py` (metrics, feature importance)

#### Production Patterns
- **Stored Procedures**: `src/04_automation_pipeline/sp_predict_churn.py`
- **JSON Sanitization**: `src/utils/json_sanitizer.py` (NaN/Inf handling)
- **Error Handling**: All scripts include comprehensive try/except

---

## Troubleshooting

### Connection Issues
- Verify `config/connection_config.json` has correct credentials
- Check role has USAGE on warehouse/database/schema
- Test with: `python .\src\00_setup\verify_setup.py`

### Data Loading Errors
- Ensure file exists in `data/` folder
- Check file format (CSV vs Excel)
- Verify stage and file format in Snowflake: `LIST @MY_STAGE`

### Model Training Issues
- Validate RFM features exist: `SELECT COUNT(*) FROM RFM_FEATURES`
- Check for missing values: `SELECT * FROM RFM_FEATURES WHERE RECENCY IS NULL`
- Ensure sufficient samples (>1000 recommended)

### Dashboard Issues
- Verify Streamlit installed: `pip show streamlit`
- Check forecasts exist: `SELECT * FROM FORECASTS LIMIT 10`
- Ensure `st.set_page_config` is first line (already handled)

---

## Production Deployment

### Option 1: Manual Execution
```powershell
# Run pipeline manually on schedule
python .\src\02_feature_engineering\compute_rfm_snowpark.py
python .\src\03_ml_model\train_churn_model.py
python .\src\03_ml_model\register_model.py --force
```

### Option 2: Snowflake Tasks (Automated)
```sql
-- Create task for daily retraining
CREATE OR REPLACE TASK RETRAIN_CHURN_MODEL
  WAREHOUSE = CHURN_WH
  SCHEDULE = 'USING CRON 0 2 * * * America/Los_Angeles'  -- 2 AM daily
AS
  CALL SP_RETRAIN_CHURN_MODEL(0.75);

-- Enable task
ALTER TASK RETRAIN_CHURN_MODEL RESUME;
```

### Option 3: Stored Procedures + Streams (CDC)
```sql
-- Stream on RFM_FEATURES to detect new data
CREATE OR REPLACE STREAM RFM_STREAM ON TABLE RFM_FEATURES;

-- Task triggered when stream has data
CREATE OR REPLACE TASK PREDICT_NEW_CUSTOMERS
  WAREHOUSE = CHURN_WH
  WHEN SYSTEM$STREAM_HAS_DATA('RFM_STREAM')
AS
  CALL SP_PREDICT_CHURN(10000);
```

---

## 🎓 SNOWPARK MASTERCLASS - Complete Teaching Module

### Overview: Learn Snowpark from Scratch

This section provides a **student-friendly**, **instructor-led** deep dive into Snowpark concepts, architecture, and practical usage. Perfect for **data engineers**, **data scientists**, and **ML engineers** learning Snowflake's programmatic data processing framework.

---

### 📚 Module 1: What is Snowpark? (Foundation)

#### Simple Definition

**Snowpark** is Snowflake's **server-side compute framework** that allows you to:
- ✔ Write Python/Java/Scala code
- ✔ Execute computations **inside Snowflake's warehouse**
- ✔ Avoid data movement (no Extract-Load overhead)
- ✔ Leverage Snowflake's massively parallel processing

#### Why Does It Matter?

**❌ Old Method (ETL):**
```
Snowflake → Extract data → Python/Pandas → Process → Load back
(Slow, expensive, data governance issues)
```

**✅ Snowpark Method (ELT):**
```
Python Code → Snowpark translates to SQL → Executes in Snowflake
(Fast, cost-effective, data stays secure)
```

#### Key Benefits

| Benefit | Description |
|---------|-------------|
| **Performance** | Compute runs on Snowflake's distributed engine |
| **Zero Data Movement** | Data never leaves Snowflake |
| **Governance** | Use Snowflake's RBAC, masking, encryption |
| **Cost** | Pay only for warehouse compute (no egress) |
| **Scalability** | Automatically scales with warehouse size |

---

### 📚 Module 2: Client vs Server Architecture (Core Concept)

#### The Fundamental Principle

```
┌─────────────────┐         ┌──────────────────┐
│  Your Laptop    │         │   Snowflake      │
│  (Client)       │────────▶│   (Server)       │
│                 │         │                  │
│  Build Query    │         │  Execute SQL     │
│  Plan           │         │  Return Results  │
└─────────────────┘         └──────────────────┘
```

#### What Runs Where?

| Operation | Runs On | Example |
|-----------|---------|---------|
| `.table()` | Client | Create DataFrame reference |
| `.filter()` | Client | Add WHERE to query plan |
| `.select()` | Client | Add SELECT to query plan |
| `.groupBy()` | Client | Add GROUP BY to query plan |
| **`.collect()`** | **Server** | **Execute SQL, return data** |
| **`.show()`** | **Server** | **Execute SQL, print results** |

#### Lazy vs Eager Execution

**Lazy Execution** (Default):
```python
df = session.table("RAW_ONLINE_RETAIL")  # No SQL yet
df = df.filter(col("QUANTITY") > 0)      # No SQL yet
df = df.select("CUSTOMER_ID", "PRICE")   # No SQL yet
# Nothing has executed! Just building a query plan.
```

**Eager Execution** (Triggers):
```python
df.collect()  # ✅ SQL runs NOW
df.show()     # ✅ SQL runs NOW
df.count()    # ✅ SQL runs NOW
df.write.save_as_table("NEW_TABLE")  # ✅ SQL runs NOW
```

#### Why This Matters

**Performance Optimization:**
```python
# ❌ Bad: Multiple collects (3 round trips to Snowflake)
df1 = df.filter(col("PRICE") > 10).collect()
df2 = df.filter(col("QUANTITY") > 5).collect()
df3 = df.filter(col("COUNTRY") == "UK").collect()

# ✅ Good: Single collect (1 round trip)
df_filtered = df.filter(
    (col("PRICE") > 10) & 
    (col("QUANTITY") > 5) & 
    (col("COUNTRY") == "UK")
).collect()
```

---

### 📚 Module 3: Snowpark DataFrame API (Hands-On)

#### Creating DataFrames

**Method 1: From Existing Table**
```python
from snowflake.snowpark import Session

# Create session
session = Session.builder.configs(connection_params).create()

# Create DataFrame reference (lazy)
df = session.table("RAW_ONLINE_RETAIL")
print(type(df))  # <class 'snowflake.snowpark.dataframe.DataFrame'>
```

**Method 2: From SQL Query**
```python
df = session.sql("""
    SELECT CUSTOMER_ID, SUM(QUANTITY * PRICE) AS REVENUE
    FROM RAW_ONLINE_RETAIL
    WHERE QUANTITY > 0
    GROUP BY CUSTOMER_ID
""")
```

**Method 3: From Pandas (Small Data)**
```python
import pandas as pd

# Create pandas DataFrame
pdf = pd.DataFrame({
    'ID': [1, 2, 3],
    'NAME': ['Alice', 'Bob', 'Carol']
})

# Convert to Snowpark DataFrame
df = session.create_dataframe(pdf)
```

#### Selecting Columns

```python
from snowflake.snowpark.functions import col, lit

# Select specific columns
df.select("CUSTOMER_ID", "INVOICE", "PRICE")

# Select with expressions
df.select(
    col("CUSTOMER_ID"),
    col("QUANTITY") * col("PRICE").alias("TOTAL_AMOUNT"),
    lit("USD").alias("CURRENCY")
)

# Select with rename
df.select(
    col("CUSTOMER_ID").alias("CUSTOMER"),
    col("INVOICE_DATE").alias("DATE")
)
```

#### Filtering Rows

```python
# Simple filter
df.filter(col("QUANTITY") > 0)

# Multiple conditions (AND)
df.filter(
    (col("QUANTITY") > 0) & 
    (col("PRICE") > 10)
)

# Multiple conditions (OR)
df.filter(
    (col("COUNTRY") == "UK") | 
    (col("COUNTRY") == "USA")
)

# String operations
df.filter(col("INVOICE").startswith("C"))  # Cancellations
df.filter(col("DESCRIPTION").contains("GIFT"))

# Null handling
df.filter(col("CUSTOMER_ID").isNotNull())
df.filter(col("PRICE").isNull())
```

#### Adding Computed Columns

```python
from snowflake.snowpark.functions import when, lit

# Add new column
df = df.with_column(
    "TOTAL_AMOUNT", 
    col("QUANTITY") * col("PRICE")
)

# Conditional column
df = df.with_column(
    "IS_RETURN",
    when(col("QUANTITY") < 0, lit(1)).otherwise(lit(0))
)

# Multiple columns at once
df = df.with_columns([
    "REVENUE",
    "IS_HIGH_VALUE"
], [
    col("QUANTITY") * col("PRICE"),
    when(col("PRICE") > 100, lit(True)).otherwise(lit(False))
])
```

---

### 📚 Module 4: Joins & Aggregations (Advanced)

#### Joining DataFrames

```python
# Inner Join
customers = session.table("DIM_CUSTOMERS")
transactions = session.table("FACT_TRANSACTIONS")

result = transactions.join(
    customers,
    transactions["CUSTOMER_ID"] == customers["CUSTOMER_ID"],
    join_type="inner"
)

# Left Join (keep all transactions, even without customer match)
result = transactions.join(
    customers,
    transactions["CUSTOMER_ID"] == customers["CUSTOMER_ID"],
    join_type="left"
)

# Multiple join conditions
result = transactions.join(
    customers,
    (transactions["CUSTOMER_ID"] == customers["CUSTOMER_ID"]) &
    (transactions["COUNTRY"] == customers["COUNTRY"]),
    join_type="inner"
)
```

#### GroupBy Aggregations

```python
from snowflake.snowpark.functions import sum as sum_, avg, count, max as max_, min as min_

# Simple aggregation
df.group_by("CUSTOMER_ID").agg(
    sum_(col("QUANTITY") * col("PRICE")).alias("TOTAL_REVENUE")
)

# Multiple aggregations
df.group_by("CUSTOMER_ID").agg([
    sum_(col("QUANTITY") * col("PRICE")).alias("REVENUE"),
    count("INVOICE").alias("NUM_ORDERS"),
    avg(col("PRICE")).alias("AVG_PRICE"),
    max_(col("INVOICE_DATE")).alias("LAST_PURCHASE_DATE")
])

# Group by multiple columns
df.group_by(["COUNTRY", "CUSTOMER_ID"]).agg(
    sum_(col("QUANTITY")).alias("TOTAL_ITEMS")
)
```

---

### 📚 Module 5: Window Functions (Expert Level)

#### What are Window Functions?

Window functions perform calculations **across a set of rows** related to the current row, without collapsing rows like `GROUP BY`.

#### Ranking Functions

```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import row_number, rank, dense_rank, ntile

# Define window specification
window_spec = Window.partition_by("COUNTRY").order_by(col("REVENUE").desc())

# Row number (1, 2, 3, 4...)
df_ranked = df.with_column(
    "RANK",
    row_number().over(window_spec)
)

# Rank (1, 2, 2, 4...) - ties get same rank
df_ranked = df.with_column(
    "RANK",
    rank().over(window_spec)
)

# Ntile - divide into buckets (1-5 for quintiles)
window_recency = Window.order_by(col("RECENCY").asc())
df_scored = df.with_column(
    "R_SCORE",
    ntile(5).over(window_recency)
)
```

#### Aggregations Over Windows

```python
from snowflake.snowpark.functions import sum as sum_, avg

# Running total
window_running = Window.partition_by("CUSTOMER_ID").order_by("INVOICE_DATE").rows_between(Window.UNBOUNDED_PRECEDING, Window.CURRENT_ROW)

df_with_running_total = df.with_column(
    "RUNNING_REVENUE",
    sum_(col("AMOUNT")).over(window_running)
)

# Moving average (last 3 orders)
window_moving = Window.partition_by("CUSTOMER_ID").order_by("INVOICE_DATE").rows_between(-2, Window.CURRENT_ROW)

df_with_ma = df.with_column(
    "MOVING_AVG_AMOUNT",
    avg(col("AMOUNT")).over(window_moving)
)
```

---

### 📚 Module 6: Real-World Example - RFM Analysis

#### Step-by-Step RFM Feature Engineering

This is the **exact pattern** used in `src/02_feature_engineering/compute_rfm_snowpark.py`.

**Step 1: Clean Data**
```python
from snowflake.snowpark.functions import col, datediff, current_date, count, sum as sum_

# Load raw data
df_raw = session.table("RAW_ONLINE_RETAIL")

# Filter valid transactions
df_clean = df_raw.filter(
    (col("CUSTOMER_ID").isNotNull()) &
    (col("QUANTITY") > 0) &
    (col("PRICE") > 0) &
    (~col("INVOICE").startswith("C"))  # Remove cancellations
)
```

**Step 2: Compute RFM Metrics**
```python
# Aggregate per customer
df_rfm = df_clean.group_by("CUSTOMER_ID").agg([
    # Recency: Days since last purchase
    datediff("day", max_(col("INVOICE_DATE")), current_date()).alias("RECENCY"),
    
    # Frequency: Number of unique invoices
    count(col("INVOICE").distinct()).alias("FREQUENCY"),
    
    # Monetary: Total revenue
    sum_(col("QUANTITY") * col("PRICE")).alias("MONETARY"),
    
    # Additional features
    avg(col("QUANTITY") * col("PRICE")).alias("AVG_ORDER_VALUE"),
    max_(col("QUANTITY") * col("PRICE")).alias("MAX_ORDER_VALUE"),
    sum_(col("QUANTITY")).alias("TOTAL_ITEMS_PURCHASED"),
    count(col("STOCK_CODE").distinct()).alias("UNIQUE_PRODUCTS")
])
```

**Step 3: Create RFM Scores (Quintiles)**
```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import ntile

# Define window specs for scoring
window_r = Window.order_by(col("RECENCY").asc())      # Lower is better
window_f = Window.order_by(col("FREQUENCY").desc())   # Higher is better
window_m = Window.order_by(col("MONETARY").desc())    # Higher is better

# Add scores (1-5, where 5 is best)
df_scored = df_rfm.with_columns(
    ["R_SCORE", "F_SCORE", "M_SCORE"],
    [
        ntile(5).over(window_r),
        ntile(5).over(window_f),
        ntile(5).over(window_m)
    ]
)

# Compute combined RFM score
df_scored = df_scored.with_column(
    "RFM_SCORE",
    col("R_SCORE") + col("F_SCORE") + col("M_SCORE")
)
```

**Step 4: Create Churn Labels**
```python
from snowflake.snowpark.functions import when, lit

# Business rule: Recency > 90 days = churned
df_with_labels = df_scored.with_column(
    "CHURN_FLAG",
    when(col("RECENCY") > 90, lit(1)).otherwise(lit(0))
)
```

**Step 5: Save to Snowflake**
```python
# Write to table
df_with_labels.write.mode("overwrite").save_as_table("RFM_FEATURES")

print(f"✅ RFM features created: {df_with_labels.count():,} customers")
```

---

### 📚 Module 7: Functions Used in This Project

#### Comprehensive Function Reference

**Column Operations:**
```python
from snowflake.snowpark.functions import *

# Math
col("QUANTITY") * col("PRICE")
col("AMOUNT") / col("DAYS")
abs(col("VALUE"))
round(col("PRICE"), 2)

# String
col("NAME").upper()
col("EMAIL").lower()
col("INVOICE").startswith("C")
col("DESC").contains("GIFT")
concat(col("FIRST"), lit(" "), col("LAST"))

# Date/Time
current_date()
current_timestamp()
datediff("day", col("START"), col("END"))
to_date(col("DATE_STR"))
year(col("DATE"))
month(col("DATE"))
dayofweek(col("DATE"))

# Conditional
when(col("QTY") > 0, lit("Positive")).otherwise(lit("Negative"))
iff(col("FLAG") == 1, lit("Yes"), lit("No"))
coalesce(col("VALUE1"), col("VALUE2"), lit(0))

# Null handling
col("ID").isNull()
col("ID").isNotNull()
col("AMOUNT").fillna(0)

# Type casting
col("ID").cast("INTEGER")
col("AMOUNT").cast("DECIMAL(10,2)")
col("DATE").cast("TIMESTAMP")
```

**Aggregation Functions:**
```python
# Basic
count("*")
count(col("ID").distinct())
sum_(col("AMOUNT"))
avg(col("PRICE"))
min_(col("DATE"))
max_(col("DATE"))

# Statistical
stddev(col("AMOUNT"))
variance(col("AMOUNT"))
median(col("PRICE"))

# String aggregation
listagg(col("PRODUCT"), lit(", "))

# Array aggregation
array_agg(col("VALUE"))
```

**Window Functions (Used Extensively):**
```python
from snowflake.snowpark.window import Window

# Ranking
row_number().over(window_spec)
rank().over(window_spec)
dense_rank().over(window_spec)
ntile(5).over(window_spec)  # Quintiles

# Offset
lag(col("AMOUNT"), 1).over(window_spec)
lead(col("AMOUNT"), 1).over(window_spec)

# Aggregate over window
sum_(col("AMOUNT")).over(window_spec)
avg(col("AMOUNT")).over(window_spec)
count("*").over(window_spec)
```

---

### 📚 Module 8: Complete Learning Path (This Project)

#### What You Build

By completing this project, you create:

**🗂 Tables:**
- `RAW_ONLINE_RETAIL` - Source transactional data (805K rows)
- `RFM_FEATURES` - Customer features (5,878 customers)
- `CHURN_LABELS` - Training labels (19% churn rate)
- `CHURN_PREDICTIONS` - Model predictions (41% predicted churn)
- `FORECASTS` - Time series forecasts (3 series × 8 periods)

**👁️ Views:**
- `VW_ML_TRAINING_DATA` - ML-ready dataset

**📦 ML-Ready Features:**
- RECENCY, FREQUENCY, MONETARY (RFM core)
- AVG_ORDER_VALUE, MAX_ORDER_VALUE
- TOTAL_ITEMS_PURCHASED
- UNIQUE_PRODUCTS
- CUSTOMER_LIFETIME_DAYS
- R_SCORE, F_SCORE, M_SCORE, RFM_SCORE
- CHURN_FLAG (target variable)

**🤖 ML Models:**
- XGBoost Classifier (v1.4.0)
- Accuracy: 69%, Recall: 100%, ROI: $151K

**📊 Dashboards:**
- Streamlit interactive dashboard
- KPIs: 5,878 customers, 2,425 churners (41.3%)

---

### 📚 Module 9: Key Snowpark Patterns (Production-Ready)

#### Pattern 1: Session Management

```python
from snowflake.snowpark import Session

def create_snowpark_session(config_path="config.json"):
    """Create and configure Snowpark session."""
    with open(config_path) as f:
        config = json.load(f)
    
    conn_params = config["connection"]
    session = Session.builder.configs(conn_params).create()
    
    # Set session parameters
    session.sql("ALTER SESSION SET QUERY_TAG = 'ML_PIPELINE'").collect()
    session.sql("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 3600").collect()
    
    return session

# Usage
session = create_snowpark_session()
try:
    # Your data processing code
    df = session.table("MY_TABLE")
    # ...
finally:
    session.close()  # Always close!
```

#### Pattern 2: Data Validation

```python
def validate_dataframe(df, required_cols):
    """Validate DataFrame schema."""
    actual_cols = set(df.columns)
    missing = set(required_cols) - actual_cols
    
    if missing:
        raise ValueError(f"Missing columns: {missing}")
    
    # Check for nulls
    for col_name in required_cols:
        null_count = df.filter(col(col_name).isNull()).count()
        if null_count > 0:
            print(f"⚠️ {col_name}: {null_count} nulls")
    
    return True
```

#### Pattern 3: Incremental Processing

```python
from snowflake.snowpark.functions import max as max_

def process_incremental(session, table_name, watermark_col="LOAD_DATE"):
    """Process only new data since last run."""
    # Get last processed date
    last_date = session.sql(f"""
        SELECT MAX({watermark_col}) 
        FROM {table_name}_PROCESSED
    """).collect()[0][0]
    
    # Load only new data
    df_new = session.table(table_name).filter(
        col(watermark_col) > last_date
    )
    
    # Process
    df_processed = transform_data(df_new)
    
    # Write
    df_processed.write.mode("append").save_as_table(f"{table_name}_PROCESSED")
```

#### Pattern 4: Error Handling

```python
import logging

logger = logging.getLogger(__name__)

def safe_transform(df):
    """Transform with error handling."""
    try:
        # Your transformation
        df_result = df.filter(col("AMOUNT") > 0)
        df_result = df_result.with_column("LOG_AMOUNT", log(col("AMOUNT")))
        
        # Validate
        row_count = df_result.count()
        logger.info(f"✅ Processed {row_count:,} rows")
        
        return df_result
        
    except Exception as e:
        logger.error(f"❌ Transform failed: {e}")
        raise
```

---

### 📚 Module 10: Performance Optimization Tips

#### 1. Minimize `.collect()` Calls

```python
# ❌ Bad: Multiple collects
count1 = df.filter(col("STATUS") == "A").collect()
count2 = df.filter(col("STATUS") == "B").collect()

# ✅ Good: Single aggregation
result = df.group_by("STATUS").count().collect()
```

#### 2. Use Server-Side Functions

```python
# ❌ Bad: Python UDF (slow)
from snowflake.snowpark.functions import udf

@udf(return_type=IntegerType())
def calculate_days(date1, date2):
    return (date2 - date1).days

# ✅ Good: Built-in function (fast)
from snowflake.snowpark.functions import datediff
df.with_column("DAYS", datediff("day", col("START"), col("END")))
```

#### 3. Filter Early

```python
# ❌ Bad: Filter after aggregation
df_agg = df.group_by("CUSTOMER").agg(sum_("AMOUNT"))
df_filtered = df_agg.filter(col("SUM(AMOUNT)") > 1000)

# ✅ Good: Filter before aggregation
df_filtered = df.filter(col("AMOUNT") > 0)
df_agg = df_filtered.group_by("CUSTOMER").agg(sum_("AMOUNT"))
```

#### 4. Use Appropriate Data Types

```python
# ✅ Specify types explicitly
df = df.with_column("AMOUNT", col("AMOUNT").cast("DECIMAL(10,2)"))
df = df.with_column("ID", col("ID").cast("INTEGER"))
```

---

### 📚 Module 11: Final Project Walkthrough

#### Complete Churn Prediction Pipeline

**File:** `src/02_feature_engineering/compute_rfm_snowpark.py`

```python
"""
Complete RFM + Churn Label Pipeline
====================================
This script demonstrates EVERYTHING you learned:
- Session management
- Data filtering
- GroupBy aggregations
- Window functions
- Conditional logic
- Table creation
"""

from snowflake.snowpark import Session
from snowflake.snowpark.functions import *
from snowflake.snowpark.window import Window

def main():
    # 1. Create session
    session = create_snowpark_session()
    
    try:
        # 2. Load data
        df_raw = session.table("RAW_ONLINE_RETAIL")
        
        # 3. Clean data
        df_clean = df_raw.filter(
            (col("CUSTOMER_ID").isNotNull()) &
            (col("QUANTITY") > 0) &
            (col("PRICE") > 0) &
            (~col("INVOICE").startswith("C"))
        )
        
        # 4. Compute RFM
        df_rfm = df_clean.group_by("CUSTOMER_ID").agg([
            datediff("day", max_(col("INVOICE_DATE")), current_date()).alias("RECENCY"),
            count(col("INVOICE").distinct()).alias("FREQUENCY"),
            sum_(col("QUANTITY") * col("PRICE")).alias("MONETARY"),
            avg(col("QUANTITY") * col("PRICE")).alias("AVG_ORDER_VALUE"),
            sum_(col("QUANTITY")).alias("TOTAL_ITEMS"),
            count(col("STOCK_CODE").distinct()).alias("UNIQUE_PRODUCTS")
        ])
        
        # 5. Create RFM scores
        window_r = Window.order_by(col("RECENCY").asc())
        window_f = Window.order_by(col("FREQUENCY").desc())
        window_m = Window.order_by(col("MONETARY").desc())
        
        df_scored = df_rfm.with_columns(
            ["R_SCORE", "F_SCORE", "M_SCORE"],
            [
                ntile(5).over(window_r),
                ntile(5).over(window_f),
                ntile(5).over(window_m)
            ]
        )
        
        # 6. Compute RFM_SCORE
        df_scored = df_scored.with_column(
            "RFM_SCORE",
            col("R_SCORE") + col("F_SCORE") + col("M_SCORE")
        )
        
        # 7. Create churn labels
        df_final = df_scored.with_column(
            "CHURN_FLAG",
            when(col("RECENCY") > 90, lit(1)).otherwise(lit(0))
        )
        
        # 8. Save to Snowflake
        df_final.write.mode("overwrite").save_as_table("RFM_FEATURES")
        
        print(f"✅ Pipeline complete: {df_final.count():,} customers")
        
    finally:
        session.close()

if __name__ == "__main__":
    main()
```

---

### 📚 Summary: What You've Learned

By completing this project, you have mastered:

**✅ Snowpark Architecture**
- Client vs Server execution model
- Lazy vs Eager evaluation
- SQL generation and pushdown

**✅ DataFrame API**
- Create, select, filter, join operations
- Aggregations and transformations
- Column expressions and computed fields

**✅ Advanced Techniques**
- Window functions (ntile, rank, row_number)
- RFM feature engineering
- Churn label creation
- Production error handling

**✅ Real-World Skills**
- Data validation and quality checks
- Incremental processing patterns
- Performance optimization
- Production deployment

---

## Additional Resources

### Documentation
- **Snowpark Python**: https://docs.snowflake.com/en/developer-guide/snowpark/python/index
- **Snowpark ML**: https://docs.snowflake.com/en/developer-guide/snowpark-ml/index
- **Snowflake Tasks**: https://docs.snowflake.com/en/user-guide/tasks-intro

### Project Files
- **Architecture Diagrams**: `docs/ARCHITECTURE.md`
- **Cross-Check Analysis**: `CROSS_CHECK_ANALYSIS.md`
- **Model Performance Analysis**: `MODEL_PERFORMANCE_ANALYSIS.md` ⭐ **NEW**
- **Production Hardening**: `PRODUCTION_HARDENING_SUMMARY.md`
- **Data Dictionary**: `docs/DATA_DICTIONARY.md`
- **Ingestion Test Results**: `DATA_INGESTION_TEST.md`
- **Complete Test Results**: `TEST_RESULTS.md`

### Contact & Support
- Open issues on GitHub repository
- Review inline code comments for detailed explanations
- Check `logs/` folder for execution details

---

## Model Performance FAQ

### Why does v1.4.0 have lower accuracy (69%) than previous versions (99%)?

**Short Answer:** v1.4.0 is trained on **REAL production data** while v1.0.0-v1.3.0 were trained on synthetic/test data.

**Detailed Explanation:**

| Metric | v1.4.0 (Real) | v1.3.0 (Synthetic) | Why Different? |
|--------|---------------|-------------------|----------------|
| Accuracy | 69.3% | 99.7% | Real customer behavior is complex; 99% indicates overfitting |
| F1 Score | 66.1% | 99.2% | Real data has noise; perfect scores are red flags |
| Recall | **100%** ✅ | 98.9% | v1.4.0 catches ALL churners (critical!) |
| ROC-AUC | N/A | 0.9999 | v1.4.0 prioritizes recall over AUC |
| Business Impact | **$151K** ✅ | $117K | Higher despite "lower" accuracy! |
| Training Samples | 4,611 | 4,634 | Similar size, different data quality |

**Key Insights:**

1. **Perfect Recall (100%)** = Zero missed churners = Maximum revenue protection
2. **69% accuracy is REALISTIC** for real-world churn prediction (industry benchmark: 60-75%)
3. **$151K net benefit** proves business value despite lower accuracy
4. **99% accuracy on old models** = synthetic data or data leakage (not production-ready)

**Why v1.4.0 is Better:**
```
v1.4.0 Real Model:
├── Trained: 2025-11-18 (latest production data)
├── Recall: 100% (catches all churners)
├── ROI: 394% ($151,550 net benefit)
├── Status: ✅ PRODUCTION READY
└── Use Case: Real customer retention campaigns

v1.3.0 Test Model:
├── Trained: 2025-11-06 (synthetic data)
├── Accuracy: 99% (too perfect = overfitted)
├── ROI: 884% (artificially inflated)
├── Status: ❌ ARCHIVED (not representative)
└── Use Case: Development/testing only
```

**Recommendation:** Use v1.4.0 for production. See `MODEL_PERFORMANCE_ANALYSIS.md` for full analysis.

---

**Project Status:** ✅ Production Ready

- All scripts tested end-to-end
- Model registered to Snowflake (v1.4.0) ⭐ **REAL DATA**
- Performance: 69% accuracy, 100% recall, $151K ROI
- Dashboard operational
- Production hardening complete
