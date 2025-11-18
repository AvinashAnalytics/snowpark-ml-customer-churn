# Snowpark Churn Prediction Project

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

## Learning Objectives

This project covers key Snowpark concepts from foundational to advanced:

### 1. **Snowpark Fundamentals & Data Transformation**
- **Snowpark Architecture**: Client vs. Server execution model
- **DataFrame API**: Programmatic data manipulation (Select, Filter, Join, GroupBy)
- **Lazy vs. Eager Execution**: Understanding `.collect()`, `.show()`, and server-side pushdown
- **Aggregations**: Complex aggregations with Window functions and server-side compute

**Hands-on Labs:**
1. Set up a Python environment with Snowpark library (`00_setup/`)
2. Connect to Snowflake and create Snowpark DataFrames from tables
3. Use DataFrame operations to find top 10 selling products (e.g., `FCT_SALES` analysis)
4. Join sales data with product dimension DataFrames
5. Build data pre-processing script for ML model (RFM feature engineering)

### 2. **Feature Engineering with Snowpark**
- Server-side RFM analysis with Window functions and aggregations
- Churn label creation with behavioral rules
- Schema validation and defensive data quality checks
- Production-grade JSON sanitization (NaN/Inf handling)

**Hands-on Labs:**
1. Compute RFM metrics (Recency, Frequency, Monetary) from transaction data
2. Create ML-focused aggregations (MAX_ORDER_VALUE, AVG_ITEMS_PER_ORDER, etc.)
3. Generate churn labels with simple + behavioral rules
4. Validate feature distributions and detect missing values

### 3. **Machine Learning with Snowpark ML**
- XGBoost model training with Snowpark ML XGBClassifier
- Model evaluation with classification metrics and business impact analysis
- Model registry with semantic versioning and metadata tagging
- Production hardening: schema validation, error handling, smoke tests

**Hands-on Labs:**
1. Train XGBoost churn model with server-side data
2. Evaluate model performance (accuracy, precision, recall, F1, ROC-AUC)
3. Calculate business metrics (net benefit, ROI, cost savings)
4. Register model to Snowflake Model Registry with versioning

### 4. **Production Deployment**
- Python Stored Procedures for batch predictions and retraining
- Snowflake Tasks and Streams for automation
- Streamlit dashboard integration with Snowpark
- Forecasting with Auto-ARIMA and time series analysis

---

---

## Quick Start (Windows PowerShell)

These steps take you from zero to a working churn prediction system with dashboard.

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
# - account, user, password, role, warehouse, database, schema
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
python .\src\06_forecasting\train_forecast.py --series revenue --granularity weekly --horizon 12
python .\src\06_forecasting\train_forecast.py --series orders --granularity weekly --horizon 12
python .\src\06_forecasting\train_forecast.py --series churn_rate --granularity weekly --horizon 12

# 7) Launch Streamlit Dashboard
streamlit run .\src\05_visualization\streamlit_dashboard.py
```

**Expected Results:**
- ✅ Raw transaction data loaded (~806K rows)
- ✅ RFM features computed (~5.8K customers with 26 features)
- ✅ Churn labels created with behavioral rules
- ✅ XGBoost model trained (~4.6K training samples, 19 features)
- ✅ Model registered to Snowflake (semantic versioning: v1.0.0, v1.1.0, etc.)
- ✅ Dashboard accessible at `http://localhost:8501`

---
- The ingestion script now supports both Excel and CSV inputs, plus optional multi-sheet merges.
- The forecasting script includes fallbacks (e.g., naive) for sparse series (like churn_rate with limited history).
- Stored procedures are deployable from 04_automation_pipeline (see below) but are optional.

## Architecture (high-level)
- Snowpark DataFrames for server-side transformations and RFM feature engineering
- XGBoost model via Snowpark ML; model registry with tags/metadata/versions
- Forecasting (revenue/orders/churn_rate) via Auto-ARIMA and robust typed inserts
- Streamlit dashboard for KPIs, model performance, and forecasting
- Optional automation: Tasks + Streams + Python Stored Procedures

See diagrams in `docs/ARCHITECTURE.md` (Mermaid: pipeline, client/server, forecasting, registry, Streamlit).

## Teaching Notes — Where to learn each concept
- Sessions & connection patterns: `00_setup/verify_setup.py`, `01_data_ingestion/load_dataset_snowpark.py`
- Snowpark DataFrames (lazy vs eager): `01_data_ingestion`, `02_feature_engineering/compute_rfm_snowpark.py`
- Staging, PUT/COPY, file formats: `01_data_ingestion/`
- Model registry queries, VARIANT flattening/tags: `03_ml_model/test_registry_queries.py`, `verify_registry_tags.py`
- Typed Snowpark inserts for time series and forecasts: `06_forecasting/build_timeseries.py`, `train_forecast.py`
- Streamlit + Snowpark integration and caching: `05_visualization/streamlit_dashboard.py`
- Stored procedure handler and privileges: `04_automation_pipeline/sp_predict_churn.py`, `sp_retrain_model.py` (Teaching Notes)

## Folder-by-folder reference (every file)

### 00_setup/
- `connection_config.json` — Snowflake account/role/warehouse/database/schema; used across scripts
- `verify_setup.py` — Sanity checks: Snowflake connectivity, defaults, and packages
- `install_requirements.sh` — Bash helper (optional) to install dependencies
- `snowpark_env_311/` — Local virtual environment (not required if you use your own venv)
- `README.md` — Setup instructions and troubleshooting

How to run
```powershell
python .\00_setup\verify_setup.py
```

### 01_data_ingestion/
- `load_dataset_snowpark.py` — Excel/CSV → stage (PUT) → table (COPY INTO) → data quality report
	- Flags: `--merge-sheets`, `--sheets <sheet1> <sheet2>`, `--input-file <csv|xlsx>`, `--output-csv <path>`
- `load_multiple_excel_sheets.py` — Alternate sheet-merge helper (reference)
- `download_dataset_kaggle.py` — Optional dataset download via Kaggle API
- `upload_to_snowflake.sql` — SQL objects: stage, file format, and raw table
- `MULTI_SHEET_GUIDE.md` — Notes on merging multiple sheets
- `README.md` — Ingestion-focused guide

How to run
```powershell
python .\01_data_ingestion\load_dataset_snowpark.py --merge-sheets
```

### 02_feature_engineering/
- `compute_rfm_snowpark.py` — Builds `RFM_FEATURES` with server-side aggregations
- `create_churn_flag.py` — Creates `CHURN_LABELS` with simple + behavioral rules
- `validate_features.sql` — SQL checks on features/labels
- `README.md` — Guidance and Teaching Notes

How to run
```powershell
python .\02_feature_engineering\compute_rfm_snowpark.py ; python .\02_feature_engineering\create_churn_flag.py
```

### 03_ml_model/
- `train_model_snowpark_ml.py` — Train XGBoost (Snowpark ML), save artifacts under `models/`
- `evaluate_model.py` — Evaluate metrics, export plots under `outputs/plots/`
- `register_model.py` — Register model in enhanced registry
- `test_registry_queries.py` — Query patterns and stats for registry
- `verify_registration.py` — Lightweight registry checks
- `verify_registry_tags.py` — VARIANT tags flattening example
- `model_registry_queries.sql` — SQL for registry operations
- `QUERY_REFERENCE.md` — Reference catalog of useful queries
- `REGISTRY_ENHANCEMENTS.md` — Registry design notes and improvements
- `COMPLETE_SUMMARY.md` — End-to-end training/eval/registry walkthrough
- `logs/` — Model run logs (optional, prunable)
- `models/` — Local model artifacts (keep latest)
- `outputs/` — Local model outputs
- `README.md` — ML module overview

How to run
```powershell
python .\03_ml_model\train_model_snowpark_ml.py ; python .\03_ml_model\evaluate_model.py ; python .\03_ml_model\register_model.py
```

### 04_automation_pipeline/
- `sp_predict_churn.py` — Stored Procedure (batch predictions). Teaching Notes include handler, packages, privileges. Deploy and call:
	```powershell
	python .\04_automation_pipeline\sp_predict_churn.py
	# In Snowflake:
	-- CALL SP_PREDICT_CHURN(10000);
	```
- `sp_retrain_model.py` — Stored Procedure (retrain). Teaching Notes include handler, gating by accuracy, logging.
	```powershell
	python .\04_automation_pipeline\sp_retrain_model.py
	-- CALL SP_RETRAIN_CHURN_MODEL(0.75);
	```
- `create_tasks.sql`, `create_tasks_streams.sql`, `test_tasks.sql` — SQL for Tasks/Streams wiring and tests
- `deploy_stored_procs.sql`, `deploy_stored_procs.py` — Alternate deployment routes
- `setup_automation.py`, `setup_pipeline.py` — Helpers to wire end-to-end automation
- `STORED_PROC_FIXES.md` — Notes on stored proc edge-cases and fixes
- `README.md` — Automation overview and guardrails

### 05_visualization/
- `streamlit_dashboard.py` — Dashboard for KPIs, model metrics, and forecasts; robust config loading
- `README.md` — Streamlit guidance and caching tips

How to run
```powershell
streamlit run .\05_visualization\streamlit_dashboard.py
```

### 06_forecasting/
- `build_timeseries.py` — Build TS tables (daily/weekly) with revenue/orders/churn_rate
- `train_forecast.py` — Train forecasts via Auto-ARIMA with naïve fallbacks; write to `FORECASTS` and CSV
- `inspect_predictions.py` — Inspect CHURN_PREDICTIONS schema and sample aggregates
- `run_predict_once.py` — Seed predictions to unlock churn_rate time series when sparse
- `README.md` — Forecasting notes and usage

How to run
```powershell
python .\06_forecasting\build_timeseries.py ; python .\06_forecasting\train_forecast.py --series revenue --granularity weekly --horizon 12
```

### Other top-level items
- `data/` — Raw files: Excel/CSV/zip (kept for reproducibility)
- `logs/` — Execution logs (ingestion/features/labels/model)
- `models/` — Local model artifacts; `latest_model.txt` points to the current model folder
- `outputs/` — Plots and forecast CSVs (used by Streamlit)
- `docs/ARCHITECTURE.md` — Architecture diagrams (Mermaid)
- `CLEANUP_CANDIDATES.md` — What’s safe to ignore/clean
- `requirements.txt` — Python dependencies

## Cleanup and version control
- See `CLEANUP_CANDIDATES.md` for typical items to exclude (venvs, __pycache__, old models, large outputs).
- A `.gitignore` is included; update it to match your desired artifact policy.

## Troubleshooting
- Snowflake auth: ensure `00_setup/connection_config.json` is complete and your role has USAGE on warehouse/database/schema, and rights on stages/tables.
- COPY INTO errors: check `upload_to_snowflake.sql` for stage and file format; verify LIST @stage shows your uploaded file.
- Sparse churn_rate: use `06_forecasting/run_predict_once.py` to seed predictions, then rebuild time series.
- Streamlit: ensure `st.set_page_config` runs first (already handled), and that forecasts exist in `FORECASTS`.
