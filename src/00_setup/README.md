# 00_setup — Environment and Connectivity

This folder bootstraps your local environment and verifies connectivity to Snowflake.

## Contents
- `connection_config.json` — Snowflake credentials and defaults (role, warehouse, DB, schema).
- `verify_setup.py` — Runs sanity checks (Python, packages, Kaggle, config, project structure, Snowflake connection).
- `install_requirements.sh` — Linux/macOS helper to install `requirements.txt`.
- `snowpark_env_311/` — Local Python virtual environment (optional to keep under VCS; see Cleanup section).

## Quick start (Windows PowerShell)
```powershell
Set-Location D:\snowpark_churn_project
# Create venv (optional if you already have one)
python -m venv .\00_setup\snowpark_env_311
.\00_setup\snowpark_env_311\Scripts\Activate.ps1
# Install deps
pip install -r .\requirements.txt
# Verify setup
python .\00_setup\verify_setup.py
```

## Teaching Notes (Snowpark Concepts)
- Environment reproducibility: consistent Python + pinned requirements
- Separation of concerns: connection config kept in a JSON file
- Safety: verify before running data movement scripts

## Example output (verify_setup.py)
Example (your values will vary):
```text
🧭  Python Version Check
✅ Python Version                       v3.11.9

🧭  Package Installation Check
✅ Snowflake Connector
✅ Snowpark
✅ Pandas
... (others)

🧭  Snowflake Configuration File Check
✅ Config File                         00_setup/connection_config.json
✅ account | ✅ user | ✅ warehouse | ✅ database | ✅ schema

🧭  Project Directory Structure Check
✅ 00_setup | ✅ 01_data_ingestion | ✅ 02_feature_engineering | ...

🧭  Snowflake Connection Test
✅ Snowflake Connection                Connected (Version: X.Y.Z)

📊 Result: 6/6 checks passed
```

## Configure Snowflake
Edit `00_setup/connection_config.json` with your account details. Example shape:
```json
{
  "connection": {
    "account": "<account>",
    "user": "<user>",
    "password": "<password>",
    "role": "ACCOUNTADMIN",
    "warehouse": "COMPUTE_WH",
    "database": "CHURN_DB",
    "schema": "CHURN_SCHEMA"
  },
  "tables": {
    "data_tables": {"raw_table": "RAW_ONLINE_RETAIL"},
    "forecasting_tables": {
      "timeseries_daily_table": "TS_DAILY_METRICS",
      "timeseries_weekly_table": "TS_WEEKLY_METRICS",
      "forecasts_table": "FORECASTS"
    }
  },
  "forecasting_config": {
    "default_series": "revenue",
    "default_granularity": "weekly",
    "horizon": {"daily": 30, "weekly": 12},
    "model": {"seasonal": true, "seasonal_periods": {"daily": 7, "weekly": 52}, "confidence_interval": 0.9}
  }
}
```

## What verify_setup.py checks
- Python version 3.8–3.12
- Required packages from `requirements.txt`
- Kaggle credentials (optional)
- Snowflake config file present and valid JSON
- Project structure exists
- Optional live connection test against Snowflake

Run:
```powershell
python .\00_setup\verify_setup.py
```

## Cleanup guidance
It’s generally best to exclude local environments from version control. Candidates:
- `00_setup/snowpark_env_311/`
- Any `__pycache__/` folders

If you want, we can add a `.gitignore` and remove these from the repo on your confirmation.
