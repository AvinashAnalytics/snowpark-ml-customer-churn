# 05_visualization — Streamlit Dashboard

Interactive dashboard for churn analytics, model performance, RFM insights, and forecasting.

## Run (Windows PowerShell)
```powershell
Set-Location D:\snowpark_churn_project
.\00_setup\snowpark_env_311\Scripts\Activate.ps1
streamlit run .\05_visualization\streamlit_dashboard.py
```

## Pages
- Overview — Churn probability distribution and risk segments
- RFM Analysis — Distributions and 3D scatter
- Action List — Filterable retention targets
- Customer 360° — Detailed customer profile
- Model Performance — Latest registry metrics
- Forecasting — Historical vs. forecast (revenue, orders, churn_rate)

## Teaching Notes (Snowpark Concepts)
- Reading Snowflake tables into Pandas via Snowpark for interactive apps
- Caching (`st.cache_data`/`st.cache_resource`) vs live queries
- Graceful error handling for missing tables and config lookups

## Example run (abridged)
```text
Data Status (sidebar)
✅ Predictions: 4,312
✅ RFM Features: 4,312
ℹ️ Action list pending

Forecasting page
Loaded weekly forecasts for revenue and orders; churn_rate uses naive fallback if only one historical point exists.
```

## Data Requirements
- `RFM_FEATURES`, `CHURN_PREDICTIONS`, and registry table `CHURN_DB.MODEL_REGISTRY.MODEL_REGISTRY`
- Forecasts: `CHURN_DB.CHURN_SCHEMA.FORECASTS` (populate via `06_forecasting`)

## Config
The app tries multiple locations for `00_setup/connection_config.json`. Update credentials there.

## Troubleshooting
- Config not found: ensure `00_setup/connection_config.json` exists.
- No predictions: run training/evaluation or stored procedure for predictions.
- No forecasts: run `06_forecasting/build_timeseries.py` and `06_forecasting/train_forecast.py`.
