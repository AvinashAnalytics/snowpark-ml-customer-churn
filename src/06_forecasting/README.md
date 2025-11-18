# 06_forecasting — Time Series and Forecasts

Build historical series and train forecasts for revenue, orders, and churn_rate using Auto-ARIMA with robust fallbacks.
## Files
- `build_timeseries.py` — Creates `TS_DAILY_METRICS` and `TS_WEEKLY_METRICS` (DS, ORDERS, ITEMS_SOLD, REVENUE, CHURN_RATE).
- `train_forecast.py` — Trains and writes forecasts to `FORECASTS` with VARIANT metadata, confidence intervals, and local CSV output.
- `run_predict_once.py` — Optional: seed `CHURN_PREDICTIONS` via a simple rule-based scorer (to enable churn_rate series).
## Run (Windows PowerShell)
```powershell
Set-Location D:\\snowpark_churn_project
python .\\06_forecasting\\build_timeseries.py
python .\\06_forecasting\\train_forecast.py --series revenue --granularity weekly --horizon 12
python .\\06_forecasting\\train_forecast.py --series orders --granularity weekly --horizon 12
python .\\06_forecasting\\train_forecast.py --series churn_rate --granularity weekly --horizon 12
```

## Notes
- Forecasts are written to `CHURN_DB.CHURN_SCHEMA.FORECASTS` and CSVs to `outputs/forecasts/`.
- For churn_rate, the trainer falls back to a naive forecast if there are too few historical points.
- The writer uses a Snowpark DataFrame with proper types for DATE/TIMESTAMP_NTZ/VARIANT.

## Teaching Notes (Snowpark Concepts)
- Time-based aggregations with `DATE_TRUNC` and groupings
- Robust inserts via Snowpark DataFrame (typed DATE, TIMESTAMP_NTZ, and VARIANT)
- Fallback logic for sparse series (naive forecast) before richer models

## Troubleshooting
- Empty churn_rate series: ensure `CHURN_PREDICTIONS` or `MODEL_MONITORING_LOGS` has data; use `run_predict_once.py` to seed.
- Config not found: update `00_setup/connection_config.json`.

## Example output (abridged)
```text
✓ Time series built: CHURN_DB.CHURN_SCHEMA.TS_DAILY_METRICS (daily), TS_WEEKLY_METRICS (weekly)

Revenue weekly forecast (12)
✓ Forecast written to Snowflake ... MAE=134945.58, MAPE=0.4373

Orders weekly forecast (12)
✓ Forecast written to Snowflake ... MAE=248.04, MAPE=0.3155

Churn_rate weekly forecast (12)
Too few points → naive fallback
✓ Forecast written to Snowflake ... MAE=None, MAPE=None
```
# Forecasting Module (Revenue & Orders)

This module adds time series forecasting to the Snowpark churn project.

What it does:
- Builds daily and weekly aggregates from `RAW_ONLINE_RETAIL` into:
  - `CHURN_DB.CHURN_SCHEMA.TS_DAILY_METRICS`
  - `CHURN_DB.CHURN_SCHEMA.TS_WEEKLY_METRICS`
- Trains Auto-ARIMA models on Revenue or Orders and writes future forecasts to:
  - `CHURN_DB.CHURN_SCHEMA.FORECASTS`
- Integrates with Streamlit (new "📈 Forecasting" page) to visualize historical vs forecast with confidence intervals.

## Files
- `build_timeseries.py` — Creates the TS tables from raw data.
- `train_forecast.py` — Trains and writes forecasts (configurable series, granularity, horizon).

## Configuration
- `00_setup/connection_config.json` now includes `forecasting_tables` and `forecasting_config` blocks.
- Default settings: series=`revenue`, granularity=`weekly`, horizon=12.

## Quickstart
1) Build time series aggregates:

```powershell
python 06_forecasting/build_timeseries.py
```

2) Train a forecast (weekly revenue, 12 weeks):

```powershell
python 06_forecasting/train_forecast.py --series revenue --granularity weekly --horizon 12
```

3) Launch Streamlit and open the 📈 Forecasting page:

```powershell
streamlit run 05_visualization/streamlit_dashboard.py
```

## Requirements
Added to `requirements.txt`:
- `statsmodels==0.14.4`
- `pmdarima==2.0.4`

Install with your project environment (ensure the same interpreter used by Streamlit).

## Notes
- Auto-ARIMA selects orders automatically; seasonal periods: weekly=52, daily=7.
- Forecasts are idempotent per (series, granularity): existing overlapping rows are replaced.
- Confidence interval default is 90% (configurable in `connection_config.json`).
