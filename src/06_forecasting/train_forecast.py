"""
Train time series forecast models on aggregated metrics and write forecasts to Snowflake.
- Reads TS_DAILY_METRICS or TS_WEEKLY_METRICS
- Uses pmdarima.auto_arima for model selection
- Writes forecasts to CHURN_DB.CHURN_SCHEMA.FORECASTS

Usage (PowerShell):
  python 06_forecasting/train_forecast.py --series revenue --granularity weekly --horizon 12
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from datetime import datetime

import numpy as np
import pandas as pd

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, to_date, to_timestamp_ntz, parse_json

from pmdarima import auto_arima

CONFIG_PATH = None
OUTPUTS_DIR = Path(__file__).resolve().parents[1] / "outputs" / "forecasts"
OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)


def load_config(path: str = None) -> dict:
    try:
        from src.utils.config_loader import load_config as _load
    except Exception:
        from utils.config_loader import load_config as _load
    return _load(path=path)


essential_cols = {
    "revenue": "REVENUE",
    "orders": "ORDERS",
    "churn_rate": "CHURN_RATE",
}

# --- Teaching Notes (Snowpark + Time Series) -------------------------------
# - Read aggregates from managed tables and keep computations server-side as
#   long as possible; convert to pandas only for model fitting/plotting.
# - When writing back forecasts, use Snowpark DataFrame with typed columns:
#   to_date for DS, to_timestamp_ntz for CREATED_AT, parse_json for METADATA.
# - Idempotent writes: delete overlapping DS >= min(forecast_date) before appending.
# - Handle sparse series gracefully; add naive forecast fallback to prevent
#   training failures when there are too few observations.
# ---------------------------------------------------------------------------


def get_session(cfg: dict) -> Session:
    conn = {
        "account": cfg["connection"]["account"],
        "user": cfg["connection"]["user"],
        "password": cfg["connection"]["password"],
        "role": cfg["connection"]["role"],
        "warehouse": cfg["connection"]["warehouse"],
        "database": cfg["connection"]["database"],
        "schema": cfg["connection"]["schema"],
    }
    return Session.builder.configs(conn).create()


def get_ts_table(cfg: dict, granularity: str) -> str:
    db = cfg["connection"]["database"]
    sc = cfg["connection"]["schema"]
    if granularity == "daily":
        t = cfg["tables"]["forecasting_tables"]["timeseries_daily_table"]
    else:
        t = cfg["tables"]["forecasting_tables"]["timeseries_weekly_table"]
    return f"{db}.{sc}.{t}"


def get_forecasts_table(cfg: dict) -> str:
    db = cfg["connection"]["database"]
    sc = cfg["connection"]["schema"]
    t = cfg["tables"]["forecasting_tables"]["forecasts_table"]
    return f"{db}.{sc}.{t}"


def load_churn_from_predictions(session: Session, cfg: dict, granularity: str) -> pd.DataFrame:
    """Fallback loader: compute churn_rate time series directly from CHURN_PREDICTIONS."""
    db = cfg["connection"]["database"]
    sc = cfg["connection"]["schema"]
    table = cfg.get("tables", {}).get("predictions_tables", {}).get("predictions_table", f"{db}.{sc}.CHURN_PREDICTIONS")
    if granularity == "weekly":
        trunc = "week"
    else:
        trunc = "day"
    try:
        sdf = session.sql(
            f"""
            SELECT DATE_TRUNC('{trunc}', PREDICTION_TIMESTAMP) AS DS,
                   SUM(PREDICTED_CHURN)::FLOAT / NULLIF(COUNT(*), 0) AS CHURN_RATE
            FROM {table}
            GROUP BY 1
            ORDER BY 1
            """
        )
        df = sdf.to_pandas()
        return df
    except Exception:
        return pd.DataFrame(columns=["DS", "CHURN_RATE"])  # empty


def prepare_series(df: pd.DataFrame, value_col: str, granularity: str) -> pd.Series:
    # Ensure datetime index continuous with fill for missing periods
    df = df.copy()
    if df.empty:
        raise ValueError("Empty dataframe provided to prepare_series")
    df["DS"] = pd.to_datetime(df["DS"])  # ensure datetime
    df = df.sort_values("DS")
    if granularity == "weekly":
        freq = "W-MON"  # aligns with Snowflake date_trunc('week') Monday start
    else:
        freq = "D"
    # Reindex to full date range
    min_ds = df["DS"].min()
    max_ds = df["DS"].max()
    if pd.isna(min_ds) or pd.isna(max_ds):
        raise ValueError("Invalid DS range for time series")
    try:
        full_idx = pd.date_range(min_ds, max_ds, freq=freq)
    except Exception:
        full_idx = pd.date_range(min_ds, max_ds, freq="D")
    df = df.set_index("DS").reindex(full_idx)
    df.index.name = "DS"
    df[value_col] = df[value_col].fillna(0.0)

    # Guard against all-zeros (insufficient data)
    if np.isclose(df[value_col].sum(), 0.0):
        raise ValueError("Time series has zero total magnitude; cannot train model.")

    return df[value_col]


def train_and_forecast(y: pd.Series, horizon: int, seasonal: bool, m: int, ci: float) -> tuple[pd.DataFrame, dict]:
    # Fallback: if too few observations, use naive last-value forecast
    if len(y) < 3:
        last_val = float(y.iloc[-1]) if len(y) > 0 else 0.0
        # try to infer freq; fall back to daily
        freq = y.index.freq or pd.infer_freq(y.index) or 'D'
        try:
            offset = pd.tseries.frequencies.to_offset(freq)
        except Exception:
            offset = pd.tseries.frequencies.to_offset('D')
        future_idx = pd.date_range(start=(y.index[-1] + offset if len(y) > 0 else pd.Timestamp.today()), periods=horizon, freq=freq)
        # for the first period, step one forward if index exists
        if len(y) > 0:
            start = y.index[-1] + (y.index.freq or pd.tseries.frequencies.to_offset('D'))
            future_idx = pd.date_range(start=start, periods=horizon, freq=y.index.freq or 'D')
        df_fc = pd.DataFrame({
            'DS': future_idx,
            'YHAT': [last_val]*horizon,
            'YHAT_LO': [last_val]*horizon,
            'YHAT_HI': [last_val]*horizon,
        })
        meta = {
            'method': 'naive_last_value',
            'seasonal': False,
            'm': 1,
            'horizon': horizon,
            'mae': None,
            'mape': None,
            'n_obs': int(y.shape[0]),
        }
        return df_fc, meta

    # Split into train/test (last horizon for simple evaluation)
    test_size = min(horizon, max(1, int(len(y) * 0.2)))
    y_train, y_test = y.iloc[:-test_size], y.iloc[-test_size:]
    if len(y_train) == 0:
        # Not enough data for training; fall back to naive
        last_val = float(y.iloc[-1])
        start = y.index[-1] + (y.index.freq or pd.tseries.frequencies.to_offset('D'))
        future_idx = pd.date_range(start=start, periods=horizon, freq=y.index.freq or 'D')
        df_fc = pd.DataFrame({
            'DS': future_idx,
            'YHAT': [last_val]*horizon,
            'YHAT_LO': [last_val]*horizon,
            'YHAT_HI': [last_val]*horizon,
        })
        meta = {
            'method': 'naive_last_value',
            'seasonal': False,
            'm': 1,
            'horizon': horizon,
            'mae': None,
            'mape': None,
            'n_obs': int(y.shape[0]),
        }
        return df_fc, meta

    # Adjust seasonality if series is too short for seasonal differencing
    eff_m = m
    eff_seasonal = seasonal
    if seasonal and len(y_train) < (2 * m + 5):
        eff_seasonal = False
        eff_m = 1

    # Fit ARIMA with graceful fallback when seasonal differencing fails
    # ✅ OPTIMIZED: Limited search space for faster training
    try:
        model = auto_arima(
            y_train,
            seasonal=eff_seasonal,
            m=eff_m,
            start_p=0, max_p=3,  # Limit AR order search
            start_q=0, max_q=3,  # Limit MA order search
            max_d=2,  # Limit differencing
            start_P=0, max_P=2,  # Limit seasonal AR
            start_Q=0, max_Q=2,  # Limit seasonal MA
            max_D=1,  # Limit seasonal differencing
            stepwise=True,  # Use stepwise algorithm (faster)
            suppress_warnings=True,
            error_action="ignore",
            trace=False,
            n_jobs=-1,  # Use all CPU cores
            maxiter=50,  # Limit iterations
        )
    except Exception:
        # Final fallback: non-seasonal
        model = auto_arima(
            y_train,
            seasonal=False,
            m=1,
            start_p=0, max_p=2,
            start_q=0, max_q=2,
            max_d=2,
            stepwise=True,
            suppress_warnings=True,
            error_action="ignore",
            trace=False,
            n_jobs=-1,
            maxiter=30,
        )

    # In-sample predictions for basic eval
    ins_pred = model.predict_in_sample()

    # Out-of-sample forecast
    fc, conf_int = model.predict(n_periods=horizon, return_conf_int=True, alpha=1 - ci)

    # Eval on holdout
    y_hat = model.predict(n_periods=test_size)
    mae = float(np.mean(np.abs(y_test.values - y_hat))) if test_size > 0 else None
    mape = float(np.mean(np.abs((y_test.values - y_hat) / np.maximum(1e-8, y_test.values)))) if test_size > 0 else None

    # Build forecast dataframe with future dates
    # Determine frequency for future index; try to preserve original freq
    freq = y.index.freq or pd.infer_freq(y.index) or ("W-MON" if eff_m >= 52 else "D")
    try:
        offset = pd.tseries.frequencies.to_offset(freq)
    except Exception:
        offset = pd.tseries.frequencies.to_offset('D')
    start = y.index[-1] + offset
    future_idx = pd.date_range(start=start, periods=horizon, freq=freq)

    df_fc = pd.DataFrame({
        "DS": future_idx,
        "YHAT": fc,
        "YHAT_LO": conf_int[:, 0],
        "YHAT_HI": conf_int[:, 1],
    })

    meta = {
        "method": "auto_arima",
        "order": model.order,
        "seasonal_order": getattr(model, "seasonal_order", None),
    "seasonal": bool(getattr(model, 'seasonal', eff_seasonal)),
    "m": int(getattr(model, 'm', eff_m)),
        "horizon": horizon,
        "mae": mae,
        "mape": mape,
        "n_obs": int(y.shape[0]),
    }

    return df_fc, meta


def write_forecasts(session: Session, cfg: dict, df_fc: pd.DataFrame, series: str, granularity: str, meta: dict) -> None:
    table = get_forecasts_table(cfg)

    if df_fc is None or df_fc.empty:
        print("No forecasts to write; skipping write_forecasts")
        return

    # Ensure table exists
    session.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            SERIES_NAME STRING,
            GRANULARITY STRING,
            DS DATE,
            YHAT FLOAT,
            YHAT_LO FLOAT,
            YHAT_HI FLOAT,
            METADATA VARIANT,
            CREATED_AT TIMESTAMP_NTZ
        )
        """
    ).collect()

    # Delete overlapping horizon (idempotent writes)
    min_ds = df_fc["DS"].min().date().isoformat()
    session.sql(
        f"DELETE FROM {table} WHERE SERIES_NAME = '{series}' AND GRANULARITY = '{granularity}' AND DS >= TO_DATE('{min_ds}')"
    ).collect()

    # Prepare rows for Snowpark DataFrame insert
    created_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    meta_str = json.dumps(meta)

    rows = []
    for r in df_fc.itertuples(index=False):
        rows.append(
            {
                "SERIES_NAME": series,
                "GRANULARITY": granularity,
                "DS_STR": pd.to_datetime(r.DS).date().isoformat(),
                "YHAT": float(r.YHAT),
                "YHAT_LO": float(r.YHAT_LO),
                "YHAT_HI": float(r.YHAT_HI),
                "METADATA_STR": meta_str,
                "CREATED_AT_STR": created_at,
            }
        )

    if rows:
        sdf = session.create_dataframe(rows)
        sdf_typed = (
            sdf.select(
                col("SERIES_NAME"),
                col("GRANULARITY"),
                to_date(col("DS_STR")).alias("DS"),
                col("YHAT"),
                col("YHAT_LO"),
                col("YHAT_HI"),
                parse_json(col("METADATA_STR")).alias("METADATA"),
                to_timestamp_ntz(col("CREATED_AT_STR")).alias("CREATED_AT"),
            )
        )
        # Append to target table
        sdf_typed.write.mode("append").save_as_table(table)


def save_local(df_fc: pd.DataFrame, series: str, granularity: str) -> None:
    fname = OUTPUTS_DIR / f"forecast_{series}_{granularity}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv"
    df_fc.to_csv(fname, index=False)
    print(f"✓ Saved local forecast CSV: {fname}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--series", choices=["revenue", "orders", "churn_rate"], default=None)
    parser.add_argument("--granularity", choices=["daily", "weekly"], default=None)
    parser.add_argument("--horizon", type=int, default=None)
    args = parser.parse_args()

    cfg = load_config(CONFIG_PATH)

    series = args.series or cfg.get("forecasting_config", {}).get("default_series", "revenue")
    granularity = args.granularity or cfg.get("forecasting_config", {}).get("default_granularity", "weekly")

    # Determine horizon and seasonal period
    horizon_map = cfg.get("forecasting_config", {}).get("horizon", {"daily": 30, "weekly": 12})
    horizon = int(args.horizon or horizon_map.get(granularity, 12))

    seasonal = bool(cfg.get("forecasting_config", {}).get("model", {}).get("seasonal", True))
    m_map = cfg.get("forecasting_config", {}).get("model", {}).get("seasonal_periods", {"daily": 7, "weekly": 52})
    m = int(m_map.get(granularity, 52))
    ci = float(cfg.get("forecasting_config", {}).get("model", {}).get("confidence_interval", 0.90))

    value_col = essential_cols[series]

    session = get_session(cfg)
    try:
        ts_table = get_ts_table(cfg, granularity)
        df = session.table(ts_table).to_pandas()
        if df.empty:
            raise RuntimeError(f"Time series table is empty: {ts_table}. Run build_timeseries.py first.")

        # Validate required value column exists (especially for churn_rate which depends on MODEL_MONITORING_LOGS)
        if value_col not in df.columns:
            available = ", ".join(df.columns.astype(str))
            raise RuntimeError(
                (
                    f"Required column '{value_col}' not found in {ts_table} for series='{series}'.\n"
                    "This usually means the upstream source for this metric wasn't available when building the time series.\n"
                    "For churn_rate: ensure CHURN_DB.CHURN_SCHEMA.MODEL_MONITORING_LOGS exists and has data (run predictions), then re-run 06_forecasting/build_timeseries.py.\n"
                    f"Available columns: {available}"
                )
            )

        # Prepare y series, with fallback for churn_rate
        if series == "churn_rate":
            # Try primary TS table if column exists and has signal
            if value_col in df.columns:
                try:
                    y = prepare_series(df, value_col=value_col, granularity=granularity)
                    if not np.isclose(y.sum(), 0.0):
                        pass
                    else:
                        raise ValueError("zero")
                except Exception:
                    # Fallback to predictions aggregation
                    df_alt = load_churn_from_predictions(session, cfg, granularity)
                    if df_alt.empty:
                        raise RuntimeError(
                            "No churn_rate signal available. Ensure CHURN_PREDICTIONS or MODEL_MONITORING_LOGS has data."
                        )
                    y = prepare_series(df_alt, value_col=value_col, granularity=granularity)
            else:
                # Directly fallback to predictions-based time series
                df_alt = load_churn_from_predictions(session, cfg, granularity)
                if df_alt.empty:
                    raise RuntimeError(
                        "No churn_rate signal available. Ensure CHURN_PREDICTIONS or MODEL_MONITORING_LOGS has data."
                    )
                y = prepare_series(df_alt, value_col=value_col, granularity=granularity)
        else:
            y = prepare_series(df, value_col=value_col, granularity=granularity)
        df_fc, meta = train_and_forecast(y, horizon=horizon, seasonal=seasonal, m=m, ci=ci)
        write_forecasts(session, cfg, df_fc, series=series, granularity=granularity, meta=meta)
        save_local(df_fc, series, granularity)
        print(
            f"✓ Forecast written to Snowflake for {series} ({granularity}), horizon={horizon}. MAE={meta.get('mae')}, MAPE={meta.get('mape')}"
        )
    finally:
        session.close()


if __name__ == "__main__":
    main()
