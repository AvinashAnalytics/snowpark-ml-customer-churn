"""
FAST forecast training - uses simple exponential smoothing instead of slow auto_arima
"""
import argparse
import json
from pathlib import Path
from datetime import datetime, timedelta
import numpy as np
import pandas as pd
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, to_date, to_timestamp_ntz, parse_json

CONFIG_PATH = None
OUTPUTS_DIR = Path(__file__).resolve().parents[1] / "outputs" / "forecasts"
OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)

def load_config(path: str = None) -> dict:
    try:
        from src.utils.config_loader import load_config as _load
    except Exception:
        from utils.config_loader import load_config as _load
    return _load(path=path)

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

def simple_forecast(y: np.ndarray, horizon: int, alpha: float = 0.3) -> tuple:
    """Fast exponential smoothing forecast"""
    if len(y) == 0:
        return np.zeros(horizon), 0.0
    
    # Simple exponential smoothing
    smoothed = [y[0]]
    for i in range(1, len(y)):
        smoothed.append(alpha * y[i] + (1 - alpha) * smoothed[-1])
    
    # Forecast: repeat last smoothed value with slight trend
    last_value = smoothed[-1]
    if len(y) > 1:
        trend = (y[-1] - y[-5]) / 5 if len(y) > 5 else 0
    else:
        trend = 0
    
    forecast = []
    for h in range(horizon):
        forecast.append(max(0, last_value + trend * (h + 1)))
    
    # Simple MAE on last 5 points
    if len(y) > 5:
        mae = np.mean(np.abs(np.array(smoothed[-5:]) - y[-5:]))
    else:
        mae = 0.0
    
    return np.array(forecast), mae

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--series", required=True, choices=["revenue", "orders", "churn_rate"])
    parser.add_argument("--granularity", required=True, choices=["daily", "weekly"])
    parser.add_argument("--horizon", type=int, default=12)
    parser.add_argument("--config", type=str, default=None)
    args = parser.parse_args()
    
    global CONFIG_PATH
    CONFIG_PATH = args.config
    
    cfg = load_config(CONFIG_PATH)
    session = get_session(cfg)
    
    print(f"\n{'='*80}")
    print(f"FAST FORECAST TRAINING")
    print(f"{'='*80}")
    print(f"Series: {args.series}")
    print(f"Granularity: {args.granularity}")
    print(f"Horizon: {args.horizon}")
    
    # Get table names
    db = cfg["connection"]["database"]
    sc = cfg["connection"]["schema"]
    if args.granularity == "daily":
        ts_table = f"{db}.{sc}.TS_DAILY_METRICS"
    else:
        ts_table = f"{db}.{sc}.TS_WEEKLY_METRICS"
    
    forecasts_table = f"{db}.{sc}.FORECASTS"
    
    # Load data
    print(f"\n📊 Loading data from {ts_table}...")
    col_map = {
        "revenue": "REVENUE",
        "orders": "ORDERS",
        "churn_rate": "CHURN_RATE"
    }
    col_name = col_map[args.series]
    
    df = session.table(ts_table).select("DS", col_name).sort("DS").to_pandas()
    
    if df.empty:
        print(f"❌ No data found in {ts_table}")
        session.close()
        return
    
    print(f"✅ Loaded {len(df)} records")
    print(f"   Date range: {df['DS'].min()} to {df['DS'].max()}")
    
    # Prepare data
    y = df[col_name].values
    dates = pd.to_datetime(df['DS'])
    
    # Generate forecast
    print(f"\n🔮 Generating {args.horizon}-period forecast...")
    fc_values, mae = simple_forecast(y, args.horizon)
    
    # Create forecast dates
    last_date = dates.max()
    if args.granularity == "weekly":
        fc_dates = [last_date + timedelta(weeks=i+1) for i in range(args.horizon)]
    else:
        fc_dates = [last_date + timedelta(days=i+1) for i in range(args.horizon)]
    
    # Build forecast dataframe with correct types
    fc_df = pd.DataFrame({
        'SERIES_NAME': [args.series] * args.horizon,
        'GRANULARITY': [args.granularity] * args.horizon,
        'DS': [d.date() if hasattr(d, 'date') else d for d in fc_dates],  # Ensure date objects
        'YHAT': fc_values,
        'YHAT_LO': fc_values * 0.9,
        'YHAT_HI': fc_values * 1.1,
        'METADATA': [json.dumps({'method': 'exponential_smoothing', 'mae': float(mae), 'alpha': 0.3})] * args.horizon,
        'CREATED_AT': [datetime.now()] * args.horizon
    })
    
    print(f"✅ Forecast generated")
    print(f"   Average forecast: {fc_values.mean():.2f}")
    print(f"   MAE: {mae:.2f}")
    
    # Save to Snowflake
    print(f"\n💾 Saving to {forecasts_table}...")
    
    # Delete existing forecasts for this series/granularity
    session.sql(f"""
        DELETE FROM {forecasts_table}
        WHERE SERIES_NAME = '{args.series}'
        AND GRANULARITY = '{args.granularity}'
    """).collect()
    
    # Create Snowpark DataFrame with explicit conversions
    sp_df = session.create_dataframe(fc_df)
    
    # Fix DS column - convert to date string first
    sp_df = sp_df.with_column("DS_STR", col("DS").cast("string"))
    sp_df = sp_df.with_column("DS", to_date(col("DS_STR")))
    sp_df = sp_df.drop("DS_STR")
    
    # Fix other columns
    sp_df = sp_df.with_column("CREATED_AT", to_timestamp_ntz(col("CREATED_AT")))
    sp_df = sp_df.with_column("METADATA", parse_json(col("METADATA")))
    
    # Reorder to match table schema: SERIES_NAME, GRANULARITY, DS, YHAT, YHAT_LO, YHAT_HI, METADATA, CREATED_AT
    sp_df = sp_df.select("SERIES_NAME", "GRANULARITY", "DS", "YHAT", "YHAT_LO", "YHAT_HI", "METADATA", "CREATED_AT")
    
    # Write to table
    sp_df.write.mode("append").save_as_table(forecasts_table)
    
    # Save CSV
    csv_file = OUTPUTS_DIR / f"forecast_{args.series}_{args.granularity}.csv"
    fc_df.to_csv(csv_file, index=False)
    
    print(f"✅ Saved {len(fc_df)} forecasts to Snowflake")
    print(f"✅ Saved CSV to {csv_file}")
    
    # Verify
    count = session.sql(f"""
        SELECT COUNT(*) as CNT 
        FROM {forecasts_table}
        WHERE SERIES_NAME = '{args.series}'
        AND GRANULARITY = '{args.granularity}'
    """).collect()[0]['CNT']
    
    print(f"✅ Verified: {count} records in table")
    
    print(f"\n{'='*80}")
    print(f"✅ FORECAST COMPLETED SUCCESSFULLY")
    print(f"{'='*80}\n")
    
    session.close()

if __name__ == "__main__":
    main()
