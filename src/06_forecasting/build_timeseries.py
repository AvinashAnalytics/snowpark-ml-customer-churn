"""
Build daily and weekly time series aggregates from RAW_ONLINE_RETAIL and save to Snowflake.
- TS_DAILY_METRICS: ds (DATE), orders, items_sold, revenue
- TS_WEEKLY_METRICS: ds (DATE, week start), orders, items_sold, revenue

Reads connection details from 00_setup/connection_config.json.
"""
from __future__ import annotations

import json
from pathlib import Path
from datetime import datetime

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, sum as sum_, count_distinct, when, date_trunc
from snowflake.snowpark.functions import lit


CONFIG_PATH = None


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


def build_timeseries(session: Session, cfg: dict) -> None:
    db = cfg["connection"]["database"]
    sc = cfg["connection"]["schema"]
    raw_table = cfg["tables"]["data_tables"]["raw_table"]
    ts_daily = cfg["tables"]["forecasting_tables"]["timeseries_daily_table"]
    ts_weekly = cfg["tables"]["forecasting_tables"]["timeseries_weekly_table"]

    fq_raw = f"{db}.{sc}.{raw_table}"
    fq_daily = f"{db}.{sc}.{ts_daily}"
    fq_weekly = f"{db}.{sc}.{ts_weekly}"

    # Daily aggregates (orders/items/revenue)
    daily_base = session.table(fq_raw).with_column("DS", date_trunc("day", col("INVOICE_DATE")))
    daily_raw = (
        daily_base
        .group_by(col("DS"))
        .agg(
            count_distinct(col("INVOICE")).alias("ORDERS"),
            sum_(when(col("QUANTITY") > 0, col("QUANTITY")).otherwise(0)).alias("ITEMS_SOLD"),
            sum_(
                when((col("QUANTITY") > 0) & (col("PRICE") > 0), col("QUANTITY") * col("PRICE")).otherwise(0)
            ).alias("REVENUE"),
        )
    )

    # Build churn-rate sources (logs preferred, else predictions)
    churn_daily = None
    try:
        logs_tbl = f"{db}.{sc}.MODEL_MONITORING_LOGS"
        from snowflake.snowpark.functions import avg as avg_
        churn_daily = (
            session.table(logs_tbl)
            .select(
                date_trunc("day", col("LOG_DATE")).alias("DS"),
                (col("PREDICTED_CHURNERS") / col("TOTAL_CUSTOMERS")).alias("CHURN_RATE")
            )
            .group_by(col("DS"))
            .agg(avg_(col("CHURN_RATE")).alias("CHURN_RATE"))
        )
    except Exception:
        try:
            preds_tbl = f"{db}.{sc}.CHURN_PREDICTIONS"
            churn_daily = (
                session.table(preds_tbl)
                .select(
                    date_trunc("day", col("PREDICTION_TIMESTAMP")).alias("DS"),
                    col("PREDICTED_CHURN").alias("CH"),
                    col("CUSTOMER_ID")
                )
                .group_by(col("DS"))
                .agg(
                    sum_(col("CH")).alias("CH"),
                    count_distinct(col("CUSTOMER_ID")).alias("TOT")
                )
                .select(col("DS"), (col("CH") / col("TOT")).alias("CHURN_RATE"))
            )
        except Exception:
            churn_daily = None

    # Union DS from raw and churn sources to avoid date-range gaps
    daily_ds = daily_raw.select(col("DS")).distinct()
    if churn_daily is not None:
        daily_ds = daily_ds.union_all(churn_daily.select(col("DS")).distinct()).distinct()

    # Left-join raw metrics and churn rate onto the unified DS set
    daily_df = daily_ds.join(daily_raw, ["DS"], "left")
    if churn_daily is not None:
        daily_df = daily_df.join(churn_daily, ["DS"], "left")

    # Ensure required columns are present
    if "ORDERS" not in daily_df.schema.names:
        daily_df = daily_df.with_column("ORDERS", lit(0))
    if "ITEMS_SOLD" not in daily_df.schema.names:
        daily_df = daily_df.with_column("ITEMS_SOLD", lit(0))
    if "REVENUE" not in daily_df.schema.names:
        daily_df = daily_df.with_column("REVENUE", lit(0))
    if "CHURN_RATE" not in daily_df.schema.names:
        daily_df = daily_df.with_column("CHURN_RATE", lit(None))

    daily_df = daily_df.sort(col("DS"))
    daily_df.write.mode("overwrite").save_as_table(fq_daily)

    # Weekly aggregates (week starts on Monday by default) + churn rate from logs
    weekly_base = session.table(fq_raw).with_column("DS", date_trunc("week", col("INVOICE_DATE")))
    weekly_raw = (
        weekly_base
        .group_by(col("DS"))
        .agg(
            count_distinct(col("INVOICE")).alias("ORDERS"),
            sum_(when(col("QUANTITY") > 0, col("QUANTITY")).otherwise(0)).alias("ITEMS_SOLD"),
            sum_(
                when((col("QUANTITY") > 0) & (col("PRICE") > 0), col("QUANTITY") * col("PRICE")).otherwise(0)
            ).alias("REVENUE"),
        )
    )

    churn_weekly = None
    try:
        logs_tbl = f"{db}.{sc}.MODEL_MONITORING_LOGS"
        churn_weekly = (
            session.table(logs_tbl)
            .select(
                date_trunc("week", col("LOG_DATE")).alias("DS"),
                col("PREDICTED_CHURNERS").alias("CH"),
                col("TOTAL_CUSTOMERS").alias("TOT"),
            )
            .group_by(col("DS"))
            .agg(
                sum_(col("CH")).alias("CH"),
                sum_(col("TOT")).alias("TOT"),
            )
            .select(col("DS"), (col("CH") / col("TOT")).alias("CHURN_RATE"))
        )
    except Exception:
        try:
            preds_tbl = f"{db}.{sc}.CHURN_PREDICTIONS"
            churn_weekly = (
                session.table(preds_tbl)
                .select(
                    date_trunc("week", col("PREDICTION_TIMESTAMP")).alias("DS"),
                    col("PREDICTED_CHURN").alias("CH"),
                    col("CUSTOMER_ID")
                )
                .group_by(col("DS"))
                .agg(
                    sum_(col("CH")).alias("CH"),
                    count_distinct(col("CUSTOMER_ID")).alias("TOT")
                )
                .select(col("DS"), (col("CH") / col("TOT")).alias("CHURN_RATE"))
            )
        except Exception:
            churn_weekly = None

    weekly_ds = weekly_raw.select(col("DS")).distinct()
    if churn_weekly is not None:
        weekly_ds = weekly_ds.union_all(churn_weekly.select(col("DS")).distinct()).distinct()

    weekly_df = weekly_ds.join(weekly_raw, ["DS"], "left")
    if churn_weekly is not None:
        weekly_df = weekly_df.join(churn_weekly, ["DS"], "left")

    if "ORDERS" not in weekly_df.schema.names:
        weekly_df = weekly_df.with_column("ORDERS", lit(0))
    if "ITEMS_SOLD" not in weekly_df.schema.names:
        weekly_df = weekly_df.with_column("ITEMS_SOLD", lit(0))
    if "REVENUE" not in weekly_df.schema.names:
        weekly_df = weekly_df.with_column("REVENUE", lit(0))
    if "CHURN_RATE" not in weekly_df.schema.names:
        weekly_df = weekly_df.with_column("CHURN_RATE", lit(None))

    weekly_df = weekly_df.sort(col("DS"))
    weekly_df.write.mode("overwrite").save_as_table(fq_weekly)

    print(
        f"✓ Time series built: {fq_daily} (daily), {fq_weekly} (weekly) at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )


def main():
    cfg = load_config(CONFIG_PATH)
    session = get_session(cfg)
    try:
        build_timeseries(session, cfg)
    finally:
        session.close()


if __name__ == "__main__":
    main()
