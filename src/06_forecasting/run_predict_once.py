"""Run a one-off batch churn prediction to populate CHURN_PREDICTIONS.
Lightweight, rule-based scoring to unblock forecasting churn_rate time series.
"""
from __future__ import annotations

import json
from pathlib import Path
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, when, lit, current_timestamp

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


def main():
    cfg = load_config(CONFIG_PATH)
    session = get_session(cfg)
    if session is None:
        print("ERROR: Could not create Snowpark session; check connection config.")
        return
    try:
        # Build features similar to SP for consistency
        # Resolve table names from config when available
        db = cfg.get("connection", {}).get("database")
        sc = cfg.get("connection", {}).get("schema")
        rfm_table = cfg.get("tables", {}).get("features_tables", {}).get("rfm_table", f"{db}.{sc}.RFM_FEATURES")
        churn_labels = cfg.get("tables", {}).get("labels_tables", {}).get("churn_labels_table", f"{db}.{sc}.CHURN_LABELS")

        # Load RFM features defensively: prefer session.table to avoid SQL compile errors
        try:
            df_features = session.table(rfm_table)
        except Exception:
            # fallback to SQL select r.* which is more permissive
            df_features = session.sql(f"SELECT r.* FROM {rfm_table} r")

        # Try to left-join churn labels if the table exists
        try:
            # Attempt to reference churn_labels; if it fails, continue without join
            _ = session.sql(f"SELECT 1 FROM {churn_labels} LIMIT 1").collect()
            df_churn = session.table(churn_labels)
            # Reduce churn table to only CUSTOMER_ID (aliased) and CHURN_FLAG to avoid duplicate column names
            churn_cols = [c.upper() for c in df_churn.schema.names]
            if 'CUSTOMER_ID' in churn_cols:
                cid_expr = df_churn['CUSTOMER_ID'].alias('CHURN_CUSTOMER_ID')
            else:
                cid_expr = None

            if 'CHURN_FLAG' in churn_cols:
                flag_expr = df_churn['CHURN_FLAG'].alias('CHURN_FLAG')
            else:
                flag_expr = None

            select_churn_exprs = []
            if cid_expr is not None:
                select_churn_exprs.append(cid_expr)
            if flag_expr is not None:
                select_churn_exprs.append(flag_expr)

            if select_churn_exprs:
                df_churn_reduced = df_churn.select(*select_churn_exprs)
            else:
                df_churn_reduced = None

            # Avoid ambiguous column references by selecting feature columns explicitly
            df_features_orig = df_features
            if df_churn_reduced is not None and cid_expr is not None:
                join_cond = df_features_orig['CUSTOMER_ID'] == df_churn_reduced['CHURN_CUSTOMER_ID']
                select_list = [df_features_orig[c] for c in df_features_orig.schema.names]
                if flag_expr is not None:
                    select_list.append(df_churn_reduced['CHURN_FLAG'].alias('ACTUAL_CHURN'))
                df_features = df_features_orig.join(df_churn_reduced, join_cond, 'left').select(*select_list)
            else:
                # no churn labels available or missing keys; keep original features
                df_features = df_features_orig
        except Exception:
            # no churn labels available; continue
            pass

        # Helper to safely reference columns that may not exist
        def _has_col(df, name):
            try:
                return name.upper() in [c.upper() for c in df.schema.names]
            except Exception:
                return False

        def _col_or_lit(df, name, default=0):
            # Use DataFrame-qualified column reference to avoid ambiguous joins
            try:
                if _has_col(df, name):
                    return df[name]
            except Exception:
                pass
            return lit(default)

        # Add computed features with defensive fallbacks
        df_features = df_features.with_column(
            'PURCHASE_FREQUENCY_RATE',
            (_col_or_lit(df_features, 'FREQUENCY', 0) / when(_col_or_lit(df_features, 'CUSTOMER_LIFETIME_DAYS', 1) != 0, _col_or_lit(df_features, 'CUSTOMER_LIFETIME_DAYS', 1)).otherwise(lit(1))) * 365
        ).with_column(
            'REVENUE_PER_TRANSACTION',
            _col_or_lit(df_features, 'MONETARY', 0) / when(_col_or_lit(df_features, 'FREQUENCY', 1) != 0, _col_or_lit(df_features, 'FREQUENCY', 1)).otherwise(lit(1))
        ).with_column(
            'ITEMS_PER_TRANSACTION',
            _col_or_lit(df_features, 'TOTAL_ITEMS_PURCHASED', 0) / when(_col_or_lit(df_features, 'FREQUENCY', 1) != 0, _col_or_lit(df_features, 'FREQUENCY', 1)).otherwise(lit(1))
        )

        # Simple rule-based score
        df_predictions = df_features.with_column(
            "PREDICTED_CHURN_PROBABILITY",
            ((col("RECENCY") / 365.0 * 0.6) + ((6 - col("R_SCORE")) / 5.0 * 0.4))
        ).with_column(
            "PREDICTED_CHURN",
            when(col("PREDICTED_CHURN_PROBABILITY") > 0.5, lit(1)).otherwise(lit(0))
        ).with_column(
            "PREDICTION_CONFIDENCE",
            when(col("PREDICTED_CHURN_PROBABILITY") > 0.8, lit("HIGH"))
            .when(col("PREDICTED_CHURN_PROBABILITY") > 0.5, lit("MEDIUM"))
            .otherwise(lit("LOW"))
        ).with_column(
            "MODEL_VERSION",
            lit("ad-hoc-rule")
        ).with_column(
            "PREDICTION_TIMESTAMP",
            current_timestamp()
        )

        # Ensure table and insert
        # Determine target predictions table (config-driven fallback)
        preds_table = cfg.get("tables", {}).get("predictions_tables", {}).get("predictions_table", f"{db}.{sc}.CHURN_PREDICTIONS")

        # Ensure table exists (schema may already be correct in production)
        session.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {preds_table} (
                CUSTOMER_ID VARCHAR(50),
                RECENCY INTEGER,
                FREQUENCY INTEGER,
                MONETARY DECIMAL(18,2),
                RFM_SCORE FLOAT,
                PREDICTED_CHURN INTEGER,
                PREDICTED_CHURN_PROBABILITY FLOAT,
                PREDICTION_CONFIDENCE VARCHAR(20),
                MODEL_VERSION VARCHAR(100),
                PREDICTION_TIMESTAMP TIMESTAMP_NTZ,
                ACTUAL_CHURN INTEGER
            )
            """
        ).collect()

        session.sql(f"TRUNCATE TABLE {preds_table}").collect()

        df_predictions.select(
            'CUSTOMER_ID',
            'RECENCY',
            'FREQUENCY',
            'MONETARY',
            'RFM_SCORE',
            'PREDICTED_CHURN',
            'PREDICTED_CHURN_PROBABILITY',
            'PREDICTION_CONFIDENCE',
            'MODEL_VERSION',
            'PREDICTION_TIMESTAMP',
            'ACTUAL_CHURN'
        ).write.mode("append").save_as_table(preds_table)

        stats = session.sql(
            f"SELECT COUNT(*) AS TOTAL_CUSTOMERS, SUM(PREDICTED_CHURN) AS PREDICTED_CHURNERS FROM {preds_table}"
        ).collect()[0]

        print(f"SUCCESS - Scored {stats['TOTAL_CUSTOMERS']:,} customers, predicted {stats['PREDICTED_CHURNERS']:,} churners")
    finally:
        try:
            session.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
