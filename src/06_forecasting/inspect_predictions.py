"""
Quick inspector for CHURN_PREDICTIONS to debug churn_rate forecasting input.

Prints columns, total rows, and a small weekly aggregation using the first
available timestamp-like column among common candidates.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from snowflake.snowpark import Session


CONFIG_PATH = None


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


def find_timestamp_column(session: Session, db: str, schema: str, table: str) -> Optional[str]:
    # Use INFORMATION_SCHEMA for reliable column metadata
    rows = session.sql(
        f"""
        SELECT COLUMN_NAME, DATA_TYPE
        FROM {db}.INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'
        ORDER BY ORDINAL_POSITION
        """
    ).collect()
    name_to_type = {r["COLUMN_NAME"].upper(): r["DATA_TYPE"].upper() for r in rows}
    candidates = [
        "PREDICTION_TIMESTAMP",
        "CREATED_AT",
        "PREDICTED_AT",
        "SCORED_AT",
        "TIMESTAMP",
        "TS",
    ]
    for c in candidates:
        if c in name_to_type and ("TIMESTAMP" in name_to_type[c] or "DATE" in name_to_type[c]):
            return c
    # Fallback: first timestamp-like type
    for n, t in name_to_type.items():
        if "TIMESTAMP" in t or "DATE" in t:
            return n
    return None


def main():
    try:
        try:
            from src.utils.config_loader import load_config as _load
        except Exception:
            from utils.config_loader import load_config as _load

        cfg = _load(path=str(CONFIG_PATH) if CONFIG_PATH else None)
        db = cfg.get("connection", {}).get("database")
        sc = cfg.get("connection", {}).get("schema")
        tbl_name = "CHURN_PREDICTIONS"
        table = f"{db}.{sc}.{tbl_name}"

        session = get_session(cfg)
        if session is None:
            print("ERROR: Could not create Snowpark session; check connection config.")
            return

        print(f"Inspecting table: {table}")
        try:
            cnt_row = session.sql(f"SELECT COUNT(*) CNT FROM {table}").collect()
            cnt = cnt_row[0]["CNT"] if cnt_row else 0
        except Exception as exc:
            print(f"ERROR querying count from {table}: {exc}")
            return
        print(f"Total rows: {cnt}")

        # Columns via information_schema
        try:
            cols = session.sql(
                f"""
                SELECT COLUMN_NAME, DATA_TYPE
                FROM {db}.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = '{sc}' AND TABLE_NAME = '{tbl_name}'
                ORDER BY ORDINAL_POSITION
                """
            ).collect()
        except Exception as exc:
            print(f"ERROR reading INFORMATION_SCHEMA for {table}: {exc}")
            cols = []

        print("Columns:")
        for r in cols:
            print(f" - {r['COLUMN_NAME']} : {r['DATA_TYPE']}")

        ts_col = find_timestamp_column(session, db, sc, tbl_name)
        print(f"Timestamp column candidate: {ts_col}")

        if ts_col:
            try:
                agg = session.sql(
                    f"""
                    SELECT DATE_TRUNC('week', {ts_col}) AS DS, COUNT(*) AS N
                    FROM {table}
                    GROUP BY 1
                    ORDER BY 1
                    LIMIT 10
                    """
                ).collect()
                print("Sample weekly aggregation (first 10):")
                for r in agg:
                    print(f" - {r['DS']}: {r['N']}")
            except Exception as exc:
                print(f"ERROR running sample aggregation: {exc}")
        else:
            print("No timestamp-like column found.")
    except Exception as e:
        print(f"Unhandled error: {e}")
    finally:
        try:
            if 'session' in locals() and session is not None:
                session.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
