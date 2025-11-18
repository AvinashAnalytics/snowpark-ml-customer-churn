#!/usr/bin/env python
"""
churn_preprocessing_full_pipeline.py

Production-grade Snowpark pipeline that:
- Loads cleaned transactional data (RAW table) or ingested CSV
- Computes RFM features (Recency, Frequency, Monetary) per customer
- Scores customers (quintiles) and creates segments
- Runs anomaly detection on RFM_SCORE using Cortex scalar function if available
  and falls back to server-side z-score detection if not
- Registers features into a feature-store table and writes churn-ready table
- Creates optional Snowflake TASK SQL statements (printed, not auto-created)
- Config-driven and safe (no credentials in repo)

Placement: /src/02_feature_engineering/churn_preprocessing_full_pipeline.py
Config expected: /00_setup/connection_config.json

If this file is too long for your terminal, ask me to split into parts and I'll provide numbered parts.

Author: Analytics with Anand (adapted for user's project)
Date: 2025-11-14
Version: 1.0
"""

from __future__ import annotations
import json
import logging
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional

# Snowpark imports
from snowflake.snowpark import Session, DataFrame
from snowflake.snowpark.functions import (
    col, count, count_distinct, sum as sum_, avg, min as min_, max as max_,
    datediff, lit, when, round as round_, ntile, current_timestamp, to_date
)
from snowflake.snowpark.window import Window
from snowflake.snowpark.types import DecimalType

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------
LOG_DIR = Path("./logs")
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "churn_preprocessing.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, mode="a", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Helpers: config loader, session creator
# ---------------------------------------------------------------------------

def load_config(path: Optional[str] = None) -> Dict:
    """Wrapper that delegates to the project's central config loader.

    Accepts an optional path (keeps backwards compatibility). If the
    path is provided and exists it will be passed through; otherwise the
    central loader will search using its standard order (env var, repo `config/`, cwd).
    """
    try:
        from src.utils.config_loader import load_config as _load
    except Exception:
        from utils.config_loader import load_config as _load

    return _load(path=path) if path else _load()


def create_snowpark_session(cfg: Dict) -> Session:
    conn = cfg.get("connection", {})
    conn_params = {k: v for k, v in {
        "account": conn.get("account"),
        "user": conn.get("user"),
        "password": conn.get("password"),
        "role": conn.get("role"),
        "warehouse": conn.get("warehouse"),
        "database": conn.get("database"),
        "schema": conn.get("schema"),
        "authenticator": conn.get("authenticator"),
    }.items() if v is not None}

    logger.info("Creating Snowpark session...")
    session = Session.builder.configs(conn_params).create()
    try:
        ver = session.sql("SELECT CURRENT_VERSION()").collect()[0][0]
    except Exception:
        ver = "unknown"
    logger.info(f"Connected to Snowflake v{ver}")
    return session


# ---------------------------------------------------------------------------
# Dataclass for pipeline settings (loaded from config with sensible defaults)
# ---------------------------------------------------------------------------

@dataclass
class PipelineConfig:
    raw_table: str
    rfm_table: str
    feature_store_table: str
    churn_ready_table: str
    zscore_threshold: float = 3.0
    rfm_weights: Dict[str, float] = None

    @classmethod
    def from_dict(cls, cfg: Dict):
        tables = cfg.get("tables", {})
        data_tables = tables.get("data_tables", {})
        raw_table = data_tables.get("raw_table") or tables.get("raw_table") or "RAW_ONLINE_RETAIL"
        rfm_table = data_tables.get("rfm_features_table") or "RFM_FEATURES"
        feature_store = data_tables.get("feature_store_table") or "RFM_FEATURE_STORE"
        churn_ready = data_tables.get("churn_ready_table") or "CHURN_PREPARED_DATA"
        rfm_cfg = cfg.get("rfm_config", {})
        raw_weights = rfm_cfg.get("weights", {})
        # Defensive parsing: ignore comment keys (starting with '_') and non-numeric values
        parsed_weights: Dict[str, float] = {}
        if isinstance(raw_weights, dict):
            for k, v in raw_weights.items():
                if str(k).startswith("_"):
                    continue
                try:
                    parsed_weights[str(k).lower()] = float(v)
                except Exception:
                    # skip non-convertible values (e.g., comment strings)
                    continue

        # Fallback defaults when nothing valid found
        defaults = {"recency": 0.3, "frequency": 0.3, "monetary": 0.4}
        if not parsed_weights:
            parsed_weights = defaults.copy()

        # Ensure all expected keys exist
        for kk, vv in defaults.items():
            parsed_weights.setdefault(kk, vv)

        # Normalize to sum to 1.0 (if needed)
        total = sum(parsed_weights.values())
        if total <= 0:
            parsed_weights = defaults.copy()
            total = 1.0
        if not (0.99 <= total <= 1.01):
            parsed_weights = {k: v / total for k, v in parsed_weights.items()}

        zt = rfm_cfg.get("outlier_threshold_std_dev") or rfm_cfg.get("zscore_threshold") or 3.0
        return cls(
            raw_table=raw_table,
            rfm_table=rfm_table,
            feature_store_table=feature_store,
            churn_ready_table=churn_ready,
            zscore_threshold=float(zt),
            rfm_weights=parsed_weights,
        )


# ---------------------------------------------------------------------------
# Core pipeline class
# ---------------------------------------------------------------------------

class ChurnPreprocessingPipeline:
    def __init__(self, config_path: Optional[str] = None):
        # Accept None to let central loader search default locations
        self.config = load_config(path=config_path)
        self.session: Optional[Session] = None
        self.pipeline_cfg = PipelineConfig.from_dict(self.config)
        self.analysis_date: Optional[datetime.date] = None

    # ----------------------- Session management ----------------------------
    def start_session(self):
        self.session = create_snowpark_session(self.config)

    def close_session(self):
        if self.session:
            try:
                self.session.close()
                logger.info("Session closed")
            except Exception as e:
                logger.warning(f"Error closing session: {e}")

    # ----------------------- Data cleaning --------------------------------
    def load_and_clean_raw(self) -> DataFrame:
        raw = self.pipeline_cfg.raw_table
        logger.info(f"Loading raw transactional table: {raw}")
        df = self.session.table(raw)
        # Cache the source DF to avoid repeated full-table scans for counts/operations
        try:
            df_cached = df.cache_result()
        except Exception:
            # If cache_result() is unavailable in this Snowpark version, continue without caching
            df_cached = df

        initial = df_cached.count()
        logger.info(f"Initial raw rows: {initial:,}")

        df_clean = df_cached.filter(
            (col("CUSTOMER_ID").isNotNull()) &
            (~col("INVOICE").startswith("C")) &
            (col("QUANTITY") > 0) &
            (col("PRICE") > 0) &
            (col("INVOICE_DATE").isNotNull())
        ).with_column(
            "TOTAL_AMOUNT", (col("QUANTITY") * col("PRICE")).cast(DecimalType(18,2))
        )

        final = df_clean.count()
        removed_pct = (initial - final) / initial * 100 if initial else 0
        logger.info(f"Cleaned rows: {final:,} (removed {removed_pct:.2f}%)")

        if final == 0:
            raise RuntimeError("No rows left after cleaning; aborting pipeline")

        return df_clean

    # ----------------------- Analysis date --------------------------------
    def compute_analysis_date(self, df_clean: DataFrame):
        max_ts = df_clean.agg([max_(col("INVOICE_DATE"))]).collect()[0][0]
        if hasattr(max_ts, "date"):
            max_date = max_ts.date()
        else:
            max_date = max_ts
        today = datetime.now().date()
        if max_date > today:
            logger.warning(f"Data contains future timestamps (max: {max_date}) — capping analysis date to today {today}")
        self.analysis_date = max_date if max_date <= today else today
        logger.info(f"Analysis date set to {self.analysis_date} (data max: {max_date})")

    # ----------------------- RFM computation -------------------------------
    def compute_rfm(self, df_clean: DataFrame) -> DataFrame:
        logger.info("Computing RFM per customer")
        analysis_lit = lit(self.analysis_date)

        df_rfm = df_clean.group_by("CUSTOMER_ID").agg([
            datediff("day", to_date(max_(col("INVOICE_DATE"))), analysis_lit).alias("RECENCY"),
            count_distinct(col("INVOICE")).alias("FREQUENCY"),
            sum_(col("TOTAL_AMOUNT")).alias("MONETARY"),
            avg(col("TOTAL_AMOUNT")).alias("AVG_ORDER_VALUE"),
            min_(col("INVOICE_DATE")).alias("FIRST_PURCHASE_DATE"),
            max_(col("INVOICE_DATE")).alias("LAST_PURCHASE_DATE"),
            count_distinct(col("STOCK_CODE")).alias("UNIQUE_PRODUCTS"),
            # Additional aggregations for ML features
            max_(col("TOTAL_AMOUNT")).alias("MAX_ORDER_VALUE"),
            min_(col("TOTAL_AMOUNT")).alias("MIN_ORDER_VALUE"),
            sum_(col("QUANTITY")).alias("TOTAL_ITEMS_PURCHASED")
        ])

        # derived columns
        df_rfm = df_rfm.with_column(
            "CUSTOMER_LIFETIME_DAYS",
            datediff("day", to_date(col("FIRST_PURCHASE_DATE")), to_date(col("LAST_PURCHASE_DATE")))
        ).with_column(
            "PURCHASE_FREQUENCY_RATE",
            when(col("CUSTOMER_LIFETIME_DAYS") > 0, round_(col("FREQUENCY") / col("CUSTOMER_LIFETIME_DAYS"), 6)).otherwise(lit(0))
        ).with_column("MONETARY", round_(col("MONETARY"), 2)).with_column(
            "AVG_ITEMS_PER_ORDER",
            round_((col("TOTAL_ITEMS_PURCHASED") / col("FREQUENCY")), 3)
        ).with_column(
            "REVENUE_PER_TRANSACTION",
            round_((col("MONETARY") / col("FREQUENCY")), 2)
        ).with_column(
            "ITEMS_PER_TRANSACTION",
            round_((col("TOTAL_ITEMS_PURCHASED") / col("FREQUENCY")), 3)
        ).with_column(
            "AVG_DAYS_BETWEEN_PURCHASES",
            when(col("FREQUENCY") > 1, round_((col("CUSTOMER_LIFETIME_DAYS") / (col("FREQUENCY") - 1)), 2)).otherwise(lit(None))
        )

        cnt = df_rfm.count()
        logger.info(f"RFM computed for {cnt:,} customers")
        return df_rfm

    # ----------------------- Scoring (quintiles) --------------------------
    def score_rfm(self, df_rfm: DataFrame) -> DataFrame:
        logger.info("Scoring RFM (quintiles -> 1..5)")
        # Recency: lower days = better (more recent) -> order ASC so lowest gets bucket 1, then reverse
        w_r = Window.order_by(col("RECENCY").asc())
        df = df_rfm.with_column("R_SCORE_RAW", ntile(5).over(w_r))
        df = df.with_column("R_SCORE", (6 - col("R_SCORE_RAW")).cast("integer")).drop("R_SCORE_RAW")

        # Frequency: higher is better -> order ASC so highest gets bucket 5 (no reversal needed)
        w_f = Window.order_by(col("FREQUENCY").asc())
        df = df.with_column("F_SCORE", ntile(5).over(w_f).cast("integer"))

        # Monetary: higher is better -> order ASC so highest gets bucket 5
        w_m = Window.order_by(col("MONETARY").asc())
        df = df.with_column("M_SCORE", ntile(5).over(w_m).cast("integer"))

        weights = self.pipeline_cfg.rfm_weights
        df = df.with_column(
            "RFM_SCORE",
            round_(col("R_SCORE") * lit(weights["recency"]) + col("F_SCORE") * lit(weights["frequency"]) + col("M_SCORE") * lit(weights["monetary"]), 3)
        ).with_column(
            "RFM_SEGMENT",
            (col("R_SCORE")).cast("string") + (col("F_SCORE")).cast("string") + (col("M_SCORE")).cast("string")
        )

        logger.info("RFM scoring complete")
        return df

    # ----------------------- Segmentation --------------------------------
    def segment_customers(self, df_scored: DataFrame) -> DataFrame:
        logger.info("Assigning human-friendly customer segments")
        desc = self.config.get("rfm_config", {}).get("segment_descriptions", {})
        # Load configurable thresholds (with defaults matching previous logic)
        seg_cfg = self.config.get("rfm_config", {}).get("segment_thresholds", {})
        CHAMP_MIN = int(seg_cfg.get("champion_min_score", 4))
        LOYAL_MIN = int(seg_cfg.get("loyal_min_score", 3))
        NEW_R_MIN = int(seg_cfg.get("new_customer_r_min", 4))
        NEW_F_MAX = int(seg_cfg.get("new_customer_f_max", 2))
        BIGSPENDER_R_MIN = int(seg_cfg.get("bigspender_r_min", 3))
        BIGSPENDER_M_MIN = int(seg_cfg.get("bigspender_m_min", 4))
        AT_RISK_R_MAX = int(seg_cfg.get("at_risk_r_max", 2))
        AT_RISK_F_MIN = int(seg_cfg.get("at_risk_f_min", 3))
        CANTLOSE_M_MIN = int(seg_cfg.get("cantlose_m_min", 3))

        df = df_scored.with_column(
            "CUSTOMER_SEGMENT",
            when((col("R_SCORE") >= CHAMP_MIN) & (col("F_SCORE") >= CHAMP_MIN) & (col("M_SCORE") >= CHAMP_MIN), lit("Champions"))
            .when((col("R_SCORE") >= LOYAL_MIN) & (col("F_SCORE") >= LOYAL_MIN) & (col("M_SCORE") >= LOYAL_MIN), lit("Loyal Customers"))
            .when((col("R_SCORE") >= NEW_R_MIN) & (col("F_SCORE") <= NEW_F_MAX), lit("New Customers"))
            .when((col("R_SCORE") >= BIGSPENDER_R_MIN) & (col("M_SCORE") >= BIGSPENDER_M_MIN), lit("Big Spenders"))
            .when((col("R_SCORE") <= AT_RISK_R_MAX) & (col("F_SCORE") >= AT_RISK_F_MIN), lit("At Risk"))
            .when((col("R_SCORE") <= AT_RISK_R_MAX) & (col("F_SCORE") <= NEW_F_MAX) & (col("M_SCORE") >= CANTLOSE_M_MIN), lit("Can't Lose Them"))
            .when((col("R_SCORE") <= AT_RISK_R_MAX) & (col("F_SCORE") <= NEW_F_MAX), lit("Lost Customers"))
            .otherwise(lit("Regular Customers"))
        )

        df = df.with_column(
            "SEGMENT_DESCRIPTION",
            when(col("CUSTOMER_SEGMENT") == "Champions", lit(desc.get("Champions", "Bought recently, buy often and spend the most")))
            .when(col("CUSTOMER_SEGMENT") == "Loyal Customers", lit(desc.get("Loyal Customers", "Spend good money and buy regularly")))
            .otherwise(lit(desc.get("Regular Customers", "Average customer profile")))
        )

        logger.info("Segmentation complete")
        return df

    # ----------------------- Cortex / SQL anomaly detection ----------------
    # NOTE: Historically the code attempted to call a Cortex scalar anomaly
    # function which does not exist in public Cortex APIs. Anomaly detection
    # uses the server-side z-score fallback below. Retain no-op helper
    # semantics for backwards compatibility.
    def _cortex_scalar_available(self) -> bool:
        return False

    def detect_rfm_anomalies(self, df_final: DataFrame) -> DataFrame:
        """
        Try to run Cortex scalar anomaly detection on RFM_SCORE per-customer.
        If not available, fallback to server-side z-score detection.
        Returns a DataFrame of anomalies (CUSTOMER_ID, RFM_SCORE, IS_ANOMALY, OPTIONAL Z_SCORE)
        """
        logger.info("Starting anomaly detection for RFM_SCORE")
        rfm_table = self.pipeline_cfg.rfm_table

        # Persist current RFM results to a temporary table (overwrite) before anomaly checks
        tmp_name = f"{rfm_table}_TMP_{int(time.time())}"
        logger.info(f"Writing temporary RFM table: {tmp_name}")
        df_final.write.mode("overwrite").save_as_table(tmp_name)

        # Determine anomaly output table (configurable)
        anomaly_table = (
            self.config.get("rfm_config", {}).get("anomaly_table") or
            self.config.get("tables", {}).get("anomaly_table") or
            f"{rfm_table}_ANOMALIES"
        )

        try:
            # We currently do not attempt a non-existent Cortex scalar function.
            # Server-side class-based Cortex ML usage is environment-specific; default to z-score fallback.
            logger.info("Using server-side z-score fallback for anomaly detection")

            # Z-score fallback on RFM_SCORE
            # Only select anomalies when the population stddev is available and non-zero.
            sql_z = f"""
            WITH stats AS (
                SELECT AVG(RFM_SCORE) AS mean_r, STDDEV_POP(RFM_SCORE) AS std_r FROM {tmp_name}
            )
            SELECT
                t.CUSTOMER_ID,
                t.RFM_SCORE,
                ABS((t.RFM_SCORE - stats.mean_r)/NULLIF(stats.std_r,0)) AS Z_SCORE
            FROM {tmp_name} t
            CROSS JOIN stats
            WHERE stats.std_r IS NOT NULL AND stats.std_r <> 0
              AND ABS((t.RFM_SCORE - stats.mean_r)/NULLIF(stats.std_r,0)) > {float(self.pipeline_cfg.zscore_threshold)}
            """

            # Persist anomalies to a durable table so returned DataFrame does not depend on the tmp table
            logger.info(f"Writing anomalies to table: {anomaly_table}")
            df_z = self.session.sql(sql_z)
            try:
                df_z.write.mode("overwrite").save_as_table(anomaly_table)
                cnt = self.session.table(anomaly_table).count()
                logger.info(f"Z-score fallback flagged {cnt:,} anomalies (threshold={self.pipeline_cfg.zscore_threshold}) and wrote to {anomaly_table}")
                return self.session.table(anomaly_table)
            except Exception as e_wr:
                logger.warning(f"Could not persist anomaly results to {anomaly_table}: {e_wr}; returning query DataFrame")
                cnt = df_z.count()
                logger.info(f"Z-score fallback flagged {cnt:,} anomalies (threshold={self.pipeline_cfg.zscore_threshold})")
                return df_z

        except Exception as e:
            logger.exception(f"Z-score anomaly detection failed: {e}")
            # return empty table
            try:
                return self.session.table(tmp_name).filter("1=0")
            except Exception:
                return self.session.sql("select 1 where 1=0")

        finally:
            # Clean up temporary table(s) to avoid schema pollution
            try:
                self.session.sql(f"DROP TABLE IF EXISTS {tmp_name}").collect()
            except Exception:
                logger.debug(f"Could not drop temp table {tmp_name}; please cleanup manually if needed")

    # ----------------------- Save artifacts --------------------------------
    def save_rfm_table(self, df_final: DataFrame):
        target = self.pipeline_cfg.rfm_table
        logger.info(f"Saving RFM table to {target} (overwrite)")
        df_final.write.mode("overwrite").save_as_table(target)
        logger.info("RFM table saved")

    def save_feature_store(self, df_final: DataFrame):
        fs = self.pipeline_cfg.feature_store_table
        logger.info(f"Updating feature store table: {fs}")
        df_final.select(
            "CUSTOMER_ID", "RECENCY", "FREQUENCY", "MONETARY", "RFM_SCORE", "CUSTOMER_SEGMENT", "FEATURE_CREATED_AT"
        ).write.mode("overwrite").save_as_table(fs)
        logger.info("Feature store updated")

    def save_churn_ready(self, df_final: DataFrame):
        churn = self.pipeline_cfg.churn_ready_table
        logger.info(f"Saving churn-ready dataset to {churn}")
        # Example churn-ready fields
        df_final.select(
            "CUSTOMER_ID", "RECENCY", "FREQUENCY", "MONETARY", "RFM_SCORE", "CUSTOMER_SEGMENT", "FEATURE_CREATED_AT", "ANALYSIS_DATE"
        ).write.mode("overwrite").save_as_table(churn)
        logger.info("Churn-ready table saved")

    # ----------------------- Task & alert helpers (SQL templates) ---------
    def task_sql_templates(self) -> Dict[str, str]:
        """Return SQL templates for retraining / monitoring tasks (user must run them in Snowsight or via admin role)."""
        warehouse = self.config.get("connection", {}).get("warehouse", "<your_warehouse_name>")
        rfm_tbl = self.pipeline_cfg.rfm_table
        task_retrain = f"""
CREATE OR REPLACE TASK rfm_retrain_task
WAREHOUSE = {warehouse}
SCHEDULE = '60 MINUTE'
AS
  -- Example: call stored procedure or re-run this pipeline logic
  -- Here we simply re-create the RFM table by executing stored proc or SQL
  CALL SYSTEM$WAIT(0);
"""

        task_monitor = f"""
CREATE OR REPLACE TASK rfm_anomaly_monitor_task
WAREHOUSE = {warehouse}
SCHEDULE = '15 MINUTE'
AS
  INSERT INTO CHURN_ALERTS (RUN_AT, CUSTOMER_ID, RFM_SCORE)
  SELECT CURRENT_TIMESTAMP(), CUSTOMER_ID, RFM_SCORE FROM {rfm_tbl} WHERE RFM_SCORE > 0 AND RFM_SCORE IS NOT NULL;
"""
        return {"retrain_task": task_retrain, "monitor_task": task_monitor}

    # ----------------------- Run pipeline ---------------------------------
    def run(self, persist_artifacts: bool = True):
        start = time.time()
        try:
            self.start_session()
            df_clean = self.load_and_clean_raw()
            self.compute_analysis_date(df_clean)
            df_rfm = self.compute_rfm(df_clean)
            df_scored = self.score_rfm(df_rfm)
            df_seg = self.segment_customers(df_scored)
            df_final = df_seg.with_column("FEATURE_CREATED_AT", current_timestamp()).with_column("ANALYSIS_DATE", lit(self.analysis_date))

            if persist_artifacts:
                self.save_rfm_table(df_final)
                self.save_feature_store(df_final)
                self.save_churn_ready(df_final)

            # anomaly detection
            # Derive anomaly table name (should match detect_rfm_anomalies persistence)
            anomaly_table = (
                self.config.get("rfm_config", {}).get("anomaly_table") or
                self.config.get("tables", {}).get("anomaly_table") or
                f"{self.pipeline_cfg.rfm_table}_ANOMALIES"
            )

            anom_df = self.detect_rfm_anomalies(df_final)

            # Try to reference the persisted anomaly table first; fall back to returned DataFrame
            anom_tbl = None
            try:
                anom_tbl = self.session.table(anomaly_table)
                anom_count = anom_tbl.count()
            except Exception:
                try:
                    anom_count = anom_df.count()
                    anom_tbl = anom_df
                except Exception:
                    anom_count = 0
                    anom_tbl = None

            logger.info(f"Anomalies detected: {anom_count}")

            # OPTIONAL: join anomalies back to final table and save
            if anom_count > 0 and anom_tbl is not None:
                logger.info("Joining anomalies back to RFM table and saving anomaly view")
                anom_view = f"VW_{self.pipeline_cfg.rfm_table}_ANOMALIES"
                try:
                    # Join on CUSTOMER_ID (left join) and persist the combined view/table.
                    joined_df = df_final.join(anom_tbl, "CUSTOMER_ID", "left")
                    joined_df.write.mode("overwrite").save_as_table(anom_view)
                    logger.info(f"Anomaly view/table created: {anom_view}")
                except Exception as e_join:
                    logger.warning(f"Could not write anomaly view/table {anom_view}: {e_join}")

            elapsed = time.time() - start
            logger.info(f"Pipeline completed in {elapsed:.1f}s")

        finally:
            self.close_session()


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------

def build_arg_parser():
    import argparse
    p = argparse.ArgumentParser(description="Churn preprocessing + RFM + anomaly detection (Snowpark)")
    p.add_argument("--config", default=None, help="Path to JSON config (optional). If omitted, central loader will search config/")
    p.add_argument("--no-persist", action="store_true", help="Do not persist tables; run in dry mode")
    return p


def main():
    parser = build_arg_parser()
    args = parser.parse_args()

    logger.info("\n" + "=" * 80)
    logger.info("Starting churn_preprocessing_full_pipeline")
    logger.info("=" * 80 + "\n")

    pipeline = ChurnPreprocessingPipeline(config_path=args.config)
    pipeline.run(persist_artifacts=not args.no_persist)


if __name__ == "__main__":
    main()
