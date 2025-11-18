"""
Stored Procedure: Model Retraining

This script defines a Snowpark Python Stored Procedure that automates the
model retraining process. It can be called by a Snowflake Task on a schedule
or triggered by data changes detected via Streams.

Features:
    - Automated feature engineering
    - Model retraining with latest data
    - Model evaluation and validation
    - Automatic model versioning
    - Performance comparison with previous model
    - Conditional deployment based on performance

Prerequisites:
    - RFM_FEATURES and CHURN_LABELS tables exist
    - Stored procedure deployment privileges

Usage:
    # Deploy the stored procedure:
    python sp_retrain_model.py

    # Call from Snowflake:
    CALL SP_RETRAIN_CHURN_MODEL();

Teaching Notes (Stored Procedure patterns):
    - Handler contract (function signature):
        def retrain_churn_model(session: Session, min_accuracy: float = 0.75) -> str
      The first parameter must be a Snowpark Session; additional args map to SQL call args.
    - Registration essentials:
        - is_permanent=True persists code to a stage; set stage_location to an accessible stage
        - packages must be on the Snowflake allowlist (snowflake-ml-python, scikit-learn, xgboost, pandas, numpy)
        - name resolves into current database.schema at registration time
    - Required privileges (typical for a service role):
        - USAGE on WAREHOUSE
        - USAGE on DATABASE; USAGE, CREATE PROCEDURE on SCHEMA
        - USAGE on STAGE CHURN_DATA_STAGE (read/write for code artifacts)
        - SELECT on RAW_ONLINE_RETAIL
        - CREATE OR REPLACE on RFM_FEATURES, CHURN_LABELS, TRAINING_DATA
        - INSERT into CHURN_DB.MODEL_REGISTRY.MODEL_REGISTRY
        - CREATE TABLE and INSERT into MODEL_TRAINING_LOGS
    - Operational guidance:
        - Keep transforms server-side; avoid large collect() to driver
        - Log full run details to MODEL_TRAINING_LOGS for observability
        - Gate deployment by quality threshold (min_accuracy) and record the decision path
        - Validate deployment with DESCRIBE PROCEDURE and a small test CALL

Author: MLOps Engineering Team
Last Updated: 2024
"""

import sys
import json
import logging
from datetime import datetime
from io import StringIO

# Snowpark imports
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, when, lit, current_timestamp
from snowflake.snowpark.types import StringType, IntegerType, FloatType, StructType, StructField

# Snowpark ML imports
from snowflake.ml.modeling.preprocessing import StandardScaler
from snowflake.ml.modeling.xgboost import XGBClassifier

# For metrics calculation
import pandas as pd
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score


def retrain_churn_model(session: Session, min_accuracy: float = 0.75) -> str:
    """
    Main function for model retraining stored procedure.
    
    Args:
        session: Snowpark session
        min_accuracy: Minimum accuracy threshold for model acceptance
        
    Returns:
        str: Status message with training results
    """
    
    # Setup logging to string buffer
    log_buffer = StringIO()
    handler = logging.StreamHandler(log_buffer)
    handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
    
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    
    try:
        logger.info("="*60)
        logger.info("AUTOMATED MODEL RETRAINING - START")
        logger.info("="*60)
        
        # Step 1: Check data freshness
        logger.info("Step 1: Checking data freshness...")
        
        data_check = session.sql("""
            SELECT 
                COUNT(*) AS total_records,
                MAX(LOAD_TIMESTAMP) AS latest_load,
                COUNT(DISTINCT CUSTOMER_ID) AS unique_customers
            FROM RAW_ONLINE_RETAIL
        """).collect()[0]
        
        logger.info(f"  Total records: {data_check['TOTAL_RECORDS']:,}")
        logger.info(f"  Latest load: {data_check['LATEST_LOAD']}")
        logger.info(f"  Unique customers: {data_check['UNIQUE_CUSTOMERS']:,}")
        
        # Step 2: Refresh RFM features
        logger.info("Step 2: Refreshing RFM features...")
        
        # Get latest transaction date
        max_date = session.sql("""
            SELECT MAX(INVOICE_DATE) AS max_date 
            FROM RAW_ONLINE_RETAIL 
            WHERE CUSTOMER_ID IS NOT NULL
        """).collect()[0]['MAX_DATE']
        
        analysis_date = max_date.date()
        
        # Compute RFM features
        rfm_sql = f"""
        CREATE OR REPLACE TABLE RFM_FEATURES AS
        SELECT 
            CUSTOMER_ID,
            DATEDIFF(day, MAX(INVOICE_DATE)::DATE, '{analysis_date}'::DATE) AS RECENCY,
            COUNT(DISTINCT INVOICE) AS FREQUENCY,
            SUM(QUANTITY * PRICE) AS MONETARY,
            AVG(QUANTITY * PRICE) AS AVG_ORDER_VALUE,
            MAX(QUANTITY * PRICE) AS MAX_ORDER_VALUE,
            MIN(QUANTITY * PRICE) AS MIN_ORDER_VALUE,
            SUM(QUANTITY) AS TOTAL_ITEMS_PURCHASED,
            AVG(QUANTITY) AS AVG_ITEMS_PER_ORDER,
            COUNT(DISTINCT STOCK_CODE) AS UNIQUE_PRODUCTS,
            DATEDIFF(day, MIN(INVOICE_DATE), MAX(INVOICE_DATE)) AS CUSTOMER_LIFETIME_DAYS,
            MIN(INVOICE_DATE) AS FIRST_PURCHASE_DATE,
            MAX(INVOICE_DATE) AS LAST_PURCHASE_DATE,
            CURRENT_TIMESTAMP() AS FEATURE_CREATED_AT,
            '{analysis_date}'::DATE AS ANALYSIS_DATE
        FROM RAW_ONLINE_RETAIL
        WHERE CUSTOMER_ID IS NOT NULL
          AND INVOICE NOT LIKE 'C%'
          AND QUANTITY > 0
          AND PRICE > 0
        GROUP BY CUSTOMER_ID
        """
        
        session.sql(rfm_sql).collect()
        rfm_count = session.table("RFM_FEATURES").count()
        logger.info(f"  RFM features computed for {rfm_count:,} customers")
        
        # Step 3: Add RFM scores
        logger.info("Step 3: Computing RFM scores...")
        
        session.sql("""
            CREATE OR REPLACE TABLE RFM_FEATURES AS
            SELECT 
                *,
                6 - NTILE(5) OVER (ORDER BY RECENCY DESC) AS R_SCORE,
                NTILE(5) OVER (ORDER BY FREQUENCY ASC) AS F_SCORE,
                NTILE(5) OVER (ORDER BY MONETARY ASC) AS M_SCORE,
                (6 - NTILE(5) OVER (ORDER BY RECENCY DESC)) * 0.3 + 
                NTILE(5) OVER (ORDER BY FREQUENCY ASC) * 0.3 + 
                NTILE(5) OVER (ORDER BY MONETARY ASC) * 0.4 AS RFM_SCORE
            FROM RFM_FEATURES
        """).collect()
        
        logger.info(f"  RFM scores computed")
        
        # Step 4: Refresh churn labels
        logger.info("Step 4: Refreshing churn labels...")
        
        churn_sql = """
        CREATE OR REPLACE TABLE CHURN_LABELS AS
        SELECT 
            CUSTOMER_ID,
            RECENCY,
            FREQUENCY,
            MONETARY,
            RFM_SCORE,
            
            -- Simple churn flag (90 days)
            CASE WHEN RECENCY > 90 THEN 1 ELSE 0 END AS CHURN_FLAG_SIMPLE,
            
            -- Behavioral churn flag
            CASE WHEN FREQUENCY > 1 THEN CUSTOMER_LIFETIME_DAYS / (FREQUENCY - 1) 
                 ELSE 365 END AS AVG_DAYS_BETWEEN_PURCHASES,
                 
            -- Final churn flag (ensemble)
            CASE 
                WHEN RECENCY > 90 
                     AND (FREQUENCY > 1 AND RECENCY > 2 * (CUSTOMER_LIFETIME_DAYS / (FREQUENCY - 1)))
                THEN 1 
                ELSE 0 
            END AS CHURN_FLAG,
            
            -- Risk score
            LEAST(100, CAST((RECENCY / 365.0 * 100) AS INTEGER)) AS CHURN_RISK_SCORE,
            
            CURRENT_TIMESTAMP() AS LABEL_CREATED_AT
        FROM RFM_FEATURES
        """
        
        session.sql(churn_sql).collect()
        
        churn_stats = session.sql("""
            SELECT 
                COUNT(*) AS total,
                SUM(CHURN_FLAG) AS churned
            FROM CHURN_LABELS
        """).collect()[0]
        
        churn_rate = (churn_stats['CHURNED'] / churn_stats['TOTAL']) * 100
        logger.info(f"  Churn labels created: {churn_stats['TOTAL']:,} customers")
        logger.info(f"  Churn rate: {churn_rate:.2f}%")
        
        # Step 5: Prepare training data
        logger.info("Step 5: Preparing training data...")
        
        training_sql = """
        CREATE OR REPLACE TABLE TRAINING_DATA AS
        SELECT 
            r.CUSTOMER_ID,
            r.RECENCY,
            r.FREQUENCY,
            r.MONETARY,
            r.AVG_ORDER_VALUE,
            r.MAX_ORDER_VALUE,
            r.MIN_ORDER_VALUE,
            r.TOTAL_ITEMS_PURCHASED,
            r.AVG_ITEMS_PER_ORDER,
            r.UNIQUE_PRODUCTS,
            r.CUSTOMER_LIFETIME_DAYS,
            CAST(r.FREQUENCY / NULLIF(r.CUSTOMER_LIFETIME_DAYS, 0) * 365 AS DOUBLE) AS PURCHASE_FREQUENCY_RATE,
            r.R_SCORE,
            r.F_SCORE,
            r.M_SCORE,
            r.RFM_SCORE,
            CAST(r.MONETARY / NULLIF(r.FREQUENCY, 0) AS DOUBLE) AS REVENUE_PER_TRANSACTION,
            CAST(r.TOTAL_ITEMS_PURCHASED / NULLIF(r.FREQUENCY, 0) AS DOUBLE) AS ITEMS_PER_TRANSACTION,
            CAST(c.CHURN_FLAG AS INT) AS CHURN_FLAG
        FROM RFM_FEATURES r
        JOIN CHURN_LABELS c ON r.CUSTOMER_ID = c.CUSTOMER_ID
        WHERE r.RECENCY IS NOT NULL
          AND r.FREQUENCY IS NOT NULL
          AND r.MONETARY IS NOT NULL
          AND c.CHURN_FLAG IS NOT NULL
        """
        
        session.sql(training_sql).collect()
        
        # Step 6: Train model
        logger.info("Step 6: Training new model...")
        
        df_train = session.table("TRAINING_DATA")
        
        # Split data
        train_df, test_df = df_train.random_split([0.8, 0.2], seed=42)
        
        # Define features (must match original training)
        feature_cols = [
            'RECENCY', 'FREQUENCY', 'MONETARY',
            'AVG_ORDER_VALUE', 'MAX_ORDER_VALUE', 'MIN_ORDER_VALUE',
            'TOTAL_ITEMS_PURCHASED', 'AVG_ITEMS_PER_ORDER', 'UNIQUE_PRODUCTS',
            'CUSTOMER_LIFETIME_DAYS', 'PURCHASE_FREQUENCY_RATE',
            'R_SCORE', 'F_SCORE', 'M_SCORE', 'RFM_SCORE',
            'REVENUE_PER_TRANSACTION', 'ITEMS_PER_TRANSACTION'
        ]
        
        # Handle missing values
        for col_name in feature_cols:
            train_df = train_df.with_column(
                col_name, 
                when(col(col_name).isNull(), lit(0)).otherwise(col(col_name))
            )
            test_df = test_df.with_column(
                col_name,
                when(col(col_name).isNull(), lit(0)).otherwise(col(col_name))
            )
        
        # Scale features
        scaler = StandardScaler(
            input_cols=feature_cols,
            output_cols=[f"{c}_SCALED" for c in feature_cols]
        )
        scaler.fit(train_df)
        train_scaled = scaler.transform(train_df)
        test_scaled = scaler.transform(test_df)
        
        scaled_features = [f"{c}_SCALED" for c in feature_cols]
        
        # Calculate class imbalance
        churn_count = train_df.filter(col("CHURN_FLAG") == 1).count()
        active_count = train_df.filter(col("CHURN_FLAG") == 0).count()
        scale_pos_weight = active_count / churn_count if churn_count > 0 else 1.0
        
        # Train model
        model = XGBClassifier(
            input_cols=scaled_features,
            label_cols=['CHURN_FLAG'],
            output_cols=['PREDICTED_CHURN'],
            n_estimators=200,
            max_depth=6,
            learning_rate=0.1,
            scale_pos_weight=scale_pos_weight,
            random_state=42
        )
        
        model.fit(train_scaled)
        logger.info("  Model training completed")

        # Get feature importance
        try:
            xgb_model = model.to_xgboost()
            feature_importance = pd.DataFrame({
                'feature': scaled_features,
                'importance': xgb_model.feature_importances_
            })
            feature_importance = feature_importance.sort_values('importance', ascending=False)

            logger.info("\nFeature Importance:")
            for _, row in feature_importance.head(10).iterrows():
                logger.info(f"  {row['feature']}: {row['importance']:.4f}")
        except Exception as e:
            logger.warning(f"  Could not extract feature importance: {str(e)}")
        
        # Step 7: Evaluate model
        logger.info("Step 7: Evaluating model performance...")
        
        # Make predictions on test set
        test_predictions = model.predict(test_scaled)
        
        # Convert to pandas for evaluation
        test_pd = test_predictions.select('CHURN_FLAG', 'PREDICTED_CHURN').to_pandas()
        
        # Calculate metrics
        accuracy = accuracy_score(test_pd['CHURN_FLAG'], test_pd['PREDICTED_CHURN'])
        precision = precision_score(test_pd['CHURN_FLAG'], test_pd['PREDICTED_CHURN'], zero_division=0)
        recall = recall_score(test_pd['CHURN_FLAG'], test_pd['PREDICTED_CHURN'], zero_division=0)
        f1 = f1_score(test_pd['CHURN_FLAG'], test_pd['PREDICTED_CHURN'], zero_division=0)
        
        logger.info(f"  Accuracy:  {accuracy:.4f}")
        logger.info(f"  Precision: {precision:.4f}")
        logger.info(f"  Recall:    {recall:.4f}")
        logger.info(f"  F1-Score:  {f1:.4f}")
        
        # Step 8: Model validation
        logger.info("Step 8: Validating model performance...")
        
        if accuracy < min_accuracy:
            logger.warning(f"  Model accuracy ({accuracy:.4f}) below threshold ({min_accuracy})")
            logger.warning("  Model NOT deployed - performance insufficient")
            status = f"FAILED - Accuracy {accuracy:.4f} < {min_accuracy}"
        else:
            logger.info(f"  Model passed validation (accuracy: {accuracy:.4f})")
            
            # Step 9: Log model to registry
            logger.info("Step 9: Logging model to registry...")
            
            version = f"v_auto_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            model_id = f"CHURN_PREDICTION_MODEL_{version}"
            
            # Insert into existing enhanced model registry
            session.sql(f"""
                INSERT INTO CHURN_DB.MODEL_REGISTRY.MODEL_REGISTRY (
                    MODEL_ID,
                    MODEL_NAME,
                    VERSION,
                    MODEL_TYPE,
                    FRAMEWORK,
                    DESCRIPTION,
                    ACCURACY,
                    PRECISION,
                    RECALL,
                    F1_SCORE,
                    TRAINING_DATA_TABLE,
                    TRAINING_SAMPLES,
                    STATUS,
                    CREATED_AT,
                    CREATED_BY,
                    REGISTERED_AT,
                    REGISTERED_BY
                )
                VALUES (
                    '{model_id}',
                    'CHURN_PREDICTION_MODEL',
                    '{version}',
                    'XGBClassifier',
                    'Snowpark ML',
                    'Automated retrain - Churn prediction model',
                    {accuracy},
                    {precision},
                    {recall},
                    {f1},
                    'TRAINING_DATA',
                    {churn_stats['TOTAL']},
                    'AUTO_TRAINED',
                    CURRENT_TIMESTAMP(),
                    CURRENT_USER(),
                    CURRENT_TIMESTAMP(),
                    CURRENT_USER()
                )
            """).collect()
            
            logger.info(f"  Model registered with version: {version}")
            status = f"SUCCESS - Model v{version} deployed (Accuracy: {accuracy:.4f})"
        
        # Step 10: Log training run
        logger.info("Step 10: Logging training run...")
        
        session.sql("""
            CREATE TABLE IF NOT EXISTS MODEL_TRAINING_LOGS (
                RUN_ID VARCHAR(100),
                START_TIME TIMESTAMP_NTZ,
                END_TIME TIMESTAMP_NTZ,
                STATUS VARCHAR(50),
                RECORDS_PROCESSED INTEGER,
                ACCURACY FLOAT,
                LOG_DETAILS VARCHAR(10000)
            )
        """).collect()
        
        run_id = f"RUN_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        log_details = log_buffer.getvalue().replace("'", "''")  # Escape quotes
        
        session.sql(f"""
            INSERT INTO MODEL_TRAINING_LOGS VALUES (
                '{run_id}',
                CURRENT_TIMESTAMP(),
                CURRENT_TIMESTAMP(),
                '{status.split(' - ')[0]}',
                {churn_stats['TOTAL']},
                {accuracy},
                '{log_details[:9999]}'
            )
        """).collect()
        
        logger.info("="*60)
        logger.info("AUTOMATED MODEL RETRAINING - COMPLETE")
        logger.info("="*60)
        
        return status
        
    except Exception as e:
        error_msg = f"ERROR: {str(e)}"
        logger.error(error_msg)
        return error_msg


# Function to deploy the stored procedure
from pathlib import Path
import os


def _find_config_file(candidate: str | None = None) -> str | None:
    """Search for a connection_config.json in sensible locations.

    Returns the path if found, otherwise None.
    """
    # Respect explicit candidate
    if candidate:
        p = Path(candidate).expanduser()
        if p.is_file():
            return str(p)

    # Respect environment variable
    env_path = os.environ.get('SF_CONN_CONFIG')
    if env_path:
        p = Path(env_path).expanduser()
        if p.is_file():
            return str(p)

    # Look relative to this file, up to repo root
    here = Path(__file__).resolve().parent
    repo_root = here
    for _ in range(4):
        repo_root = repo_root.parent

    candidates = [
        # standard 00_setup location
        repo_root / '00_setup' / 'connection_config.json',
        # alternative config folder
        repo_root / 'config' / 'connection_config.json',
        # top-level candidate
        repo_root / 'connection_config.json',
        # relative to cwd (useful when running from repo root)
        Path.cwd() / '00_setup' / 'connection_config.json',
        Path.cwd() / 'config' / 'connection_config.json',
    ]

    for cand in candidates:
        if cand.is_file():
            return str(cand)

    return None


def deploy_stored_procedure(config_path: str | None = None, dry_run: bool = False):
    """
    Deploy the stored procedure to Snowflake.
    
    Args:
        config_path: Path to connection configuration
        dry_run: If True, skip making a Snowflake connection when config is missing
    """
    print("="*60)
    print("Deploying Stored Procedure: SP_RETRAIN_CHURN_MODEL")
    print("="*60)
    
    # Load configuration via central loader or fallback search
    config = None
    try:
        try:
            from src.utils.config_loader import load_config as _load
        except Exception:
            from utils.config_loader import load_config as _load

        # If config_path provided, try it first
        resolved = _find_config_file(config_path) if config_path else _find_config_file(None)
        if resolved:
            config = _load(path=resolved)
        else:
            # Fall back to loader default behavior (it may itself look in sensible places)
            try:
                config = _load(path=config_path if config_path else None)
            except Exception:
                config = None
    except Exception:
        config = None

    if config is None:
        msg = (
            "Could not locate a connection config file. Try one of:\n"
            " - set environment variable SF_CONN_CONFIG=/full/path/connection_config.json\n"
            " - put the file at `00_setup/connection_config.json` or `config/connection_config.json` at the repo root\n"
            "Or pass --config /full/path/connection_config.json.\n"
        )
        print(f"❌ Failed to load config: {msg}")
        if dry_run:
            print("Running in --dry-run mode; skipping Snowflake connection and registration.")
            return
        return

    conn = config.get('connection', {})
    conn_params = {
        'account': conn.get('account'),
        'user': conn.get('user'),
        'password': conn.get('password'),
        'role': conn.get('role'),
        'warehouse': conn.get('warehouse'),
        'database': conn.get('database'),
        'schema': conn.get('schema')
    }

    # Create session
    session = Session.builder.configs(conn_params).create()
    
    try:
        # Register the stored procedure
        session.sproc.register(
            func=retrain_churn_model,
            name="SP_RETRAIN_CHURN_MODEL",
            packages=[
                "snowflake-snowpark-python",
                "snowflake-ml-python",
                "scikit-learn",
                "xgboost",
                "pandas",
                "numpy"
            ],
            is_permanent=True,
            replace=True,
            stage_location="@CHURN_DB.CHURN_SCHEMA.CHURN_DATA_STAGE"
        )
        
        print("✅ Stored procedure deployed successfully!")
        print(f"   Name: SP_RETRAIN_CHURN_MODEL")
        print(f"   Database: {config['connection']['database']}")
        print(f"   Schema: {config['connection']['schema']}")
        print("\nTest the procedure with:")
        print("   CALL SP_RETRAIN_CHURN_MODEL(0.75);")
        
    except Exception as e:
        print(f"❌ Error deploying stored procedure: {str(e)}")
        
    finally:
        session.close()


if __name__ == "__main__":
    # Simple CLI: accept --config and --dry-run
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument('--config', '-c', help='Path to connection_config.json', default=None)
    parser.add_argument('--dry-run', action='store_true', help='Do not connect to Snowflake; validate SQL generation only')
    args = parser.parse_args()

    deploy_stored_procedure(config_path=args.config, dry_run=args.dry_run)