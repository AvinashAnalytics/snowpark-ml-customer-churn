"""
Churn Label Creation Script (PRODUCTION VERSION)

This script creates the target variable (churn flag) for the predictive model
using multiple methodologies and data-driven thresholds.

FIXES APPLIED:
    ✅ Data-driven threshold calculation (auto-detect from data distribution)
    ✅ Configurable churn parameters from config file
    ✅ Comprehensive error handling for all methods
    ✅ Prerequisite validation (RFM table existence check)
    ✅ Safe column selection with validation
    ✅ Efficient risk score calculation (no intermediate columns)
    ✅ Performance metrics and execution timing
    ✅ Enhanced logging with validation checkpoints

Churn Definition:
    A customer is considered churned if they haven't made a purchase in a period
    that exceeds their expected purchase interval by a significant margin.

Multiple churn definitions:
    - Simple: No purchase in last N days (data-driven threshold)
    - Behavioral: No purchase beyond 2x their average purchase interval
    - RFM-based: High recency score combined with historical activity
    - Ensemble: Majority voting (2+ methods agree)

Prerequisites:
    - RFM features computed (RFM_FEATURES table exists)
    - Raw transaction data available
    - Enhanced connection_config.json

Usage:
    python create_churn_flag.py

Author: MLOps Engineering Team | Enhanced by Code Review
Last Updated: 2025-01-11
Version: 2.0 (Production Ready)
"""

import sys
import json
import logging
from pathlib import Path
from datetime import datetime
import time

from snowflake.snowpark import Session
from snowflake.snowpark.functions import (
    col, count, count_distinct, when, lit, avg, max as max_, min as min_,
    datediff, current_timestamp, round as round_, concat, stddev,
    percentile_approx, coalesce
)
from snowflake.snowpark.types import IntegerType, StringType, BooleanType
from snowflake.snowpark.exceptions import SnowparkSQLException
import argparse

# Configure UTF-8 logging for Windows
LOG_FILE = Path('../logs/churn_label_log.txt')
LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, mode='a', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

sys.stdout.reconfigure(encoding='utf-8')
logger = logging.getLogger(__name__)


class ChurnLabelCreator:
    """
    A class to create churn labels using various methodologies with production-grade error handling.
    
    Version: 2.0 (Production Ready)
    """
    
    def __init__(self, config_path='../00_setup/connection_config.json'):
        """
        Initialize the churn label creator.
        
        Args:
            config_path (str): Path to Snowflake connection configuration
        """
        # Allow callers to pass None; fall back to repo default path
        if config_path is None:
            self.config_path = Path('../00_setup/connection_config.json')
        else:
            self.config_path = Path(config_path)
        self.session = None
        self.rfm_table = None
        self.churn_table = None
        self.churn_config = None
        self.calculated_thresholds = {}
        # Dry-run flag (can be set by caller)
        self.no_persist = False
        # Holder for last DataFrame when running dry-run
        self._last_df = None
        
    def load_config(self):
        """
        Load Snowflake connection configuration with validation.
        
        Returns:
            dict: Connection parameters
            
        Raises:
            FileNotFoundError: If config file doesn't exist
            KeyError: If required keys are missing
        """
        logger.info("Loading configuration via central loader")
        try:
            try:
                from src.utils.config_loader import load_config
            except Exception:
                from utils.config_loader import load_config

            cfg = load_config(path=str(self.config_path) if self.config_path.exists() else None)

            conn = cfg.get('connection', {})
            conn_params = {
                'account': conn.get('account'),
                'user': conn.get('user'),
                'password': conn.get('password'),
                'role': conn.get('role'),
                'warehouse': conn.get('warehouse'),
                'database': conn.get('database'),
                'schema': conn.get('schema')
            }

            tables_cfg = cfg.get('tables', {})
            self.rfm_table = (
                tables_cfg.get('rfm_features_table')
                or tables_cfg.get('data_tables', {}).get('rfm_features_table')
                or tables_cfg.get('_legacy_flat_mapping', {}).get('rfm_features_table')
            )
            self.churn_table = (
                tables_cfg.get('churn_labels_table')
                or tables_cfg.get('data_tables', {}).get('churn_labels_table')
                or tables_cfg.get('_legacy_flat_mapping', {}).get('churn_labels_table')
            )
            if not self.rfm_table or not self.churn_table:
                missing = []
                if not self.rfm_table:
                    missing.append('rfm_features_table')
                if not self.churn_table:
                    missing.append('churn_labels_table')
                raise KeyError(", ".join(missing))

            # ✅ FIXED: Load churn configuration with smart defaults
            self.churn_config = cfg.get('churn_config', {})

            # Set defaults if not specified
            if 'simple_threshold_days' not in self.churn_config:
                self.churn_config['simple_threshold_days'] = None  # Auto-calculate
            if 'behavioral_multiplier' not in self.churn_config:
                self.churn_config['behavioral_multiplier'] = 2.0
            if 'single_purchase_default_days' not in self.churn_config:
                self.churn_config['single_purchase_default_days'] = None  # Auto-calculate
            if 'auto_calculate_thresholds' not in self.churn_config:
                self.churn_config['auto_calculate_thresholds'] = True

            logger.info("✅ Configuration loaded successfully")

            return conn_params
        except Exception as e:
            logger.error(f"❌ Failed to load configuration: {str(e)}")
            raise
    
    def create_session(self, conn_params):
        """
        Create a Snowpark session with error handling.
        
        Args:
            conn_params (dict): Connection parameters
        """
        logger.info("Creating Snowpark session...")
        
        try:
            self.session = Session.builder.configs(conn_params).create()
            
            result = self.session.sql("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").collect()
            logger.info(f"✅ Connected to Snowflake")
            logger.info(f"   Database: {result[0][0]}")
            logger.info(f"   Schema: {result[0][1]}")
            
        except Exception as e:
            logger.error(f"❌ Failed to create Snowpark session: {str(e)}")
            raise
    
    def validate_prerequisites(self):
        """
        Validate that required tables exist and have data.
        
        Raises:
            ValueError: If prerequisites are not met
        """
        logger.info("Validating prerequisites...")
        
        try:
            # Normalize table identifier: support qualified names like DB.SCHEMA.TABLE
            rfm_table_name = str(self.rfm_table)
            simple_table_name = rfm_table_name.split('.')[-1].upper()

            # Check if RFM table exists in the current schema (use simple name)
            tbl_exists_row = self.session.sql(f"""
                SELECT COUNT(*) AS CNT
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA = CURRENT_SCHEMA()
                  AND TABLE_NAME = '{simple_table_name}'
            """).collect()

            table_check = int(tbl_exists_row[0][0]) if tbl_exists_row and len(tbl_exists_row) > 0 else 0

            if table_check == 0:
                raise ValueError(
                    f"Table {self.rfm_table} does not exist in the current schema. "
                    f"Run compute_rfm_snowpark.py first or confirm the configured table name."
                )
            
            # Check if table has data
            # Use fully-qualified table identifier when possible
            df_rfm_table = self.session.table(self.rfm_table)
            row_count = df_rfm_table.count()
            if row_count == 0:
                raise ValueError(f"Table {self.rfm_table} exists but is empty.")
            
            # Validate required columns exist
            required_cols = ['CUSTOMER_ID', 'RECENCY', 'FREQUENCY', 'MONETARY', 
                           'R_SCORE', 'CUSTOMER_SEGMENT', 'CUSTOMER_LIFETIME_DAYS']
            df_rfm = df_rfm_table
            available_cols = df_rfm.columns
            
            missing_cols = set(required_cols) - set(available_cols)
            if missing_cols:
                raise ValueError(f"Missing required columns in {self.rfm_table}: {missing_cols}")
            
            logger.info(f"   Found {self.rfm_table} with {row_count:,} records")
            logger.info(f"   All required columns present")
            logger.info("✅ Prerequisites validated")
            
        except Exception as e:
            logger.error(f"❌ Prerequisite validation failed: {str(e)}")
            raise
    
    def calculate_data_driven_thresholds(self, df_rfm):
        """
        ✅ FIXED: Calculate thresholds based on actual data distribution.
        
        Args:
            df_rfm: DataFrame with RFM features
            
        Returns:
            dict: Calculated thresholds
        """
        logger.info("Calculating data-driven thresholds...")
        
        try:
            # Get percentiles and statistics for recency
            recency_stats = df_rfm.agg([
                avg(col("RECENCY")).alias("AVG_RECENCY"),
                stddev(col("RECENCY")).alias("STD_RECENCY"),
                percentile_approx(col("RECENCY"), 0.75).alias("P75_RECENCY"),
                percentile_approx(col("RECENCY"), 0.90).alias("P90_RECENCY"),
                max_(col("RECENCY")).alias("MAX_RECENCY")
            ]).collect()[0]

            # helper to safely extract floats from aggregation row
            def _safe_float(row, key, default=0.0):
                try:
                    v = row.get(key) if hasattr(row, 'get') else row[key]
                    return float(v) if v is not None else default
                except Exception:
                    return default

            # Calculate simple threshold (75th percentile or avg + 1 stddev)
            threshold_option1 = _safe_float(recency_stats, 'P75_RECENCY', 0.0)
            threshold_option2 = _safe_float(recency_stats, 'AVG_RECENCY', 0.0) + _safe_float(recency_stats, 'STD_RECENCY', 0.0)
            simple_threshold = max(threshold_option1, threshold_option2)
            
            # Get average purchase interval for single-purchase default
            interval_stats = df_rfm.filter(col("FREQUENCY") > 1).agg(
                avg(
                    (col("CUSTOMER_LIFETIME_DAYS") / (col("FREQUENCY") - 1))
                ).alias("AVG_INTERVAL")
            ).collect()[0]

            avg_interval = _safe_float(interval_stats, 'AVG_INTERVAL', None)
            if avg_interval is None or avg_interval == 0:
                # fallback: use simple threshold or a conservative default
                avg_interval = _safe_float(recency_stats, 'AVG_RECENCY', 180.0)

            # Use multiplier as configured
            single_purchase_default = float(avg_interval) * float(self.churn_config.get('behavioral_multiplier', 2.0))
            
            # Get max values for risk score normalization
            max_stats = df_rfm.agg([
                max_(col("RECENCY")).alias("MAX_RECENCY"),
                max_(col("FREQUENCY")).alias("MAX_FREQUENCY")
            ]).collect()[0]

            self.calculated_thresholds = {
                'simple_threshold_days': int(round(simple_threshold)),
                'single_purchase_default_days': int(round(single_purchase_default)),
                'avg_recency': _safe_float(recency_stats, 'AVG_RECENCY', 0.0),
                'std_recency': _safe_float(recency_stats, 'STD_RECENCY', 0.0),
                'p75_recency': _safe_float(recency_stats, 'P75_RECENCY', 0.0),
                'p90_recency': _safe_float(recency_stats, 'P90_RECENCY', 0.0),
                'max_recency': _safe_float(max_stats, 'MAX_RECENCY', 0.0),
                'max_frequency': _safe_float(max_stats, 'MAX_FREQUENCY', 0.0),
                'avg_purchase_interval': float(avg_interval)
            }
            
            logger.info(f"   Simple threshold (75th %ile): {self.calculated_thresholds['simple_threshold_days']} days")
            logger.info(f"   Single-purchase default: {self.calculated_thresholds['single_purchase_default_days']} days")
            logger.info(f"   Max recency: {self.calculated_thresholds['max_recency']} days")
            logger.info(f"   Max frequency: {self.calculated_thresholds['max_frequency']} purchases")
            
            # Update config with calculated values if auto-calculate enabled
            if self.churn_config.get('auto_calculate_thresholds', True):
                if self.churn_config.get('simple_threshold_days') is None:
                    self.churn_config['simple_threshold_days'] = self.calculated_thresholds['simple_threshold_days']
                    logger.info(f"   Using calculated simple threshold: {self.churn_config['simple_threshold_days']} days")
                
                if self.churn_config.get('single_purchase_default_days') is None:
                    self.churn_config['single_purchase_default_days'] = self.calculated_thresholds['single_purchase_default_days']
                    logger.info(f"   Using calculated single-purchase default: {self.churn_config['single_purchase_default_days']} days")
            
            logger.info("✅ Data-driven thresholds calculated")
            
            return self.calculated_thresholds
            
        except Exception as e:
            logger.error(f"❌ Failed to calculate thresholds: {str(e)}")
            raise
    
    def create_simple_churn_flag(self, df_rfm, threshold_days=None):
        """
        Create a simple churn flag based on recency threshold.
        
        Args:
            df_rfm: DataFrame with RFM features
            threshold_days (int): Days of inactivity to consider churned
            
        Returns:
            DataFrame: With CHURN_FLAG_SIMPLE column
        """
        if threshold_days is None:
            threshold_days = self.churn_config.get('simple_threshold_days', 90)
        
        logger.info(f"Creating simple churn flag (threshold: {threshold_days} days)...")
        
        try:
            df_with_simple = df_rfm.with_column(
                "CHURN_FLAG_SIMPLE",
                when(col("RECENCY") > threshold_days, lit(1)).otherwise(lit(0))
            )
            
            # ✅ FIX: Single aggregation instead of two separate counts
            stats = df_with_simple.agg([
                count(col("CUSTOMER_ID")).alias("TOTAL"),
                count(when(col("CHURN_FLAG_SIMPLE") == 1, col("CUSTOMER_ID"))).alias("CHURNED")
            ]).collect()[0]

            churn_count = stats['CHURNED']
            total_count = stats['TOTAL']
            churn_rate = (churn_count / total_count) * 100 if total_count > 0 else 0.0
            
            logger.info(f"   Churned customers: {churn_count:,} ({churn_rate:.2f}%)")
            logger.info("✅ Simple churn flag created")
            
            return df_with_simple
            
        except Exception as e:
            logger.error(f"❌ Failed to create simple churn flag: {str(e)}")
            raise
    
    def create_behavioral_churn_flag(self, df_rfm):
        """
        ✅ FIXED: Create behavioral churn flag with data-driven defaults.
        
        Args:
            df_rfm: DataFrame with RFM features
            
        Returns:
            DataFrame: With CHURN_FLAG_BEHAVIORAL column
        """
        logger.info("Creating behavioral churn flag...")
        
        try:
            # ✅ FIXED: Use calculated default instead of hardcoded 365
            default_days = self.churn_config.get(
                'single_purchase_default_days',
                self.calculated_thresholds.get('single_purchase_default_days', 180)
            )
            
            multiplier = self.churn_config.get('behavioral_multiplier', 2.0)
            # ✅ FIX: Validate multiplier
            try:
                multiplier = float(multiplier)
            except Exception:
                logger.warning(f"Invalid behavioral_multiplier={multiplier}; using default=2.0")
                multiplier = 2.0
            if multiplier <= 0 or multiplier > 10:
                logger.warning(f"Invalid behavioral_multiplier={multiplier}; using default=2.0")
                multiplier = 2.0
            logger.info(f"   Using behavioral multiplier: {multiplier}")
            
            # Calculate average days between purchases
            df_with_interval = df_rfm.with_column(
                "AVG_DAYS_BETWEEN_PURCHASES",
                when(
                    col("FREQUENCY") > 1,
                    round_((col("CUSTOMER_LIFETIME_DAYS") / (col("FREQUENCY") - 1)), 2)
                ).otherwise(lit(default_days))
            )
            
            # Calculate expected next purchase window
            df_with_interval = df_with_interval.with_column(
                "EXPECTED_PURCHASE_WINDOW",
                round_(col("AVG_DAYS_BETWEEN_PURCHASES") * multiplier, 2)
            )
            
            # Create behavioral churn flag
            df_with_behavioral = df_with_interval.with_column(
                "CHURN_FLAG_BEHAVIORAL",
                when(
                    col("RECENCY") > col("EXPECTED_PURCHASE_WINDOW"),
                    lit(1)
                ).otherwise(lit(0))
            )
            
            # Count churned customers
            # ✅ FIX: Single aggregation instead of two separate counts
            stats = df_with_behavioral.agg([
                count(col("CUSTOMER_ID")).alias("TOTAL"),
                count(when(col("CHURN_FLAG_BEHAVIORAL") == 1, col("CUSTOMER_ID"))).alias("CHURNED")
            ]).collect()[0]

            churn_count = stats['CHURNED']
            total_count = stats['TOTAL']
            churn_rate = (churn_count / total_count) * 100 if total_count > 0 else 0.0
            
            logger.info(f"   Churned customers: {churn_count:,} ({churn_rate:.2f}%)")
            logger.info("✅ Behavioral churn flag created")
            
            return df_with_behavioral
            
        except Exception as e:
            logger.error(f"❌ Failed to create behavioral churn flag: {str(e)}")
            raise
    
    def create_rfm_based_churn_flag(self, df_rfm):
        """
        Create an RFM-based churn flag using segment analysis.
        
        Args:
            df_rfm: DataFrame with RFM features and segments
            
        Returns:
            DataFrame: With CHURN_FLAG_RFM column
        """
        logger.info("Creating RFM-based churn flag...")
        
        try:
            df_with_rfm_flag = df_rfm.with_column(
                "CHURN_FLAG_RFM",
                when(
                    col("CUSTOMER_SEGMENT").isin(["At Risk", "Can't Lose Them", "Lost Customers"]),
                    lit(1)
                ).when(
                    (col("R_SCORE") <= 2) & (col("FREQUENCY") > 1),
                    lit(1)
                ).otherwise(lit(0))
            )
            
            # Count churned customers
            # ✅ FIX: Single aggregation instead of two separate counts
            stats = df_with_rfm_flag.agg([
                count(col("CUSTOMER_ID")).alias("TOTAL"),
                count(when(col("CHURN_FLAG_RFM") == 1, col("CUSTOMER_ID"))).alias("CHURNED")
            ]).collect()[0]

            churn_count = stats['CHURNED']
            total_count = stats['TOTAL']
            churn_rate = (churn_count / total_count) * 100 if total_count > 0 else 0.0
            
            logger.info(f"   Churned customers: {churn_count:,} ({churn_rate:.2f}%)")
            logger.info("✅ RFM-based churn flag created")
            
            return df_with_rfm_flag
            
        except Exception as e:
            logger.error(f"❌ Failed to create RFM-based churn flag: {str(e)}")
            raise
    
    def create_ensemble_churn_flag(self, df_all_flags):
        """
        Create an ensemble churn flag combining multiple methodologies.
        
        Args:
            df_all_flags: DataFrame with all churn flags
            
        Returns:
            DataFrame: With CHURN_FLAG (final ensemble label)
        """
        logger.info("Creating ensemble churn flag (majority voting)...")
        
        try:
            voting_threshold = self.churn_config.get('ensemble_voting_threshold', 2)
            # ✅ FIX: Validate threshold (must be between 1 and 3)
            try:
                voting_threshold = int(voting_threshold)
            except Exception:
                logger.warning(f"Invalid ensemble_voting_threshold={voting_threshold}; using default=2")
                voting_threshold = 2
            if not (1 <= voting_threshold <= 3):
                logger.warning(f"Invalid ensemble_voting_threshold={voting_threshold}; using default=2")
                voting_threshold = 2
            
            # Sum all flags
            # coalesce flags to avoid NULL propagation
            df_with_ensemble = df_all_flags.with_column(
                "CHURN_FLAG_SUM",
                coalesce(col("CHURN_FLAG_SIMPLE"), lit(0)) + 
                coalesce(col("CHURN_FLAG_BEHAVIORAL"), lit(0)) + 
                coalesce(col("CHURN_FLAG_RFM"), lit(0))
            )
            
            # Majority voting
            df_with_ensemble = df_with_ensemble.with_column(
                "CHURN_FLAG",
                when(col("CHURN_FLAG_SUM") >= voting_threshold, lit(1)).otherwise(lit(0))
            )
            
            # Add confidence score
            df_with_ensemble = df_with_ensemble.with_column(
                "CHURN_CONFIDENCE",
                round_(col("CHURN_FLAG_SUM") / 3.0, 2)
            )
            
            # ✅ FIX: Single aggregation instead of two separate counts
            stats = df_with_ensemble.agg([
                count(col("CUSTOMER_ID")).alias("TOTAL"),
                count(when(col("CHURN_FLAG") == 1, col("CUSTOMER_ID"))).alias("CHURNED")
            ]).collect()[0]

            churn_count = stats['CHURNED']
            total_count = stats['TOTAL']
            churn_rate = (churn_count / total_count) * 100 if total_count > 0 else 0.0
            
            logger.info(f"   Churned customers: {churn_count:,} ({churn_rate:.2f}%)")
            logger.info(f"   Voting threshold: {voting_threshold} out of 3 methods")
            logger.info("✅ Ensemble churn flag created")
            
            return df_with_ensemble
            
        except Exception as e:
            logger.error(f"❌ Failed to create ensemble churn flag: {str(e)}")
            raise
    
    def add_churn_risk_score(self, df_churn):
        """
        ✅ FIXED: Add continuous churn risk score with efficient calculation.
        
        Args:
            df_churn: DataFrame with churn flags
            
        Returns:
            DataFrame: With CHURN_RISK_SCORE column
        """
        logger.info("Computing churn risk score...")
        
        try:
            # Get normalization parameters
            max_r = self.calculated_thresholds.get('max_recency', 365)
            max_f = self.calculated_thresholds.get('max_frequency', 50)
            
            # Get weights from config
            risk_weights = self.churn_config.get('risk_score_weights', {
                'recency': 0.4,
                'frequency': 0.3,
                'r_score': 0.3
            })
            # ✅ FIX: Validate and normalize weights
            try:
                if not isinstance(risk_weights, dict):
                    raise ValueError("risk_score_weights must be a dict")
                required_keys = {'recency', 'frequency', 'r_score'}
                if not required_keys.issubset(set(risk_weights.keys())):
                    logger.warning("Missing keys in risk_score_weights; using defaults")
                    risk_weights = {'recency': 0.4, 'frequency': 0.3, 'r_score': 0.3}
                # Normalize
                weight_sum = sum(float(v) for v in risk_weights.values())
                if not (0.99 <= weight_sum <= 1.01):
                    logger.warning(f"Risk weights sum to {weight_sum:.3f}; normalizing to 1.0")
                    risk_weights = {k: float(v) / weight_sum for k, v in risk_weights.items()}
            except Exception as e:
                logger.warning(f"Invalid risk_score_weights config; using defaults: {e}")
                risk_weights = {'recency': 0.4, 'frequency': 0.3, 'r_score': 0.3}
            logger.info(f"   Using risk weights: R={risk_weights['recency']:.2f}, F={risk_weights['frequency']:.2f}, S={risk_weights['r_score']:.2f}")
            
            # ✅ FIXED: Efficient calculation without intermediate columns
            # Handle NULLs defensively: treat missing RECENCY/FREQUENCY as high risk
            recency_component = when(
                col("RECENCY").isNull(), lit(100)
            ).when(
                col("RECENCY") >= max_r, lit(100)
            ).otherwise((col("RECENCY") / max_r * 100))

            frequency_component = when(
                col("FREQUENCY").isNull(), lit(100)
            ).when(
                col("FREQUENCY") >= max_f, lit(0)
            ).otherwise(((max_f - col("FREQUENCY")) / max_f * 100))

            r_score_component = ((5 - coalesce(col("R_SCORE"), lit(1))) / 4.0 * 100)
            
            # Combine and cap in one step
            df_with_risk = df_churn.with_column(
                "CHURN_RISK_SCORE",
                when(
                    (recency_component * risk_weights['recency'] + 
                     frequency_component * risk_weights['frequency'] + 
                     r_score_component * risk_weights['r_score']) > 100,
                    lit(100)
                ).otherwise(
                    round_(
                        recency_component * risk_weights['recency'] + 
                        frequency_component * risk_weights['frequency'] + 
                        r_score_component * risk_weights['r_score'],
                        2
                    )
                ).cast(IntegerType())
            )
            # ✅ FIX: Validate risk score range and NULLs
            validation = df_with_risk.agg([
                count(when(col("CHURN_RISK_SCORE").isNull(), lit(1))).alias("NULL_COUNT"),
                count(when(col("CHURN_RISK_SCORE") < 0, lit(1))).alias("NEGATIVE_COUNT"),
                count(when(col("CHURN_RISK_SCORE") > 100, lit(1))).alias("OVER_100_COUNT")
            ]).collect()[0]
            if validation['NULL_COUNT'] > 0 or validation['NEGATIVE_COUNT'] > 0 or validation['OVER_100_COUNT'] > 0:
                logger.warning(f"⚠️ Risk score validation: {validation['NULL_COUNT']} NULLs, {validation['NEGATIVE_COUNT']} negative, {validation['OVER_100_COUNT']} >100")
            
            logger.info("✅ Churn risk score computed")
            
            return df_with_risk
            
        except Exception as e:
            logger.error(f"❌ Failed to compute churn risk score: {str(e)}")
            raise
    
    def add_metadata(self, df_final):
        """Add metadata columns with error handling."""
        logger.info("Adding metadata...")
        
        try:
            df_with_metadata = df_final.with_column(
                "LABEL_CREATED_AT",
                current_timestamp()
            )
            # store last dataframe for dry-run inspection
            try:
                self._last_df = df_with_metadata
            except Exception:
                self._last_df = None
            
            logger.info("✅ Metadata added")
            
            return df_with_metadata
            
        except Exception as e:
            logger.error(f"❌ Failed to add metadata: {str(e)}")
            raise
    
    def save_churn_labels(self, df_final):
        """
        ✅ FIXED: Save churn labels with safe column selection.
        
        Args:
            df_final: Final dataframe with churn labels
        """
        logger.info(f"Saving churn labels to table: {self.churn_table}")
        
        try:
            # Define required columns
            required_cols = [
                "CUSTOMER_ID", "RECENCY", "FREQUENCY", "MONETARY",
                "RFM_SCORE", "CUSTOMER_SEGMENT",
                "CHURN_FLAG_SIMPLE", "CHURN_FLAG_BEHAVIORAL", "CHURN_FLAG_RFM",
                "CHURN_FLAG_SUM", "CHURN_FLAG", "CHURN_CONFIDENCE",
                "CHURN_RISK_SCORE", "LABEL_CREATED_AT"
            ]
            
            # Optional columns
            optional_cols = [
                "AVG_DAYS_BETWEEN_PURCHASES",
                "EXPECTED_PURCHASE_WINDOW",
                "R_SCORE", "F_SCORE", "M_SCORE"
            ]
            
            # ✅ FIXED: Safe column selection
            available_cols = df_final.columns
            
            # Validate required columns
            missing_required = set(required_cols) - set(available_cols)
            if missing_required:
                raise ValueError(f"Missing required columns: {missing_required}")
            
            # Select columns that exist
            cols_to_select = [col for col in required_cols if col in available_cols]
            cols_to_select.extend([col for col in optional_cols if col in available_cols])
            
            logger.info(f"   Selecting {len(cols_to_select)} columns for save")
            
            df_to_save = df_final.select(*cols_to_select)

            # Dry-run: skip persistence but keep df for inspection
            if getattr(self, 'no_persist', False):
                logger.info("Dry-run enabled: skipping write to Snowflake and view creation")
                try:
                    self._last_df = df_to_save
                    row_count = df_to_save.count()
                    logger.info(f"   Dry-run: would save {row_count:,} customer records to {self.churn_table}")
                except Exception:
                    logger.info("   Dry-run: could not compute row count (non-fatal)")
                return

            # Save to Snowflake table
            df_to_save.write.mode("overwrite").save_as_table(self.churn_table)

            row_count = self.session.table(self.churn_table).count()
            logger.info(f"   Saved {row_count:,} customer records")

            # Create sanitized view name (avoid dots from qualified table names)
            simple_table = str(self.churn_table).split('.')[-1]
            view_name = f"VW_{simple_table}"

            # Create or replace view in the current schema
            try:
                self.session.sql(f"""
                    CREATE OR REPLACE VIEW {view_name} AS
                    SELECT * FROM {self.churn_table}
                    ORDER BY CHURN_RISK_SCORE DESC
                """).collect()
                logger.info(f"   Created view: {view_name}")
            except Exception:
                # Non-fatal: if view creation fails, log and continue
                logger.warning(f"⚠️ Could not create view {view_name}; continuing without view creation")

            logger.info("✅ Churn labels saved successfully")
            
        except Exception as e:
            logger.error(f"❌ Failed to save churn labels: {str(e)}")
            raise
    
    def generate_churn_statistics(self, df_churn=None):
        """Generate and display churn label statistics with error handling.

        Args:
            df_churn: Optional Snowpark DataFrame to use for statistics (avoids re-reading table)
        """
        logger.info("Generating churn statistics...")
        
        try:
            # Prefer caller-provided DataFrame to avoid re-reading the table
            if df_churn is None:
                # If running dry-run and we have an in-memory DF, use it to avoid reading persisted table
                if getattr(self, 'no_persist', False) and getattr(self, '_last_df', None) is not None:
                    df_churn = self._last_df
                else:
                    df_churn = self.session.table(self.churn_table)
            
            # Overall statistics
            stats = df_churn.agg([
                count(col("CUSTOMER_ID")).alias("TOTAL"),
                count(when(col("CHURN_FLAG") == 1, col("CUSTOMER_ID"))).alias("CHURNED"),
                avg(col("CHURN_RISK_SCORE")).alias("AVG_RISK_SCORE")
            ]).collect()[0]
            
            churn_rate = (stats['CHURNED'] / stats['TOTAL']) * 100 if stats['TOTAL'] > 0 else 0
            
            logger.info("\n" + "="*60)
            logger.info("CHURN LABEL STATISTICS")
            logger.info("="*60)
            logger.info(f"Total Customers:        {stats['TOTAL']:,}")
            logger.info(f"Churned Customers:      {stats['CHURNED']:,}")
            logger.info(f"Active Customers:       {stats['TOTAL'] - stats['CHURNED']:,}")
            logger.info(f"Overall Churn Rate:     {churn_rate:.2f}%")
            logger.info(f"Avg Churn Risk Score:   {stats['AVG_RISK_SCORE']:.2f}")
            logger.info("="*60)
            
            # Churn by segment
            segment_churn = df_churn.group_by("CUSTOMER_SEGMENT").agg([
                count(col("CUSTOMER_ID")).alias("TOTAL"),
                count(when(col("CHURN_FLAG") == 1, col("CUSTOMER_ID"))).alias("CHURNED")
            ]).collect()
            
            logger.info("\nCHURN RATE BY CUSTOMER SEGMENT")
            logger.info("-"*60)
            for row in segment_churn:
                seg_churn_rate = (row['CHURNED'] / row['TOTAL']) * 100 if row['TOTAL'] > 0 else 0
                logger.info(f"{row['CUSTOMER_SEGMENT']:20s} {row['CHURNED']:6,}/{row['TOTAL']:6,} "
                           f"({seg_churn_rate:5.2f}%)")
            
            # Flag agreement analysis
            flag_agreement = df_churn.group_by("CHURN_FLAG_SUM").agg(
                count(col("CUSTOMER_ID")).alias("COUNT")
            ).order_by("CHURN_FLAG_SUM").collect()
            
            logger.info("\nCHURN FLAG AGREEMENT")
            logger.info("-"*60)
            agreement_labels = {
                0: "All methods disagree (Active)",
                1: "1 method agrees",
                2: "2 methods agree (Churned)",
                3: "All methods agree (Churned)"
            }
            for row in flag_agreement:
                label = agreement_labels.get(row['CHURN_FLAG_SUM'], "Unknown")
                logger.info(f"{label:40s} {row['COUNT']:6,}")
            
            logger.info("="*60 + "\n")
            
        except Exception as e:
            logger.error(f"❌ Failed to generate statistics: {str(e)}")
            # Don't raise - statistics are informational
    
    def close_session(self):
        """Close the Snowpark session safely."""
        if self.session:
            try:
                self.session.close()
                logger.info("Session closed")
            except Exception as e:
                logger.warning(f"⚠️ Error closing session: {str(e)}")


def main():
    """
    Main execution function with comprehensive error handling.
    
    Returns:
        int: Exit code (0 = success, 1 = failure)
    """
    logger.info("\n" + "="*60)
    logger.info("Churn Label Creation v2.0")
    logger.info("="*60 + "\n")
    
    creator = None
    start_time = time.time()
    
    try:
        # Parse CLI args
        parser = argparse.ArgumentParser(description="Create churn labels (dry-run supported)")
        parser.add_argument("--config", default=None, help="Path to connection config (optional)")
        parser.add_argument("--no-persist", action="store_true", help="Dry-run: do not write tables or views")
        args = parser.parse_args()

        # Initialize creator (allow config override)
        creator = ChurnLabelCreator(config_path=args.config if args.config else None)
        creator.no_persist = bool(args.no_persist)
        if creator.no_persist:
            logger.info("Dry-run mode enabled: no permanent writes will be performed")
        
        # Step 1: Load configuration and create session
        conn_params = creator.load_config()
        creator.create_session(conn_params)
        
        # Step 2: Validate prerequisites
        creator.validate_prerequisites()
        
        # Step 3: Load RFM features
        logger.info(f"Loading RFM features from: {creator.rfm_table}")
        df_rfm = creator.session.table(creator.rfm_table)
        
        # Step 4: Calculate data-driven thresholds
        creator.calculate_data_driven_thresholds(df_rfm)
        
        # Step 5: Create simple churn flag
        df_simple = creator.create_simple_churn_flag(df_rfm)
        
        # Step 6: Create behavioral churn flag
        df_behavioral = creator.create_behavioral_churn_flag(df_simple)
        
        # Step 7: Create RFM-based churn flag
        df_rfm_flag = creator.create_rfm_based_churn_flag(df_behavioral)
        
        # Step 8: Create ensemble churn flag
        df_ensemble = creator.create_ensemble_churn_flag(df_rfm_flag)
        
        # Step 9: Add churn risk score
        df_with_risk = creator.add_churn_risk_score(df_ensemble)
        
        # Step 10: Add metadata
        df_final = creator.add_metadata(df_with_risk)
        
        # Step 11: Save to Snowflake
        creator.save_churn_labels(df_final)
        
        # Step 12: Generate statistics (pass in-memory DF to avoid re-read)
        creator.generate_churn_statistics(df_final)
        
        # Calculate execution time
        execution_time = time.time() - start_time
        
        logger.info("="*60)
        logger.info("Churn Label Creation Complete!")
        logger.info("="*60)
        logger.info(f"⏱️  Execution time: {execution_time:.2f} seconds")
        logger.info("\nNext Steps:")
        logger.info("1. Review the CHURN_LABELS table in Snowflake")
        logger.info("2. Run validate_features.sql to verify label distribution")
        logger.info("3. Proceed to 03_ml_model/ for model training")
        logger.info("="*60 + "\n")
        
        return 0
        
    except KeyboardInterrupt:
        logger.warning("\n⚠️ Process interrupted by user")
        return 1
        
    except Exception as e:
        logger.error(f"\n❌ Fatal error: {str(e)}", exc_info=True)
        logger.error("="*60)
        logger.error("Churn Label Creation FAILED")
        logger.error("="*60)
        return 1
        
    finally:
        if creator:
            creator.close_session()


if __name__ == "__main__":
    sys.exit(main())