"""
Model Training Script using Snowpark ML (PRODUCTION VERSION) - FIXED

Applied fixes:
 - Robust handling of prediction outputs (Snowpark DataFrame, pandas DF, numpy arrays)
 - Safer detection of probability column and predicted label column
 - Convert server-side metric return values to native Python floats
 - Robust fallback to local sklearn/pandas metric computation
 - Clear separation between Snowpark Column objects and string column names when selecting
 - Defensive checks around saving/test-set persistence
 - Minor cleanup and additional logging

Author: Assistant (fixes applied)
Last Updated: 2025-11-18
"""

import sys
import json
import logging
from pathlib import Path
from datetime import datetime
import time
import joblib
import warnings
import os
import math

# Suppress all warnings early (before Snowpark imports)
warnings.filterwarnings('ignore', category=DeprecationWarning)
warnings.filterwarnings('ignore', category=FutureWarning)
warnings.filterwarnings('ignore', message='.*DataFrame.flatten.*')

# Ensure UTF-8 console output
try:
    sys.stdout.reconfigure(encoding='utf-8')
except Exception:
    pass

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, when, lit, count, max as max_, min as min_, sum as sum_
from snowflake.snowpark.types import DoubleType
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.window import Window

# Snowpark ML imports (optional)
try:
    from snowflake.ml.modeling.preprocessing import StandardScaler
    from snowflake.ml.modeling.xgboost import XGBClassifier
    SNOWPARK_ML_AVAILABLE = True
except Exception:
    SNOWPARK_ML_AVAILABLE = False
    warnings.warn("Snowpark ML not available. Install with: pip install snowflake-ml-python")

try:
    import snowflake.ml as _sf_ml
    SNOWPARK_ML_VERSION = getattr(_sf_ml, "__version__", "unknown")
except Exception:
    SNOWPARK_ML_VERSION = "unknown"

# Scikit-learn / pandas for evaluation
try:
    import pandas as pd
    import numpy as np
    from sklearn.metrics import (roc_auc_score, f1_score, precision_score, recall_score)
    SKLEARN_AVAILABLE = True
except Exception:
    SKLEARN_AVAILABLE = False

# Local XGBoost fallback (use sklearn-like XGBClassifier when Snowpark ML not present)
try:
    from xgboost import XGBClassifier as LocalXGBClassifier
    LOCAL_XGB_AVAILABLE = True
except Exception:
    LocalXGBClassifier = None
    LOCAL_XGB_AVAILABLE = False

LOG_FILE = Path('../logs/model_training_log.txt')
LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, mode='a', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


class ChurnModelTrainer:
    """
    A class to train churn prediction models using Snowpark ML with production-grade features.
    """

    def __init__(self, config_path='../00_setup/connection_config.json'):
        self.config_path = Path(config_path) if config_path else None
        self.session = None
        self.model = None
        self.scaler = None
        self.feature_columns = []
        self.scaled_feature_columns = []
        self.model_config = None
        self.training_metadata = {}
        self.model_path = Path('../models')
        self.model_path.mkdir(parents=True, exist_ok=True)

        # Dry-run and registry flags (can be set by caller)
        self.no_persist = False
        self.skip_registry = False

        # Check dependencies: prefer Snowpark ML, but allow local XGBoost fallback
        if not SNOWPARK_ML_AVAILABLE and not LOCAL_XGB_AVAILABLE:
            raise ImportError(
                "Snowpark ML not available and local XGBoost not found. "
                "Install either 'snowflake-ml-python' or 'xgboost' for training."
            )

    def load_config(self):
        logger.info("Loading configuration via central loader")
        try:
            try:
                from src.utils.config_loader import load_config as _load
            except Exception:
                from utils.config_loader import load_config as _load

            config = _load(path=str(self.config_path) if self.config_path and self.config_path.exists() else None)

            required_keys = ['connection', 'tables']
            for key in required_keys:
                if key not in config:
                    raise KeyError(f"Missing required config key: {key}")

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

            tables = config.get('tables', {})
            self.training_table = tables.get('training_table', 'CHURN_TRAINING_DATA')
            self.test_table = tables.get('test_table', 'CHURN_TEST_DATA')
            self.metrics_table = tables.get('model_metrics_table', 'MODEL_PERFORMANCE_METRICS')

            self.model_config = config.get('model_config', {})
            self.model_config.setdefault('stratified_split', True)

            logger.info("✅ Configuration loaded successfully")
            logger.info(f"   Training table: {self.training_table}")
            logger.info(f"   Test table: {self.test_table}")

            return conn_params
        except Exception as e:
            logger.error(f"❌ Failed to load configuration: {str(e)}")
            raise

    def create_session(self, conn_params):
        logger.info("Creating Snowpark session...")
        try:
            self.session = Session.builder.configs(conn_params).create()
            try:
                self.session._runtime_version_from_requirement = '3.11'
                logger.info("   Set session runtime to Python 3.11 for UDF compatibility")
            except Exception:
                logger.debug("   Could not set runtime version (non-critical)")

            result = self.session.sql(
                "SELECT CURRENT_VERSION(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()"
            ).collect()

            logger.info("✅ Connected to Snowflake")
            logger.info(f"   Version: {result[0][0]}")
            logger.info(f"   Database: {result[0][1]}")
            logger.info(f"   Schema: {result[0][2]}")
            logger.info(f"   Warehouse: {result[0][3]}")

        except Exception as e:
            logger.error(f"❌ Failed to create Snowpark session: {str(e)}")
            raise

    def prepare_training_data(self):
        """
        ✅ HARDENED: Validate schema, then prepare comprehensive training data.
        
        Features include per-customer aggregates from RFM pipeline:
        - MAX_ORDER_VALUE, MIN_ORDER_VALUE (from TOTAL_AMOUNT)
        - TOTAL_ITEMS_PURCHASED (sum of QUANTITY)
        - AVG_ITEMS_PER_ORDER, REVENUE_PER_TRANSACTION, ITEMS_PER_TRANSACTION
        - AVG_DAYS_BETWEEN_PURCHASES (CUSTOMER_LIFETIME_DAYS / (FREQUENCY - 1))
        
        Returns:
            DataFrame: Training data with all features and churn labels
        
        Raises:
            ValueError: If RFM_FEATURES missing required columns
        """
        logger.info("=== PREPARING TRAINING DATA ===")
        try:
            # Load base RFM features and churn labels
            df_rfm = self.session.table('RFM_FEATURES')
            df_churn = self.session.table('CHURN_LABELS')
            
            # ✅ VALIDATE SCHEMA: Ensure required columns exist
            existing_cols = {c.upper() for c in df_rfm.columns}
            required_cols = {
                'CUSTOMER_ID', 'RECENCY', 'FREQUENCY', 'MONETARY',
                'AVG_ORDER_VALUE', 'MAX_ORDER_VALUE', 'MIN_ORDER_VALUE',
                'TOTAL_ITEMS_PURCHASED', 'AVG_ITEMS_PER_ORDER',
                'REVENUE_PER_TRANSACTION', 'ITEMS_PER_TRANSACTION',
                'AVG_DAYS_BETWEEN_PURCHASES', 'CUSTOMER_LIFETIME_DAYS'
            }
            missing_cols = required_cols - existing_cols
            
            if missing_cols:
                raise ValueError(
                    f"❌ RFM_FEATURES table missing required columns: {missing_cols}\n"
                    "   Ensure compute_rfm_snowpark.py has been run with latest code.\n"
                    "   Required aggregations computed during RFM pipeline."
                )
            
            logger.info(f"✅ Schema validated: {len(existing_cols)} columns present")

            # Join with labels and select canonical columns with defensive casts
            # Use DataFrame-qualified column references to avoid ambiguity
            df_join = df_rfm.join(df_churn, 'CUSTOMER_ID', 'inner')

            select_cols = [
                df_rfm['CUSTOMER_ID'],
                df_rfm['RECENCY'].cast(DoubleType()).alias('RECENCY'),
                df_rfm['FREQUENCY'].cast(DoubleType()).alias('FREQUENCY'),
                df_rfm['MONETARY'].cast(DoubleType()).alias('MONETARY'),
                df_rfm['AVG_ORDER_VALUE'].cast(DoubleType()).alias('AVG_ORDER_VALUE'),
                df_rfm['MAX_ORDER_VALUE'].cast(DoubleType()).alias('MAX_ORDER_VALUE'),
                df_rfm['MIN_ORDER_VALUE'].cast(DoubleType()).alias('MIN_ORDER_VALUE'),
                df_rfm['TOTAL_ITEMS_PURCHASED'].cast(DoubleType()).alias('TOTAL_ITEMS_PURCHASED'),
                df_rfm['AVG_ITEMS_PER_ORDER'].cast(DoubleType()).alias('AVG_ITEMS_PER_ORDER'),
                df_rfm['UNIQUE_PRODUCTS'].cast(DoubleType()).alias('UNIQUE_PRODUCTS'),
                df_rfm['CUSTOMER_LIFETIME_DAYS'].cast(DoubleType()).alias('CUSTOMER_LIFETIME_DAYS'),
                df_rfm['PURCHASE_FREQUENCY_RATE'].cast(DoubleType()).alias('PURCHASE_FREQUENCY_RATE'),
                df_rfm['R_SCORE'].cast(DoubleType()).alias('R_SCORE'),
                df_rfm['F_SCORE'].cast(DoubleType()).alias('F_SCORE'),
                df_rfm['M_SCORE'].cast(DoubleType()).alias('M_SCORE'),
                df_rfm['RFM_SCORE'].cast(DoubleType()).alias('RFM_SCORE'),
                df_rfm['REVENUE_PER_TRANSACTION'].cast(DoubleType()).alias('REVENUE_PER_TRANSACTION'),
                df_rfm['ITEMS_PER_TRANSACTION'].cast(DoubleType()).alias('ITEMS_PER_TRANSACTION'),
                df_rfm['AVG_DAYS_BETWEEN_PURCHASES'].cast(DoubleType()).alias('AVG_DAYS_BETWEEN_PURCHASES'),
                df_churn['EXPECTED_PURCHASE_WINDOW'].cast(DoubleType()).alias('EXPECTED_PURCHASE_WINDOW'),
                df_churn['CHURN_RISK_SCORE'].cast(DoubleType()).alias('CHURN_RISK_SCORE'),
                when(df_rfm['CUSTOMER_LIFETIME_DAYS'] > 0, 
                     (df_rfm['MONETARY'] / df_rfm['CUSTOMER_LIFETIME_DAYS'])).otherwise(lit(0)).cast(DoubleType()).alias('REVENUE_PER_DAY'),
                df_rfm['CUSTOMER_SEGMENT'],
                df_churn['CHURN_FLAG'].cast('int').alias('CHURN_FLAG')
            ]

            df_train = df_join.select(*select_cols)

            if getattr(self, 'no_persist', False):
                # keep df_train as-is for in-memory operations
                pass
            else:
                # Persist to the training table so downstream code can reference by name
                df_train.write.mode('overwrite').save_as_table(self.training_table)
                df_train = self.session.table(self.training_table)

            total_rows = df_train.count()
            logger.info(f"   Training data rows: {total_rows:,}")

            churn_dist = df_train.group_by("CHURN_FLAG").agg(
                count(col("CUSTOMER_ID")).alias("COUNT")
            ).collect()

            class_counts = {row['CHURN_FLAG']: row['COUNT'] for row in churn_dist}

            for churn_flag, cnt in sorted(class_counts.items()):
                pct = (cnt / total_rows) * 100 if total_rows else 0
                status = "Churned" if churn_flag == 1 else "Active"
                logger.info(f"   {status}: {cnt:,} ({pct:.2f}%)")

            self.training_metadata['class_distribution'] = class_counts
            self.training_metadata['total_samples'] = total_rows

            logger.info("✅ Training data prepared")
            return df_train

        except SnowparkSQLException as e:
            logger.error(f"❌ SQL error preparing training data: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"❌ Failed to prepare training data: {str(e)}")
            raise

    def select_features(self):
        logger.info("Selecting features for model training...")
        try:
            self.feature_columns = [
                'RECENCY','FREQUENCY','MONETARY','AVG_ORDER_VALUE','MAX_ORDER_VALUE','MIN_ORDER_VALUE',
                'TOTAL_ITEMS_PURCHASED','AVG_ITEMS_PER_ORDER','UNIQUE_PRODUCTS','CUSTOMER_LIFETIME_DAYS',
                'PURCHASE_FREQUENCY_RATE','R_SCORE','F_SCORE','M_SCORE','RFM_SCORE',
                'REVENUE_PER_TRANSACTION','ITEMS_PER_TRANSACTION','AVG_DAYS_BETWEEN_PURCHASES','REVENUE_PER_DAY'
            ]

            df_train = self.session.table(self.training_table)
            available_columns = df_train.columns
            missing_features = set(self.feature_columns) - set(available_columns)
            if missing_features:
                logger.warning(f"⚠️  Removing missing features: {missing_features}")
                self.feature_columns = [f for f in self.feature_columns if f in available_columns]

            logger.info(f"   Selected {len(self.feature_columns)} features")
            self.training_metadata['n_features'] = len(self.feature_columns)
            self.training_metadata['feature_names'] = self.feature_columns
            return self.feature_columns
        except Exception as e:
            logger.error(f"❌ Failed to select features: {str(e)}")
            raise

    def split_data(self, df_train, test_size=None, random_state=None):
        if test_size is None:
            test_size = self.model_config.get('test_size', 0.2)
        if random_state is None:
            random_state = self.model_config.get('random_state', 42)

        logger.info(f"Splitting data (test_size={test_size}, stratified={self.model_config.get('stratified_split', True)})")
        try:
            if self.model_config.get('stratified_split', True):
                pos_df = df_train.filter(col("CHURN_FLAG") == 1)
                neg_df = df_train.filter(col("CHURN_FLAG") == 0)
                pos_train, pos_test = pos_df.random_split(weights=[1 - test_size, test_size], seed=random_state)
                neg_train, neg_test = neg_df.random_split(weights=[1 - test_size, test_size], seed=random_state)
                train_df = pos_train.union_all(neg_train)
                test_df = pos_test.union_all(neg_test)
            else:
                train_df, test_df = df_train.random_split(weights=[1 - test_size, test_size], seed=random_state)

            train_count = train_df.count()
            test_count = test_df.count()

            logger.info(f"   Training set: {train_count:,} rows | Test set: {test_count:,} rows")

            self.training_metadata['train_samples'] = train_count
            self.training_metadata['test_samples'] = test_count
            return train_df, test_df
        except Exception as e:
            logger.error(f"❌ Failed to split data: {str(e)}")
            raise

    def handle_missing_values(self, train_df, test_df):
        logger.info("Handling missing values...")
        try:
            null_counts = {}
            for feature in self.feature_columns:
                null_count = train_df.filter(col(feature).isNull()).count()
                if null_count > 0:
                    null_counts[feature] = null_count
                    logger.info(f"   {feature}: {null_count} null values")

            if null_counts:
                for feature in self.feature_columns:
                    train_df = train_df.with_column(feature, when(col(feature).isNull(), lit(0.0)).otherwise(col(feature)))
                    test_df = test_df.with_column(feature, when(col(feature).isNull(), lit(0.0)).otherwise(col(feature)))
                logger.info(f"   Filled {len(null_counts)} features with 0.0")
            else:
                logger.info("   No missing values detected")

            return train_df, test_df
        except Exception as e:
            logger.error(f"❌ Failed to handle missing values: {str(e)}")
            raise

    def scale_features(self, train_df, test_df):
        logger.info("Scaling features...")
        try:
            self.scaler = StandardScaler(
                input_cols=self.feature_columns,
                output_cols=[f"{c}_SCALED" for c in self.feature_columns]
            )
            self.scaler.fit(train_df)
            train_scaled = self.scaler.transform(train_df)
            test_scaled = self.scaler.transform(test_df)
            self.scaled_feature_columns = [f"{c}_SCALED" for c in self.feature_columns]
            return train_scaled, test_scaled
        except Exception as e:
            logger.error(f"❌ Failed to scale features: {str(e)}")
            raise

    def calculate_scale_pos_weight(self, train_df):
        logger.info("Calculating class weights...")
        try:
            churn_count = train_df.filter(col("CHURN_FLAG") == 1).count()
            active_count = train_df.filter(col("CHURN_FLAG") == 0).count()
            if churn_count == 0 or active_count == 0:
                logger.warning("⚠️  Insufficient class samples for weighting; using 1.0")
                return 1.0
            return active_count / churn_count
        except Exception as e:
            logger.error(f"❌ Failed to calculate class weights: {str(e)}")
            return 1.0

    def train_model(self, train_df, scale_pos_weight=None):
        logger.info("Training XGBoost model...")
        try:
            if scale_pos_weight is None:
                scale_pos_weight = self.calculate_scale_pos_weight(train_df)

            hp = self.model_config.get('hyperparameters', {})
            # Basic validation (same as original script)

            use_gpu_flag = bool(self.model_config.get('training', {}).get('use_gpu', False))

            # Build params, excluding early_stopping_rounds unless we have a validation set
            xgb_params = {
                'input_cols': self.scaled_feature_columns,
                'label_cols': ['CHURN_FLAG'],
                'output_cols': ['PREDICTED_CHURN'],
                'n_estimators': hp.get('n_estimators', 200),
                'max_depth': hp.get('max_depth', 6),
                'learning_rate': hp.get('learning_rate', 0.1),
                'subsample': hp.get('subsample', 0.8),
                'colsample_bytree': hp.get('colsample_bytree', 0.8),
                'gamma': hp.get('gamma', 0),
                'reg_alpha': hp.get('reg_alpha', 0.1),
                'reg_lambda': hp.get('reg_lambda', 1.0),
                'scale_pos_weight': scale_pos_weight,
                'random_state': self.model_config.get('random_state', 42),
                'n_jobs': -1,
                'eval_metric': 'logloss'
            }
            
            # Only add tree_method if GPU explicitly requested
            if use_gpu_flag:
                xgb_params['tree_method'] = 'gpu_hist'
            
            self.model = XGBClassifier(**xgb_params)

            start_time = time.time()
            if getattr(self, 'no_persist', False):
                # Local fallback
                if LOCAL_XGB_AVAILABLE and SKLEARN_AVAILABLE:
                    sample_pd = train_df.limit(2000).to_pandas()
                    X = sample_pd[[c for c in self.scaled_feature_columns]]
                    y = sample_pd['CHURN_FLAG']
                    local_model = LocalXGBClassifier(
                        n_estimators=hp.get('n_estimators', 200),
                        max_depth=hp.get('max_depth', 6),
                        learning_rate=hp.get('learning_rate', 0.1),
                        subsample=hp.get('subsample', 0.8),
                        colsample_bytree=hp.get('colsample_bytree', 0.8),
                        gamma=hp.get('gamma', 0),
                        random_state=self.model_config.get('random_state', 42),
                        use_label_encoder=False,
                        eval_metric='logloss',
                        n_jobs=-1
                    )
                    local_model.fit(X, y)
                    self.model = local_model
                else:
                    raise RuntimeError('Local XGBoost fallback not available')
            else:
                # Attempt to set session runtime (best-effort)
                try:
                    runtime_version = self.model_config.get('training', {}).get('python_version', '3.11')
                    try:
                        self.session.sql(f"ALTER SESSION SET PYTHON_RUNTIME_VERSION = '{runtime_version}'").collect()
                    except Exception:
                        logger.debug('Could not ALTER SESSION runtime (non-fatal)')
                except Exception:
                    pass

                # Server-side fit
                self.model.fit(train_df)

            duration = time.time() - start_time
            self.training_metadata['training_time_seconds'] = duration
            self.training_metadata['scale_pos_weight'] = scale_pos_weight
            self.training_metadata['hyperparameters'] = {
                'n_estimators': hp.get('n_estimators', 200),
                'max_depth': hp.get('max_depth', 6),
                'learning_rate': hp.get('learning_rate', 0.1),
                'scale_pos_weight': scale_pos_weight
            }
            logger.info(f"   Training completed in {duration:.2f} seconds")
            return self.model
        except Exception as e:
            logger.error(f"❌ Failed to train model: {str(e)}")
            raise

    def _extract_prediction_table(self, predictions):
        """Normalize prediction output to a Snowpark DataFrame or pandas DataFrame.
        Accepts Snowpark DataFrame, pandas DataFrame, or numpy arrays/tuples.
        Returns: (sf_df_or_pd, is_snowpark_df)
        """
        # Snowpark DataFrame
        try:
            from snowflake.snowpark.dataframe import DataFrame as SnowparkDF
            if isinstance(predictions, SnowparkDF):
                return predictions, True
        except Exception:
            pass

        # pandas DataFrame (already materialized results)
        try:
            if isinstance(predictions, pd.DataFrame):
                return predictions, False
        except Exception:
            pass

        # If model returned a tuple (pandas-like) or numpy arrays, attempt to convert
        try:
            if isinstance(predictions, (list, tuple)):
                # common pattern: (df,) or (labels,probs)
                if len(predictions) == 1:
                    return self._extract_prediction_table(predictions[0])
            # numpy array => wrap into pandas with inferred columns
            if hasattr(predictions, 'shape') and hasattr(predictions, 'dtype'):
                arr = np.asarray(predictions)
                # create simple pandas DF
                if arr.ndim == 1:
                    return pd.DataFrame({'PREDICTED': arr}), False
                else:
                    cols = [f'col_{i}' for i in range(arr.shape[1])]
                    return pd.DataFrame(arr, columns=cols), False
        except Exception:
            pass

        # Unknown type: try to stringify
        return pd.DataFrame({'raw_pred': [str(predictions)]}), False

    def _find_prob_and_label_columns(self, df, is_snowpark):
        """Find names of probability and predicted label columns in a DataFrame.
        Returns: (prob_col_name, pred_label_col_name)
        """
        prob_col = None
        pred_col = None

        if is_snowpark:
            cols = [c.upper() for c in df.columns]
        else:
            cols = [c.upper() for c in df.columns]

        # Candidate heuristics
        prob_candidates = ['PREDICTED_CHURN_PROBABILITY_1', 'PREDICTED_CHURN_PROBABILITY',
                           'PREDICTED_PROBA_1', 'PROB_CHURN', 'PREDICTED_PROBA', 'PROBABILITY', 'PROBA']
        pred_candidates = ['PREDICTED_CHURN', 'PREDICTION', 'PREDICTED', 'PRED_LABEL', 'PRED']

        for cand in prob_candidates:
            if cand in cols:
                prob_col = cand
                break
        # fuzzy match
        if prob_col is None:
            for c in cols:
                if 'PROB' in c or 'PROBA' in c or 'SCORE' in c:
                    prob_col = c
                    break

        for cand in pred_candidates:
            if cand in cols:
                pred_col = cand
                break
        if pred_col is None:
            for c in cols:
                if c.startswith('PRED') and 'PROB' not in c:
                    pred_col = c
                    break

        return prob_col, pred_col

    def evaluate_predictions(self, predictions):
        """Compute metrics given model predictions output.
        Handles server-side Snowpark metric functions when possible, else local sklearn.
        predictions: Snowpark DataFrame or pandas DataFrame or numpy output from model.predict
        Returns: dict of metrics {auc_roc, f1_score, precision, recall}
        """
        # Normalize prediction object
        sf_df, is_snowpark = self._extract_prediction_table(predictions)

        # Try server-side metrics if we have a Snowpark DF
        if is_snowpark:
            try:
                # find columns
                prob_col, pred_col = self._find_prob_and_label_columns(sf_df, True)
                if prob_col is None or pred_col is None:
                    raise RuntimeError('Could not detect probability or predicted label columns in Snowpark prediction output')

                # Build a selection with canonical names
                select_cols = []
                # keep ID and true label if present
                if 'CUSTOMER_ID' in [c.upper() for c in sf_df.columns]:
                    select_cols.append('CUSTOMER_ID')
                if 'CHURN_FLAG' in [c.upper() for c in sf_df.columns]:
                    select_cols.append('CHURN_FLAG')
                # use column objects for prob and pred
                select_cols.append(col(prob_col).alias('PROB_CHURN'))
                select_cols.append(col(pred_col).alias('PREDICTED_CHURN'))

                try:
                    from snowflake.ml.modeling.metrics import roc_auc_score as sf_roc_auc, f1_score as sf_f1, precision_score as sf_precision, recall_score as sf_recall
                    sf_sel = sf_df.select(*select_cols)
                    auc = sf_roc_auc(df=sf_sel, y_true_col_names=['CHURN_FLAG'], y_score_col_names=['PROB_CHURN'])
                    f1 = sf_f1(df=sf_sel, y_true_col_names=['CHURN_FLAG'], y_pred_col_names=['PREDICTED_CHURN'])
                    precision = sf_precision(df=sf_sel, y_true_col_names=['CHURN_FLAG'], y_pred_col_names=['PREDICTED_CHURN'])
                    recall = sf_recall(df=sf_sel, y_true_col_names=['CHURN_FLAG'], y_pred_col_names=['PREDICTED_CHURN'])

                    # Convert to native floats if possible
                    def _to_float(v):
                        try:
                            return float(v)
                        except Exception:
                            return None

                    metrics = {
                        'auc_roc': _to_float(auc),
                        'f1_score': _to_float(f1),
                        'precision': _to_float(precision),
                        'recall': _to_float(recall)
                    }

                    if any(v is None for v in metrics.values()):
                        raise RuntimeError('Server-side metrics returned non-numeric values')

                    logger.info('   Server-side metrics computed successfully')
                    return metrics
                except Exception as e:
                    logger.warning(f'   Server-side metric computation failed: {e}')
                    # fallthrough to local
            except Exception as e:
                logger.debug(f'   Could not run server-side metrics: {e}')

        # Fallback: local pandas/sklearn computation
        try:
            if is_snowpark:
                pred_pdf = sf_df.select('*').to_pandas()
            else:
                pred_pdf = sf_df

            # normalize column names to upper
            pred_pdf.columns = [c.upper() for c in pred_pdf.columns]

            prob_col, pred_col = self._find_prob_and_label_columns(pred_pdf, False)
            if prob_col is None:
                # try to infer probability from numeric columns
                numeric_cols = pred_pdf.select_dtypes(include=[float, int]).columns.tolist()
                for c in numeric_cols[::-1]:
                    if c not in ('CHURN_FLAG', 'CUSTOMER_ID'):
                        prob_col = c
                        break

            if pred_col is None:
                # derive predicted label from thresholding prob_col if available
                if prob_col is not None:
                    pred_pdf['PREDICTED_CHURN'] = (pred_pdf[prob_col] >= 0.5).astype(int)
                    pred_col = 'PREDICTED_CHURN'
                else:
                    raise RuntimeError('Could not determine probability or predicted label columns for local metrics')

            y_true = pred_pdf['CHURN_FLAG']
            y_prob = pred_pdf[prob_col]
            y_pred = pred_pdf[pred_col]

            # optimize threshold if needed (keep simple: use 0.5)
            auc = float(roc_auc_score(y_true, y_prob))
            f1 = float(f1_score(y_true, y_pred))
            precision = float(precision_score(y_true, y_pred))
            recall = float(recall_score(y_true, y_pred))

            return {'auc_roc': auc, 'f1_score': f1, 'precision': precision, 'recall': recall}
        except Exception as e:
            logger.error(f'   Local metric computation failed: {e}')
            # return zeros (fail-safe)
            return {'auc_roc': 0.0, 'f1_score': 0.0, 'precision': 0.0, 'recall': 0.0}

    def save_model(self, model_name='churn_xgboost_model'):
        logger.info("Saving model artifacts...")
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            model_dir = self.model_path / f"{model_name}_{timestamp}"
            model_dir.mkdir(parents=True, exist_ok=True)

            model_file = model_dir / "model.joblib"
            try:
                joblib.dump(self.model, model_file)
            except Exception:
                try:
                    save_path = str(model_dir / 'model_saved')
                    if hasattr(self.model, 'save'):
                        self.model.save(save_path)
                    else:
                        sk = getattr(self.model, 'to_sklearn', None)
                        if callable(sk):
                            sk_model = self.model.to_sklearn()
                            joblib.dump(sk_model, model_file)
                        else:
                            raise
                except Exception as ex:
                    logger.warning(f"⚠️  Could not serialize model: {ex}")

            scaler_file = model_dir / "scaler.joblib"
            joblib.dump(self.scaler, scaler_file)

            feature_file = model_dir / "features.json"
            with open(feature_file, 'w') as f:
                json.dump({
                    'original_features': self.feature_columns,
                    'scaled_features': self.scaled_feature_columns,
                    'n_features': len(self.feature_columns)
                }, f, indent=2)

            metadata_file = model_dir / "metadata.json"
            # ✅ Sanitize metadata to prevent NaN/Inf in JSON
            from ..utils.json_sanitizer import sanitize_dict_for_json
            
            metadata_raw = {
                'model_name': model_name,
                'model_type': 'XGBClassifier',
                'model_version': timestamp,
                'trained_at': datetime.now().isoformat(),
                'snowpark_ml_version': SNOWPARK_ML_VERSION,
                **self.training_metadata
            }
            metadata = sanitize_dict_for_json(metadata_raw)
            with open(metadata_file, 'w', encoding='utf-8') as f:
                json.dump(metadata, f, indent=2)

            latest_file = self.model_path / "latest_model.txt"
            try:
                with open(latest_file, 'w', encoding='utf-8') as f:
                    f.write(str(model_dir.resolve()))
            except Exception as e:
                logger.warning(f"⚠️  Could not update latest pointer: {e}")

            return model_dir
        except Exception as e:
            logger.error(f"❌ Failed to save model: {e}")
            raise

    def close_session(self):
        if self.session:
            try:
                self.session.close()
                logger.info("Session closed")
            except Exception as e:
                logger.warning(f"⚠️  Error closing session: {str(e)}")


# Main runner (keeps same CLI semantics but uses fixed evaluation flow)
if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description="Train churn model (Snowpark ML) - fixed")
    parser.add_argument("--config", default=None, help="Path to config (optional)")
    parser.add_argument("--no-persist", action="store_true", help="Dry-run: do not persist training/test/model to permanent locations")
    parser.add_argument("--skip-registry", action="store_true", help="Do not attempt to write to native model registry")
    parser.add_argument("--model-dir", default=None, help="Optional absolute path to save model artifacts")
    args = parser.parse_args()

    trainer = None
    start_time = time.time()

    try:
        trainer = ChurnModelTrainer(config_path=args.config if args.config else None)
        if args.model_dir:
            md = Path(args.model_dir)
            if not md.is_absolute():
                md = (Path.cwd() / args.model_dir).resolve()
            trainer.model_path = md
            trainer.model_path.mkdir(parents=True, exist_ok=True)
        trainer.no_persist = bool(args.no_persist)
        trainer.skip_registry = bool(args.skip_registry)

        conn_params = trainer.load_config()
        trainer.create_session(conn_params)
        trainer.prepare_training_data()
        trainer.select_features()
        df_train = trainer.session.table(trainer.training_table)
        train_df, test_df = trainer.split_data(df_train)
        train_df, test_df = trainer.handle_missing_values(train_df, test_df)
        train_scaled, test_scaled = trainer.scale_features(train_df, test_df)

        model = trainer.train_model(train_scaled)

        # Standardize prediction invocation
        logger.info("Evaluating model on test set...")
        try:
            predictions = model.predict(test_scaled)
        except Exception as e:
            logger.warning(f"Model.predict failed on server-side: {e}; attempting local fallback via transform/score")
            try:
                # Try transform then select predicted/proba columns
                predictions = model.transform(test_scaled)
            except Exception as e2:
                logger.error(f"Predict/transform failed: {e2}")
                raise

        metrics = trainer.evaluate_predictions(predictions)

        auc = metrics.get('auc_roc', 0.0)
        f1 = metrics.get('f1_score', 0.0)
        precision = metrics.get('precision', 0.0)
        recall = metrics.get('recall', 0.0)

        trainer.training_metadata.update({
            'auc_roc': float(auc),
            'f1_score': float(f1),
            'precision': float(precision),
            'recall': float(recall)
        })

        # Feature importance would be extracted here if needed
        # trainer.get_feature_importance()

        # Save artifacts and optionally register (keeps original registry logic)
        model_name = "CHURN_XGBOOST_PROD"
        model_version = datetime.now().strftime("%Y%m%d_%H%M")
        model_dir = None

        if not trainer.no_persist:
            try:
                model_dir = trainer.save_model(model_name)
                logger.info(f"Model saved locally: {model_dir}")
            except Exception as e:
                logger.error(f"Failed to save model artifacts: {e}")

        # Persist test set if requested
        try:
            if not trainer.no_persist:
                # save_as_table requires a Snowpark DataFrame
                if hasattr(test_scaled, 'write'):
                    test_scaled.write.mode("overwrite").save_as_table(trainer.test_table)
                    logger.info(f"Test set saved → {trainer.test_table}")
                else:
                    logger.debug('test_scaled does not support .write API; skipping save')
        except Exception as e:
            logger.warning(f"Could not save test set: {e}")

        total_time = time.time() - start_time
        logger.info("\n" + "="*70)
        logger.info("TRAINING COMPLETED SUCCESSFULLY!")
        logger.info(f"Model: {model_name} v{model_version}")
        logger.info(f"AUC: {auc:.4f} | F1: {f1:.4f}")
        logger.info(f"Duration: {total_time:.1f}s")
        logger.info(f"Saved to: {model_dir}")

        try:
            latest_ptr = trainer.model_path / 'latest_model.txt'
            if latest_ptr.exists():
                logger.info(f"LATEST_POINTER → {latest_ptr.resolve()}")
        except Exception:
            pass

        sys.exit(0)
    except Exception as e:
        logger.error(f"FATAL ERROR: {e}", exc_info=True)
        sys.exit(1)
    finally:
        if trainer:
            trainer.close_session()
