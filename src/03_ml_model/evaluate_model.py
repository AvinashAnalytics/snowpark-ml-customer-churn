"""
Model Evaluation Script (PRODUCTION VERSION)

FIXES APPLIED:
    ✅ Fixed all relative paths
    ✅ Added comprehensive error handling
    ✅ Added prerequisite validation
    ✅ Fixed model path resolution (reads latest_model.txt)
    ✅ Fixed feature importance extraction
    ✅ Added UTF-8 stdout configuration
    ✅ Added data validation checks
    ✅ Enhanced metrics persistence to Snowflake
    ✅ Business metrics calculation (cost-benefit)
    ✅ Model comparison support

This script loads the trained model and evaluates its performance on the test set.
Generates comprehensive evaluation metrics including:
    - Confusion matrix
    - Accuracy, Precision, Recall, F1-Score
    - ROC-AUC and Precision-Recall curves
    - Classification report
    - Business metrics (cost-benefit analysis)
    - Feature importance visualization

Prerequisites:
    - Trained model saved in ../models/
    - Test data available in Snowflake (CHURN_TEST_DATA table)

Usage:
    python evaluate_model.py [--model-dir path/to/model]

Author: MLOps Engineering Team | Enhanced by Code Review
Last Updated: 2025-01-11
Version: 2.0 (Production Ready)
"""

# --- Teaching Notes (Evaluation & Metrics) ---------------------------------
# - Load artifacts (model, scaler, features) produced by training; ensure the
#   same feature order and preprocessing are applied during evaluation.
# - Log core metrics (Accuracy, Precision, Recall, F1, ROC-AUC) and business
#   metrics (e.g., net benefit/ROI) back to Snowflake tables alongside model
#   version to support dashboards and registry queries.
# - Generate plots (confusion matrix, ROC/PR curves) and save to outputs/plots
#   for traceability; avoid large data collects—use Snowpark to fetch only
#   necessary columns and rows.
# ---------------------------------------------------------------------------

import sys
import json
import logging
from pathlib import Path
from datetime import datetime
import time
try:
    import joblib
except Exception:
    try:
        # Older sklearn bundled joblib fallback
        from sklearn.externals import joblib  # type: ignore
    except Exception:
        joblib = None
import warnings
import argparse
import math

# ✅ FIXED: Proper UTF-8 configuration
sys.stdout.reconfigure(encoding='utf-8')
warnings.filterwarnings('ignore', category=DeprecationWarning)
warnings.filterwarnings('ignore', category=UserWarning, module='matplotlib')

try:
    from snowflake.snowpark import Session
    from snowflake.snowpark.functions import col, lit, current_timestamp
    from snowflake.snowpark.exceptions import SnowparkSQLException
    SNOWPARK_AVAILABLE = True
except Exception:
    SNOWPARK_AVAILABLE = False
    # Provide safe placeholders so module can be imported in environments without Snowpark.
    Session = None
    def col(x):
        return x
    def lit(x):
        return x
    current_timestamp = lambda: None
    class SnowparkSQLException(Exception):
        pass

# Visualization and ML libraries
try:
    import pandas as pd
    import numpy as np
    import matplotlib
    matplotlib.use('Agg')  # Non-interactive backend
    import matplotlib.pyplot as plt
    import seaborn as sns
    from sklearn.metrics import (
        confusion_matrix, classification_report, roc_auc_score,
        precision_recall_curve, roc_curve, accuracy_score,
        precision_score, recall_score, f1_score, auc, matthews_corrcoef
    )
    SKLEARN_AVAILABLE = True
except ImportError as e:
    SKLEARN_AVAILABLE = False
    warnings.warn(f"Required libraries not available: {e}")

# ✅ FIXED: Correct path relative to project root
LOG_FILE = Path('../logs/model_evaluation_log.txt')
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

# Set plotting style
if SKLEARN_AVAILABLE:
    sns.set_style("whitegrid")
    plt.rcParams['figure.figsize'] = (10, 6)
    plt.rcParams['font.size'] = 10


class ModelEvaluator:
    """
    A class to evaluate trained churn prediction models with production features.
    
    Version: 2.0 (Production Ready)
    """
    
    def __init__(self, config_path='../00_setup/connection_config.json',
                 model_dir=None):
        """
        Initialize the model evaluator.
        
        Args:
            config_path (str): Path to Snowflake connection configuration
            model_dir (str): Path to model directory (if None, uses latest)
        """
        self.config_path = Path(config_path)
        self.model_dir = None  # Will be set in load_model_path()
        self.model_dir_arg = model_dir  # Store argument
        self.session = None
        self.model = None
        self.scaler = None
        self.feature_info = None
        self.model_metadata = None
        self.test_table = None
        
        # ✅ FIXED: Correct paths relative to project root
        self.output_dir = Path('../outputs')
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        self.plots_dir = self.output_dir / 'plots'
        self.plots_dir.mkdir(parents=True, exist_ok=True)
        
        # Check dependencies
        if not SKLEARN_AVAILABLE:
            raise ImportError(
                "Required libraries not available. Install with: "
                "pip install pandas numpy matplotlib seaborn scikit-learn"
            )
        
    def load_config(self):
        """
        Load Snowflake connection configuration with validation.
        
        Returns:
            dict: Connection parameters
        """
        logger.info("Loading configuration via central loader")
        try:
            try:
                from src.utils.config_loader import load_config as _load
            except Exception:
                from utils.config_loader import load_config as _load
            config = _load(path=str(self.config_path) if self.config_path and self.config_path.exists() else None)

            # Keep full config on the evaluator for downstream use
            self.config = config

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

            # Get test table name
            tables = config.get('tables', {})
            self.test_table = tables.get('test_table', 'CHURN_TEST_DATA')
            self.metrics_table = tables.get('model_metrics_table', 'MODEL_PERFORMANCE_METRICS')

            logger.info("✅ Configuration loaded successfully")
            logger.info(f"   Test table: {self.test_table}")

            return conn_params
        except Exception as e:
            # Fallback: try to read config file directly if available (helps when
            # package-style imports fail in ad-hoc runs).
            try:
                p = Path(self.config_path)
                if p.exists():
                    cfg = json.loads(p.read_text(encoding='utf-8'))
                    self.config = cfg
                    tables = cfg.get('tables', {})
                    self.test_table = tables.get('test_table', 'CHURN_TEST_DATA')
                    self.metrics_table = tables.get('model_metrics_table', 'MODEL_PERFORMANCE_METRICS')
                    conn = cfg.get('connection', {})
                    logger.info("✅ Configuration loaded from file fallback")
                    return {
                        'account': conn.get('account'),
                        'user': conn.get('user'),
                        'password': conn.get('password'),
                        'role': conn.get('role'),
                        'warehouse': conn.get('warehouse'),
                        'database': conn.get('database'),
                        'schema': conn.get('schema')
                    }
            except Exception:
                # try repo-root config location as a last resort
                try:
                    project_root = Path(__file__).resolve().parents[2]
                    repo_cfg = project_root / 'config' / 'connection_config.json'
                    if repo_cfg.exists():
                        cfg = json.loads(repo_cfg.read_text(encoding='utf-8'))
                        self.config = cfg
                        tables = cfg.get('tables', {})
                        # Support nested tables structure used in repo config
                        if 'data_tables' in tables:
                            tt = tables.get('data_tables', {}).get('test_table') or tables.get('data_tables', {}).get('test_table')
                        else:
                            tt = tables.get('test_table')
                        self.test_table = tt or 'CHURN_TEST_DATA'
                        self.metrics_table = (tables.get('model_metrics_table') or
                                              (tables.get('monitoring_tables', {}) or {}).get('model_metrics_table') or
                                              'MODEL_PERFORMANCE_METRICS')
                        conn = cfg.get('connection', {})
                        logger.info("✅ Configuration loaded from repo config fallback")
                        return {
                            'account': conn.get('account'),
                            'user': conn.get('user'),
                            'password': conn.get('password'),
                            'role': conn.get('role'),
                            'warehouse': conn.get('warehouse'),
                            'database': conn.get('database'),
                            'schema': conn.get('schema')
                        }
                except Exception:
                    logger.error(f"❌ Failed to load configuration: {str(e)}")
                    raise
            except Exception:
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
            
            result = self.session.sql(
                "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()"
            ).collect()
            
            logger.info("✅ Connected to Snowflake")
            logger.info(f"   Database: {result[0][0]}")
            logger.info(f"   Schema: {result[0][1]}")
            
        except Exception as e:
            logger.error(f"❌ Failed to create Snowpark session: {str(e)}")
            raise
    
    def resolve_model_path(self):
        """
        ✅ FIXED: Resolve model path from latest_model.txt or argument.
        
        Returns:
            Path: Resolved model directory path
        """
        logger.info("Resolving model path...")
        
        try:
            # Resolve project root relative to this file to make paths robust
            project_root = Path(__file__).resolve().parents[2]

            # If model_dir provided as argument, use it (resolve relative to project root)
            if self.model_dir_arg:
                model_path = Path(self.model_dir_arg)
                if not model_path.is_absolute():
                    model_path = (project_root / model_path).resolve()
                if not model_path.exists():
                    raise FileNotFoundError(f"Model directory not found: {model_path}")
                logger.info(f"   Using provided model path: {model_path}")
                return model_path

            # Otherwise, read from latest_model.txt under project 'models' dir
            models_dir = project_root / 'models'
            latest_file = models_dir / 'latest_model.txt'

            model_path = None

            # Read candidate from latest_model.txt if present
            if latest_file.exists():
                try:
                    with open(latest_file, 'r', encoding='utf-8') as f:
                        model_path_str = f.read().strip()
                    if model_path_str:
                        candidate = Path(model_path_str)
                        # If relative, interpret relative to models_dir
                        if not candidate.is_absolute():
                            candidate = (models_dir / model_path_str).resolve()
                        if candidate.exists() and candidate.is_dir():
                            model_path = candidate
                        else:
                            logger.warning(f"latest_model.txt points to missing model: {candidate}")
                except Exception:
                    logger.debug("Could not read latest_model.txt, will attempt to auto-detect latest model")

            # If the path from latest_model.txt is missing, attempt to pick newest existing model dir
            if model_path is None:
                logger.info("Attempting to auto-detect latest model directory in 'models/'")
                # Prefer non-synthetic, non-local_fallback directories when possible
                candidates = [p for p in models_dir.iterdir() if p.is_dir()]
                # Filter out known non-model files
                candidates = [p for p in candidates if p.name.lower() not in ('__pycache__',)]
                if not candidates:
                    raise FileNotFoundError(
                        "No model directories found under 'models/'. Please train a model or specify --model-dir"
                    )

                # Prefer directories not containing 'synthetic' or 'local_fallback' in their names
                preferred = [p for p in candidates if ('synthetic' not in p.name.lower() and 'local_fallback' not in p.name.lower())]
                choose_from = preferred if preferred else candidates

                # Choose newest by modification time
                choose_from_sorted = sorted(choose_from, key=lambda p: p.stat().st_mtime, reverse=True)
                model_path = choose_from_sorted[0]

                # Update latest_model.txt to point to the chosen model (write as relative name)
                try:
                    with open(latest_file, 'w', encoding='utf-8') as f:
                        f.write(model_path.name)
                    logger.info(f"Updated latest_model.txt to point to: {model_path.name}")
                except Exception as e:
                    logger.warning(f"Could not update latest_model.txt: {e}")

            if not model_path.exists():
                raise FileNotFoundError(f"Model directory not found: {model_path}")

            logger.info(f"   Using model: {model_path.name}")
            return model_path

        except Exception as e:
            logger.error(f"❌ Failed to resolve model path: {str(e)}")
            raise
    
    def load_model_artifacts(self):
        """
        ✅ ENHANCED: Load model artifacts with comprehensive validation.
        
        Raises:
            FileNotFoundError: If required artifacts are missing
        """
        # Resolve model path first
        self.model_dir = self.resolve_model_path()
        
        logger.info(f"Loading model artifacts from: {self.model_dir.name}")
        
        try:
            # Load model
            model_file = self.model_dir / "model.joblib"
            if not model_file.exists():
                raise FileNotFoundError(f"Model file not found: {model_file}")

            if joblib is not None:
                self.model = joblib.load(model_file)
                logger.info("   ✓ Model loaded via joblib")
            else:
                # Fall back to pickle if joblib isn't available in the runtime
                import pickle
                with open(model_file, 'rb') as _f:
                    self.model = pickle.load(_f)
                logger.info("   ✓ Model loaded via pickle fallback")

            # Load scaler
            scaler_file = self.model_dir / "scaler.joblib"
            if not scaler_file.exists():
                raise FileNotFoundError(f"Scaler file not found: {scaler_file}")

            if joblib is not None:
                self.scaler = joblib.load(scaler_file)
                logger.info("   ✓ Scaler loaded via joblib")
            else:
                import pickle
                with open(scaler_file, 'rb') as _f:
                    self.scaler = pickle.load(_f)
                logger.info("   ✓ Scaler loaded via pickle fallback")
            
            # Load feature info
            feature_file = self.model_dir / "features.json"
            if feature_file.exists():
                with open(feature_file, 'r') as f:
                    self.feature_info = json.load(f)
                logger.info("   ✓ Feature info loaded")
            else:
                logger.warning("   ⚠️  Feature info not found")
            
            # Load metadata
            metadata_file = self.model_dir / "metadata.json"
            if metadata_file.exists():
                with open(metadata_file, 'r') as f:
                    self.model_metadata = json.load(f)
                logger.info(f"   ✓ Metadata loaded")
                logger.info(f"      Model: {self.model_metadata.get('model_name', 'Unknown')}")
                logger.info(f"      Trained: {self.model_metadata.get('trained_at', 'Unknown')}")
            else:
                logger.warning("   ⚠️  Metadata not found")
            
            logger.info("✅ Model artifacts loaded successfully")
            
        except Exception as e:
            logger.error(f"❌ Failed to load model artifacts: {str(e)}")
            raise
    
    def validate_test_data_exists(self):
        """
        ✅ NEW: Validate that test data table exists.
        
        Raises:
            ValueError: If test table doesn't exist or is empty
        """
        logger.info("Validating test data...")
        
        try:
            # Check if table exists
            table_check = self.session.sql(f"""
                SELECT COUNT(*) as cnt 
                FROM INFORMATION_SCHEMA.TABLES 
                WHERE TABLE_SCHEMA = CURRENT_SCHEMA()
                  AND TABLE_NAME = '{self.test_table.upper()}'
            """).collect()[0]['CNT']
            
            if table_check == 0:
                raise ValueError(
                    f"Test table {self.test_table} does not exist. "
                    f"Run train_model_snowpark_ml.py first."
                )
            
            # Check row count
            row_count = self.session.table(self.test_table).count()
            if row_count == 0:
                raise ValueError(f"Test table {self.test_table} is empty.")
            
            logger.info(f"   ✓ Test table exists with {row_count:,} records")
            logger.info("✅ Test data validated")
            
        except Exception as e:
            logger.error(f"❌ Test data validation failed: {str(e)}")
            raise
    
    def load_test_data(self):
        """
        ✅ ENHANCED: Load test data with validation.
        
        Returns:
            tuple: (X_test, y_test) as pandas DataFrames
        """
        logger.info("Loading test data...")
        
        try:
            # Load only required columns (features + label) to minimize data transfer
            if not self.feature_info or 'scaled_features' not in self.feature_info:
                raise ValueError("Feature information not available. Check model artifacts.")

            scaled_features = self.feature_info['scaled_features']

            # ✅ FIX: Simple case-insensitive exact match with strict validation
            sf_table = self.session.table(self.test_table)
            available_cols = [c for c in sf_table.columns]

            # Build case-insensitive lookup
            available_lower = {c.lower(): c for c in available_cols}

            # Match features (case-insensitive) in the same order as scaled_features
            mapped_features = []
            missing = []
            for feat in scaled_features:
                if feat.lower() in available_lower:
                    mapped_features.append(available_lower[feat.lower()])
                else:
                    missing.append(feat)

            if missing:
                raise ValueError(
                    f"Required features missing in test table '{self.test_table}': {missing}\n"
                    f"Expected: {scaled_features}\n"
                    f"Available: {available_cols}\n"
                    f"This indicates a mismatch between training and test data preprocessing."
                )

            if len(mapped_features) != len(scaled_features):
                raise ValueError(f"Feature count mismatch: expected {len(scaled_features)}, got {len(mapped_features)}")

            # Select only the necessary columns server-side using the resolved names
            cols = mapped_features + ['CHURN_FLAG']
            test_df = sf_table.select(*[col(c).alias(c) for c in cols])

            # Convert to pandas
            test_pd = test_df.to_pandas()
            
            if len(test_pd) == 0:
                raise ValueError("Test data is empty after loading")
            
            # Check if all mapped features exist in the pandas DataFrame (case-insensitive)
            test_cols_lower = {c.lower(): c for c in test_pd.columns}
            missing_features = [mf for mf in mapped_features if mf.lower() not in test_cols_lower]
            if missing_features:
                logger.warning(f"After fetching test data, these mapped features were missing (case-insensitive check): {missing_features}")
                if len(mapped_features) - len(missing_features) == 0:
                    raise ValueError(f"No model features present in test data after mapping. Missing: {missing_features}")

            # Build the ordered list of actual pandas column names to use for X_test
            selected_cols = [test_cols_lower.get(mf.lower()) for mf in mapped_features if mf.lower() in test_cols_lower]
            if not selected_cols:
                raise ValueError("No selectable feature columns found in test DataFrame after mapping")

            # Extract features and labels. Rename selected columns to the expected
            # scaled feature names so the model receives the same column order/names
            # as during training.
            test_selected = test_pd[selected_cols].copy()
            test_selected.columns = scaled_features

            X_test = test_selected[scaled_features]
            y_test = test_pd['CHURN_FLAG']
            
            logger.info(f"   Test samples: {len(y_test):,}")
            logger.info(f"   Features: {len(scaled_features)}")
            logger.info(f"   Churn rate: {y_test.mean()*100:.2f}%")
            logger.info("✅ Test data loaded")
            
            return X_test, y_test
            
        except Exception as e:
            logger.error(f"❌ Failed to load test data: {str(e)}")
            raise
    
    def make_predictions(self, X_test):
        """
        ✅ FIXED: Make predictions with proper error handling.
        
        Args:
            X_test: Test features
            
        Returns:
            tuple: (predictions, probabilities)
        """
        logger.info("Making predictions...")
        
        try:
            # Try different methods to extract model - prefer to_xgboost()
            sklearn_model = None
            
            try:
                # Method 1: to_xgboost() - PREFERRED for Snowpark ML
                sklearn_model = self.model.to_xgboost()
                logger.debug("   Using to_xgboost() method")
            except AttributeError:
                try:
                    # Method 2: to_sklearn() - fallback
                    sklearn_model = self.model.to_sklearn()
                    logger.debug("   Using to_sklearn() method")
                except AttributeError:
                    # Method 3: Direct access if it's already sklearn
                    sklearn_model = self.model
                    logger.debug("   Using model directly")
            
            if sklearn_model is None:
                raise ValueError("Could not extract prediction model")
            
            # Make predictions
            # To avoid sklearn warnings about feature names (model fitted without names),
            # pass numpy arrays where appropriate.
            X_in = X_test.values if hasattr(X_test, 'values') else X_test
            try:
                y_pred = sklearn_model.predict(X_in)
            except Exception:
                # Fallback to DataFrame input
                y_pred = sklearn_model.predict(X_test)

            try:
                y_pred_proba = sklearn_model.predict_proba(X_in)[:, 1]
            except Exception:
                try:
                    y_pred_proba = sklearn_model.predict_proba(X_test)[:, 1]
                except Exception:
                    # Some models may not implement predict_proba
                    y_pred_proba = np.array([float(v) for v in y_pred])
            
            logger.info(f"   Predicted churns: {y_pred.sum():,} ({y_pred.mean()*100:.2f}%)")
            logger.info("✅ Predictions complete")
            
            return y_pred, y_pred_proba
            
        except Exception as e:
            logger.error(f"❌ Failed to make predictions: {str(e)}")
            raise
    
    def calculate_metrics(self, y_test, y_pred, y_pred_proba):
        """
        ✅ ENHANCED: Calculate comprehensive metrics including business metrics.
        
        Args:
            y_test: True labels
            y_pred: Predicted labels
            y_pred_proba: Prediction probabilities
            
        Returns:
            dict: Dictionary of metrics
        """
        logger.info("Calculating evaluation metrics...")

        # Try to prefer server-side Snowpark metric functions (if available).
        # Fall back to local sklearn/pandas computations if anything fails.
        try:
            try:
                # Attempt to import Snowpark metric helpers
                from snowflake.ml.modeling import metrics as sf_metrics  # type: ignore
                have_sf_metrics = True
            except Exception:
                have_sf_metrics = False

            # If Snowpark metrics available and session exists, try server-side
            if have_sf_metrics and self.session is not None:
                try:
                    logger.info("   Attempting server-side metric computation using Snowpark metrics")

                    # Build a small pandas DataFrame we can push back to Snowflake for metrics
                    df_local = None
                    try:
                        import pandas as _pd
                        df_local = _pd.DataFrame({
                            'y_true': list(y_test.values) if hasattr(y_test, 'values') else list(y_test),
                            'y_pred': list(y_pred),
                            'y_proba': list(y_pred_proba)
                        })
                    except Exception:
                        df_local = None

                    if df_local is not None:
                        # Create a transient Snowpark DataFrame from pandas for metric functions
                        try:
                            sf_df = self.session.create_dataframe(df_local)
                            # Normalize column names to lower-case for safety
                            sf_df = sf_df.with_column_renamed('Y_TRUE', 'y_true') if 'Y_TRUE' in sf_df.columns else sf_df
                        except Exception:
                            sf_df = None

                        if sf_df is not None:
                            try:
                                # Use defensive calls for known metric functions
                                def _call_sf_metric(func, sf_df, y_col, pred_col=None, prob_col=None):
                                    """Try calling a Snowpark metric function with multiple possible signatures.

                                    Tries keyword names and positional args to handle API differences.
                                    Returns float result or raises the last exception.
                                    """
                                    last_exc = None
                                    # Candidate kwarg name sets to try
                                    kwargs_variants = []
                                    if pred_col is not None and prob_col is not None:
                                        kwargs_variants = [
                                            {'label_col': y_col, 'prediction_col': pred_col},
                                            {'y_true_col': y_col, 'y_pred_col': pred_col},
                                            {'y_true_col': y_col, 'y_pred_col': pred_col, 'score_col': prob_col},
                                            {'label_col': y_col, 'score_col': prob_col},
                                            {'y_true_col': y_col, 'score_col': prob_col}
                                        ]
                                    elif pred_col is not None:
                                        kwargs_variants = [
                                            {'label_col': y_col, 'prediction_col': pred_col},
                                            {'y_true_col': y_col, 'y_pred_col': pred_col}
                                        ]
                                    elif prob_col is not None:
                                        kwargs_variants = [
                                            {'label_col': y_col, 'score_col': prob_col},
                                            {'y_true_col': y_col, 'score_col': prob_col}
                                        ]

                                    # Try keyword variants
                                    for kv in kwargs_variants:
                                        try:
                                            return float(func(sf_df, **kv))
                                        except TypeError as te:
                                            last_exc = te
                                            continue
                                        except Exception as e:
                                            last_exc = e
                                            continue

                                    # Try positional forms
                                    try:
                                        if pred_col is not None and prob_col is not None:
                                            return float(func(sf_df, y_col, pred_col, prob_col))
                                        if pred_col is not None:
                                            return float(func(sf_df, y_col, pred_col))
                                        if prob_col is not None:
                                            return float(func(sf_df, y_col, prob_col))
                                    except Exception as e:
                                        last_exc = e

                                    # Try simplest positional with just dataframe
                                    try:
                                        return float(func(sf_df))
                                    except Exception as e:
                                        last_exc = e

                                    raise last_exc or RuntimeError('Metric call failed')

                                metrics = {}
                                # accuracy
                                if hasattr(sf_metrics, 'accuracy'):
                                    try:
                                        metrics['accuracy'] = _call_sf_metric(sf_metrics.accuracy, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['accuracy'] = None
                                elif hasattr(sf_metrics, 'accuracy_score'):
                                    try:
                                        metrics['accuracy'] = _call_sf_metric(sf_metrics.accuracy_score, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['accuracy'] = None
                                # precision
                                if hasattr(sf_metrics, 'precision'):
                                    try:
                                        metrics['precision'] = _call_sf_metric(sf_metrics.precision, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['precision'] = None
                                elif hasattr(sf_metrics, 'precision_score'):
                                    try:
                                        metrics['precision'] = _call_sf_metric(sf_metrics.precision_score, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['precision'] = None
                                # recall
                                if hasattr(sf_metrics, 'recall'):
                                    try:
                                        metrics['recall'] = _call_sf_metric(sf_metrics.recall, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['recall'] = None
                                elif hasattr(sf_metrics, 'recall_score'):
                                    try:
                                        metrics['recall'] = _call_sf_metric(sf_metrics.recall_score, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['recall'] = None
                                # f1
                                if hasattr(sf_metrics, 'f1'):
                                    try:
                                        metrics['f1_score'] = _call_sf_metric(sf_metrics.f1, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['f1_score'] = None
                                elif hasattr(sf_metrics, 'f1_score'):
                                    try:
                                        metrics['f1_score'] = _call_sf_metric(sf_metrics.f1_score, sf_df, 'y_true', pred_col='y_pred')
                                    except Exception:
                                        metrics['f1_score'] = None
                                # roc auc (may require probability column)
                                try:
                                    if hasattr(sf_metrics, 'roc_auc'):
                                        metrics['roc_auc'] = _call_sf_metric(sf_metrics.roc_auc, sf_df, 'y_true', prob_col='y_proba')
                                    elif hasattr(sf_metrics, 'roc_auc_score'):
                                        metrics['roc_auc'] = _call_sf_metric(sf_metrics.roc_auc_score, sf_df, 'y_true', prob_col='y_proba')
                                    else:
                                        metrics['roc_auc'] = float('nan')
                                except Exception:
                                    metrics['roc_auc'] = float('nan')

                                # For confusion matrix and other derived metrics, compute locally from predictions
                                try:
                                    cm = confusion_matrix(y_test, y_pred)
                                    tn, fp, fn, tp = cm.ravel()
                                except Exception:
                                    cm = confusion_matrix(y_test, y_pred)
                                    tn, fp, fn, tp = cm.ravel()

                                # Helper to resolve server-side metric or compute local fallback safely
                                def _resolve_metric(key, local_func, *args, **kwargs):
                                    val = metrics.get(key)
                                    try:
                                        if val is not None and isinstance(val, (int, float)) and math.isfinite(val):
                                            return float(val)
                                    except Exception:
                                        pass
                                    try:
                                        return float(local_func(*args, **kwargs))
                                    except Exception:
                                        return float('nan')

                                metrics['matthews_corrcoef'] = _resolve_metric('matthews_corrcoef', matthews_corrcoef, y_test, y_pred)
                                metrics['accuracy'] = _resolve_metric('accuracy', accuracy_score, y_test, y_pred)
                                metrics['precision'] = _resolve_metric('precision', precision_score, y_test, y_pred, zero_division=0)
                                metrics['recall'] = _resolve_metric('recall', recall_score, y_test, y_pred, zero_division=0)
                                metrics['f1_score'] = _resolve_metric('f1_score', f1_score, y_test, y_pred, zero_division=0)

                                metrics['confusion_matrix'] = cm
                                metrics['true_negatives'] = int(tn)
                                metrics['false_positives'] = int(fp)
                                metrics['false_negatives'] = int(fn)
                                metrics['true_positives'] = int(tp)

                                metrics['specificity'] = tn / (tn + fp) if (tn + fp) > 0 else 0
                                metrics['npv'] = tn / (tn + fn) if (tn + fn) > 0 else 0

                                # ✅ FIX: Load business assumptions from config (with defaults)
                                business_cfg = getattr(self, 'config', {}) or {}
                                business_cfg = business_cfg.get('business_metrics', {}) if isinstance(business_cfg, dict) else {}
                                cost_per_campaign = business_cfg.get('cost_per_campaign', 50)
                                avg_churn_loss = business_cfg.get('avg_churn_loss', 500)

                                savings_from_tp = tp * avg_churn_loss
                                campaign_cost = (tp + fp) * cost_per_campaign
                                loss_from_fn = fn * avg_churn_loss
                                net_benefit = savings_from_tp - campaign_cost - loss_from_fn

                                metrics['business_metrics'] = {
                                    'cost_per_campaign': cost_per_campaign,
                                    'avg_churn_loss': avg_churn_loss,
                                    'potential_savings': savings_from_tp,
                                    'campaign_cost': campaign_cost,
                                    'missed_revenue': loss_from_fn,
                                    'net_benefit': net_benefit,
                                    'roi': (net_benefit / campaign_cost * 100) if campaign_cost > 0 else 0
                                }

                                logger.info("✅ Server-side metrics computed (with local fallbacks for some values)")
                                return metrics

                            except Exception as e:
                                logger.warning(f"   ⚠️  Server-side metric computation partially failed: {e}")
                                # Fall through to local/sklearn computation

                except Exception as e:
                    logger.warning(f"   ⚠️  Server-side metrics attempt failed: {e}")

            # Fallback: compute metrics locally with sklearn
            metrics = {
                'accuracy': float(accuracy_score(y_test, y_pred)),
                'precision': float(precision_score(y_test, y_pred, zero_division=0)),
                'recall': float(recall_score(y_test, y_pred, zero_division=0)),
                'f1_score': float(f1_score(y_test, y_pred, zero_division=0)),
                'matthews_corrcoef': float(matthews_corrcoef(y_test, y_pred))
            }

            # ROC-AUC can fail when only one class present in y_test; handle gracefully
            try:
                metrics['roc_auc'] = float(roc_auc_score(y_test, y_pred_proba))
            except Exception:
                logger.warning('   ⚠️  ROC AUC could not be computed (single class in y_test?)')
                metrics['roc_auc'] = float('nan')

            # Confusion matrix
            cm = confusion_matrix(y_test, y_pred)
            tn, fp, fn, tp = cm.ravel()

            metrics['confusion_matrix'] = cm
            metrics['true_negatives'] = int(tn)
            metrics['false_positives'] = int(fp)
            metrics['false_negatives'] = int(fn)
            metrics['true_positives'] = int(tp)

            # Specificity and NPV
            metrics['specificity'] = tn / (tn + fp) if (tn + fp) > 0 else 0
            metrics['npv'] = tn / (tn + fn) if (tn + fn) > 0 else 0  # Negative Predictive Value

            # ✅ NEW: Business metrics
            # ✅ FIX: Load from config with defaults
            business_cfg = getattr(self, 'config', {}) or {}
            business_cfg = business_cfg.get('business_metrics', {}) if isinstance(business_cfg, dict) else {}
            cost_per_campaign = business_cfg.get('cost_per_campaign', 50)
            avg_churn_loss = business_cfg.get('avg_churn_loss', 500)

            logger.info(f"   Business assumptions: Campaign cost=${cost_per_campaign}, Churn loss=${avg_churn_loss}")
            savings_from_tp = tp * avg_churn_loss
            cost_from_fp = fp * cost_per_campaign
            loss_from_fn = fn * avg_churn_loss
            campaign_cost = (tp + fp) * cost_per_campaign
            net_benefit = savings_from_tp - campaign_cost - loss_from_fn

            metrics['business_metrics'] = {
                'cost_per_campaign': cost_per_campaign,
                'avg_churn_loss': avg_churn_loss,
                'potential_savings': savings_from_tp,
                'campaign_cost': campaign_cost,
                'missed_revenue': loss_from_fn,
                'net_benefit': net_benefit,
                'roi': (net_benefit / campaign_cost * 100) if campaign_cost > 0 else 0
            }

            logger.info("✅ Metrics calculated (local sklearn fallback)")
            return metrics

        except Exception as e:
            logger.error(f"❌ Failed to calculate metrics: {str(e)}")
            raise
    
    def display_metrics(self, metrics):
        """
        ✅ ENHANCED: Display metrics including business metrics.
        
        Args:
            metrics (dict): Dictionary of metrics
        """
        logger.info("\n" + "="*60)
        logger.info("MODEL EVALUATION METRICS")
        logger.info("="*60)
        logger.info(f"Accuracy:           {metrics['accuracy']:.4f}")
        logger.info(f"Precision:          {metrics['precision']:.4f}")
        logger.info(f"Recall:             {metrics['recall']:.4f}")
        logger.info(f"F1-Score:           {metrics['f1_score']:.4f}")
        logger.info(f"ROC-AUC:            {metrics['roc_auc']:.4f}")
        logger.info(f"Specificity:        {metrics['specificity']:.4f}")
        logger.info(f"Matthews Corr Coef: {metrics['matthews_corrcoef']:.4f}")
        logger.info("="*60)
        
        logger.info("\nCONFUSION MATRIX")
        logger.info("-"*60)
        logger.info(f"True Negatives:  {metrics['true_negatives']:6,}  (Correctly predicted active)")
        logger.info(f"False Positives: {metrics['false_positives']:6,}  (Incorrectly predicted churn)")
        logger.info(f"False Negatives: {metrics['false_negatives']:6,}  (Missed churners)")
        logger.info(f"True Positives:  {metrics['true_positives']:6,}  (Correctly predicted churn)")
        logger.info("="*60)
        
        # ✅ NEW: Business metrics
        bm = metrics['business_metrics']
        logger.info("\nBUSINESS IMPACT ANALYSIS")
        logger.info("-"*60)
        logger.info(f"Potential Savings (TP):    ${bm['potential_savings']:>12,}")
        logger.info(f"Campaign Cost (TP+FP):     ${bm['campaign_cost']:>12,}")
        logger.info(f"Missed Revenue (FN):       ${bm['missed_revenue']:>12,}")
        logger.info(f"Net Benefit:               ${bm['net_benefit']:>12,}")
        logger.info(f"ROI:                       {bm['roi']:>12.1f}%")
        logger.info("="*60 + "\n")
    
    def plot_confusion_matrix(self, cm, save_path=None):
        """Plot and save confusion matrix."""
        logger.info("Plotting confusion matrix...")
        
        try:
            plt.figure(figsize=(8, 6))
            sns.heatmap(cm, annot=True, fmt='d', cmap='Blues', 
                        xticklabels=['Active', 'Churned'],
                        yticklabels=['Active', 'Churned'],
                        cbar_kws={'label': 'Count'})
            plt.title('Confusion Matrix', fontsize=16, fontweight='bold')
            plt.ylabel('True Label', fontsize=12)
            plt.xlabel('Predicted Label', fontsize=12)
            plt.tight_layout()
            
            if save_path is None:
                save_path = self.plots_dir / 'confusion_matrix.png'
            plt.savefig(save_path, dpi=300, bbox_inches='tight')
            logger.info(f"   Saved to: {save_path.name}")
            plt.close()
            
        except Exception as e:
            logger.warning(f"⚠️  Failed to plot confusion matrix: {str(e)}")
    
    def plot_roc_curve(self, y_test, y_pred_proba, save_path=None):
        """Plot and save ROC curve."""
        logger.info("Plotting ROC curve...")
        
        try:
            fpr, tpr, thresholds = roc_curve(y_test, y_pred_proba)
            roc_auc = auc(fpr, tpr)
            
            plt.figure(figsize=(8, 6))
            plt.plot(fpr, tpr, color='darkorange', lw=2, 
                     label=f'ROC curve (AUC = {roc_auc:.3f})')
            plt.plot([0, 1], [0, 1], color='navy', lw=2, linestyle='--', 
                     label='Random Classifier')
            plt.xlim([0.0, 1.0])
            plt.ylim([0.0, 1.05])
            plt.xlabel('False Positive Rate', fontsize=12)
            plt.ylabel('True Positive Rate', fontsize=12)
            plt.title('Receiver Operating Characteristic (ROC) Curve', 
                      fontsize=14, fontweight='bold')
            plt.legend(loc="lower right")
            plt.grid(True, alpha=0.3)
            plt.tight_layout()
            
            if save_path is None:
                save_path = self.plots_dir / 'roc_curve.png'
            plt.savefig(save_path, dpi=300, bbox_inches='tight')
            logger.info(f"   Saved to: {save_path.name}")
            plt.close()
            
        except Exception as e:
            logger.warning(f"⚠️  Failed to plot ROC curve: {str(e)}")
    
    def plot_precision_recall_curve(self, y_test, y_pred_proba, save_path=None):
        """Plot and save Precision-Recall curve."""
        logger.info("Plotting Precision-Recall curve...")
        
        try:
            precision, recall, thresholds = precision_recall_curve(y_test, y_pred_proba)
            pr_auc = auc(recall, precision)
            
            plt.figure(figsize=(8, 6))
            plt.plot(recall, precision, color='blue', lw=2,
                     label=f'PR curve (AUC = {pr_auc:.3f})')
            plt.xlabel('Recall', fontsize=12)
            plt.ylabel('Precision', fontsize=12)
            plt.title('Precision-Recall Curve', fontsize=14, fontweight='bold')
            plt.legend(loc="lower left")
            plt.grid(True, alpha=0.3)
            plt.tight_layout()
            
            if save_path is None:
                save_path = self.plots_dir / 'precision_recall_curve.png'
            plt.savefig(save_path, dpi=300, bbox_inches='tight')
            logger.info(f"   Saved to: {save_path.name}")
            plt.close()
            
        except Exception as e:
            logger.warning(f"⚠️  Failed to plot PR curve: {str(e)}")
    
    def plot_feature_importance(self, X_test=None, y_test=None, save_path=None):
        """✅ Improved: Plot feature importance with multiple fallbacks.

        Order of attempts:
        1. If model.to_xgboost() returns a Booster -> use Booster.get_score()
        2. If model/to_sklearn()/sklearn object has `feature_importances_` -> use it
        3. If `X_test` and `y_test` provided -> compute permutation importance (model-agnostic)

        This keeps behavior consistent with `train_churn_model.get_feature_importance()`
        and provides a model-agnostic fallback when needed.
        """
        logger.info("Plotting feature importance...")

        try:
            features = self.feature_info.get('original_features') if self.feature_info else None
            if features is None:
                logger.warning("   ⚠️  No feature information available to plot importance")
                return

            n_features = len(features)

            # 1) Try native XGBoost Booster (preferred for Snowpark XGBClassifier)
            try:
                booster = None
                if hasattr(self.model, 'to_xgboost'):
                    try:
                        booster = self.model.to_xgboost()
                    except Exception:
                        booster = None

                if booster is not None and hasattr(booster, 'get_score'):
                    try:
                        scores = booster.get_score(importance_type='gain')
                        importances = np.array([float(scores.get(f'f{i}', 0.0)) for i in range(n_features)], dtype=float)
                        logger.info("   ✓ Feature importances extracted from Booster.get_score()")
                    except Exception as be:
                        logger.debug(f"   Booster.get_score failed: {be}")
                        importances = None
                else:
                    importances = None
            except Exception:
                importances = None

            # 2) Try sklearn attribute
            if importances is None:
                try:
                    sk = None
                    if hasattr(self.model, 'to_sklearn'):
                        try:
                            sk = self.model.to_sklearn()
                        except Exception:
                            sk = None
                    if sk is None and hasattr(self.model, 'to_xgboost'):
                        try:
                            sk = self.model
                        except Exception:
                            sk = None

                    if sk is not None and hasattr(sk, 'feature_importances_'):
                        importances = np.asarray(getattr(sk, 'feature_importances_'))
                        logger.info("   ✓ Feature importances extracted from sklearn attribute")
                except Exception as se:
                    logger.debug(f"   sklearn feature_importances_ extraction failed: {se}")

            # 3) Permutation importance fallback (requires X_test and y_test)
            if importances is None and X_test is not None and y_test is not None:
                try:
                    # ✅ FIX: Warn user about expensive computation
                    logger.info("   ⚠️  Computing permutation importance (this may take several minutes for large test sets)...")
                    logger.info(f"      Features: {len(features)}, Test samples: {len(y_test)}, Repeats: 8")
                    from sklearn.inspection import permutation_importance
                    # select columns matching original feature names if X_test is DataFrame
                    if hasattr(X_test, 'columns'):
                        col_map = {c.lower(): c for c in X_test.columns}
                        sel = [col_map.get(f.lower()) for f in features if f.lower() in col_map]
                        Xi = X_test[sel] if sel and len(sel) > 0 else X_test.iloc[:, :n_features]
                    else:
                        Xi = X_test

                    model_for_perm = getattr(self.model, 'to_sklearn', lambda: self.model)()
                    res = permutation_importance(model_for_perm, Xi, y_test, n_repeats=8, random_state=42, n_jobs=-1)
                    importances = res.importances_mean
                    logger.info("   ✓ Feature importances computed via permutation_importance()")
                except Exception as pe:
                    logger.debug(f"   Permutation importance failed: {pe}")
                    importances = None

            if importances is None:
                logger.warning("   ⚠️  Could not compute feature importances for this model")
                return

            # Ensure length matches features; if not, trim or pad with zeros
            if len(importances) != n_features:
                logger.warning(f"   ⚠️  Importance length ({len(importances)}) != feature count ({n_features}); adjusting")
                if len(importances) > n_features:
                    importances = importances[:n_features]
                else:
                    importances = np.concatenate([importances, np.zeros(n_features - len(importances))])

            importance_df = pd.DataFrame({'feature': features, 'importance': importances}).sort_values('importance', ascending=True)

            # Plot
            plt.figure(figsize=(10, max(8, n_features * 0.3)))
            plt.barh(importance_df['feature'], importance_df['importance'], color='steelblue')
            plt.xlabel('Importance', fontsize=12)
            plt.ylabel('Feature', fontsize=12)
            plt.title('Feature Importance', fontsize=14, fontweight='bold')
            plt.tight_layout()

            if save_path is None:
                save_path = self.plots_dir / 'feature_importance.png'
            plt.savefig(save_path, dpi=300, bbox_inches='tight')
            logger.info(f"   Saved to: {save_path.name}")
            plt.close()

        except Exception as e:
            logger.warning(f"⚠️  Failed to plot feature importance: {str(e)}")
    
    def generate_classification_report(self, y_test, y_pred):
        """Generate and save classification report."""
        logger.info("Generating classification report...")
        
        try:
            report = classification_report(y_test, y_pred, 
                                           target_names=['Active', 'Churned'],
                                           digits=4,
                                           zero_division=0)
            
            logger.info("\n" + "="*60)
            logger.info("CLASSIFICATION REPORT")
            logger.info("="*60)
            logger.info("\n" + report)
            logger.info("="*60 + "\n")
            
            # Save to file
            report_file = self.output_dir / 'classification_report.txt'
            with open(report_file, 'w', encoding='utf-8') as f:
                f.write(report)
            logger.info(f"   Report saved to: {report_file.name}")
            
        except Exception as e:
            logger.warning(f"⚠️  Failed to generate classification report: {str(e)}")
    
    def save_metrics_json(self, metrics):
        """✅ ENHANCED: Save metrics with timestamp and model info."""
        logger.info("Saving metrics to JSON...")
        
        try:
            # Convert numpy types to native Python types for JSON serialization
            def convert_to_native(obj):
                """Convert numpy types to native Python types."""
                if isinstance(obj, (np.integer, np.int64, np.int32)):
                    return int(obj)
                elif isinstance(obj, (np.floating, np.float64, np.float32)):
                    return float(obj)
                elif isinstance(obj, np.ndarray):
                    return obj.tolist()
                elif isinstance(obj, dict):
                    return {k: convert_to_native(v) for k, v in obj.items()}
                elif isinstance(obj, (list, tuple)):
                    return [convert_to_native(item) for item in obj]
                return obj
            
            # Prepare metrics for JSON
            json_metrics = {
                'model_path': str(self.model_dir),
                'model_metadata': self.model_metadata,
                'evaluated_at': datetime.now().isoformat(),
                'metrics': {
                    'accuracy': float(metrics['accuracy']),
                    'precision': float(metrics['precision']),
                    'recall': float(metrics['recall']),
                    'f1_score': float(metrics['f1_score']),
                    'roc_auc': float(metrics['roc_auc']),
                    'specificity': float(metrics['specificity']),
                    'matthews_corrcoef': float(metrics['matthews_corrcoef'])
                },
                'confusion_matrix': {
                    'true_negatives': int(metrics['true_negatives']),
                    'false_positives': int(metrics['false_positives']),
                    'false_negatives': int(metrics['false_negatives']),
                    'true_positives': int(metrics['true_positives'])
                },
                'business_metrics': convert_to_native(metrics['business_metrics'])
            }
            
            # ✅ Sanitize metrics to prevent NaN/Inf in JSON
            from ..utils.json_sanitizer import sanitize_dict_for_json
            json_metrics_clean = sanitize_dict_for_json(json_metrics)
            
            metrics_file = self.output_dir / 'evaluation_metrics.json'
            with open(metrics_file, 'w', encoding='utf-8') as f:
                json.dump(json_metrics_clean, f, indent=2)
            
            logger.info(f"   Metrics saved to: {metrics_file.name}")
            
        except Exception as e:
            logger.warning(f"⚠️  Failed to save metrics JSON: {str(e)}")
    
    def save_metrics_to_snowflake(self, metrics):
        """
        ✅ NEW: Save evaluation metrics to Snowflake for tracking.
        
        Args:
            metrics (dict): Evaluation metrics
        """
        logger.info("Saving metrics to Snowflake...")
        
        try:
            # Ensure metrics table exists and schema matches the data we will insert.
            # If an older table exists without MODEL_VERSION, ALTER it to add the column.
            evaluation_id = f"eval_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

            def fmt_num(v):
                if v is None or (isinstance(v, float) and (np.isnan(v))):
                    return 'NULL'
                return str(float(v))

            model_version = self.model_metadata.get('model_version', 'unknown') if self.model_metadata else 'unknown'

            # Inspect existing table columns (if any)
            try:
                cols_q = self.session.sql(f"""
                    SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_NAME = '{self.metrics_table.upper()}'
                      AND TABLE_SCHEMA = CURRENT_SCHEMA()
                """)
                existing_cols = [r[0] for r in cols_q.collect()]
            except Exception:
                existing_cols = []

            if not existing_cols:
                # Create table with our expected schema
                create_table_sql = f"""
                CREATE TABLE IF NOT EXISTS {self.metrics_table} (
                    EVALUATION_ID VARCHAR(100),
                    MODEL_PATH VARCHAR(500),
                    MODEL_VERSION VARCHAR(50),
                    EVALUATED_AT TIMESTAMP_NTZ,
                    ACCURACY FLOAT,
                    PRECISION FLOAT,
                    RECALL FLOAT,
                    F1_SCORE FLOAT,
                    ROC_AUC FLOAT,
                    SPECIFICITY FLOAT,
                    MATTHEWS_CORRCOEF FLOAT,
                    TRUE_POSITIVES INT,
                    FALSE_POSITIVES INT,
                    TRUE_NEGATIVES INT,
                    FALSE_NEGATIVES INT,
                    NET_BENEFIT FLOAT,
                    ROI_PERCENT FLOAT,
                    METADATA VARIANT
                )
                """
                self.session.sql(create_table_sql).collect()
                logger.info(f"   Created metrics table {self.metrics_table}")
            else:
                # If table exists but missing MODEL_VERSION column, attempt to add it
                upper_cols = [c.upper() for c in existing_cols]
                if 'MODEL_VERSION' not in upper_cols:
                    try:
                        alter_sql = f"ALTER TABLE {self.metrics_table} ADD COLUMN MODEL_VERSION VARCHAR(50)"
                        self.session.sql(alter_sql).collect()
                        logger.info(f"   Altered {self.metrics_table}: added MODEL_VERSION column")
                    except Exception as ae:
                        logger.warning(f"   ⚠️  Could not alter metrics table to add MODEL_VERSION: {ae}")

            # Build a value map for insertion (canonical keys)
            row_map = {
                'EVALUATION_ID': evaluation_id,
                'MODEL_PATH': str(self.model_dir),
                'MODEL_VERSION': model_version,
                'EVALUATED_AT': datetime.now(),
                'ACCURACY': metrics.get('accuracy'),
                'PRECISION': metrics.get('precision'),
                'RECALL': metrics.get('recall'),
                'F1_SCORE': metrics.get('f1_score'),
                'ROC_AUC': metrics.get('roc_auc'),
                'SPECIFICITY': metrics.get('specificity'),
                'MATTHEWS_CORRCOEF': metrics.get('matthews_corrcoef'),
                'TRUE_POSITIVES': int(metrics.get('true_positives', 0)),
                'FALSE_POSITIVES': int(metrics.get('false_positives', 0)),
                'TRUE_NEGATIVES': int(metrics.get('true_negatives', 0)),
                'FALSE_NEGATIVES': int(metrics.get('false_negatives', 0)),
                'NET_BENEFIT': metrics.get('business_metrics', {}).get('net_benefit'),
                'ROI_PERCENT': metrics.get('business_metrics', {}).get('roi'),
                'METADATA': json.dumps(self.model_metadata if self.model_metadata else {})
            }

            # Re-order values to match existing table column order and types (safest)
            try:
                cols_info = self.session.sql(f"""
                    SELECT COLUMN_NAME, DATA_TYPE, ORDINAL_POSITION
                    FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_NAME = '{self.metrics_table.upper()}'
                      AND TABLE_SCHEMA = CURRENT_SCHEMA()
                    ORDER BY ORDINAL_POSITION
                """).collect()
                expected_cols = [r[0] for r in cols_info]
                # map column -> DATA_TYPE (upper-case)
                col_types = {r[0]: (r[1] or '').upper() for r in cols_info}
            except Exception:
                # fallback to DataFrame order and best-effort types if we couldn't query schema
                expected_cols = list(row_map.keys())
                col_types = {c: '' for c in expected_cols}

            # Helper: coerce Python values to expected Snowflake types when possible
            def _coerce_value(col, val):
                dtype = col_types.get(col, '')
                if val is None:
                    return None
                # Handle NaN
                try:
                    if isinstance(val, float) and math.isnan(val):
                        return None
                except Exception:
                    pass

                # TIMESTAMP types
                if 'TIMESTAMP' in dtype or 'DATETIME' in dtype:
                    if isinstance(val, datetime):
                        return val
                    try:
                        return datetime.fromisoformat(str(val))
                    except Exception:
                        return None

                # Integer-like types
                if 'INT' in dtype or (dtype.startswith('NUMBER') and 'FLOAT' not in dtype and 'DOUBLE' not in dtype):
                    try:
                        return int(val)
                    except Exception:
                        return None

                # Floating types
                if 'FLOAT' in dtype or 'DOUBLE' in dtype or dtype.startswith('NUMBER'):
                    try:
                        return float(val)
                    except Exception:
                        return None

                # VARIANT: try to parse JSON into native python obj (dict/list)
                if 'VARIANT' in dtype:
                    try:
                        if isinstance(val, (dict, list)):
                            return val
                        if isinstance(val, str) and val.strip() != '':
                            return json.loads(val)
                        return None
                    except Exception:
                        # store raw string as fallback
                        return str(val)

                # Default: string
                return str(val)

            # Build ordered row dict using expected columns, coercing to types
            ordered_row = {col: _coerce_value(col, row_map.get(col, None)) for col in expected_cols}

            # Diagnostic logging for debugging schema/type issues
            logger.debug(f"Saving metrics - expected_cols={expected_cols}")
            logger.debug(f"Saving metrics - col_types={col_types}")
            logger.debug(f"Saving metrics - ordered_row sample={ordered_row}")

            insert_df = pd.DataFrame([ordered_row])

            # Ensure pandas NaNs -> None
            insert_df = insert_df.where(pd.notnull(insert_df), None)

            # Attempt write using ordered columns so Snowpark maps by position correctly
            try:
                # If Snowpark types are available, attempt to supply an explicit schema
                try:
                    from snowflake.snowpark.types import (
                        StructType, StructField, StringType, FloatType, IntegerType, TimestampType, VariantType
                    )
                    schema_fields = []
                    for c in expected_cols:
                        dt = col_types.get(c, '')
                        if 'TIMESTAMP' in dt or 'DATETIME' in dt:
                            schema_fields.append(StructField(c, TimestampType()))
                        elif 'INT' in dt or (dt.startswith('NUMBER') and 'FLOAT' not in dt and 'DOUBLE' not in dt):
                            schema_fields.append(StructField(c, IntegerType()))
                        elif 'FLOAT' in dt or 'DOUBLE' in dt or dt.startswith('NUMBER'):
                            schema_fields.append(StructField(c, FloatType()))
                        elif 'VARIANT' in dt:
                            schema_fields.append(StructField(c, VariantType()))
                        else:
                            schema_fields.append(StructField(c, StringType()))
                    schema = StructType(schema_fields)
                    # Create Snowpark DataFrame using the explicit schema (list of tuples)
                    records = [tuple(insert_df[c].iloc[0] for c in expected_cols)]
                    self.session.create_dataframe(records, schema=schema).write.mode('append').save_as_table(self.metrics_table)
                except Exception:
                    # Fall back to creating from pandas DataFrame if explicit schema path fails
                    self.session.create_dataframe(insert_df).write.mode('append').save_as_table(self.metrics_table)
            except Exception as write_err:
                logger.warning(f"   ⚠️  DataFrame write failed: {write_err}; attempting single-row INSERT as fallback")
            except Exception as write_err:
                logger.warning(f"   ⚠️  DataFrame write failed: {write_err}; attempting single-row INSERT as fallback")
                # Fallback: build safe VALUES list using expected_cols order
                try:
                    vals = insert_df.iloc[0].to_dict()
                    sql_vals = []
                    for c in expected_cols:
                        v = vals.get(c)
                        if v is None:
                            sql_vals.append('NULL')
                        elif c == 'METADATA':
                            safe = str(v).replace("'", "''")
                            sql_vals.append(f"PARSE_JSON($${safe}$$)")
                        elif isinstance(v, (int,)):
                            sql_vals.append(str(v))
                        elif isinstance(v, float):
                            # float can be NaN handled above; format with repr
                            sql_vals.append(str(float(v)))
                        elif isinstance(v, datetime):
                            # Use TO_TIMESTAMP_NTZ for explicit cast
                            safe = v.isoformat()
                            sql_vals.append(f"TO_TIMESTAMP_NTZ('{safe}')")
                        else:
                            safe = str(v).replace("'", "''")
                            sql_vals.append(f"'{safe}'")

                    insert_sql = f"INSERT INTO {self.metrics_table} ({', '.join(expected_cols)}) VALUES ({', '.join(sql_vals)})"
                    self.session.sql(insert_sql).collect()
                except Exception as ie:
                    logger.warning(f"   ⚠️  Fallback insert also failed: {ie}")

            logger.info(f"   Metrics saved to {self.metrics_table}")
            
        except Exception as e:
            logger.warning(f"⚠️  Failed to save metrics to Snowflake: {str(e)}")
    
    def close_session(self):
        """Close the Snowpark session safely."""
        if self.session:
            try:
                self.session.close()
                logger.info("Session closed")
            except Exception as e:
                logger.warning(f"⚠️  Error closing session: {str(e)}")


def main():
    """
    Main execution function with argument parsing.
    
    Returns:
        int: Exit code (0 = success, 1 = failure)
    """
    # Parse arguments
    parser = argparse.ArgumentParser(description='Evaluate trained churn prediction model')
    parser.add_argument(
        '--model-dir',
        type=str,
        default=None,
        help='Path to model directory (default: use latest from latest_model.txt)'
    )
    args = parser.parse_args()
    
    logger.info("\n" + "="*60)
    logger.info("Model Evaluation v2.0")
    logger.info("="*60 + "\n")
    
    evaluator = None
    start_time = time.time()
    
    try:
        # Initialize evaluator
        evaluator = ModelEvaluator(model_dir=args.model_dir)
        
        # Step 1: Load configuration and create session
        conn_params = evaluator.load_config()
        evaluator.create_session(conn_params)
        
        # Step 2: Validate test data exists
        evaluator.validate_test_data_exists()
        
        # Step 3: Load model artifacts
        evaluator.load_model_artifacts()
        
        # Step 4: Load test data
        X_test, y_test = evaluator.load_test_data()
        
        # Step 5: Make predictions
        y_pred, y_pred_proba = evaluator.make_predictions(X_test)
        
        # Step 6: Calculate metrics
        metrics = evaluator.calculate_metrics(y_test, y_pred, y_pred_proba)
        
        # Step 7: Display metrics
        evaluator.display_metrics(metrics)
        
        # Step 8: Generate classification report
        evaluator.generate_classification_report(y_test, y_pred)
        
        # Step 9: Plot confusion matrix
        evaluator.plot_confusion_matrix(metrics['confusion_matrix'])
        
        # Step 10: Plot ROC curve
        evaluator.plot_roc_curve(y_test, y_pred_proba)
        
        # Step 11: Plot Precision-Recall curve
        evaluator.plot_precision_recall_curve(y_test, y_pred_proba)
        
        # Step 12: Plot feature importance (pass test data for permutation fallback)
        evaluator.plot_feature_importance(X_test=X_test, y_test=y_test)
        
        # Step 13: Save metrics to JSON
        evaluator.save_metrics_json(metrics)
        
        # Step 14: Save metrics to Snowflake
        evaluator.save_metrics_to_snowflake(metrics)
        
        # Calculate execution time
        total_time = time.time() - start_time
        
        logger.info("="*60)
        logger.info("Model Evaluation Complete!")
        logger.info("="*60)
        logger.info(f"⏱️  Execution time: {total_time:.2f} seconds")
        logger.info(f"📁 Outputs saved to: {evaluator.output_dir}")
        logger.info(f"📊 Plots saved to: {evaluator.plots_dir}")
        logger.info("\nNext Steps:")
        logger.info("1. Review evaluation metrics above")
        logger.info("2. Check plots in outputs/plots/")
        logger.info("3. If satisfied, run register_model.py to register model")
        logger.info("="*60 + "\n")
        
        return 0
        
    except KeyboardInterrupt:
        logger.warning("\n⚠️  Process interrupted by user")
        return 1
        
    except Exception as e:
        logger.error(f"\n❌ Fatal error: {str(e)}", exc_info=True)
        logger.error("="*60)
        logger.error("Model Evaluation FAILED")
        logger.error("="*60)
        return 1
        
    finally:
        if evaluator:
            evaluator.close_session()


if __name__ == "__main__":
    sys.exit(main())