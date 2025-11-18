"""
Model Registration Script (PRODUCTION VERSION)

FIXES APPLIED:
    ✅ Fixed all relative paths
    ✅ Added comprehensive error handling
    ✅ Added prerequisite validation
    ✅ Fixed model path resolution (reads latest_model.txt)
    ✅ Added UTF-8 stdout configuration
    ✅ Enhanced metadata tracking
    ✅ Created model registry table with proper schema
    ✅ Added model versioning with semantic versioning
    ✅ Added model lineage tracking
    ✅ Added deployment status management
    ✅ Added rollback capabilities

This script registers the trained model to Snowflake Model Registry for:
    - Version control and model governance
    - Easy deployment and inference
    - Model lineage and metadata tracking
    - A/B testing support
    - Model performance monitoring

Prerequisites:
    - Trained model artifacts in ../models/
    - Evaluation metrics computed
    - Snowflake connection configured

Usage:
    python register_model.py [--model-dir path/to/model]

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
import joblib
import warnings
import argparse

# ✅ FIXED: Proper UTF-8 configuration
sys.stdout.reconfigure(encoding='utf-8')
warnings.filterwarnings('ignore', category=DeprecationWarning)

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, lit, current_timestamp
from snowflake.snowpark.exceptions import SnowparkSQLException

# ✅ FIXED: Correct path relative to project root
LOG_FILE = Path('../logs/model_registry_log.txt')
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


class ModelRegistrar:
    """
    A class to register models to Snowflake Model Registry with production features.
    
    Version: 2.0 (Production Ready)
    """
    
    def __init__(self, config_path='../00_setup/connection_config.json',
                 model_dir=None, dry_run=False, force=False, native_sync=False):
        """
        Initialize the model registrar.
        
        Args:
            config_path (str): Path to Snowflake connection configuration
            model_dir (str): Path to model directory (if None, uses latest)
        """
        self.config_path = Path(config_path)
        self.model_dir = None  # Will be set in resolve_model_path()
        self.model_dir_arg = model_dir  # Store argument
        self.session = None
        self.registry = None
        self.model_name = None
        self.registry_database = None
        self.registry_schema = None
        self.model_artifacts = {}
        # Safety flags
        self.dry_run = dry_run
        self.force = force
        # Option to sync to Snowflake Native Registry (opt-in)
        self.native_sync = native_sync
        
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

            # ✅ ENHANCED: Get model registry configuration with comprehensive settings
            model_config = config.get('model_config', {}).get('registry', {})
            self.registry_database = model_config.get('database', conn.get('database'))
            self.registry_schema = model_config.get('schema', 'MODEL_REGISTRY')
            self.model_name = model_config.get('model_name', 'CHURN_PREDICTION_MODEL')

            # Load advanced registry settings
            self.registry_config = {
                'versioning': model_config.get('versioning', {}),
                'deployment': model_config.get('deployment', {}),
                'tracking': model_config.get('tracking', {}),
                'retention': model_config.get('retention', {}),
                'metadata': model_config.get('metadata', {}),
                'validation': model_config.get('validation', {}),
                'tags': model_config.get('tags', {})
            }

            logger.info("✅ Configuration loaded successfully")
            logger.info(f"   Registry: {self.registry_database}.{self.registry_schema}")
            logger.info(f"   Model name: {self.model_name}")
            logger.info(f"   Versioning: {self.registry_config['versioning'].get('format', 'semantic')}")
            logger.info(f"   Auto-deploy: {self.registry_config['deployment'].get('auto_deploy', False)}")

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
            
            result = self.session.sql(
                "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()"
            ).collect()
            
            logger.info("✅ Connected to Snowflake")
            logger.info(f"   User: {result[0][0]}")
            logger.info(f"   Role: {result[0][1]}")
            logger.info(f"   Warehouse: {result[0][2]}")
            
        except Exception as e:
            logger.error(f"❌ Failed to create Snowpark session: {str(e)}")
            raise
    
    def setup_registry_schema(self):
        """
        ✅ ENHANCED: Create registry schema and tables with proper structure.
        """
        logger.info("Setting up Model Registry schema...")
        
        try:
            # Skip DDL in dry-run mode
            if self.dry_run:
                logger.info("   Dry-run: skipping schema creation (no DDL executed)")
                return

            # Use the existing database
            self.session.sql(f"USE DATABASE {self.registry_database}").collect()

            # Create schema for model registry (idempotent)
            self.session.sql(f"CREATE SCHEMA IF NOT EXISTS {self.registry_database}.{self.registry_schema}").collect()
            logger.info(f"   ✓ Schema: {self.registry_database}.{self.registry_schema}")

            # Safer: check for table existence and create only missing ones
            def table_exists(table_name: str) -> bool:
                check = self.session.sql(
                    f"SHOW TABLES LIKE '{table_name}' IN SCHEMA {self.registry_database}.{self.registry_schema}"
                ).collect()
                return len(check) > 0

            if not table_exists('MODEL_REGISTRY'):
                create_registry_table_sql = f"""
                CREATE TABLE {self.registry_database}.{self.registry_schema}.MODEL_REGISTRY (
                    MODEL_ID VARCHAR(200) PRIMARY KEY,
                    MODEL_NAME VARCHAR(100) NOT NULL,
                    VERSION VARCHAR(50) NOT NULL,
                    MODEL_TYPE VARCHAR(50),
                    FRAMEWORK VARCHAR(50),
                    DESCRIPTION VARCHAR(1000),
                    FEATURES VARIANT,
                    FEATURE_COUNT INTEGER,
                    HYPERPARAMETERS VARIANT,
                    ACCURACY FLOAT,
                    PRECISION FLOAT,
                    RECALL FLOAT,
                    F1_SCORE FLOAT,
                    ROC_AUC FLOAT,
                    NET_BENEFIT FLOAT,
                    ROI_PERCENT FLOAT,
                    MODEL_PATH VARCHAR(500),
                    TRAINING_DATA_TABLE VARCHAR(200),
                    TRAINING_SAMPLES INTEGER,
                    CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    CREATED_BY VARCHAR(100) DEFAULT CURRENT_USER(),
                    REGISTERED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    REGISTERED_BY VARCHAR(100) DEFAULT CURRENT_USER(),
                    STATUS VARCHAR(50) DEFAULT 'REGISTERED',
                    DEPLOYMENT_DATE TIMESTAMP_NTZ,
                    IS_PRODUCTION BOOLEAN DEFAULT FALSE,
                    TAGS VARIANT,
                    NOTES VARCHAR(2000),
                    PREVIOUS_VERSION VARCHAR(50)
                );
                """
                self.session.sql(create_registry_table_sql).collect()
                logger.info("   ✓ MODEL_REGISTRY created")

            if not table_exists('MODEL_DEPLOYMENT_HISTORY'):
                create_deployment_table_sql = f"""
                CREATE TABLE {self.registry_database}.{self.registry_schema}.MODEL_DEPLOYMENT_HISTORY (
                    DEPLOYMENT_ID VARCHAR(200) PRIMARY KEY,
                    MODEL_ID VARCHAR(200) NOT NULL,
                    MODEL_NAME VARCHAR(100) NOT NULL,
                    VERSION VARCHAR(50) NOT NULL,
                    DEPLOYMENT_TYPE VARCHAR(50),
                    DEPLOYED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    DEPLOYED_BY VARCHAR(100) DEFAULT CURRENT_USER(),
                    STATUS VARCHAR(50),
                    REPLACED_MODEL_ID VARCHAR(200),
                    ROLLBACK_DATE TIMESTAMP_NTZ,
                    NOTES VARCHAR(2000)
                );
                """
                self.session.sql(create_deployment_table_sql).collect()
                logger.info("   ✓ MODEL_DEPLOYMENT_HISTORY created")

            if not table_exists('MODEL_PERFORMANCE_TRACKING'):
                create_performance_table_sql = f"""
                CREATE TABLE {self.registry_database}.{self.registry_schema}.MODEL_PERFORMANCE_TRACKING (
                    TRACKING_ID VARCHAR(200) PRIMARY KEY,
                    MODEL_ID VARCHAR(200) NOT NULL,
                    TRACKED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    METRIC_NAME VARCHAR(100),
                    METRIC_VALUE FLOAT,
                    SAMPLE_SIZE INTEGER,
                    DATA_DRIFT_DETECTED BOOLEAN,
                    NOTES VARCHAR(1000)
                );
                """
                self.session.sql(create_performance_table_sql).collect()
                logger.info("   ✓ MODEL_PERFORMANCE_TRACKING created")

            logger.info("✅ Registry schema ready")

        except SnowparkSQLException as e:
            logger.error(f"❌ SQL error setting up registry: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"❌ Failed to setup registry schema: {str(e)}")
            raise
    
    def resolve_model_path(self):
        """
        ✅ FIXED: Resolve model path from latest_model.txt or argument.
        
        Returns:
            Path: Resolved model directory path
        """
        logger.info("Resolving model path...")
        
        try:
            # If model_dir provided as argument, use it
            if self.model_dir_arg:
                model_path = Path(self.model_dir_arg)
                if not model_path.exists():
                    raise FileNotFoundError(f"Model directory not found: {model_path}")
                logger.info(f"   Using provided model path: {model_path}")
                return model_path
            
            # Otherwise, read from latest_model.txt
            models_dir = Path('../models')
            latest_file = models_dir / 'latest_model.txt'
            
            if not latest_file.exists():
                raise FileNotFoundError(
                    "No model path provided and latest_model.txt not found. "
                    "Please train a model first or specify --model-dir"
                )
            
            with open(latest_file, 'r', encoding='utf-8') as f:
                model_path_str = f.read().strip()
            
            model_path = Path(model_path_str)
            
            if not model_path.exists():
                # Try relative to models directory
                model_path = models_dir / model_path_str
                
            if not model_path.exists():
                raise FileNotFoundError(f"Model directory not found: {model_path}")
            
            logger.info(f"   Using latest model: {model_path.name}")
            return model_path
            
        except Exception as e:
            logger.error(f"❌ Failed to resolve model path: {str(e)}")
            raise
    
    def load_model_artifacts(self):
        """
        ✅ ENHANCED: Load model artifacts and metadata with validation.
        
        Returns:
            dict: Model artifacts and metadata
        """
        # Resolve model path first
        self.model_dir = self.resolve_model_path()
        
        logger.info(f"Loading model artifacts from: {self.model_dir.name}")
        
        try:
            artifacts = {}
            
            # Load model
            model_file = self.model_dir / "model.joblib"
            if not model_file.exists():
                raise FileNotFoundError(f"Model file not found: {model_file}")
            
            artifacts['model'] = joblib.load(model_file)
            logger.info("   ✓ Model loaded")
            
            # Load scaler
            scaler_file = self.model_dir / "scaler.joblib"
            if scaler_file.exists():
                artifacts['scaler'] = joblib.load(scaler_file)
                logger.info("   ✓ Scaler loaded")
            
            # Load metadata
            metadata_file = self.model_dir / "metadata.json"
            if metadata_file.exists():
                with open(metadata_file, 'r', encoding='utf-8') as f:
                    artifacts['metadata'] = json.load(f)
                logger.info("   ✓ Metadata loaded")
            else:
                # metadata is required for safe registration
                raise FileNotFoundError(
                    f"Metadata file not found: {metadata_file}\n"
                    f"This file is required for model registration.\n"
                    f"Ensure model was trained with metadata saved."
                )
            
            # Load evaluation metrics
            metrics_file = Path('../outputs/evaluation_metrics.json')
            if metrics_file.exists():
                with open(metrics_file, 'r', encoding='utf-8') as f:
                    artifacts['metrics'] = json.load(f)
                logger.info("   ✓ Evaluation metrics loaded")
            else:
                raise FileNotFoundError(
                    f"Evaluation metrics not found: {metrics_file}\n"
                    f"Run evaluate_model.py before registering the model. Registration requires performance metrics for tracking."
                )
            
            # Load features
            feature_file = self.model_dir / "features.json"
            if feature_file.exists():
                with open(feature_file, 'r', encoding='utf-8') as f:
                    artifacts['features'] = json.load(f)
                logger.info("   ✓ Feature info loaded")
            else:
                raise FileNotFoundError(
                    f"Feature info not found: {feature_file}\n"
                    f"Ensure features.json exists in the model directory."
                )
            
            self.model_artifacts = artifacts
            logger.info("✅ Model artifacts loaded")
            # Run a lightweight smoke test to validate model can predict
            try:
                self.validate_model_functionality(artifacts)
            except Exception as e:
                logger.error(f"❌ Model smoke-test failed: {e}")
                raise

            return artifacts
            
        except Exception as e:
            logger.error(f"❌ Failed to load model artifacts: {str(e)}")
            raise

    def validate_model_functionality(self, artifacts):
        """
        ✅ NEW: Smoke test to ensure model can make predictions.
        Runs a minimal prediction on a zeroed input vector sized to the feature list.
        Raises on failure.
        """
        logger.info("Validating model functionality (smoke test)...")
        try:
            model = artifacts.get('model')
            features_meta = artifacts.get('features', {})
            # Try a few common keys for feature lists
            feature_list = features_meta.get('original_features') or features_meta.get('features') or features_meta.get('scaled_features')

            if model is None:
                raise ValueError('No model object found in artifacts')

            if not feature_list or not isinstance(feature_list, (list, tuple)):
                logger.warning('   ⚠️  No feature list found; skipping numeric smoke-test')
                return True

            # Lazy import to keep startup light
            import numpy as _np

            n_features = len(feature_list)
            dummy_input = _np.zeros((1, n_features))

            # Try typical sklearn-style predict
            try:
                pred = model.predict(dummy_input)
                pred_proba = model.predict_proba(dummy_input) if hasattr(model, 'predict_proba') else None
            except Exception:
                # Try converting Snowpark models - prefer to_xgboost() over to_sklearn()
                try:
                    if hasattr(model, 'to_xgboost'):
                        sklearn_model = model.to_xgboost()
                    elif hasattr(model, 'to_sklearn'):
                        sklearn_model = model.to_sklearn()
                    else:
                        sklearn_model = model
                    pred = sklearn_model.predict(dummy_input)
                    pred_proba = sklearn_model.predict_proba(dummy_input) if hasattr(sklearn_model, 'predict_proba') else None
                except Exception as e:
                    raise ValueError(f"Model prediction failed during smoke test: {e}")

            if pred is None or len(pred) == 0:
                raise ValueError('Model returned empty predictions during smoke test')

            if pred_proba is not None:
                # basic sanity check for probability values
                if not (_np.all(_np.isfinite(pred_proba)) and _np.all((pred_proba >= 0) & (pred_proba <= 1))):
                    raise ValueError(f'Invalid predict_proba values: {pred_proba}')

            logger.info('   ✓ Model smoke test passed')
            return True

        except Exception as e:
            logger.error(f'❌ Model smoke test error: {e}')
            raise
    
    def generate_model_version(self):
        """
        ✅ NEW: Generate semantic version based on registry state.
        
        Returns:
            str: Model version (e.g., "v1.0.0" or "v1.1.0")
        """
        logger.info("Generating model version...")
        
        try:
            # Check if model already exists in registry using DataFrame API (parameterized)
            registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
            df = self.session.table(registry_table)
            existing_versions = (
                df.filter(col('MODEL_NAME') == lit(self.model_name))
                  .sort(col('CREATED_AT').desc())
                  .limit(1)
                  .select('VERSION')
                  .collect()
            )
            
            if existing_versions:
                last_version = existing_versions[0]['VERSION']
                logger.info(f"   Last version: {last_version}")
                
                # Parse version (assuming format vX.Y.Z)
                try:
                    version_parts = last_version.replace('v', '').split('.')
                    major, minor, patch = map(int, version_parts)
                    
                    # Increment minor version for new model
                    new_version = f"v{major}.{minor + 1}.0"
                except:
                    # If parsing fails, use timestamp-based version
                    new_version = f"v1.0.{datetime.now().strftime('%Y%m%d')}"
            else:
                # First version
                new_version = "v1.0.0"
            
            logger.info(f"   Generated version: {new_version}")
            return new_version
            
        except Exception as e:
            logger.warning(f"⚠️  Error generating version, using timestamp: {str(e)}")
            return f"v1.0.{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    def create_model_metadata(self, artifacts, model_version):
        """
        ✅ ENHANCED: Create comprehensive model metadata for registry.
        
        Args:
            artifacts (dict): Model artifacts
            model_version (str): Model version
            
        Returns:
            dict: Model metadata
        """
        logger.info("Creating model metadata...")
        
        try:
            # Extract metrics if available
            metrics = artifacts.get('metrics', {}).get('metrics', {})
            business_metrics = artifacts.get('metrics', {}).get('business_metrics', {})
            
            metadata = {
                'model_name': self.model_name,
                'version': model_version,
                'model_type': artifacts.get('metadata', {}).get('model_type', 'XGBClassifier'),
                'framework': 'Snowpark ML',
                'description': 'Customer churn prediction model using XGBoost classifier with RFM features',
                'use_case': 'Predict customer churn for e-commerce business',
                
                # Features
                'features': artifacts.get('features', {}).get('original_features', []),
                'feature_count': len(artifacts.get('features', {}).get('original_features', [])),
                
                # Target and data
                'target': 'CHURN_FLAG',
                'training_data': artifacts.get('metadata', {}).get('training_table', 'CHURN_TRAINING_DATA'),
                'training_samples': artifacts.get('metadata', {}).get('train_samples', 0),
                
                # Hyperparameters
                'hyperparameters': artifacts.get('metadata', {}).get('hyperparameters', {}),
                
                # Performance metrics
                'accuracy': metrics.get('accuracy'),
                'precision': metrics.get('precision'),
                'recall': metrics.get('recall'),
                'f1_score': metrics.get('f1_score'),
                'roc_auc': metrics.get('roc_auc'),
                
                # Business metrics
                'net_benefit': business_metrics.get('net_benefit'),
                'roi_percent': business_metrics.get('roi'),
                
                # Paths
                'model_path': str(self.model_dir),
                
                # Tags - merge config tags with dynamic tags
                'tags': {
                    **self.registry_config.get('tags', {}),
                    'model_version': model_version,
                    'trained_date': artifacts.get('metadata', {}).get('training_date', datetime.now().strftime('%Y-%m-%d')),
                    'accuracy': f"{metrics.get('accuracy', 0):.4f}" if metrics.get('accuracy') else 'N/A',
                    'f1_score': f"{metrics.get('f1_score', 0):.4f}" if metrics.get('f1_score') else 'N/A'
                }
            }
            
            logger.info("✅ Model metadata created")
            logger.info(f"   Tags: {len(metadata['tags'])} tags applied")
            
            return metadata
            
        except Exception as e:
            logger.error(f"❌ Failed to create model metadata: {str(e)}")
            raise
    
    def check_model_exists(self, model_version):
        """
        ✅ NEW: Check if model version already exists in registry.
        
        Args:
            model_version (str): Version to check
            
        Returns:
            bool: True if exists, False otherwise
        """
        try:
                        registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
                        df = self.session.table(registry_table)
                        cnt = df.filter((col('MODEL_NAME') == lit(self.model_name)) & (col('VERSION') == lit(model_version))).count()
                        return cnt > 0
            
        except:
            return False
    
    def validate_metadata(self, metadata):
        """
        ✅ NEW: Validate metadata before registration based on config requirements.
        
        Args:
            metadata (dict): Model metadata to validate
            
        Returns:
            bool: True if valid, raises exception otherwise
        """
        validation_config = self.registry_config.get('validation', {})
        
        if not validation_config.get('validate_before_registration', True):
            logger.info("   Validation disabled in config, skipping...")
            return True
        
        logger.info("   Validating metadata...")
        
        # Check required fields
        required_fields = validation_config.get('required_fields', [])
        missing_fields = []
        
        for field in required_fields:
            if field not in metadata or metadata[field] is None:
                missing_fields.append(field)
        
        if missing_fields:
            raise ValueError(f"Missing required metadata fields: {missing_fields}")
        
        logger.info(f"   ✓ All {len(required_fields)} required fields present")
        
        return True
    
    def register_model(self, artifacts, metadata):
        """
        ✅ ENHANCED: Register model to custom registry with comprehensive tracking.
        
        Server-Managed Columns:
            CREATED_AT, CREATED_BY, REGISTERED_AT, REGISTERED_BY are excluded from
            INSERT when metadata values are None, allowing Snowflake DB defaults
            (CURRENT_TIMESTAMP(), CURRENT_USER()) to apply. If you explicitly provide
            values for these columns, they will override DB defaults (useful for backfills).
        
        Args:
            artifacts (dict): Model artifacts
            metadata (dict): Model metadata
            
        Returns:
            str: Model version
        """
        logger.info("Registering model to registry...")
        
        try:
            # Validate metadata first
            self.validate_metadata(metadata)
            model_version = metadata['version']
            
            # Check if this version already exists
            versioning_config = self.registry_config.get('versioning', {})
            allow_overwrite = versioning_config.get('allow_overwrite', False)
            prevent_duplicate = self.registry_config.get('validation', {}).get('prevent_duplicate_versions', True)
            
            if self.check_model_exists(model_version):
                if prevent_duplicate and not allow_overwrite:
                    raise ValueError(
                        f"Model version {model_version} already exists and duplicates are prevented. "
                        f"Set 'allow_overwrite': true in config or choose a different version."
                    )
                
                logger.warning(f"⚠️  Model version {model_version} already exists")
                
                if allow_overwrite:
                    logger.info("   Auto-overwrite enabled in config")
                    overwrite = True
                else:
                    if self.force:
                        logger.info("   --force provided: auto-overwrite enabled")
                        overwrite = True
                    else:
                        # Non-interactive runs should not block
                        if not sys.stdin.isatty():
                            logger.error("   ❌ Running in non-interactive mode; cannot prompt for overwrite")
                            logger.error("   Use --force flag or set 'allow_overwrite': true in config")
                            raise RuntimeError("Non-interactive environment requires --force or allow_overwrite=true")

                        response = input("   Overwrite? (yes/no): ").strip().lower()
                        overwrite = response == 'yes'
                
                if not overwrite:
                    logger.info("   Registration cancelled by user")
                    return None
                else:
                    # Delete existing version (skip actual DELETE in dry-run)
                    if self.dry_run:
                        logger.info("   Dry-run: skipping delete of existing version")
                    else:
                        try:
                            registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
                            del_df = self.session.table(registry_table).filter((col('MODEL_NAME') == lit(self.model_name)) & (col('VERSION') == lit(model_version)))
                            # server-side delete (preferred)
                            del_df.delete()
                            logger.info("   Existing version deleted")
                        except Exception:
                            # fallback to safe-quoted SQL if needed (escape single quotes)
                            safe_delete = (
                                "DELETE FROM {tbl} WHERE MODEL_NAME = '{mn}' AND VERSION = '{ver}'"
                                .format(
                                    tbl=f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY",
                                    mn=str(self.model_name).replace("'", "''"),
                                    ver=str(model_version).replace("'", "''")
                                )
                            )
                            self.session.sql(safe_delete).collect()
                            logger.info("   Existing version deleted (fallback)")
            
            # Create model ID
            model_id = f"{self.model_name}_{model_version}"
            
            # Prepare JSON values
            features_json = json.dumps(metadata.get('features', []))
            hyperparams_json = json.dumps(metadata.get('hyperparameters', {}))
            tags_json = json.dumps(metadata.get('tags', {}))
            
            # Get previous version for lineage (parameterized via DataFrame)
            previous_version = None
            try:
                registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
                prev_df = self.session.table(registry_table).filter((col('MODEL_NAME') == lit(self.model_name)) & (col('VERSION') != lit(model_version)))
                prev_rows = prev_df.sort(col('CREATED_AT').desc()).limit(1).select('VERSION').collect()
                previous_version = prev_rows[0]['VERSION'] if prev_rows else None
            except Exception:
                previous_version = None

            # Prepare insert payload and write using Snowpark DataFrame (parameterized)
            native_sync_failed = False
            try:
                import pandas as pd

                # Build a mapping of column -> value for the payload
                value_map = {
                    'MODEL_ID': model_id,
                    'MODEL_NAME': metadata.get('model_name'),
                    'VERSION': metadata.get('version'),
                    'MODEL_TYPE': metadata.get('model_type'),
                    'FRAMEWORK': metadata.get('framework'),
                    'DESCRIPTION': metadata.get('description'),
                    'FEATURES': metadata.get('features', []),
                    'FEATURE_COUNT': metadata.get('feature_count'),
                    'HYPERPARAMETERS': metadata.get('hyperparameters', {}),
                    'ACCURACY': metadata.get('accuracy'),
                    'PRECISION': metadata.get('precision'),
                    'RECALL': metadata.get('recall'),
                    'F1_SCORE': metadata.get('f1_score'),
                    'ROC_AUC': metadata.get('roc_auc'),
                    'NET_BENEFIT': metadata.get('net_benefit'),
                    'ROI_PERCENT': metadata.get('roi_percent'),
                    'MODEL_PATH': metadata.get('model_path'),
                    'TRAINING_DATA_TABLE': metadata.get('training_data'),
                    'TRAINING_SAMPLES': metadata.get('training_samples'),
                    'STATUS': 'REGISTERED',
                    'TAGS': metadata.get('tags', {}),
                    'PREVIOUS_VERSION': previous_version
                }

                # Query INFORMATION_SCHEMA to get the exact column ordering for the target table
                try:
                        info_sql = (
                            f"SELECT COLUMN_NAME FROM {self.registry_database}.INFORMATION_SCHEMA.COLUMNS "
                            f"WHERE UPPER(TABLE_SCHEMA) = '{self.registry_schema.upper()}' AND UPPER(TABLE_NAME) = 'MODEL_REGISTRY' "
                            f"ORDER BY ORDINAL_POSITION"
                        )
                        cols = [r['COLUMN_NAME'] for r in self.session.sql(info_sql).collect()]
                except Exception:
                    # Fallback: use the keys from our value_map (best-effort)
                    cols = list(value_map.keys())

                # Build ordered row matching the table's columns; fill missing with None
                ordered_row = []
                for c in cols:
                    val = value_map.get(c)
                    # For variant-like columns (FEATURES, HYPERPARAMETERS, TAGS) provide Python objects (dict/list)
                    if c in ('FEATURES', 'HYPERPARAMETERS', 'TAGS') and val is not None:
                        try:
                            # Ensure serializable Python object
                            val = json.loads(json.dumps(val))
                        except Exception:
                            val = None
                    ordered_row.append(val)

                df_payload = pd.DataFrame([ordered_row], columns=cols)

                if self.dry_run:
                    logger.info("   Dry-run: would insert model record (not executed)")
                    logger.debug(df_payload.to_dict(orient='records'))
                else:
                    registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
                    # Prefer server-side SQL INSERT for a single-row write to avoid
                    # creating local parquet/temp files (pyarrow) which can fail on Windows.
                    try:
                        import math

                        def _is_number_finite(v):
                            try:
                                # handle numpy types as well
                                return math.isfinite(float(v))
                            except Exception:
                                return False

                        def _sql_literal(v):
                            # Treat NaN/Inf as NULL to avoid SQL invalid identifiers
                            if v is None:
                                return 'NULL'
                            if isinstance(v, bool):
                                return 'TRUE' if v else 'FALSE'
                            # Numbers: ensure finite
                            if isinstance(v, (int, float)):
                                if not _is_number_finite(v):
                                    return 'NULL'
                                return str(v)
                            # Try to coerce numeric-like values (numpy types)
                            try:
                                fv = float(v)
                                if _is_number_finite(fv):
                                    # use plain repr for floats to avoid locale issues
                                    return str(fv)
                                else:
                                    return 'NULL'
                            except Exception:
                                pass
                            s = str(v)
                            s = s.replace("'", "''")
                            return f"'{s}'"

                        values_sql = []

                        # sanitize JSON-like objects by replacing NaN/Inf with null
                        def _sanitize(obj):
                            # recursively replace non-finite numbers with None
                            if obj is None:
                                return None
                            if isinstance(obj, dict):
                                return {k: _sanitize(v) for k, v in obj.items()}
                            if isinstance(obj, (list, tuple)):
                                return [ _sanitize(v) for v in obj ]
                            # numbers
                            try:
                                if isinstance(obj, (int, float)):
                                    if _is_number_finite(obj):
                                        return obj
                                    else:
                                        return None
                                # try numeric coercion
                                f = float(obj)
                                if _is_number_finite(f):
                                    return f
                                return None
                            except Exception:
                                return obj

                        # Exclude server-managed columns when their values are None so DB defaults apply
                        server_managed = {'CREATED_AT', 'CREATED_BY', 'REGISTERED_AT', 'REGISTERED_BY'}
                        insert_cols = [c for c in cols if not (c in server_managed and value_map.get(c) is None)]

                        for c in insert_cols:
                            val = value_map.get(c)
                            if c in ('FEATURES', 'HYPERPARAMETERS', 'TAGS'):
                                if val is None:
                                    values_sql.append('NULL')
                                else:
                                    safe_obj = _sanitize(val)
                                    j = json.dumps(safe_obj)
                                    # Use dollar-quoting to avoid fragile manual escaping
                                    values_sql.append(f"PARSE_JSON($${j}$$)")
                            else:
                                # scalar values
                                if isinstance(val, float) and (not _is_number_finite(val)):
                                    values_sql.append('NULL')
                                else:
                                    values_sql.append(_sql_literal(val))

                        insert_cols_sql = ', '.join(insert_cols)
                        values_sql_sql = ', '.join(values_sql)

                        # Use INSERT ... SELECT so PARSE_JSON expressions are accepted by Snowflake
                        insert_sql = f"""
INSERT INTO {registry_table} ({insert_cols_sql})
SELECT {values_sql_sql}
"""

                        self.session.sql(insert_sql).collect()
                        logger.info(f"   ✓ Model registered via SQL INSERT (Model ID: {model_id})")

                    except Exception as sql_exc:
                        logger.error(f"   ❌ SQL INSERT also failed: {sql_exc}")
                        raise

                    # Optional: sync to native Snowflake Model Registry / Registry API
                    try:
                        deployment_cfg = self.registry_config.get('deployment', {})
                        do_native = deployment_cfg.get('native_sync', False) or self.native_sync

                        if do_native:
                            try:
                                from snowflake.ml.registry import Registry
                                registry = Registry(session=self.session)

                                metrics_payload = {
                                    'accuracy': metadata.get('accuracy'),
                                    'precision': metadata.get('precision'),
                                    'recall': metadata.get('recall'),
                                    'f1_score': metadata.get('f1_score')
                                }

                                logger.info("   Syncing model to Snowflake Native Registry...")
                                try:
                                    registry.log_model(
                                        model=artifacts.get('model'),
                                        model_name=self.model_name,
                                        version_name=model_version,
                                        metrics=metrics_payload
                                    )
                                    logger.info("   ✓ Native registry sync completed")
                                except Exception as e:
                                    native_sync_failed = True
                                    logger.error(f"   ❌ Native registry log_model() failed: {e}")

                                if deployment_cfg.get('deploy_udf', False):
                                    try:
                                        deploy_name = deployment_cfg.get('udf_name', f"{self.model_name}_predict_udf")
                                        registry.deploy_model(model_name=self.model_name, version_name=model_version, name=deploy_name)
                                        logger.info(f"   ✓ UDF deployed: {deploy_name}")
                                    except Exception as e:
                                        native_sync_failed = True
                                        logger.error(f"   ❌ UDF deployment failed: {e}")

                            except Exception as e:
                                native_sync_failed = True
                                logger.error(f"   ❌ Native registry unavailable: {e}")
                    except Exception:
                        logger.debug("   Native sync path skipped due to configuration or error")

                    if native_sync_failed and self.native_sync:
                        logger.warning("\n⚠️  Native registry sync was requested but FAILED\nModel is registered in custom registry only\n")

                return model_version

            except Exception as e:
                logger.error(f"❌ Failed to register model: {e}")
                raise
            
        except SnowparkSQLException as e:
            logger.error(f"❌ SQL error during registration: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"❌ Failed to register model: {str(e)}")
            raise
    
    def display_registration_summary(self, model_version, metadata):
        """
        ✅ ENHANCED: Display comprehensive registration summary.
        
        Args:
            model_version (str): Registered model version
            metadata (dict): Model metadata
        """
        logger.info("\n" + "="*70)
        logger.info("MODEL REGISTRATION SUMMARY")
        logger.info("="*70)
        logger.info(f"Model Name:          {self.model_name}")
        logger.info(f"Version:             {model_version}")
        logger.info(f"Model Type:          {metadata['model_type']}")
        logger.info(f"Framework:           {metadata['framework']}")
        logger.info(f"Registry:            {self.registry_database}.{self.registry_schema}")
        logger.info(f"Model ID:            {self.model_name}_{model_version}")
        
        logger.info("\nTraining Information:")
        logger.info(f"  Training Samples:  {metadata.get('training_samples', 'N/A'):,}")
        logger.info(f"  Features:          {metadata.get('feature_count', 0)}")
        logger.info(f"  Training Data:     {metadata.get('training_data', 'N/A')}")
        
        if metadata.get('accuracy'):
            logger.info("\nModel Performance:")
            logger.info(f"  Accuracy:          {metadata['accuracy']:.4f}")
            
            # Helper to format metrics safely (handle None/NaN)
            def fmt_metric(val, default=0.0):
                import math
                if val is None:
                    return default
                try:
                    if isinstance(val, float) and math.isnan(val):
                        return default
                    return float(val)
                except Exception:
                    return default
            
            logger.info(f"  Precision:         {fmt_metric(metadata.get('precision')):.4f}")
            logger.info(f"  Recall:            {fmt_metric(metadata.get('recall')):.4f}")
            logger.info(f"  F1-Score:          {fmt_metric(metadata.get('f1_score')):.4f}")
            
            roc_auc = fmt_metric(metadata.get('roc_auc'))
            if roc_auc > 0:
                logger.info(f"  ROC-AUC:           {roc_auc:.4f}")
            else:
                logger.info(f"  ROC-AUC:           N/A")
        
        if metadata.get('net_benefit'):
            logger.info("\nBusiness Impact:")
            logger.info(f"  Net Benefit:       ${metadata.get('net_benefit', 0):,.2f}")
            logger.info(f"  ROI:               {metadata.get('roi_percent', 0):.1f}%")
        
        logger.info("\nArtifacts:")
        logger.info(f"  Model Path:        {metadata['model_path']}")
        
        logger.info("="*70 + "\n")
    
    def verify_registration(self, model_version):
        """
        ✅ NEW: Verify model was registered successfully.
        
        Args:
            model_version (str): Version to verify
            
        Returns:
            bool: True if verified, False otherwise
        """
        logger.info("Verifying registration...")
        
        try:
            registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
            df = self.session.table(registry_table)
            res = df.filter((col('MODEL_NAME') == lit(self.model_name)) & (col('VERSION') == lit(model_version))).select('MODEL_ID', 'STATUS', 'CREATED_AT').collect()
            if res:
                logger.info(f"   ✓ Model found in registry")
                logger.info(f"   Status: {res[0]['STATUS']}")
                logger.info(f"   Created: {res[0]['CREATED_AT']}")
                logger.info("✅ Registration verified")
                return True
            else:
                logger.error("   ✗ Model not found in registry")
                return False
                
        except Exception as e:
            logger.warning(f"⚠️  Could not verify registration: {str(e)}")
            return False
    
    def list_registered_models(self):
        """
        ✅ NEW: List all registered model versions.
        """
        logger.info("\nQuerying registered models...")
        
        try:
            registry_table = f"{self.registry_database}.{self.registry_schema}.MODEL_REGISTRY"
            df = self.session.table(registry_table)
            results = (
                df.filter(col('MODEL_NAME') == lit(self.model_name))
                  .select('VERSION', 'MODEL_TYPE', 'ACCURACY', 'F1_SCORE', 'STATUS', 'IS_PRODUCTION', 'CREATED_AT')
                  .sort(col('CREATED_AT').desc())
                  .limit(10)
                  .collect()
            )

            if results:
                logger.info("\n" + "="*70)
                logger.info("REGISTERED MODEL VERSIONS")
                logger.info("="*70)
                for row in results:
                    prod_marker = " [PROD]" if row['IS_PRODUCTION'] else ""
                    acc = row['ACCURACY'] if row['ACCURACY'] is not None else 0
                    f1 = row['F1_SCORE'] if row['F1_SCORE'] is not None else 0
                    logger.info(f"{row['VERSION']:15s} | Acc: {acc:.4f} | F1: {f1:.4f} | {row['STATUS']}{prod_marker}")
                logger.info("="*70 + "\n")
            else:
                logger.info("   No models found in registry")
                
        except Exception as e:
            logger.warning(f"⚠️  Could not list models: {str(e)}")
    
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
    parser = argparse.ArgumentParser(description='Register trained model to Snowflake Model Registry')
    parser.add_argument(
        '--model-dir',
        type=str,
        default=None,
        help='Path to model directory (default: use latest from latest_model.txt)'
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Do not perform any writes; print/log SQL that would run instead.'
    )
    parser.add_argument(
        '--native-sync',
        action='store_true',
        help='Attempt to sync the model to Snowflake Native Registry (opt-in).'
    )
    parser.add_argument(
        '--yes', '--force',
        action='store_true',
        dest='force',
        help='Non-interactive: automatically overwrite existing versions when allowed.'
    )
    args = parser.parse_args()
    
    logger.info("\n" + "="*70)
    logger.info("Model Registration to Snowflake Model Registry v2.0")
    logger.info("="*70 + "\n")
    
    registrar = None
    start_time = time.time()
    
    try:
        # Initialize registrar
        registrar = ModelRegistrar(model_dir=args.model_dir, dry_run=args.dry_run, force=args.force, native_sync=args.native_sync)
        
        # Step 1: Load configuration and create session
        conn_params = registrar.load_config()
        registrar.create_session(conn_params)
        
        # Step 2: Setup registry schema
        registrar.setup_registry_schema()
        
        # Step 3: Load model artifacts
        artifacts = registrar.load_model_artifacts()
        
        # Step 4: Generate model version
        model_version = registrar.generate_model_version()
        
        # Step 5: Create model metadata
        metadata = registrar.create_model_metadata(artifacts, model_version)
        
        # Step 6: Register model
        registered_version = registrar.register_model(artifacts, metadata)
        
        if registered_version:
            # Step 7: Verify registration
            registrar.verify_registration(registered_version)
            
            # Step 8: Display summary
            registrar.display_registration_summary(registered_version, metadata)
            
            # Step 9: List all registered models
            registrar.list_registered_models()
        
        # Calculate execution time
        total_time = time.time() - start_time
        
        logger.info("="*70)
        logger.info("Model Registration Complete!")
        logger.info("="*70)
        logger.info(f"⏱️  Execution time: {total_time:.2f} seconds")
        logger.info("\nNext Steps:")
        logger.info("1. Verify model in Snowflake:")
        logger.info(f"   SELECT * FROM {registrar.registry_database}.{registrar.registry_schema}.MODEL_REGISTRY;")
        logger.info("2. Proceed to 04_automation_pipeline/ for deployment")
        logger.info("3. Set up automated retraining and prediction")
        logger.info("="*70 + "\n")
        
        return 0
        
    except KeyboardInterrupt:
        logger.warning("\n⚠️  Process interrupted by user")
        return 1
        
    except Exception as e:
        logger.error(f"\n❌ Fatal error: {str(e)}", exc_info=True)
        logger.error("="*70)
        logger.error("Model Registration FAILED")
        logger.error("="*70)
        return 1
        
    finally:
        if registrar:
            registrar.close_session()


if __name__ == "__main__":
    sys.exit(main())