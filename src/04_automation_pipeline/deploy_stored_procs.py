"""Deploy Snowflake stored procedures for model automation."""

import os
import sys
import json
import logging
from pathlib import Path

# Configure logging
logging.basicConfig(level=logging.INFO,
                   format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def deploy_stored_proc(name, file_path, handler_name='main'):
    """Generate DDL to deploy a stored procedure from Python file.

    Args:
        name: Procedure name to create in Snowflake
        file_path: Path to the local Python file to embed
        handler_name: Top-level function name in the file that acts as handler
    """
    logger.info(f"Generating deployment SQL for stored procedure: {name}")
    
    # Read procedure content
    with open(file_path, 'r', encoding='utf-8') as f:
        content = f.read()
    
    # Add deployment command
    deployment_sql = f"""
    CREATE OR REPLACE PROCEDURE {name}()
    RETURNS string
    LANGUAGE PYTHON
    RUNTIME_VERSION = '3.11'
    PACKAGES = ('snowflake-snowpark-python', 'scikit-learn', 'pandas', 'numpy', 'xgboost')
    HANDLER = '{handler_name}'
    AS
    $$
{content}
    $$;
    """
    
    return deployment_sql

def main():
    """Deploy stored procedures for model automation."""
    logger.info("Deploying model automation stored procedures...")
    
    # Get directory paths
    current_dir = Path(__file__).parent
    sp_retrain = current_dir / 'sp_retrain_model.py'
    sp_predict = current_dir / 'sp_predict_churn.py'
    
    # Generate deployment SQL
    deploy_retrain = deploy_stored_proc('SP_RETRAIN_CHURN_MODEL', sp_retrain, handler_name='retrain_churn_model')
    deploy_predict = deploy_stored_proc('SP_PREDICT_CHURN', sp_predict, handler_name='predict_churn')
    
    # Save deployment SQL
    output_file = current_dir / 'deploy_stored_procs.sql'
    with open(output_file, 'w', encoding='utf-8') as f:
        f.write("-- Deploy Model Retraining Procedure\n")
        f.write(deploy_retrain)
        f.write("\n\n-- Deploy Prediction Procedure\n")
        f.write(deploy_predict)
    
    logger.info(f"Deployment SQL saved to: {output_file}")
    logger.info("Run this SQL in Snowflake to complete deployment")

if __name__ == "__main__":
    main()