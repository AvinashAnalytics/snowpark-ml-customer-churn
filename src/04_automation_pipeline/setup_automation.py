"""
Setup Snowflake Automation Pipeline

This script executes the SQL statements to set up tasks and streams,
and deploys the stored procedures for model retraining and predictions.
"""

import os
import json
import logging
from snowflake.snowpark import Session
try:
    from src.utils.config_finder import load_config_if_present
except Exception:
    from utils.config_finder import load_config_if_present

# Configure logging
logging.basicConfig(level=logging.INFO, 
                   format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def execute_sql_file(session, sql_file):
    """Execute SQL statements from a file."""
    logger.info(f"Executing SQL file: {sql_file}")
    
    # Read SQL file content
    with open(sql_file, 'r') as f:
        sql = f.read()
    
    # Split into individual statements
    statements = sql.split(';')
    
    for stmt in statements:
        stmt = stmt.strip()
        if stmt:
            try:
                logger.info(f"Executing statement:\n{stmt}")
                session.sql(stmt).collect()
                logger.info("✓ Statement executed successfully")
            except Exception as e:
                logger.error(f"Error executing statement: {str(e)}")

def main(config_path: str | None = None, dry_run: bool = False):
    # Load connection parameters
    conn_params = load_config_if_present(config_path)
    if conn_params is None:
        print("connection_config.json not found; run with --dry-run to skip connection")
        if dry_run:
            print("Dry-run mode: skipping Snowpark session creation")
            return
        return

    # Respect dry-run: do not create a Snowpark session when validating only
    if dry_run:
        logger.info("Dry-run mode: skipping Snowpark session creation")
        return

    # Create Snowpark session
    logger.info("Creating Snowpark session...")
    # config_finder returns full config; extract connection section if present
    conn_cfg = conn_params.get('connection') if isinstance(conn_params, dict) else conn_params
    session = Session.builder.configs(conn_cfg).create()

    try:
        # Execute SQL for tasks and streams (file located next to this script)
        sql_file = os.path.join(os.path.dirname(__file__), 'create_tasks_streams.sql')
        if not os.path.isabs(sql_file):
            sql_file = os.path.normpath(sql_file)
        execute_sql_file(session, sql_file)

        print("\nDeploying stored procedures...")
        # Import and execute stored procedure scripts
        import sp_retrain_model
        import sp_predict_churn

        print("\n✅ Automation pipeline setup complete!")

    finally:
        session.close()
        # No separate connection object to close; session.close() is sufficient
        print("\nSession and connection closed")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument('--config', '-c', help='Path to connection_config.json', default=None)
    parser.add_argument('--dry-run', action='store_true', help='Do not connect to Snowflake; validate SQL generation only')
    args = parser.parse_args()

    main(config_path=args.config, dry_run=args.dry_run)