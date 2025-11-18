"""Setup complete automation pipeline in Snowflake."""

import logging
import snowflake.connector
from snowflake.connector.errors import ProgrammingError
import json
import os
from pathlib import Path

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

try:
    from src.utils.config_finder import load_config_if_present
except Exception:
    from utils.config_finder import load_config_if_present


def get_snowflake_connection(config_path: str | None = None):
    """Create and return a Snowflake connection.

    Uses `src.utils.config_finder` to locate the config file.
    """
    try:
        conn_params = load_config_if_present(config_path)
        if not conn_params:
            raise FileNotFoundError('connection_config.json not found')

        conn_map = {
            'user': conn_params['connection']['user'],
            'password': conn_params['connection']['password'],
            'account': conn_params['connection']['account'],
            'warehouse': conn_params['connection']['warehouse'],
            'database': conn_params['connection']['database'],
            'schema': conn_params['connection']['schema'],
            'role': conn_params['connection']['role']
        }

        # Create connection
        logging.info("Creating Snowflake connection...")
        conn = snowflake.connector.connect(**conn_map)
        logging.info(f"Snowflake Connector for Python Version: {snowflake.connector.__version__}")

        return conn
    except Exception as e:
        logging.error(f"Failed to create connection: {str(e)}")
        raise

def setup_automation_pipeline(conn):
    """Set up the automation pipeline components."""
    try:
        cursor = conn.cursor()

        # Set up context
        setup_commands = [
            "USE ROLE CHURN_PROJECT_ROLE",
            "USE WAREHOUSE CHURN_WH",
            "USE DATABASE CHURN_DB",
            "USE SCHEMA CHURN_SCHEMA"
        ]

        for cmd in setup_commands:
            logging.info(f"Executing: {cmd}")
            cursor.execute(cmd)

        # Create streams
        stream_commands = [
            """
            CREATE OR REPLACE STREAM RAW_DATA_STREAM 
            ON TABLE RAW_ONLINE_RETAIL
            COMMENT = 'Captures changes in raw retail data for automated processing'
            """,
            """
            CREATE OR REPLACE STREAM RFM_FEATURES_STREAM
            ON TABLE RFM_FEATURES
            COMMENT = 'Captures changes in RFM features'
            """
        ]

        for cmd in stream_commands:
            logging.info("Creating stream...")
            cursor.execute(cmd)
            logging.info("Stream created successfully")

        # Create tasks
        task_commands = [
            """
            CREATE OR REPLACE TASK TASK_ROOT
                WAREHOUSE = CHURN_WH
                SCHEDULE = 'USING CRON 0 * * * * America/New_York'
            AS 
            SELECT CURRENT_TIMESTAMP();
            """,
            """
            CREATE OR REPLACE TASK TASK_PREDICT_CHURN
                WAREHOUSE = CHURN_WH
                AFTER TASK_ROOT
            AS 
            CALL SP_PREDICT_CHURN();
            """,
            """
            CREATE OR REPLACE TASK TASK_RETRAIN_MODEL
                WAREHOUSE = CHURN_WH
                AFTER TASK_ROOT
            AS 
            CALL SP_RETRAIN_CHURN_MODEL();
            """
        ]

        for cmd in task_commands:
            logging.info("Creating task...")
            cursor.execute(cmd)
            logging.info("Task created successfully")

        # Resume tasks in correct order
        resume_commands = [
            "ALTER TASK TASK_ROOT SUSPEND",
            "ALTER TASK TASK_PREDICT_CHURN RESUME",
            "ALTER TASK TASK_RETRAIN_MODEL RESUME",
            "ALTER TASK TASK_ROOT RESUME"
        ]

        for cmd in resume_commands:
            logging.info(f"Executing: {cmd}")
            cursor.execute(cmd)
            logging.info("Task resumed successfully")

        logging.info("Automation pipeline setup completed successfully")

    except ProgrammingError as e:
        logging.error(f"Snowflake error: {str(e)}")
        raise
    except Exception as e:
        logging.error(f"Unexpected error: {str(e)}")
        raise
    finally:
        if cursor:
            cursor.close()

def main(config_path: str | None = None, dry_run: bool = False):
    """Main function to set up the automation pipeline."""
    conn = None
    try:
        conn = get_snowflake_connection(config_path)
        setup_automation_pipeline(conn)
        logging.info("Successfully completed automation pipeline setup")
    except Exception as e:
        logging.error(f"Failed to setup automation pipeline: {str(e)}")
        raise
    finally:
        if conn:
            conn.close()
            logging.info("Connection closed")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument('--config', '-c', help='Path to connection_config.json', default=None)
    parser.add_argument('--dry-run', action='store_true', help='Do not connect to Snowflake; validate SQL generation only')
    args = parser.parse_args()

    if args.dry_run:
        print('Dry-run: skipping Snowflake connection')
    else:
        main(config_path=args.config, dry_run=args.dry_run)