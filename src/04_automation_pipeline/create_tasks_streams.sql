--------------------------------------------------------------------------------
-- Snowflake Automation: Tasks and Streams
--
-- This script creates the complete automation pipeline using:
--   - Streams: To detect changes in raw data
--   - Tasks: To orchestrate automated workflows
--   - Task graphs: To manage dependencies
--
-- Automation Flow:
--   1. RAW_DATA_STREAM detects new data in RAW_ONLINE_RETAIL
--   2. TASK_CHECK_NEW_DATA checks if stream has data
--   3. TASK_REFRESH_FEATURES refreshes RFM features and churn labels
--   4. TASK_RETRAIN_MODEL retrains model (weekly)
--   5. TASK_BATCH_PREDICT generates predictions (daily)
--
-- Usage:
--   Execute this script in Snowflake Web UI or via SnowSQL
--
-- Author: MLOps Engineering Team
-- Last Updated: 2024
--------------------------------------------------------------------------------

-- Set context
USE ROLE CHURN_PROJECT_ROLE;
USE WAREHOUSE CHURN_WH;
USE DATABASE CHURN_DB;
USE SCHEMA CHURN_SCHEMA;

--------------------------------------------------------------------------------
-- Part 1: Create Streams for Change Data Capture
--------------------------------------------------------------------------------

SELECT '=== CREATING STREAMS ===' AS STEP;

-- Stream on raw data table (already created in data ingestion)
-- Recreate if needed
CREATE OR REPLACE STREAM RAW_DATA_STREAM 
ON TABLE RAW_ONLINE_RETAIL
COMMENT = 'Captures changes in raw retail data for automated processing';

-- Stream on RFM features table
CREATE OR REPLACE STREAM RFM_FEATURES_STREAM
ON TABLE RFM_FEATURES
COMMENT = 'Captures changes in RFM features';

-- Verify streams
SHOW STREAMS;

SELECT '✅ Streams created' AS STATUS;

--------------------------------------------------------------------------------
-- Part 2: Create Root Task - Check for New Data
--------------------------------------------------------------------------------

SELECT '=== CREATING ROOT TASK ===' AS STEP;

-- Task to check if stream has new data
-- This acts as a sensor task
CREATE OR REPLACE TASK TASK_CHECK_NEW_DATA
    WAREHOUSE = CHURN_WH
    SCHEDULE = 'USING CRON 0 */6 * * * America/New_York' -- Every 6 hours
    COMMENT = 'Root task: Checks for new data in stream every 6 hours'
AS
    -- This task just needs to run to trigger downstream tasks
    -- The WHEN clause on child tasks checks for actual data
    SELECT SYSTEM$STREAM_HAS_DATA('RAW_DATA_STREAM') AS has_data;

SELECT '✅ Root task created: TASK_CHECK_NEW_DATA' AS STATUS;

--------------------------------------------------------------------------------
-- Part 3: Create Feature Engineering Task
--------------------------------------------------------------------------------

SELECT '=== CREATING FEATURE ENGINEERING TASK ===' AS STEP;

-- Task to refresh RFM features when new data arrives
CREATE OR REPLACE TASK TASK_REFRESH_FEATURES
    WAREHOUSE = CHURN_WH
    AFTER TASK_CHECK_NEW_DATA
    WHEN SYSTEM$STREAM_HAS_DATA('RAW_DATA_STREAM')
    COMMENT = 'Refreshes RFM features and churn labels when new data detected'
AS
BEGIN
    -- Refresh RFM Features
    MERGE INTO RFM_FEATURES tgt
    USING (
        SELECT 
            CUSTOMER_ID,
            DATEDIFF(day, MAX(INVOICE_DATE)::DATE, CURRENT_DATE()) AS RECENCY,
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
            CURRENT_DATE() AS ANALYSIS_DATE
        FROM RAW_ONLINE_RETAIL
        WHERE CUSTOMER_ID IS NOT NULL
          AND INVOICE NOT LIKE 'C%'
          AND QUANTITY > 0
          AND PRICE > 0
        GROUP BY CUSTOMER_ID
    ) src
    ON tgt.CUSTOMER_ID = src.CUSTOMER_ID
    WHEN MATCHED THEN UPDATE SET
        tgt.RECENCY = src.RECENCY,
        tgt.FREQUENCY = src.FREQUENCY,
        tgt.MONETARY = src.MONETARY,
        tgt.AVG_ORDER_VALUE = src.AVG_ORDER_VALUE,
        tgt.MAX_ORDER_VALUE = src.MAX_ORDER_VALUE,
        tgt.MIN_ORDER_VALUE = src.MIN_ORDER_VALUE,
        tgt.TOTAL_ITEMS_PURCHASED = src.TOTAL_ITEMS_PURCHASED,
        tgt.AVG_ITEMS_PER_ORDER = src.AVG_ITEMS_PER_ORDER,
        tgt.UNIQUE_PRODUCTS = src.UNIQUE_PRODUCTS,
        tgt.CUSTOMER_LIFETIME_DAYS = src.CUSTOMER_LIFETIME_DAYS,
        tgt.LAST_PURCHASE_DATE = src.LAST_PURCHASE_DATE,
        tgt.FEATURE_CREATED_AT = src.FEATURE_CREATED_AT,
        tgt.ANALYSIS_DATE = src.ANALYSIS_DATE
    WHEN NOT MATCHED THEN INSERT (
        CUSTOMER_ID, RECENCY, FREQUENCY, MONETARY, AVG_ORDER_VALUE,
        MAX_ORDER_VALUE, MIN_ORDER_VALUE, TOTAL_ITEMS_PURCHASED,
        AVG_ITEMS_PER_ORDER, UNIQUE_PRODUCTS, CUSTOMER_LIFETIME_DAYS,
        FIRST_PURCHASE_DATE, LAST_PURCHASE_DATE, FEATURE_CREATED_AT, ANALYSIS_DATE
    ) VALUES (
        src.CUSTOMER_ID, src.RECENCY, src.FREQUENCY, src.MONETARY, src.AVG_ORDER_VALUE,
        src.MAX_ORDER_VALUE, src.MIN_ORDER_VALUE, src.TOTAL_ITEMS_PURCHASED,
        src.AVG_ITEMS_PER_ORDER, src.UNIQUE_PRODUCTS, src.CUSTOMER_LIFETIME_DAYS,
        src.FIRST_PURCHASE_DATE, src.LAST_PURCHASE_DATE, src.FEATURE_CREATED_AT, src.ANALYSIS_DATE
    );
    
    -- Update RFM Scores
    UPDATE RFM_FEATURES
    SET 
        R_SCORE = 6 - NTILE(5) OVER (ORDER BY RECENCY DESC),
        F_SCORE = NTILE(5) OVER (ORDER BY FREQUENCY ASC),
        M_SCORE = NTILE(5) OVER (ORDER BY MONETARY ASC);
    
    UPDATE RFM_FEATURES
    SET RFM_SCORE = (R_SCORE * 0.3 + F_SCORE * 0.3 + M_SCORE * 0.4);
    
    -- Refresh Churn Labels
    MERGE INTO CHURN_LABELS tgt
    USING RFM_FEATURES src
    ON tgt.CUSTOMER_ID = src.CUSTOMER_ID
    WHEN MATCHED THEN UPDATE SET
        tgt.RECENCY = src.RECENCY,
        tgt.FREQUENCY = src.FREQUENCY,
        tgt.MONETARY = src.MONETARY,
        tgt.RFM_SCORE = src.RFM_SCORE,
        tgt.CHURN_FLAG = CASE WHEN src.RECENCY > 90 THEN 1 ELSE 0 END,
        tgt.CHURN_RISK_SCORE = LEAST(100, CAST((src.RECENCY / 365.0 * 100) AS INTEGER)),
        tgt.LABEL_CREATED_AT = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
        CUSTOMER_ID, RECENCY, FREQUENCY, MONETARY, RFM_SCORE,
        CHURN_FLAG, CHURN_RISK_SCORE, LABEL_CREATED_AT
    ) VALUES (
        src.CUSTOMER_ID, src.RECENCY, src.FREQUENCY, src.MONETARY, src.RFM_SCORE,
        CASE WHEN src.RECENCY > 90 THEN 1 ELSE 0 END,
        LEAST(100, CAST((src.RECENCY / 365.0 * 100) AS INTEGER)),
        CURRENT_TIMESTAMP()
    );
END;

SELECT '✅ Feature engineering task created: TASK_REFRESH_FEATURES' AS STATUS;

--------------------------------------------------------------------------------
-- Part 4: Create Model Retraining Task
--------------------------------------------------------------------------------

SELECT '=== CREATING MODEL RETRAINING TASK ===' AS STEP;

-- Task to retrain model weekly
CREATE OR REPLACE TASK TASK_RETRAIN_MODEL
    WAREHOUSE = CHURN_WH
    SCHEDULE = 'USING CRON 0 2 * * 0 America/New_York' -- Every Sunday at 2 AM
    COMMENT = 'Retrains churn prediction model weekly'
AS
    CALL SP_RETRAIN_CHURN_MODEL(0.75);

SELECT '✅ Model retraining task created: TASK_RETRAIN_MODEL' AS STATUS;

--------------------------------------------------------------------------------
-- Part 5: Create Batch Prediction Task
--------------------------------------------------------------------------------

SELECT '=== CREATING BATCH PREDICTION TASK ===' AS STEP;

-- Task to generate predictions daily
CREATE OR REPLACE TASK TASK_BATCH_PREDICT
    WAREHOUSE = CHURN_WH
    SCHEDULE = 'USING CRON 0 3 * * * America/New_York' -- Every day at 3 AM
    COMMENT = 'Generates churn predictions for all customers daily'
AS
    CALL SP_PREDICT_CHURN(10000);

SELECT '✅ Batch prediction task created: TASK_BATCH_PREDICT' AS STATUS;

--------------------------------------------------------------------------------
-- Part 6: Create Monitoring Task
--------------------------------------------------------------------------------

SELECT '=== CREATING MONITORING TASK ===' AS STEP;

-- Task to monitor model performance and data quality
CREATE OR REPLACE TASK TASK_MONITOR_PERFORMANCE
    WAREHOUSE = CHURN_WH
    SCHEDULE = 'USING CRON 0 4 * * * America/New_York' -- Every day at 4 AM
    COMMENT = 'Monitors model performance and data quality'
AS
BEGIN
    -- Create monitoring log table if not exists
    CREATE TABLE IF NOT EXISTS MODEL_MONITORING_LOGS (
        LOG_DATE DATE,
        TOTAL_CUSTOMERS INTEGER,
        PREDICTED_CHURNERS INTEGER,
        PREDICTION_ACCURACY FLOAT,
        DATA_QUALITY_SCORE FLOAT,
        ALERT_LEVEL VARCHAR(20),
        NOTES VARCHAR(1000),
        CREATED_AT TIMESTAMP_NTZ
    );
    
    -- Calculate metrics
    INSERT INTO MODEL_MONITORING_LOGS
    SELECT 
        CURRENT_DATE() AS LOG_DATE,
        COUNT(*) AS TOTAL_CUSTOMERS,
        SUM(PREDICTED_CHURN) AS PREDICTED_CHURNERS,
        -- Calculate accuracy if actual churn is available
        CASE 
            WHEN SUM(CASE WHEN ACTUAL_CHURN IS NOT NULL THEN 1 ELSE 0 END) > 0
            THEN SUM(CASE WHEN PREDICTED_CHURN = ACTUAL_CHURN THEN 1 ELSE 0 END)::FLOAT / 
                 SUM(CASE WHEN ACTUAL_CHURN IS NOT NULL THEN 1 ELSE 0 END)
            ELSE NULL
        END AS PREDICTION_ACCURACY,
        -- Data quality score (percentage of non-null features)
        (COUNT(RECENCY) + COUNT(FREQUENCY) + COUNT(MONETARY))::FLOAT / (COUNT(*) * 3) AS DATA_QUALITY_SCORE,
        -- Alert level based on prediction rate changes
        CASE 
            WHEN SUM(PREDICTED_CHURN)::FLOAT / COUNT(*) > 0.5 THEN 'HIGH'
            WHEN SUM(PREDICTED_CHURN)::FLOAT / COUNT(*) > 0.3 THEN 'MEDIUM'
            ELSE 'LOW'
        END AS ALERT_LEVEL,
        'Automated monitoring check' AS NOTES,
        CURRENT_TIMESTAMP() AS CREATED_AT
    FROM CHURN_PREDICTIONS;
END;

SELECT '✅ Monitoring task created: TASK_MONITOR_PERFORMANCE' AS STATUS;

--------------------------------------------------------------------------------
-- Part 7: Task Dependency Graph (Alternative Setup)
--------------------------------------------------------------------------------

SELECT '=== CREATING TASK DEPENDENCY GRAPH ===' AS STEP;

-- Alternative: Create a coordinated task graph with dependencies
-- This ensures tasks run in the correct order

-- Root task (already created above)
-- TASK_CHECK_NEW_DATA (runs every 6 hours)

-- Add after dependency to refresh features task (already done above)

-- Create prediction task that depends on features being refreshed
CREATE OR REPLACE TASK TASK_PREDICT_AFTER_REFRESH
    WAREHOUSE = CHURN_WH
    AFTER TASK_REFRESH_FEATURES
    COMMENT = 'Generates predictions after features are refreshed'
AS
    CALL SP_PREDICT_CHURN(10000);

SELECT '✅ Task dependency graph created' AS STATUS;

--------------------------------------------------------------------------------
-- Part 8: View Task Graph
--------------------------------------------------------------------------------

SELECT '=== VIEWING TASK GRAPH ===' AS STEP;

-- Show all tasks
SHOW TASKS;

-- View task dependency graph
SELECT 
    NAME AS TASK_NAME,
    SCHEDULE AS SCHEDULE,
    PREDECESSORS AS DEPENDS_ON,
    STATE AS STATUS,
    COMMENT AS DESCRIPTION
FROM TABLE(INFORMATION_SCHEMA.TASK_DEPENDENTS(
    TASK_NAME => 'CHURN_DB.CHURN_SCHEMA.TASK_CHECK_NEW_DATA',
    RECURSIVE => TRUE
))
ORDER BY CREATED_ON;

--------------------------------------------------------------------------------
-- Part 9: Resume Tasks (Activate Automation)
--------------------------------------------------------------------------------

SELECT '=== RESUMING TASKS (STARTING AUTOMATION) ===' AS STEP;

-- Note: Tasks are created in SUSPENDED state by default
-- Resume tasks in dependency order (children first, then parents)

-- Resume child tasks first
ALTER TASK TASK_PREDICT_AFTER_REFRESH RESUME;
ALTER TASK TASK_REFRESH_FEATURES RESUME;

-- Resume independent tasks
ALTER TASK TASK_RETRAIN_MODEL RESUME;
ALTER TASK TASK_BATCH_PREDICT RESUME;
ALTER TASK TASK_MONITOR_PERFORMANCE RESUME;

-- Resume root task last
ALTER TASK TASK_CHECK_NEW_DATA RESUME;

SELECT '✅ All tasks resumed and active' AS STATUS;

--------------------------------------------------------------------------------
-- Part 10: Manual Task Execution (For Testing)
--------------------------------------------------------------------------------

SELECT '=== MANUAL TASK EXECUTION COMMANDS ===' AS STEP;

-- To manually execute a task (for testing):
-- EXECUTE TASK TASK_CHECK_NEW_DATA;
-- EXECUTE TASK TASK_REFRESH_FEATURES;
-- EXECUTE TASK TASK_RETRAIN_MODEL;
-- EXECUTE TASK TASK_BATCH_PREDICT;
-- EXECUTE TASK TASK_MONITOR_PERFORMANCE;

--------------------------------------------------------------------------------
-- Part 11: Task Monitoring Queries
--------------------------------------------------------------------------------

SELECT '=== TASK MONITORING QUERIES ===' AS STEP;

-- Create view for easy task monitoring
CREATE OR REPLACE VIEW VW_TASK_MONITORING AS
SELECT 
    NAME AS TASK_NAME,
    DATABASE_NAME,
    SCHEMA_NAME,
    OWNER,
    SCHEDULE,
    STATE,
    CONDITION,
    WAREHOUSE,
    CREATED_ON,
    LAST_COMMITTED_ON
FROM INFORMATION_SCHEMA.TASKS
WHERE SCHEMA_NAME = 'CHURN_SCHEMA'
ORDER BY CREATED_ON;

-- View for task run history
CREATE OR REPLACE VIEW VW_TASK_HISTORY AS
SELECT 
    NAME AS TASK_NAME,
    SCHEDULED_TIME,
    QUERY_START_TIME,
    COMPLETED_TIME,
    STATE,
    ERROR_CODE,
    ERROR_MESSAGE,
    QUERY_TEXT
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP())
))
WHERE SCHEMA_NAME = 'CHURN_SCHEMA'
ORDER BY SCHEDULED_TIME DESC;

SELECT '✅ Monitoring views created' AS STATUS;

--------------------------------------------------------------------------------
-- Part 12: Alerting Setup (Email Notifications)
--------------------------------------------------------------------------------

SELECT '=== ALERTING SETUP ===' AS STEP;

-- Create notification integration (requires ACCOUNTADMIN)
-- Uncomment and configure with your email settings

/*
USE ROLE ACCOUNTADMIN;

CREATE OR REPLACE NOTIFICATION INTEGRATION EMAIL_NOTIFICATION
    TYPE = EMAIL
    ENABLED = TRUE
    ALLOWED_RECIPIENTS = ('ml-team@yourcompany.com', 'data-ops@yourcompany.com');

USE ROLE CHURN_PROJECT_ROLE;

-- Create task that sends alerts on failures
CREATE OR REPLACE TASK TASK_ALERT_ON_FAILURE
    WAREHOUSE = CHURN_WH
    SCHEDULE = 'USING CRON 0 */2 * * * America/New_York' -- Every 2 hours
AS
BEGIN
    -- Check for failed tasks in last 2 hours
    DECLARE
        failed_tasks INTEGER;
    BEGIN
        SELECT COUNT(*) INTO :failed_tasks
        FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
            SCHEDULED_TIME_RANGE_START => DATEADD('hour', -2, CURRENT_TIMESTAMP())
        ))
        WHERE STATE = 'FAILED' AND SCHEMA_NAME = 'CHURN_SCHEMA';
        
        IF (failed_tasks > 0) THEN
            CALL SYSTEM$SEND_EMAIL(
                'EMAIL_NOTIFICATION',
                'ml-team@yourcompany.com',
                'Churn Prediction Pipeline Alert',
                'Task failures detected in the past 2 hours. Check VW_TASK_HISTORY for details.'
            );
        END IF;
    END;
END;

ALTER TASK TASK_ALERT_ON_FAILURE RESUME;
*/

SELECT 'ℹ️  Email alerting requires ACCOUNTADMIN privileges - see comments in script' AS STATUS;

--------------------------------------------------------------------------------
-- Part 13: Suspend Tasks (Stop Automation)
--------------------------------------------------------------------------------

-- To stop all automation (if needed):
/*
ALTER TASK TASK_CHECK_NEW_DATA SUSPEND;
ALTER TASK TASK_REFRESH_FEATURES SUSPEND;
ALTER TASK TASK_RETRAIN_MODEL SUSPEND;
ALTER TASK TASK_BATCH_PREDICT SUSPEND;
ALTER TASK TASK_MONITOR_PERFORMANCE SUSPEND;
ALTER TASK TASK_PREDICT_AFTER_REFRESH SUSPEND;
*/

--------------------------------------------------------------------------------
-- Summary Report
--------------------------------------------------------------------------------

SELECT '=== AUTOMATION PIPELINE SETUP COMPLETE ===' AS STEP;

SELECT 
    '🎯 Automation Pipeline Summary' AS SUMMARY,
    '================================' AS SEPARATOR
UNION ALL
SELECT 
    '✅ Streams Created:' AS SUMMARY,
    '  - RAW_DATA_STREAM' AS SEPARATOR
UNION ALL
SELECT 
    '  - RFM_FEATURES_STREAM' AS SUMMARY,
    '' AS SEPARATOR
UNION ALL
SELECT 
    '✅ Tasks Created:' AS SUMMARY,
    '  - TASK_CHECK_NEW_DATA (Every 6 hours)' AS SEPARATOR
UNION ALL
SELECT 
    '  - TASK_REFRESH_FEATURES (On new data)' AS SUMMARY,
    '' AS SEPARATOR
UNION ALL
SELECT 
    '  - TASK_RETRAIN_MODEL (Weekly)' AS SUMMARY,
    '' AS SEPARATOR
UNION ALL
SELECT 
    '  - TASK_BATCH_PREDICT (Daily)' AS SUMMARY,
    '' AS SEPARATOR
UNION ALL
SELECT 
    '  - TASK_MONITOR_PERFORMANCE (Daily)' AS SUMMARY,
    '' AS SEPARATOR
UNION ALL
SELECT 
    '✅ Monitoring Views:' AS SUMMARY,
    '  - VW_TASK_MONITORING' AS SEPARATOR
UNION ALL
SELECT 
    '  - VW_TASK_HISTORY' AS SUMMARY,
    '' AS SEPARATOR
UNION ALL
SELECT 
    '' AS SUMMARY,
    '================================' AS SEPARATOR
UNION ALL
SELECT 
    'All tasks are now ACTIVE' AS SUMMARY,
    '' AS SEPARATOR;

-- Show active tasks
SELECT 
    NAME,
    STATE,
    SCHEDULE,
    PREDECESSORS
FROM VW_TASK_MONITORING
WHERE STATE = 'started';

SELECT '✨ Automation pipeline is ready!' AS STATUS;

--------------------------------------------------------------------------------
-- Next Steps:
--   1. Monitor task execution: SELECT * FROM VW_TASK_HISTORY;
--   2. Check stream data: SELECT SYSTEM$STREAM_HAS_DATA('RAW_DATA_STREAM');
--   3. View predictions: SELECT * FROM CHURN_PREDICTIONS LIMIT 100;
--   4. Review monitoring logs: SELECT * FROM MODEL_MONITORING_LOGS;
--   5. Test manual execution: EXECUTE TASK TASK_BATCH_PREDICT;
--------------------------------------------------------------------------------