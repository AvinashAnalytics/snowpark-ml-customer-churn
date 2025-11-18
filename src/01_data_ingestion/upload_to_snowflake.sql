--------------------------------------------------------------------------------
-- Snowflake Data Staging Setup
-- 
-- This script creates the necessary Snowflake objects for staging and loading
-- the Online Retail II dataset.
--
-- Objects Created:
--   - File Format for CSV/Excel data
--   - Internal Stage for data upload
--   - Raw data table
--   - Stream for change data capture
--
-- Usage:
--   Execute this script in Snowflake Web UI or via SnowSQL:
--   snowsql -c my_connection -f upload_to_snowflake.sql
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
-- 1. Create File Format for CSV Data
--------------------------------------------------------------------------------

CREATE OR REPLACE FILE FORMAT CSV_FORMAT
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    RECORD_DELIMITER = '\n'
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    TRIM_SPACE = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    ESCAPE = 'NONE'
    ESCAPE_UNENCLOSED_FIELD = '\134'
    DATE_FORMAT = 'AUTO'
    TIMESTAMP_FORMAT = 'AUTO'
    NULL_IF = ('NULL', 'null', '', 'NA', 'N/A');

SHOW FILE FORMATS LIKE 'CSV_FORMAT';

--------------------------------------------------------------------------------
-- 2. Create Internal Named Stage
--------------------------------------------------------------------------------

CREATE OR REPLACE STAGE CHURN_DATA_STAGE
    FILE_FORMAT = CSV_FORMAT
    COMMENT = 'Internal stage for Online Retail II dataset';

SHOW STAGES LIKE 'CHURN_DATA_STAGE';

--------------------------------------------------------------------------------
-- 3. Create Raw Data Table
--
-- Schema based on Online Retail II UCI dataset:
-- - Invoice: Invoice number (unique identifier for each transaction)
-- - StockCode: Product code
-- - Description: Product description
-- - Quantity: Quantity of each product per transaction
-- - InvoiceDate: Date and time of the transaction
-- - Price: Unit price of the product
-- - Customer ID: Unique customer identifier
-- - Country: Country of the customer
--------------------------------------------------------------------------------

CREATE OR REPLACE TABLE RAW_ONLINE_RETAIL (
    INVOICE VARCHAR(50),
    STOCK_CODE VARCHAR(50),
    DESCRIPTION VARCHAR(500),
    QUANTITY INTEGER,
    INVOICE_DATE TIMESTAMP_NTZ,
    PRICE DECIMAL(10, 2),
    CUSTOMER_ID VARCHAR(50),
    COUNTRY VARCHAR(100),
    -- Metadata columns
    LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    FILE_NAME VARCHAR(255)
)
COMMENT = 'Raw transactional data from Online Retail II dataset';

-- Add clustering for better query performance
ALTER TABLE RAW_ONLINE_RETAIL 
CLUSTER BY (INVOICE_DATE, CUSTOMER_ID);

SHOW TABLES LIKE 'RAW_ONLINE_RETAIL';

--------------------------------------------------------------------------------
-- 4. Create Stream for Change Data Capture (CDC)
--
-- This stream will be used in the automation pipeline to detect new data
--------------------------------------------------------------------------------

CREATE OR REPLACE STREAM RAW_DATA_STREAM 
ON TABLE RAW_ONLINE_RETAIL
COMMENT = 'Stream to capture changes in raw retail data for automated processing';

SHOW STREAMS LIKE 'RAW_DATA_STREAM';

--------------------------------------------------------------------------------
-- 5. Create Temporary Table for Initial Load Validation
--------------------------------------------------------------------------------

CREATE OR REPLACE TEMPORARY TABLE TEMP_LOAD_STATS AS
SELECT 
    'RAW_ONLINE_RETAIL' AS TABLE_NAME,
    0 AS ROW_COUNT,
    CURRENT_TIMESTAMP() AS LAST_LOADED;

--------------------------------------------------------------------------------
-- Upload Instructions (Execute Manually)
--------------------------------------------------------------------------------

/*
================================================================================
MANUAL UPLOAD STEPS (If using Snowflake Web UI):
================================================================================

Option A: Using SnowSQL (Recommended for large files)
------------------------------------------------------
1. Install SnowSQL: https://docs.snowflake.com/en/user-guide/snowsql-install-config.html

2. Configure connection in ~/.snowsql/config:
   [connections.churn_project]
   accountname = your_account
   username = your_username
   password = your_password
   dbname = CHURN_DB
   schemaname = CHURN_SCHEMA
   warehousename = CHURN_WH

3. Upload file:
   snowsql -c churn_project

   Then execute:
   PUT file://<path_to_project>/data/online_retail_II.xlsx @CHURN_DATA_STAGE AUTO_COMPRESS=TRUE;

   Or if you've converted to CSV:
   PUT file://<path_to_project>/data/online_retail_II.csv @CHURN_DATA_STAGE AUTO_COMPRESS=TRUE;


Option B: Using Snowflake Web UI
---------------------------------
1. Log into Snowflake Web UI
2. Navigate to: Databases > CHURN_DB > CHURN_SCHEMA > Stages > CHURN_DATA_STAGE
3. Click "+ Files" button
4. Upload: data/online_retail_II.csv (must convert XLSX to CSV first)
5. Verify upload with:
   LIST @CHURN_DATA_STAGE;


Option C: Using Python (Snowpark) - Recommended
------------------------------------------------
See the load_dataset_snowpark.py script which handles:
- Excel to CSV conversion
- Automatic upload to stage
- Data loading with error handling
- Data validation

================================================================================
*/

-- Verify uploaded files
LIST @CHURN_DATA_STAGE;

--------------------------------------------------------------------------------
-- 6. Create View for Data Quality Checks
--------------------------------------------------------------------------------

CREATE OR REPLACE VIEW VW_RAW_DATA_QUALITY AS
SELECT 
    COUNT(*) AS total_rows,
    COUNT(DISTINCT CUSTOMER_ID) AS unique_customers,
    COUNT(DISTINCT INVOICE) AS unique_invoices,
    MIN(INVOICE_DATE) AS earliest_date,
    MAX(INVOICE_DATE) AS latest_date,
    SUM(CASE WHEN CUSTOMER_ID IS NULL THEN 1 ELSE 0 END) AS null_customer_ids,
    SUM(CASE WHEN QUANTITY < 0 THEN 1 ELSE 0 END) AS negative_quantities,
    SUM(CASE WHEN PRICE < 0 THEN 1 ELSE 0 END) AS negative_prices,
    SUM(QUANTITY * PRICE) AS total_revenue
FROM RAW_ONLINE_RETAIL;

--------------------------------------------------------------------------------
-- 7. Grant Necessary Permissions
--------------------------------------------------------------------------------

GRANT ALL ON TABLE RAW_ONLINE_RETAIL TO ROLE CHURN_PROJECT_ROLE;
GRANT ALL ON STAGE CHURN_DATA_STAGE TO ROLE CHURN_PROJECT_ROLE;
GRANT SELECT ON STREAM RAW_DATA_STREAM TO ROLE CHURN_PROJECT_ROLE;
GRANT SELECT ON VIEW VW_RAW_DATA_QUALITY TO ROLE CHURN_PROJECT_ROLE;

--------------------------------------------------------------------------------
-- Setup Complete
--------------------------------------------------------------------------------

SELECT 'Stage setup completed successfully!' AS STATUS;

-- Display summary
SELECT 
    'Summary of Created Objects' AS INFO,
    '=========================' AS SEPARATOR
UNION ALL
SELECT 
    '1. File Format' AS INFO,
    'CSV_FORMAT' AS SEPARATOR
UNION ALL
SELECT 
    '2. Stage' AS INFO,
    'CHURN_DATA_STAGE' AS SEPARATOR
UNION ALL
SELECT 
    '3. Table' AS INFO,
    'RAW_ONLINE_RETAIL' AS SEPARATOR
UNION ALL
SELECT 
    '4. Stream' AS INFO,
    'RAW_DATA_STREAM' AS SEPARATOR
UNION ALL
SELECT 
    '5. View' AS INFO,
    'VW_RAW_DATA_QUALITY' AS SEPARATOR;

--------------------------------------------------------------------------------
-- Next Steps:
--   1. Upload data file to CHURN_DATA_STAGE
--   2. Run load_dataset_snowpark.py to load data into RAW_ONLINE_RETAIL
--   3. Verify data quality using VW_RAW_DATA_QUALITY view
--------------------------------------------------------------------------------