--------------------------------------------------------------------------------
-- Model Registry Management Queries
-- 
-- Useful SQL queries for managing the Snowflake Model Registry
--
-- Author: MLOps Engineering Team
-- Last Updated: 2025-01-11
--------------------------------------------------------------------------------

USE ROLE CHURN_PROJECT_ROLE;
USE WAREHOUSE CHURN_WH;
USE DATABASE CHURN_DB;
USE SCHEMA MODEL_REGISTRY;

--------------------------------------------------------------------------------
-- 1. VIEW ALL REGISTERED MODELS
--------------------------------------------------------------------------------

SELECT 
    MODEL_NAME,
    VERSION,
    MODEL_TYPE,
    FRAMEWORK,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(PRECISION, 4) as PRECISION,
    ROUND(RECALL, 4) as RECALL,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    ROUND(ROC_AUC, 4) as ROC_AUC,
    ROUND(NET_BENEFIT, 2) as NET_BENEFIT,
    STATUS,
    IS_PRODUCTION,
    CREATED_AT
FROM MODEL_REGISTRY
ORDER BY CREATED_AT DESC;

--------------------------------------------------------------------------------
-- 2. VIEW LATEST MODEL VERSION
--------------------------------------------------------------------------------

SELECT 
    MODEL_NAME,
    VERSION,
    ACCURACY,
    F1_SCORE,
    ROC_AUC,
    STATUS,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC
LIMIT 1;

--------------------------------------------------------------------------------
-- 3. COMPARE MODEL VERSIONS
--------------------------------------------------------------------------------

SELECT 
    VERSION,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(PRECISION, 4) as PRECISION,
    ROUND(RECALL, 4) as RECALL,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    ROUND(ROC_AUC, 4) as ROC_AUC,
    ROUND(NET_BENEFIT, 2) as NET_BENEFIT,
    ROUND(ROI_PERCENT, 2) as ROI_PERCENT,
    TRAINING_SAMPLES,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

--------------------------------------------------------------------------------
-- 4. VIEW MODEL FEATURES
--------------------------------------------------------------------------------

SELECT 
    MODEL_NAME,
    VERSION,
    FEATURE_COUNT,
    FEATURES,
    HYPERPARAMETERS
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC
LIMIT 1;

--------------------------------------------------------------------------------
-- 5. MARK MODEL AS PRODUCTION
--------------------------------------------------------------------------------

UPDATE MODEL_REGISTRY
SET 
    IS_PRODUCTION = TRUE,
    DEPLOYMENT_DATE = CURRENT_TIMESTAMP(),
    STATUS = 'PRODUCTION'
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND VERSION = 'v1.0.0';  -- Replace with actual version

-- Unmark previous production models
UPDATE MODEL_REGISTRY
SET 
    IS_PRODUCTION = FALSE,
    STATUS = 'ARCHIVED'
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND VERSION != 'v1.0.0'  -- Replace with actual version
  AND IS_PRODUCTION = TRUE;

--------------------------------------------------------------------------------
-- 6. VIEW DEPLOYMENT HISTORY
--------------------------------------------------------------------------------

SELECT 
    DEPLOYMENT_TYPE,
    MODEL_NAME,
    VERSION,
    STATUS,
    DEPLOYED_AT,
    DEPLOYED_BY,
    REPLACED_MODEL_ID,
    NOTES
FROM MODEL_DEPLOYMENT_HISTORY
ORDER BY DEPLOYED_AT DESC
LIMIT 20;

--------------------------------------------------------------------------------
-- 7. VIEW MODEL PERFORMANCE TRENDS
--------------------------------------------------------------------------------

SELECT 
    VERSION,
    ACCURACY,
    F1_SCORE,
    ROC_AUC,
    NET_BENEFIT,
    CREATED_AT,
    LAG(ACCURACY) OVER (ORDER BY CREATED_AT) as PREV_ACCURACY,
    ACCURACY - LAG(ACCURACY) OVER (ORDER BY CREATED_AT) as ACCURACY_CHANGE
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT;

--------------------------------------------------------------------------------
-- 8. DELETE OLD MODEL VERSIONS (Cleanup)
--------------------------------------------------------------------------------

-- View models older than 90 days that are not production
SELECT 
    MODEL_ID,
    VERSION,
    STATUS,
    CREATED_AT,
    DATEDIFF('day', CREATED_AT, CURRENT_TIMESTAMP()) as DAYS_OLD
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND IS_PRODUCTION = FALSE
  AND DATEDIFF('day', CREATED_AT, CURRENT_TIMESTAMP()) > 90
ORDER BY CREATED_AT;

-- Delete them (UNCOMMENT TO EXECUTE)
/*
DELETE FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND IS_PRODUCTION = FALSE
  AND DATEDIFF('day', CREATED_AT, CURRENT_TIMESTAMP()) > 90;
*/

--------------------------------------------------------------------------------
-- 9. CREATE MODEL PERFORMANCE DASHBOARD VIEW
--------------------------------------------------------------------------------

CREATE OR REPLACE VIEW VW_MODEL_PERFORMANCE_DASHBOARD AS
SELECT 
    MODEL_NAME,
    VERSION,
    MODEL_TYPE,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(PRECISION, 4) as PRECISION,
    ROUND(RECALL, 4) as RECALL,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    ROUND(ROC_AUC, 4) as ROC_AUC,
    ROUND(NET_BENEFIT, 2) as NET_BENEFIT,
    ROUND(ROI_PERCENT, 2) as ROI_PCT,
    FEATURE_COUNT,
    TRAINING_SAMPLES,
    STATUS,
    IS_PRODUCTION,
    CREATED_AT,
    CASE 
        WHEN IS_PRODUCTION THEN '🟢 Production'
        WHEN STATUS = 'REGISTERED' THEN '🔵 Registered'
        WHEN STATUS = 'ARCHIVED' THEN '⚪ Archived'
        ELSE '🟡 ' || STATUS
    END as STATUS_DISPLAY
FROM MODEL_REGISTRY
ORDER BY CREATED_AT DESC;

-- Query the dashboard
SELECT * FROM VW_MODEL_PERFORMANCE_DASHBOARD;

--------------------------------------------------------------------------------
-- 10. ROLLBACK TO PREVIOUS MODEL VERSION
--------------------------------------------------------------------------------

-- Step 1: Identify current production model
SELECT 
    MODEL_ID,
    VERSION,
    STATUS,
    IS_PRODUCTION
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND IS_PRODUCTION = TRUE;

-- Step 2: Identify target version to rollback to
SELECT 
    MODEL_ID,
    VERSION,
    ACCURACY,
    F1_SCORE,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND IS_PRODUCTION = FALSE
ORDER BY CREATED_AT DESC;

-- Step 3: Perform rollback (UNCOMMENT AND UPDATE VERSIONS)
/*
BEGIN TRANSACTION;

-- Record deployment
INSERT INTO MODEL_DEPLOYMENT_HISTORY (
    DEPLOYMENT_ID,
    MODEL_ID,
    MODEL_NAME,
    VERSION,
    DEPLOYMENT_TYPE,
    STATUS,
    REPLACED_MODEL_ID,
    ROLLBACK_DATE,
    NOTES
)
SELECT 
    'rollback_' || CURRENT_TIMESTAMP()::VARCHAR,
    MODEL_ID,
    MODEL_NAME,
    VERSION,
    'ROLLBACK',
    'ACTIVE',
    (SELECT MODEL_ID FROM MODEL_REGISTRY WHERE VERSION = 'v1.1.0'),  -- Current prod
    CURRENT_TIMESTAMP(),
    'Rolled back from v1.1.0 due to performance degradation'
FROM MODEL_REGISTRY
WHERE VERSION = 'v1.0.0';  -- Target version

-- Update production flags
UPDATE MODEL_REGISTRY
SET IS_PRODUCTION = FALSE, STATUS = 'ARCHIVED'
WHERE VERSION = 'v1.1.0';

UPDATE MODEL_REGISTRY
SET IS_PRODUCTION = TRUE, STATUS = 'PRODUCTION', DEPLOYMENT_DATE = CURRENT_TIMESTAMP()
WHERE VERSION = 'v1.0.0';

COMMIT;
*/

--------------------------------------------------------------------------------
-- 11. VIEW MODEL TAGS
--------------------------------------------------------------------------------

-- View all tags for latest model
SELECT 
    MODEL_NAME,
    VERSION,
    TAGS,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC
LIMIT 1;

-- Parse and display tags in a readable format
SELECT 
    MODEL_NAME,
    VERSION,
    TAG_KEY.KEY as TAG_NAME,
    TAG_KEY.VALUE as TAG_VALUE,
    CREATED_AT
FROM MODEL_REGISTRY,
LATERAL FLATTEN(input => TAGS) TAG_KEY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC, TAG_NAME;

-- Search models by tag
SELECT 
    MODEL_NAME,
    VERSION,
    TAGS:use_case::STRING as USE_CASE,
    TAGS:algorithm::STRING as ALGORITHM,
    TAGS:owner::STRING as OWNER,
    TAGS:environment::STRING as ENVIRONMENT,
    ACCURACY,
    F1_SCORE,
    STATUS
FROM MODEL_REGISTRY
WHERE TAGS:use_case::STRING = 'churn_prediction'
  AND TAGS:environment::STRING = 'development'
ORDER BY CREATED_AT DESC;

--------------------------------------------------------------------------------
-- 12. MODEL LINEAGE TRACKING
--------------------------------------------------------------------------------

-- View model lineage (version evolution)
SELECT 
    VERSION,
    PREVIOUS_VERSION,
    ACCURACY,
    F1_SCORE,
    ROC_AUC,
    CREATED_AT,
    DATEDIFF('day', 
        LAG(CREATED_AT) OVER (ORDER BY CREATED_AT),
        CREATED_AT
    ) as DAYS_SINCE_LAST_VERSION
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT;

-- Build full lineage chain
WITH RECURSIVE MODEL_LINEAGE AS (
    -- Start with latest version
    SELECT 
        MODEL_ID,
        MODEL_NAME,
        VERSION,
        PREVIOUS_VERSION,
        ACCURACY,
        CREATED_AT,
        1 as DEPTH
    FROM MODEL_REGISTRY
    WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
      AND VERSION = (SELECT MAX(VERSION) FROM MODEL_REGISTRY WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL')
    
    UNION ALL
    
    -- Recursive: find parent versions
    SELECT 
        mr.MODEL_ID,
        mr.MODEL_NAME,
        mr.VERSION,
        mr.PREVIOUS_VERSION,
        mr.ACCURACY,
        mr.CREATED_AT,
        ml.DEPTH + 1
    FROM MODEL_REGISTRY mr
    INNER JOIN MODEL_LINEAGE ml ON mr.VERSION = ml.PREVIOUS_VERSION
    WHERE mr.MODEL_NAME = 'CHURN_PREDICTION_MODEL'
)
SELECT 
    VERSION,
    PREVIOUS_VERSION,
    ROUND(ACCURACY, 4) as ACCURACY,
    CREATED_AT,
    DEPTH as GENERATION
FROM MODEL_LINEAGE
ORDER BY DEPTH;

--------------------------------------------------------------------------------
-- 13. MODEL COMPARISON MATRIX
--------------------------------------------------------------------------------

-- Side-by-side comparison of all metrics
SELECT 
    VERSION,
    ROUND(ACCURACY, 4) as ACC,
    ROUND(PRECISION, 4) as PREC,
    ROUND(RECALL, 4) as REC,
    ROUND(F1_SCORE, 4) as F1,
    ROUND(ROC_AUC, 4) as AUC,
    ROUND(NET_BENEFIT, 0) as NET_$,
    ROUND(ROI_PERCENT, 1) as ROI,
    FEATURE_COUNT as FEATS,
    TRAINING_SAMPLES as SAMPLES,
    STATUS,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

-- Performance improvement tracking
SELECT 
    VERSION,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    ROUND(
        (ACCURACY - LAG(ACCURACY) OVER (ORDER BY CREATED_AT)) * 100, 
        2
    ) as ACC_IMPROVEMENT_PCT,
    ROUND(
        (F1_SCORE - LAG(F1_SCORE) OVER (ORDER BY CREATED_AT)) * 100, 
        2
    ) as F1_IMPROVEMENT_PCT,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT;

--------------------------------------------------------------------------------
-- 14. HYPERPARAMETER COMPARISON
--------------------------------------------------------------------------------

-- Extract and compare hyperparameters across versions
SELECT 
    VERSION,
    HYPERPARAMETERS:n_estimators::INT as N_ESTIMATORS,
    HYPERPARAMETERS:max_depth::INT as MAX_DEPTH,
    HYPERPARAMETERS:learning_rate::FLOAT as LEARNING_RATE,
    HYPERPARAMETERS:scale_pos_weight::FLOAT as SCALE_POS_WEIGHT,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

--------------------------------------------------------------------------------
-- 15. FEATURE ANALYSIS
--------------------------------------------------------------------------------

-- View feature list for each model version
SELECT 
    VERSION,
    FEATURE_COUNT,
    FEATURES,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

-- Parse and list individual features
SELECT 
    VERSION,
    FEATURE_COUNT,
    FEATURE.VALUE::STRING as FEATURE_NAME,
    FEATURE.INDEX as FEATURE_INDEX,
    ROUND(ACCURACY, 4) as MODEL_ACCURACY
FROM MODEL_REGISTRY,
LATERAL FLATTEN(input => FEATURES) FEATURE
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY VERSION DESC, FEATURE_INDEX;

--------------------------------------------------------------------------------
-- 16. PRODUCTION MODEL MONITORING
--------------------------------------------------------------------------------

-- View current production model details
SELECT 
    MODEL_ID,
    VERSION,
    MODEL_TYPE,
    FRAMEWORK,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    ROUND(ROC_AUC, 4) as ROC_AUC,
    DEPLOYMENT_DATE,
    DATEDIFF('day', DEPLOYMENT_DATE, CURRENT_TIMESTAMP()) as DAYS_IN_PRODUCTION,
    TRAINING_SAMPLES,
    FEATURE_COUNT,
    STATUS
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND IS_PRODUCTION = TRUE;

-- Check if production model needs update (performance tracking)
SELECT 
    MODEL_ID,
    VERSION,
    TRACKED_AT,
    METRIC_NAME,
    METRIC_VALUE,
    SAMPLE_SIZE,
    DATA_DRIFT_DETECTED,
    NOTES
FROM MODEL_PERFORMANCE_TRACKING
WHERE MODEL_ID LIKE 'CHURN_PREDICTION_MODEL%'
ORDER BY TRACKED_AT DESC
LIMIT 50;

--------------------------------------------------------------------------------
-- 17. MODEL REGISTRY STATISTICS
--------------------------------------------------------------------------------

-- Summary statistics
SELECT 
    COUNT(*) as TOTAL_MODELS,
    COUNT(DISTINCT VERSION) as UNIQUE_VERSIONS,
    SUM(CASE WHEN IS_PRODUCTION THEN 1 ELSE 0 END) as PRODUCTION_MODELS,
    SUM(CASE WHEN STATUS = 'REGISTERED' THEN 1 ELSE 0 END) as REGISTERED_MODELS,
    SUM(CASE WHEN STATUS = 'ARCHIVED' THEN 1 ELSE 0 END) as ARCHIVED_MODELS,
    ROUND(AVG(ACCURACY), 4) as AVG_ACCURACY,
    ROUND(MAX(ACCURACY), 4) as BEST_ACCURACY,
    ROUND(AVG(F1_SCORE), 4) as AVG_F1_SCORE,
    ROUND(MAX(F1_SCORE), 4) as BEST_F1_SCORE
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL';

-- Model registration timeline
SELECT 
    DATE_TRUNC('day', CREATED_AT) as REGISTRATION_DATE,
    COUNT(*) as MODELS_REGISTERED,
    LISTAGG(VERSION, ', ') as VERSIONS
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
GROUP BY DATE_TRUNC('day', CREATED_AT)
ORDER BY REGISTRATION_DATE DESC;

--------------------------------------------------------------------------------
-- 18. DEPLOYMENT HISTORY ANALYSIS
--------------------------------------------------------------------------------

-- View all deployments
SELECT 
    DEPLOYMENT_TYPE,
    MODEL_NAME,
    VERSION,
    STATUS,
    DEPLOYED_AT,
    DEPLOYED_BY,
    REPLACED_MODEL_ID,
    DATEDIFF('day', DEPLOYED_AT, CURRENT_TIMESTAMP()) as DAYS_SINCE_DEPLOYMENT,
    NOTES
FROM MODEL_DEPLOYMENT_HISTORY
ORDER BY DEPLOYED_AT DESC;

-- Count deployments by type
SELECT 
    DEPLOYMENT_TYPE,
    COUNT(*) as COUNT,
    MAX(DEPLOYED_AT) as LAST_DEPLOYMENT
FROM MODEL_DEPLOYMENT_HISTORY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
GROUP BY DEPLOYMENT_TYPE
ORDER BY COUNT DESC;

--------------------------------------------------------------------------------
-- 19. SEARCH AND FILTER QUERIES
--------------------------------------------------------------------------------

-- Find models by minimum performance threshold
SELECT 
    VERSION,
    ROUND(ACCURACY, 4) as ACCURACY,
    ROUND(F1_SCORE, 4) as F1_SCORE,
    ROUND(ROC_AUC, 4) as ROC_AUC,
    STATUS,
    CREATED_AT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND ACCURACY >= 0.95
  AND F1_SCORE >= 0.90
ORDER BY ACCURACY DESC, F1_SCORE DESC;

-- Find models by tag criteria
SELECT 
    VERSION,
    TAGS:owner::STRING as OWNER,
    TAGS:environment::STRING as ENVIRONMENT,
    TAGS:accuracy::STRING as TAG_ACCURACY,
    ROUND(ACCURACY, 4) as ACTUAL_ACCURACY,
    STATUS
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND TAGS:owner::STRING = 'Avinash Rai'
ORDER BY CREATED_AT DESC;

--------------------------------------------------------------------------------
-- 20. EXPORT MODEL METADATA
--------------------------------------------------------------------------------

-- Export complete model metadata for documentation
SELECT 
    MODEL_ID,
    MODEL_NAME,
    VERSION,
    MODEL_TYPE,
    FRAMEWORK,
    DESCRIPTION,
    FEATURE_COUNT,
    FEATURES,
    HYPERPARAMETERS,
    ACCURACY,
    PRECISION,
    RECALL,
    F1_SCORE,
    ROC_AUC,
    NET_BENEFIT,
    ROI_PERCENT,
    TRAINING_DATA_TABLE,
    TRAINING_SAMPLES,
    MODEL_PATH,
    STATUS,
    IS_PRODUCTION,
    DEPLOYMENT_DATE,
    TAGS,
    PREVIOUS_VERSION,
    CREATED_AT,
    CREATED_BY,
    REGISTERED_AT,
    REGISTERED_BY,
    NOTES
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

-- Export as JSON (for external tools)
SELECT 
    OBJECT_CONSTRUCT(
        'model_id', MODEL_ID,
        'version', VERSION,
        'model_type', MODEL_TYPE,
        'framework', FRAMEWORK,
        'performance', OBJECT_CONSTRUCT(
            'accuracy', ACCURACY,
            'precision', PRECISION,
            'recall', RECALL,
            'f1_score', F1_SCORE,
            'roc_auc', ROC_AUC
        ),
        'business_metrics', OBJECT_CONSTRUCT(
            'net_benefit', NET_BENEFIT,
            'roi_percent', ROI_PERCENT
        ),
        'metadata', OBJECT_CONSTRUCT(
            'features', FEATURES,
            'feature_count', FEATURE_COUNT,
            'training_samples', TRAINING_SAMPLES,
            'tags', TAGS
        ),
        'status', STATUS,
        'is_production', IS_PRODUCTION,
        'created_at', CREATED_AT
    ) as MODEL_JSON
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

--------------------------------------------------------------------------------
-- Query Complete
--------------------------------------------------------------------------------

SELECT '✅ Model Registry queries loaded successfully!' as STATUS;
SELECT '📊 20 query sections available for model management' as INFO;
SELECT 'Use sections 1-10 for basic operations, 11-20 for advanced features' as GUIDE;