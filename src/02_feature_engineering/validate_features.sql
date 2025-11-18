--------------------------------------------------------------------------------
-- Feature Validation SQL Script (PRODUCTION VERSION - STORED PROCEDURE)
-- 
-- FIXES APPLIED:
--   Fixed SnowSQL Scripting incompatibility
--   Fixed INSERT column mismatch (6 vs 7)
--   Fixed ambiguous CHURN_FLAG_SUM
--   Converted to Stored Procedure (SnowSQL-safe)
--   Added EXECUTION_TIME_MS to all inserts
--   Preserved all logic, reporting, and view
--
-- Usage:
--   CALL VALIDATE_FEATURES();
--
-- Author: AVINASH RAI | [AWA]
-- Last Updated: 2025-11-14
-- Version: 2.1 (SnowSQL + Web UI Compatible)
--------------------------------------------------------------------------------

CREATE OR REPLACE PROCEDURE VALIDATE_FEATURES()
RETURNS STRING
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    -- Variables for prerequisite checks
    rfm_exists NUMBER := 0;
    churn_exists NUMBER := 0;
    
    -- Result message
    result_message STRING := '';
BEGIN
    -- Set context
    USE ROLE CHURN_PROJECT_ROLE;
    USE WAREHOUSE CHURN_WH;
    USE DATABASE CHURN_DB;
    USE SCHEMA CHURN_SCHEMA;

    --------------------------------------------------------------------------------
    -- 0. CREATE VALIDATION RESULTS TABLE (if not exists)
    --------------------------------------------------------------------------------
    CREATE TABLE IF NOT EXISTS FEATURE_VALIDATION_RESULTS (
        VALIDATION_ID NUMBER AUTOINCREMENT,
        VALIDATION_RUN_DATE TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
        CHECK_NAME VARCHAR(200),
        CHECK_CATEGORY VARCHAR(100),
        CHECK_STATUS VARCHAR(50),  -- PASS, WARN, FAIL, INFO
        CHECK_VALUE VARIANT,
        CHECK_THRESHOLD VARIANT,
        CHECK_MESSAGE VARCHAR(5000),
        EXECUTION_TIME_MS NUMBER,
        PRIMARY KEY (VALIDATION_ID)
    )
    COMMENT = 'Stores feature validation results for tracking data quality over time';

    -- Prerequisite checks
        SELECT COUNT(*) INTO rfm_exists
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = CURRENT_SCHEMA()
      AND TABLE_NAME = 'RFM_FEATURES';

    IF (rfm_exists = 0) THEN
        INSERT INTO FEATURE_VALIDATION_RESULTS(
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_MESSAGE, EXECUTION_TIME_MS
        ) VALUES (
            'Prerequisites', 'Setup', 'FAIL', 
            'RFM_FEATURES table not found. Run compute_rfm_snowpark.py first.', NULL
        );
    END IF;

        SELECT COUNT(*) INTO churn_exists
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = CURRENT_SCHEMA()
      AND TABLE_NAME = 'CHURN_LABELS';

    IF (churn_exists = 0) THEN
        INSERT INTO FEATURE_VALIDATION_RESULTS(
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_MESSAGE, EXECUTION_TIME_MS
        ) VALUES (
            'Prerequisites', 'Setup', 'WARN', 
            'CHURN_LABELS table not found. Churn-related checks will be skipped.', NULL
        );
    ELSE
        INSERT INTO FEATURE_VALIDATION_RESULTS(
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_MESSAGE, EXECUTION_TIME_MS
        ) VALUES (
            'Prerequisites', 'Setup', 'PASS', 
            'Required tables found: RFM_FEATURES, CHURN_LABELS', NULL
        );
    END IF;

    --------------------------------------------------------------------------------
    -- 1. RFM FEATURES - BASIC STATISTICS
    --------------------------------------------------------------------------------
    INSERT INTO FEATURE_VALIDATION_RESULTS (
        CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
    )
    WITH stats AS (
        SELECT 
            COUNT(*) AS total_customers,
            COUNT(DISTINCT CUSTOMER_ID) AS unique_customers,
            MIN(RECENCY) AS min_recency,
            ROUND(AVG(RECENCY), 2) AS avg_recency,
            ROUND(MEDIAN(RECENCY), 2) AS median_recency,
            MAX(RECENCY) AS max_recency,
            ROUND(STDDEV(RECENCY), 2) AS stddev_recency,
            MIN(FREQUENCY) AS min_frequency,
            ROUND(AVG(FREQUENCY), 2) AS avg_frequency,
            MAX(FREQUENCY) AS max_frequency,
            MIN(MONETARY) AS min_monetary,
            ROUND(AVG(MONETARY), 2) AS avg_monetary,
            MAX(MONETARY) AS max_monetary
        FROM RFM_FEATURES
    )
    SELECT 
        'RFM Basic Statistics',
        'Data Quality',
        CASE 
            WHEN total_customers = 0 THEN 'FAIL'
            WHEN total_customers != unique_customers THEN 'FAIL'
            WHEN min_recency < 0 THEN 'FAIL'
            WHEN min_frequency < 1 THEN 'FAIL'
            WHEN min_monetary < 0 THEN 'FAIL'
            WHEN total_customers < 100 THEN 'WARN'
            ELSE 'PASS'
        END,
        OBJECT_CONSTRUCT(
            'total_customers', total_customers,
            'unique_customers', unique_customers,
            'avg_recency', avg_recency,
            'avg_frequency', avg_frequency,
            'avg_monetary', avg_monetary
        ),
        OBJECT_CONSTRUCT(
            'min_customers', 100,
            'min_recency', 0,
            'min_frequency', 1,
            'min_monetary', 0
        ),
        CASE 
            WHEN total_customers = 0 THEN 'CRITICAL: RFM_FEATURES table is empty'
            WHEN total_customers != unique_customers THEN 'CRITICAL: Duplicate CUSTOMER_IDs found'
            WHEN min_recency < 0 THEN 'CRITICAL: Negative recency values detected'
            WHEN min_frequency < 1 THEN 'CRITICAL: Invalid frequency values (< 1)'
            WHEN min_monetary < 0 THEN 'CRITICAL: Negative monetary values detected'
            WHEN total_customers < 100 THEN 'WARNING: Low customer count (' || total_customers || '), results may not be statistically significant'
            ELSE 'PASS: All basic statistics are valid'
        END,
        NULL
    FROM stats;

    --------------------------------------------------------------------------------
    -- 2. NULL VALUE CHECK
    --------------------------------------------------------------------------------
    INSERT INTO FEATURE_VALIDATION_RESULTS (
        CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
    )
    WITH null_counts AS (
        SELECT 
            COUNT(*) AS total_rows,
            SUM(CASE WHEN CUSTOMER_ID IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
            SUM(CASE WHEN RECENCY IS NULL THEN 1 ELSE 0 END) AS null_recency,
            SUM(CASE WHEN FREQUENCY IS NULL THEN 1 ELSE 0 END) AS null_frequency,
            SUM(CASE WHEN MONETARY IS NULL THEN 1 ELSE 0 END) AS null_monetary,
            SUM(CASE WHEN R_SCORE IS NULL THEN 1 ELSE 0 END) AS null_r_score,
            SUM(CASE WHEN F_SCORE IS NULL THEN 1 ELSE 0 END) AS null_f_score,
            SUM(CASE WHEN M_SCORE IS NULL THEN 1 ELSE 0 END) AS null_m_score,
            SUM(CASE WHEN RFM_SCORE IS NULL THEN 1 ELSE 0 END) AS null_rfm_score,
            SUM(CASE WHEN CUSTOMER_SEGMENT IS NULL THEN 1 ELSE 0 END) AS null_segment
        FROM RFM_FEATURES
    )
    SELECT 
        'Null Value Check',
        'Data Completeness',
        CASE 
            WHEN null_customer_id > 0 THEN 'FAIL'
            WHEN null_recency > 0 OR null_frequency > 0 OR null_monetary > 0 THEN 'FAIL'
            WHEN null_rfm_score > 0 OR null_segment > 0 THEN 'WARN'
            ELSE 'PASS'
        END,
        OBJECT_CONSTRUCT(
            'null_customer_id', null_customer_id,
            'null_recency', null_recency,
            'null_frequency', null_frequency,
            'null_monetary', null_monetary,
            'null_rfm_score', null_rfm_score,
            'null_segment', null_segment,
            'null_percentage', ROUND((null_recency + null_frequency + null_monetary) * 100.0 / NULLIF(total_rows * 3, 0), 2)
        ),
        OBJECT_CONSTRUCT('max_null_allowed', 0),
        CASE 
            WHEN null_customer_id > 0 THEN 'CRITICAL: ' || null_customer_id || ' NULL CUSTOMER_IDs found'
            WHEN null_recency > 0 OR null_frequency > 0 OR null_monetary > 0 THEN 
                'CRITICAL: NULL values in core RFM metrics (R:' || null_recency || ', F:' || null_frequency || ', M:' || null_monetary || ')'
            WHEN null_rfm_score > 0 OR null_segment > 0 THEN 
                'WARNING: NULL values in derived features (Score:' || null_rfm_score || ', Segment:' || null_segment || ')'
            ELSE 'PASS: No null values detected in critical columns'
        END,
        NULL
    FROM null_counts;

    --------------------------------------------------------------------------------
    -- 3. RFM SCORE DISTRIBUTION
    --------------------------------------------------------------------------------
    INSERT INTO FEATURE_VALIDATION_RESULTS (
        CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
    )
    WITH score_ranges AS (
        SELECT 
            MIN(R_SCORE) AS min_r, MAX(R_SCORE) AS max_r,
            MIN(F_SCORE) AS min_f, MAX(F_SCORE) AS max_f,
            MIN(M_SCORE) AS min_m, MAX(M_SCORE) AS max_m,
            COUNT(DISTINCT R_SCORE) AS distinct_r,
            COUNT(DISTINCT F_SCORE) AS distinct_f,
            COUNT(DISTINCT M_SCORE) AS distinct_m
        FROM RFM_FEATURES
    )
    SELECT 
        'RFM Score Range Check',
        'Feature Quality',
        CASE 
            WHEN min_r < 1 OR max_r > 5 OR min_f < 1 OR max_f > 5 OR min_m < 1 OR max_m > 5 THEN 'FAIL'
            WHEN distinct_r < 5 OR distinct_f < 5 OR distinct_m < 5 THEN 'WARN'
            ELSE 'PASS'
        END,
        OBJECT_CONSTRUCT(
            'R_range', min_r || '-' || max_r,
            'F_range', min_f || '-' || max_f,
            'M_range', min_m || '-' || max_m,
            'R_distinct', distinct_r,
            'F_distinct', distinct_f,
            'M_distinct', distinct_m
        ),
        OBJECT_CONSTRUCT('expected_range', '1-5', 'expected_distinct', 5),
        CASE 
            WHEN min_r < 1 OR max_r > 5 OR min_f < 1 OR max_f > 5 OR min_m < 1 OR max_m > 5 THEN 
                'CRITICAL: Scores outside valid range (1-5)'
            WHEN distinct_r < 5 OR distinct_f < 5 OR distinct_m < 5 THEN 
                'WARNING: Not all score levels (1-5) are represented. Consider data size or scoring logic.'
            ELSE 'PASS: Scores span full 1-5 range'
        END,
        NULL
    FROM score_ranges;

    --------------------------------------------------------------------------------
    -- 4. CUSTOMER SEGMENT DISTRIBUTION
    --------------------------------------------------------------------------------
    INSERT INTO FEATURE_VALIDATION_RESULTS (
        CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
    )
    WITH segment_stats AS (
        SELECT 
            COUNT(DISTINCT CUSTOMER_SEGMENT) AS distinct_segments,
            MAX(segment_count) AS largest_segment,
            MIN(segment_count) AS smallest_segment,
            SUM(customer_count) AS total_customers
        FROM (
            SELECT CUSTOMER_SEGMENT, COUNT(*) AS segment_count, COUNT(*) AS customer_count
            FROM RFM_FEATURES
            GROUP BY CUSTOMER_SEGMENT
        )
    )
    SELECT 
        'Segment Distribution Check',
        'Feature Quality',
        CASE 
            WHEN distinct_segments < 3 THEN 'WARN'
            WHEN largest_segment * 1.0 / NULLIF(total_customers, 0) > 0.8 THEN 'WARN'
            ELSE 'PASS'
        END,
        OBJECT_CONSTRUCT(
            'distinct_segments', distinct_segments,
            'largest_segment_size', largest_segment,
            'largest_segment_pct', ROUND(largest_segment * 100.0 / NULLIF(total_customers, 0), 2)
        ),
        OBJECT_CONSTRUCT('min_segments', 5, 'max_single_segment_pct', 80),
        CASE 
            WHEN distinct_segments < 3 THEN 
                'WARNING: Only ' || distinct_segments || ' segments created. Expected 7-8 segments.'
            WHEN largest_segment * 1.0 / NULLIF(total_customers, 0) > 0.8 THEN 
                'WARNING: One segment contains >80% of customers. Segmentation may be too coarse.'
            ELSE 'PASS: Segments are well distributed'
        END,
        NULL
    FROM segment_stats;

    --------------------------------------------------------------------------------
    -- 5. CHURN LABEL DISTRIBUTION (if table exists)
    --------------------------------------------------------------------------------
    IF (churn_exists > 0) THEN
        INSERT INTO FEATURE_VALIDATION_RESULTS (
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
        )
        SELECT 
            'Churn Label Distribution',
            'Label Quality',
            CASE 
                WHEN churn_rate < 5 THEN 'WARN'
                WHEN churn_rate > 50 THEN 'WARN'
                WHEN churn_rate >= 10 AND churn_rate <= 40 THEN 'PASS'
                ELSE 'INFO'
            END,
            OBJECT_CONSTRUCT(
                'total_customers', total_customers,
                'churned_customers', churned_customers,
                'active_customers', active_customers,
                'churn_rate_pct', churn_rate
            ),
            OBJECT_CONSTRUCT('ideal_churn_rate_min', 10, 'ideal_churn_rate_max', 40),
            CASE 
                WHEN churn_rate < 5 THEN 
                    'WARNING: Very low churn rate (' || ROUND(churn_rate, 2) || '%). Check threshold settings.'
                WHEN churn_rate > 50 THEN 
                    'WARNING: Very high churn rate (' || ROUND(churn_rate, 2) || '%). Check threshold settings.'
                WHEN churn_rate >= 10 AND churn_rate <= 40 THEN 
                    'PASS: Churn rate (' || ROUND(churn_rate, 2) || '%) is within normal range'
                ELSE 
                    'INFO: Churn rate is ' || ROUND(churn_rate, 2) || '%'
            END,
            NULL
        FROM (
            SELECT 
                COUNT(*) AS total_customers,
                SUM(CHURN_FLAG) AS churned_customers,
                COUNT(*) - SUM(CHURN_FLAG) AS active_customers,
                ROUND(AVG(CHURN_FLAG) * 100, 2) AS churn_rate
            FROM CHURN_LABELS
        );
    END IF;

    --------------------------------------------------------------------------------
    -- 6. CHURN FLAG AGREEMENT ANALYSIS
    --------------------------------------------------------------------------------
    IF (churn_exists > 0) THEN
        INSERT INTO FEATURE_VALIDATION_RESULTS (
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
        )
        WITH labelled AS (
            SELECT *,
                COALESCE(CHURN_FLAG_SIMPLE,0) + COALESCE(CHURN_FLAG_BEHAVIORAL,0) + COALESCE(CHURN_FLAG_RFM,0) AS CHURN_FLAG_SUM_CALC
            FROM CHURN_LABELS
        ),
        agreement_stats AS (
            SELECT 
                SUM(COALESCE(CHURN_FLAG_SIMPLE,0)) AS churned_simple,
                SUM(COALESCE(CHURN_FLAG_BEHAVIORAL,0)) AS churned_behavioral,
                SUM(COALESCE(CHURN_FLAG_RFM,0)) AS churned_rfm,
                SUM(COALESCE(CHURN_FLAG,0)) AS churned_ensemble,
                COUNT(*) AS total_customers,
                SUM(CASE WHEN CHURN_FLAG_SUM_CALC = 3 THEN 1 ELSE 0 END) AS unanimous_churn,
                SUM(CASE WHEN CHURN_FLAG_SUM_CALC = 0 THEN 1 ELSE 0 END) AS unanimous_active,
                SUM(CASE WHEN CHURN_FLAG_SUM_CALC = 1 THEN 1 ELSE 0 END) AS high_disagreement
            FROM labelled
        )
        SELECT 
            'Churn Method Agreement',
            'Label Quality',
            CASE 
                WHEN high_disagreement * 100.0 / NULLIF(total_customers, 0) > 40 THEN 'WARN'
                WHEN ABS(churned_simple - churned_behavioral) * 100.0 / NULLIF(total_customers, 0) > 30 THEN 'WARN'
                ELSE 'PASS'
            END,
            OBJECT_CONSTRUCT(
                'simple_churn_rate', ROUND(churned_simple * 100.0 / NULLIF(total_customers, 0), 2),
                'behavioral_churn_rate', ROUND(churned_behavioral * 100.0 / NULLIF(total_customers, 0), 2),
                'rfm_churn_rate', ROUND(churned_rfm * 100.0 / NULLIF(total_customers, 0), 2),
                'ensemble_churn_rate', ROUND(churned_ensemble * 100.0 / NULLIF(total_customers, 0), 2),
                'unanimous_agreement_pct', ROUND((unanimous_churn + unanimous_active) * 100.0 / NULLIF(total_customers, 0), 2),
                'high_disagreement_pct', ROUND(high_disagreement * 100.0 / NULLIF(total_customers, 0), 2)
            ),
            OBJECT_CONSTRUCT('max_disagreement_pct', 40, 'max_method_variance', 30),
            CASE 
                WHEN high_disagreement * 100.0 / NULLIF(total_customers, 0) > 40 THEN 
                    'WARNING: High disagreement between methods (' || ROUND(high_disagreement * 100.0 / NULLIF(total_customers, 0), 2) || '%).'
                WHEN ABS(churned_simple - churned_behavioral) * 100.0 / NULLIF(total_customers, 0) > 30 THEN 
                    'WARNING: Large variance between simple and behavioral methods.'
                ELSE 
                    'PASS: Methods show reasonable agreement'
            END,
            NULL
        FROM agreement_stats;
    END IF;

    --------------------------------------------------------------------------------
    -- 7. CORRELATION ANALYSIS
    --------------------------------------------------------------------------------
    IF (churn_exists > 0) THEN
        INSERT INTO FEATURE_VALIDATION_RESULTS (
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
        )
        WITH correlations AS (
            SELECT 
                ROUND(CORR(r.RECENCY, c.CHURN_FLAG), 3) AS recency_churn_corr,
                ROUND(CORR(r.FREQUENCY, c.CHURN_FLAG), 3) AS frequency_churn_corr,
                ROUND(CORR(r.MONETARY, c.CHURN_FLAG), 3) AS monetary_churn_corr,
                ROUND(CORR(r.RFM_SCORE, c.CHURN_FLAG), 3) AS rfm_score_churn_corr,
                ROUND(CORR(r.R_SCORE, c.CHURN_FLAG), 3) AS r_score_churn_corr
            FROM RFM_FEATURES r
            JOIN CHURN_LABELS c ON r.CUSTOMER_ID = c.CUSTOMER_ID
        )
        SELECT 
            'RFM-Churn Correlation',
            'Feature Quality',
            CASE 
                WHEN ABS(recency_churn_corr) < 0.05 AND ABS(frequency_churn_corr) < 0.05 THEN 'FAIL'
                WHEN ABS(recency_churn_corr) < 0.15 THEN 'WARN'
                WHEN recency_churn_corr < 0 THEN 'WARN'
                ELSE 'PASS'
            END,
            OBJECT_CONSTRUCT(
                'recency_correlation', recency_churn_corr,
                'frequency_correlation', frequency_churn_corr,
                'monetary_correlation', monetary_churn_corr,
                'rfm_score_correlation', rfm_score_churn_corr,
                'r_score_correlation', r_score_churn_corr
            ),
            OBJECT_CONSTRUCT('min_abs_correlation', 0.15, 'expected_recency_sign', 'positive'),
            CASE 
                WHEN ABS(recency_churn_corr) < 0.05 AND ABS(frequency_churn_corr) < 0.05 THEN 
                    'CRITICAL: Very weak correlations. Review feature engineering.'
                WHEN ABS(recency_churn_corr) < 0.15 THEN 
                    'WARNING: Weak recency correlation (' || recency_churn_corr || ').'
                WHEN recency_churn_corr < 0 THEN 
                    'WARNING: Negative recency correlation. Check scoring logic.'
                ELSE 
                    'PASS: Correlations within acceptable range'
            END,
            NULL
        FROM correlations;
    END IF;

    --------------------------------------------------------------------------------
    -- 8. OUTLIER DETECTION
    --------------------------------------------------------------------------------
    INSERT INTO FEATURE_VALIDATION_RESULTS (
        CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
    )
    WITH stats AS (
        SELECT 
            AVG(RECENCY) AS avg_r, STDDEV(RECENCY) AS std_r,
            AVG(FREQUENCY) AS avg_f, STDDEV(FREQUENCY) AS std_f,
            AVG(MONETARY) AS avg_m, STDDEV(MONETARY) AS std_m,
            COUNT(*) AS total_rows
        FROM RFM_FEATURES
    ),
    outliers AS (
        SELECT 
            SUM(CASE WHEN ABS(r.RECENCY - s.avg_r) > 3 * s.std_r THEN 1 ELSE 0 END) AS recency_outliers,
            SUM(CASE WHEN ABS(r.FREQUENCY - s.avg_f) > 3 * s.std_f THEN 1 ELSE 0 END) AS frequency_outliers,
            SUM(CASE WHEN ABS(r.MONETARY - s.avg_m) > 3 * s.std_m THEN 1 ELSE 0 END) AS monetary_outliers,
            s.total_rows
        FROM RFM_FEATURES r
        CROSS JOIN stats s
        GROUP BY s.total_rows
    )
    SELECT 
        'Outlier Detection (3σ)',
        'Data Quality',
        CASE 
            WHEN (recency_outliers + frequency_outliers + monetary_outliers) * 100.0 / NULLIF(total_rows * 3, 0) > 5 THEN 'WARN'
            ELSE 'PASS'
        END,
        OBJECT_CONSTRUCT(
            'recency_outliers', recency_outliers,
            'frequency_outliers', frequency_outliers,
            'monetary_outliers', monetary_outliers,
            'total_outliers', recency_outliers + frequency_outliers + monetary_outliers,
            'outlier_percentage', ROUND((recency_outliers + frequency_outliers + monetary_outliers) * 100.0 / NULLIF(total_rows * 3, 0), 2)
        ),
        OBJECT_CONSTRUCT('max_outlier_pct', 5),
        CASE 
            WHEN (recency_outliers + frequency_outliers + monetary_outliers) * 100.0 / NULLIF(total_rows * 3, 0) > 5 THEN 
                'WARNING: High outlier percentage (' || ROUND((recency_outliers + frequency_outliers + monetary_outliers) * 100.0 / NULLIF(total_rows * 3, 0), 2) || '%).'
            ELSE 
                'PASS: Outliers within acceptable range (<5%)'
        END,
        NULL
    FROM outliers;

    --------------------------------------------------------------------------------
    -- 9. CHURN BY SEGMENT VALIDATION
    --------------------------------------------------------------------------------
    IF (churn_exists > 0) THEN
        INSERT INTO FEATURE_VALIDATION_RESULTS (
            CHECK_NAME, CHECK_CATEGORY, CHECK_STATUS, CHECK_VALUE, CHECK_THRESHOLD, CHECK_MESSAGE, EXECUTION_TIME_MS
        )
        WITH segment_churn AS (
            SELECT 
                c.CUSTOMER_SEGMENT,
                COUNT(*) AS total,
                SUM(c.CHURN_FLAG) AS churned,
                ROUND(AVG(c.CHURN_FLAG) * 100, 2) AS churn_rate
            FROM CHURN_LABELS c
            GROUP BY c.CUSTOMER_SEGMENT
        ),
        validation AS (
            SELECT 
                MAX(CASE WHEN CUSTOMER_SEGMENT = 'Lost Customers' THEN churn_rate ELSE 0 END) AS lost_churn_rate,
                MAX(CASE WHEN CUSTOMER_SEGMENT = 'Champions' THEN churn_rate ELSE 0 END) AS champion_churn_rate,
                MAX(CASE WHEN CUSTOMER_SEGMENT = 'At Risk' THEN churn_rate ELSE 0 END) AS at_risk_churn_rate
            FROM segment_churn
        )
        SELECT 
            'Segment-Churn Alignment',
            'Business Logic',
            CASE 
                WHEN lost_churn_rate < 50 THEN 'WARN'
                WHEN champion_churn_rate > 20 THEN 'WARN'
                WHEN lost_churn_rate < at_risk_churn_rate THEN 'FAIL'
                ELSE 'PASS'
            END,
            OBJECT_CONSTRUCT(
                'lost_customers_churn_rate', lost_churn_rate,
                'champions_churn_rate', champion_churn_rate,
                'at_risk_churn_rate', at_risk_churn_rate
            ),
            OBJECT_CONSTRUCT(
                'expected_lost_churn_min', 50,
                'expected_champion_churn_max', 20,
                'expected_order', 'Lost > At Risk > Champions'
            ),
            CASE 
                WHEN lost_churn_rate < 50 THEN 
                    'WARNING: "Lost Customers" churn rate (' || lost_churn_rate || '%) is lower than expected.'
                WHEN champion_churn_rate > 20 THEN 
                    'WARNING: "Champions" churn rate (' || champion_churn_rate || '%) is higher than expected.'
                WHEN lost_churn_rate < at_risk_churn_rate THEN 
                    'CRITICAL: "Lost Customers" have lower churn than "At Risk".'
                ELSE 
                    'PASS: Segment churn rates align with business logic'
            END,
            NULL
        FROM validation;
    END IF;

    --------------------------------------------------------------------------------
    -- 10. VALIDATION SUMMARY REPORT (VIEW)
    --------------------------------------------------------------------------------
    CREATE OR REPLACE VIEW VW_LATEST_VALIDATION_REPORT AS
    WITH latest_run AS (
        SELECT MAX(VALIDATION_RUN_DATE) AS run_date
        FROM FEATURE_VALIDATION_RESULTS
    )
    SELECT 
        v.VALIDATION_ID,
        v.VALIDATION_RUN_DATE,
        v.CHECK_CATEGORY,
        v.CHECK_NAME,
        v.CHECK_STATUS,
        v.CHECK_MESSAGE,
        v.CHECK_VALUE,
        v.CHECK_THRESHOLD
    FROM FEATURE_VALIDATION_RESULTS v
    CROSS JOIN latest_run l
    WHERE v.VALIDATION_RUN_DATE = l.run_date
    ORDER BY 
        CASE v.CHECK_STATUS WHEN 'FAIL' THEN 1 WHEN 'WARN' THEN 2 WHEN 'PASS' THEN 3 WHEN 'INFO' THEN 4 ELSE 5 END,
        v.CHECK_CATEGORY, v.CHECK_NAME;

    result_message := 'Validation complete. View: VW_LATEST_VALIDATION_REPORT';
    RETURN result_message;
END;
$$;