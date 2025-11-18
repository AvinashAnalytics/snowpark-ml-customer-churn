---
## Churn Label Creation (create_churn_labels.py)

### Overview

This script generates production-ready churn labels and a continuous churn risk score for each customer. The final binary label (`CHURN_FLAG`) is the ensemble (majority vote) of three methods:

- Simple recency threshold: `RECENCY > threshold_days` (threshold auto-calculated from the data)
- Behavioral interval: `RECENCY > expected_purchase_window` (per-customer average interval × multiplier)
- RFM-based: flags customers in high-risk segments or with low recency scores

It also computes a continuous `CHURN_RISK_SCORE` (0–100) that combines normalized RECENCY, FREQUENCY, and R_SCORE components.

### Location

`src/02_feature_engineering/create_churn_labels.py`

### Quick Start

- Dry-run (no writes; safe for development):

```powershell
cd src/02_feature_engineering
D:\\snowpark_churn_project\\00_setup\\snowpark_env_311\\Scripts\\python.exe create_churn_labels.py --no-persist
```

- Full run (writes to Snowflake):

```powershell
D:\\snowpark_churn_project\\00_setup\\snowpark_env_311\\Scripts\\python.exe create_churn_labels.py
```

### Required inputs

- `RFM_FEATURES` table (configured via `connection_config.json`). Required columns: `CUSTOMER_ID, RECENCY, FREQUENCY, MONETARY, R_SCORE, CUSTOMER_SEGMENT, CUSTOMER_LIFETIME_DAYS`.
- `connection_config.json` with Snowflake connection params and `tables` mapping.

### Example config snippet

```json
{
  "tables": {
    "rfm_features_table": "RFM_FEATURES",
    "churn_labels_table": "CHURN_LABELS"
  },
  "churn_config": {
    "simple_threshold_days": null,
    "behavioral_multiplier": 2.0,
    "single_purchase_default_days": null,
    "auto_calculate_thresholds": true,
    "ensemble_voting_threshold": 2,
    "risk_score_weights": {"recency": 0.4, "frequency": 0.3, "r_score": 0.3}
  }
}
```

### Key outputs

- The table configured in `tables.churn_labels_table` (default `CHURN_LABELS`) is overwritten with at minimum these columns:
  - `CUSTOMER_ID, RECENCY, FREQUENCY, MONETARY, RFM_SCORE, CUSTOMER_SEGMENT, CHURN_FLAG_SIMPLE, CHURN_FLAG_BEHAVIORAL, CHURN_FLAG_RFM, CHURN_FLAG_SUM, CHURN_FLAG, CHURN_CONFIDENCE, CHURN_RISK_SCORE, LABEL_CREATED_AT`

### How to interpret (short)

- If a segment (e.g., Champions) shows 0 ensemble churn, it means that segment's customers rarely meet at least 2 of the 3 methods simultaneously under the current thresholds. This is expected for highly active customers.
- `CHURN_RISK_SCORE` is continuous and may indicate elevated risk for customers who are not yet flagged by the ensemble — use it for prioritization.
- To make labels more sensitive, lower `ensemble_voting_threshold` to 1 or lower `simple_threshold_days`.

### Quick validation SQL (replace `<DB>.<SCHEMA>.<CHURN_TABLE>`)

1) Per-segment per-method counts (diagnostic):

```sql
SELECT
  CUSTOMER_SEGMENT,
  COUNT(*) AS TOTAL,
  SUM(CHURN_FLAG_SIMPLE) AS SIMPLE_CHURNED,
  SUM(CHURN_FLAG_BEHAVIORAL) AS BEHAVIORAL_CHURNED,
  SUM(CHURN_FLAG_RFM) AS RFM_CHURNED,
  SUM(CHURN_FLAG) AS ENSEMBLE_CHURNED,
  ROUND(SUM(CHURN_FLAG)*100.0/COUNT(*),2) AS ENSEMBLE_PCT
FROM <DB>.<SCHEMA>.<CHURN_TABLE>
GROUP BY CUSTOMER_SEGMENT
ORDER BY ENSEMBLE_CHURNED DESC;
```

2) Recency distribution by segment (helps validate thresholds):

```sql
SELECT
  CUSTOMER_SEGMENT,
  COUNT(*) AS TOTAL,
  ROUND(AVG(RECENCY),2) AS AVG_RECENCY,
  PERCENTILE_APPROX(RECENCY, 0.5) AS MEDIAN_RECENCY,
  PERCENTILE_APPROX(RECENCY, 0.75) AS P75_RECENCY
FROM <DB>.<SCHEMA>.<CHURN_TABLE>
GROUP BY CUSTOMER_SEGMENT
ORDER BY AVG_RECENCY DESC;
```

3) CHURN_FLAG_SUM distribution (agreement analysis):

```sql
SELECT CHURN_FLAG_SUM, COUNT(*) AS CNT
FROM <DB>.<SCHEMA>.<CHURN_TABLE>
GROUP BY CHURN_FLAG_SUM
ORDER BY CHURN_FLAG_SUM;
```

4) Risk score sanity check:

```sql
SELECT MIN(CHURN_RISK_SCORE) AS MIN_RISK, MAX(CHURN_RISK_SCORE) AS MAX_RISK,
  COUNT(*) FILTER (WHERE CHURN_RISK_SCORE IS NULL) AS NULL_COUNT,
  COUNT(*) FILTER (WHERE CHURN_RISK_SCORE < 0 OR CHURN_RISK_SCORE > 100) AS INVALID_COUNT
FROM <DB>.<SCHEMA>.<CHURN_TABLE>;
```

### Troubleshooting

- If `CHURN_LABELS` is missing or empty, run the RFM pipeline (`compute_rfm_snowpark.py`) first.
- If churn seems unexpectedly low:
  - Check the logged `simple_threshold_days` value (the script logs it). If it is very large, consider overriding in config or investigating the recency distribution.
  - Try a sensitivity test: set `ensemble_voting_threshold=1` temporarily and re-run in `--no-persist` to measure effect.

### Recommended next steps

- Add a small notebook that exports sample rows (top risk, by segment) to review with stakeholders.
- Add unit tests (`tests/test_churn_labels.py`) for weight normalization, multiplier validation, and voting logic.
- Add a CI job to run a dry-run smoke test on PRs.

---

If you'd like, I can add a short example notebook that loads `CHURN_LABELS` and plots churn rate by segment and risk-score distribution. Just say "notebook please" and I'll scaffold it.
