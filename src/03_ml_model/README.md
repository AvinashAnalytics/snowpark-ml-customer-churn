# Model Evaluation (src/03_ml_model)

This directory contains the production-ready model evaluation utilities for the churn prediction pipeline. The main entrypoint is `evaluate_model.py` which loads trained model artifacts, scores a Snowflake-hosted test dataset, computes evaluation and business metrics, produces visualizations, and persists results.

**Location**: `src/03_ml_model/`

## Overview

`evaluate_model.py` performs the following steps:

- Loads configuration via the central loader (`../00_setup/connection_config.json`).
- Connects to Snowflake using Snowpark.
- Resolves model artifacts (reads `models/latest_model.txt` or `--model-dir`).
- Loads test data from the configured table (default `CHURN_TEST_DATA`) and validates that required features exist and are ordered as expected.
- Makes predictions and prediction probabilities.
- Calculates standard classification metrics (Accuracy, Precision, Recall, F1, ROC-AUC) and business metrics (net benefit, ROI) using configurable assumptions.
- Generates and saves plots to `../outputs/plots/` (confusion matrix, ROC, PR curve, feature importance).
- Persists evaluation metrics to a Snowflake table (default `MODEL_PERFORMANCE_METRICS`) using a safe DataFrame write.

## Quick Start

From the repository root:

```powershell
cd src/03_ml_model/
# Evaluate the model pointed to by latest_model.txt
D:\snowpark_churn_project\00_setup\snowpark_env_311\Scripts\python.exe evaluate_model.py

# Or evaluate a specific model directory
D:\snowpark_churn_project\00_setup\snowpark_env_311\Scripts\python.exe evaluate_model.py --model-dir ../models/churn_xgboost_model_20250111_143000/
```

## Command-line Options

- `--model-dir`: path to a specific model directory. If omitted, `latest_model.txt` under `models/` is used.

## Prerequisites

- A trained model directory under `models/` containing:
  - `model.joblib`
  - `scaler.joblib`
  - `features.json` (includes `scaled_features` and `original_features`)
  - `metadata.json` (optional but recommended; should include `model_version`)
- Test data in Snowflake table `CHURN_TEST_DATA` (or configure a different table in `connection_config.json`).
- Python dependencies: `pandas`, `numpy`, `matplotlib`, `seaborn`, `scikit-learn`, Snowpark client.

Install via:

```powershell
D:\snowpark_churn_project\00_setup\snowpark_env_311\Scripts\python.exe -m pip install -r requirements.txt
```

## Outputs

- Console logs with metrics and business summary.
- `../outputs/evaluation_metrics.json` — JSON summary of metrics and model metadata.
- Plots in `../outputs/plots/`:
  - `confusion_matrix_<model_version>.png`
  - `roc_curve_<model_version>.png`
  - `precision_recall_curve_<model_version>.png`
  - `feature_importance_<model_version>.png`
- Metrics persisted to Snowflake table `MODEL_PERFORMANCE_METRICS` (append mode).

## Configuration

The central config file `00_setup/connection_config.json` may include the following keys:

```json
{
  "connection": {
    "account": "...",
    "user": "...",
    "password": "...",
    "role": "...",
    "warehouse": "...",
    "database": "...",
    "schema": "..."
  },
  "tables": {
    "test_table": "CHURN_TEST_DATA",
    "model_metrics_table": "MODEL_PERFORMANCE_METRICS"
  },
  "business_metrics": {
    "cost_per_campaign": 50,
    "avg_churn_loss": 500
  }
}
```

Notes:
- `business_metrics` values are used to compute net benefit and ROI. Defaults are used if missing.
- Make sure Snowflake credentials and rights allow creating/appending to the metrics table.

## Safety & Validation

The evaluation script enforces the following checks to avoid silent failures:

- Strict case-insensitive exact matching of `scaled_features` from `features.json` against the test table columns. If any required feature is missing, evaluation fails with a clear diagnostic message listing expected and available columns.
- Feature order is preserved and the DataFrame columns presented to the model are renamed to match the model's expected `scaled_features` names.
- Prediction outputs are validated: predicted classes must be `{0,1}` and probabilities must be in `[0,1]`.
- Metrics persistence uses a DataFrame write rather than raw SQL to avoid SQL-injection risks.

## Performance Notes

- If the model lacks native feature importance, evaluation falls back to `permutation_importance`, which is expensive (O(n_repeats × n_features × predict_time)). The script logs a warning before running this step so users know to expect a potentially long operation.
- For iterative debugging, create a smaller `CHURN_TEST_DATA` sample table in Snowflake (e.g., 10k rows) to speed up evaluation.

## Troubleshooting

- "Model file not found" — ensure `models/latest_model.txt` exists or pass `--model-dir`.
- "Feature count mismatch..." — the test table doesn't include the expected preprocessed features; re-run feature engineering and training or correct the test table.
- "Evaluation hangs for many minutes" — check logs for the permutation-importance warning; consider reducing test set size or skipping the `plot_feature_importance()` call.

## Validation Queries (Snowflake)

```sql
-- Latest evaluations
SELECT EVALUATION_ID, MODEL_VERSION, EVALUATED_AT, ROC_AUC, F1_SCORE, NET_BENEFIT
FROM MODEL_PERFORMANCE_METRICS
ORDER BY EVALUATED_AT DESC
LIMIT 10;
```

## Examples

Evaluate the latest trained model and write metrics to Snowflake:

```powershell
D:\snowpark_churn_project\00_setup\snowpark_env_311\Scripts\python.exe evaluate_model.py
```

Evaluate a specific model directory and save plots locally:

```powershell
D:\snowpark_churn_project\00_setup\snowpark_env_311\Scripts\python.exe evaluate_model.py --model-dir ../models/churn_xgboost_model_20250111_143000/
# Check outputs:
ls ..\outputs\plots\
```

## Development & Tests

- Add unit tests for feature matching and business-metrics calculation in `tests/` (recommended).
- For CI, run an import check and a dry-run evaluation against a small sample table.

---

If you'd like, I can also:
- Patch `connection_config.json` to include the `business_metrics` defaults.
- Create `tests/test_evaluate_model.py` to assert feature mapping and ROI calculations.

