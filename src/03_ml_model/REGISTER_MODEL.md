Register Model Script — `register_model.py`
=============================================

Purpose
-------
This document summarizes `register_model.py` (production-ready) which registers a trained model into the repository's model registry tables in Snowflake. The script:
- Loads model artifacts and evaluation metrics from `../models/` and `../outputs/`.
- Generates a semantic model version.
- Inserts a registry record into the configured registry schema/table.
- Optionally syncs the model to Snowflake Native Registry and deploys a UDF.

Prerequisites
-------------
- Trained model artifacts present (e.g. `models/<model_dir>/model.joblib`, `features.json`, `metadata.json`).
- Evaluation metrics produced at `outputs/evaluation_metrics.json` (run `evaluate_model.py` first).
- Snowflake connection configured in `config/connection_config.json` or `00_setup/connection_config.json`.
- Repo venv (recommended): use `run_with_venv.ps1` on Windows.

Quick usage
-----------
From the repository root:

PowerShell (Windows):

```powershell
# run using the repo venv (recommended)
.\run_with_venv.ps1 -- -m 03_ml_model.register_model

# pass an explicit model dir
.\run_with_venv.ps1 -- src\03_ml_model\register_model.py --model-dir ..\models\my_model_dir

# dry-run (no writes)
.\run_with_venv.ps1 -- src\03_ml_model\register_model.py --dry-run

# sync to Snowflake Native Registry (opt-in)
.\run_with_venv.ps1 -- src\03_ml_model\register_model.py --native-sync
```

Bash / WSL:

```bash
./run_with_venv.sh -m 03_ml_model.register_model
```

Command-line arguments
----------------------
- `--model-dir`: Path to model directory (default: read from `models/latest_model.txt`).
- `--dry-run`: Do not perform writes; print/log SQL that would run instead.
- `--native-sync`: Attempt to sync and register the model with Snowflake Native Registry (optional).
- `--force` / `--yes`: Non-interactive; auto-overwrite existing versions when allowed.

Config keys used
----------------
`connection_config.json` (or loader) should provide `connection` (account/user/password/role/warehouse/database/schema).

Optional model registry configuration (under `model_config.registry`) — example:

```json
"model_config": {
  "registry": {
    "database": "CHURN_DB",
    "schema": "MODEL_REGISTRY",
    "model_name": "CHURN_PREDICTION_MODEL",
    "versioning": { "format": "semantic", "allow_overwrite": false },
    "deployment": { "auto_deploy": false, "native_sync": false },
    "tags": { "team": "mlops" }
  }
}
```

What the script writes
----------------------
- Creates/ensures schema and registry tables in `registry_database.registry_schema`:
  - `MODEL_REGISTRY`
  - `MODEL_DEPLOYMENT_HISTORY`
  - `MODEL_PERFORMANCE_TRACKING`
- Inserts a row into `MODEL_REGISTRY` with metadata, metrics, VARIANT fields for features/hyperparameters/tags.

Verification queries
--------------------
Run these in Snowflake (Snowsql or UI) after registration:

```sql
-- Inspect registry schema & types
SELECT COLUMN_NAME, DATA_TYPE, ORDINAL_POSITION
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME = 'MODEL_REGISTRY'
  AND TABLE_SCHEMA = 'MODEL_REGISTRY'
  AND TABLE_CATALOG = CURRENT_DATABASE()
ORDER BY ORDINAL_POSITION;

-- Show recently registered models
SELECT *
FROM <REGISTRY_DB>.<REGISTRY_SCHEMA>.MODEL_REGISTRY
ORDER BY CREATED_AT DESC
LIMIT 10;
```

Troubleshooting
---------------
- "Model not found" after registration: confirm the script used the same database/schema as your Snowflake session (check logs lines showing `Registry: DB.SCHEMA`).
- SQL errors on INSERT (e.g., type mismatch): enable DEBUG logging by temporarily setting `logging.basicConfig(level=logging.DEBUG, ...)` at top of the script and re-run the script. Inspect the generated `INSERT` SQL in logs.
- Native registry sync failures: check that the Snowflake Python packages for `snowflake-ml` are installed and that the configured role has appropriate privileges.

Best practices
--------------
- Run `evaluate_model.py` before registering to ensure metrics populate and are included in metadata.
- Use `--dry-run` first to inspect SQL without writing.
- Use `--native-sync` only when you have the native registry module and adequate privileges.

Next steps
----------
- To automate registration in CI, call the script with `--model-dir` and `--dry-run` for validation, then without `--dry-run` in an approved pipeline step.
- Consider adding a small unit/integration test that validates the `INSERT` SQL generation (dry-run) against a mocked Snowpark session.
