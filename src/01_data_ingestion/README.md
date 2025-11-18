# Snowpark Data Ingestion v2.0

This directory contains a production-grade Snowpark ingestion pipeline implemented in
`load_dataset_snowpark.py` (a.k.a. Snowpark Data Ingestion v2.0). The script ingests the "Online Retail II" dataset,
validates and normalizes it, uploads it to a Snowflake stage, loads it into a target table and
provides optional anomaly detection and post-load quality reports.

This README documents the purpose, configuration, CLI usage, and helpful notes for operators.

---

## Files

- `load_dataset_snowpark.py` — Main ingestion pipeline (prepare -> upload -> copy/merge -> report).

## Purpose

- Validate and normalize incoming retail transaction files (CSV/Excel).
- Stage cleaned CSV to a Snowflake stage and load into the target table (`RAW_ONLINE_RETAIL` by default).
- Provide both full-load (TRUNCATE+COPY) and incremental (COPY into temp + MERGE) modes.
- Tag ingested rows with `LOAD_VERSION` and compute `ROW_HASH` server-side for deduplication.
- Optionally run server-side anomaly detection, with a z-score fallback.
- Emit a post-load quality report and execution summary.

## Quick prerequisites

- Python 3.11 (the project virtualenv is provided under `00_setup/snowpark_env_311/`).
- `snowflake-connector-python` and `snowflake-snowpark-python` installed in the environment.
- Snowflake credentials configured in the central config (repository default: `00_setup/connection_config.json`) or provided via environment/config loader.
- A Snowflake role with `CREATE STAGE`, `CREATE TABLE`, `COPY INTO`, `MERGE` and `CREATE FILE FORMAT` privileges in the target schema.

## Configuration

The script uses the project's centralized config loader (`src/utils/config_loader.py`). The loader scans common locations and environment variables; the default config path the pipeline uses is `../00_setup/connection_config.json` from the script's directory. Key config keys used by the ingestion pipeline:

- `connection`: Snowflake connection parameters (account, user, password, role, warehouse, database, schema).
- `staging.stage_name` (or `paths.stage_name` / `stage_name`): Stage name for file uploads (default: `CHURN_DATA_STAGE`).
- `tables.data_tables.raw_table` (or `tables.raw_table`): Target raw table name (default: `RAW_ONLINE_RETAIL`).
- `ingestion.incremental_load`: boolean to toggle incremental mode (MERGE) vs full (TRUNCATE + COPY).
- `ingestion.batch_size`: batch size in rows (used by higher-level orchestrators if needed).
- `advanced.enable_anomaly_detection` / `ml_model.advanced.enable_anomaly_detection`: optional toggles for anomaly detection.
- `rfm_config.outlier_threshold_std_dev` or `advanced.anomaly_z_threshold`: z-score threshold for anomaly fallbacks.

If your config uses different keys or locations, pass a config with the `config_loader` or update `connection_config.json` accordingly.

## CLI usage

Run the ingestion script from the `src` directory (project root `d:\snowpark_churn_project\src`):

```powershell
# Basic: attempt to find a dataset in ../data or ../temp
python -m 01_data_ingestion.load_dataset_snowpark

# Provide an explicit input file (CSV or Excel)
python -m 01_data_ingestion.load_dataset_snowpark --input-file ../data/online_retail_II.csv

# Specify the cleaned CSV output path
python -m 01_data_ingestion.load_dataset_snowpark --input-file ../data/online_retail_II.csv --output-csv ../temp/online_retail_II.cleaned.csv

# Merge Excel sheets into a single table before ingesting
python -m 01_data_ingestion.load_dataset_snowpark --input-file ../data/online_retail_II.xlsx --merge-sheets

# Provide sheet names explicitly (Excel only)
python -m 01_data_ingestion.load_dataset_snowpark --input-file ../data/online_retail_II.xlsx --sheets Sheet1 Sheet2
```

Notes:
- Running the script with no arguments will search the following locations for common filenames:
  - `../data`, `../temp`, repository root, current directory.
- The process will write a cleaned CSV next to the source by default (or to `--output-csv` if provided).

## Behavior and implementation notes

- COPY INTO limitations:
  - Some SQL functions (e.g., `SHA2_HEX`) are not supported inside the `COPY ... FROM (SELECT ...)` expression on some Snowflake releases. To ensure compatibility the pipeline:
    - Writes `LOAD_VERSION` inline during the `COPY` so rows are tagged atomically.
    - Does NOT compute `ROW_HASH` inside the COPY. Instead, it runs a server-side `UPDATE` immediately after the `COPY` (or on the temp table before MERGE) to compute `ROW_HASH = SHA2_HEX(CONCAT(INVOICE, STOCK_CODE, TO_VARCHAR(INVOICE_DATE)))` for rows where `ROW_HASH` is NULL.
  - This retains server-side execution and avoids driver transfers while remaining compatible with Snowflake's COPY restrictions.

- Full vs Incremental:
  - Full load: truncates `RAW_ONLINE_RETAIL` and runs `COPY INTO` to populate the table, then computes `ROW_HASH` via `UPDATE`.
  - Incremental: `COPY INTO` a temp table, compute `ROW_HASH` on the temp table, then `MERGE` into the target table and finally drop the temp table.

- Anomaly detection:
  - The pipeline attempts a server-side `SNOWFLAKE.ML` anomaly model flow when enabled and permitted by the Snowflake account.
  - If the model creation/call fails, the pipeline falls back to a server-side z-score based detection (on `PRICE * QUANTITY`). The z-score threshold is configurable via the config keys shown above.

- Validation & safety:
  - `prepare_csv()` applies type coercion, required column enforcement and validation using `DataValidator`. If validation fails the pipeline raises and stops before uploading.
  - The CLI currently does not have a `--dry-run` flag; consider invoking `prepare_csv()` directly from a notebook or adding a `--dry-run` option if you want to test locally without uploading.

## Logging and outputs

- The pipeline writes logs to `../logs/ingestion_<timestamp>.log` (relative to `src`) and also streams logs to stdout.
- Execution metadata is kept in the `LoadMetadata` dataclass and printed at the end of a successful run.
- Post-load quality report is printed to logs and includes total rows, unique customers, date range and revenue summaries.
- Anomalies (when produced) are persisted to table `RAW_RETAIL_ANOMALIES` (if writing is possible in your schema).

## Troubleshooting

- `Function 'SHA2_HEX' not supported within a COPY`:
  - This error occurs on some Snowflake accounts when trying to use functions in the `COPY FROM (SELECT ...)` expression. The pipeline has been updated to compute `ROW_HASH` via `UPDATE` after the `COPY`. If you still see the error, ensure you are using the updated script and that your Snowflake account has no unusual restrictions.

## Why ROW_HASH is computed after COPY (implementation detail)

Snowflake provides the `SHA2` / `SHA2_HEX` functions for computing SHA-2 digests (e.g. `SHA2_HEX('abc',256)`). The functions are suitable for creating checksums or deduplication hashes. See Snowflake docs: https://docs.snowflake.com/en/sql-reference/functions/sha2

However, depending on the Snowflake release and account settings, certain SQL expressions and functions are not allowed inside the `COPY ... FROM (SELECT ...)` expression. Attempting to include `SHA2_HEX(...)` directly in the `COPY` select can raise a SQL compilation error such as:

```
SQL Compilation error: Function 'SHA2_HEX' not supported within a COPY
```

To remain compatible across Snowflake accounts, this pipeline writes `LOAD_VERSION` inline during the `COPY` (so rows are tagged atomically) and computes the `ROW_HASH` in a separate server-side `UPDATE` immediately after the `COPY` (or on the temp table before a `MERGE`). This keeps the hashing work server-side (no driver-side roundtrip) while avoiding COPY restrictions.

Example SQL used by the pipeline (executed after COPY completes):

```sql
UPDATE RAW_ONLINE_RETAIL
SET ROW_HASH = SHA2_HEX(CONCAT(INVOICE, STOCK_CODE, TO_VARCHAR(INVOICE_DATE)))
WHERE ROW_HASH IS NULL;
```

If you control the Snowflake account and want to experiment with in-COPY hashing, consult Snowflake support or documentation for your account's allowed COPY expression features — but the post-COPY UPDATE approach is the most portable and safe option for production ingestion.

- Missing privileges errors during stage/table creation or model creation:
  - Ensure the user and role in your connection config have `CREATE STAGE`, `CREATE TABLE`, `CREATE FILE FORMAT`, `COPY INTO`, `MERGE`, and (if using SNOWFLAKE.ML) `CREATE SNOWFLAKE.ML.ANOMALY_DETECTION` privileges in the target schema.

- Large files / timeouts:
  - The script sets `STATEMENT_TIMEOUT_IN_SECONDS = 3600`. If your COPY or MERGE runs longer, either increase this setting in your environment or split the input into smaller batches.

## Testing locally without Snowflake (recommended for development)

- You can run `prepare_csv()` interactively in a notebook or small driver script to validate parsing, coercion and validation steps without creating a Snowpark `Session`.
- Example quick Python snippet (run from repo root):

```powershell
python - <<'PY'
from pathlib import Path
from src.01_data_ingestion.load_dataset_snowpark import SnowparkDataIngestionV2
p = SnowparkDataIngestionV2()
df, vr = p.prepare_csv(Path('data/online_retail_II.cleaned.csv'), Path('temp/test.cleaned.csv'))
print('Validation passed:', vr.passed)
print('Clean rows:', len(df))
PY
```

## Suggested next improvements

- Add a `--dry-run` / `--no-upload` CLI flag to stop after `prepare_csv()` for safe local testing.
- Add unit tests for `DataValidator` and `prepare_csv()` to catch parsing/regression issues early.
- Parameterize SQL execution paths to use fully-qualified identifiers when a different DB/Schema is provided in config.
- Add a small CI job that runs import smoke-tests and `prepare_csv()` against the sample CSVs in `data/`.

---

If you want, I can add the `--dry-run` CLI flag next and add a small unit test for the CSV preparation step. Which would you prefer next?