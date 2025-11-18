# 04_automation_pipeline — Tasks, Streams, and Stored Procedures

Automate retraining and inference with Snowflake Tasks, Streams, and Stored Procedures.

⚠️ Caution: These scripts create/alter Snowflake objects. Review and run in a dev account first.

## Files
- `create_tasks.sql` — Creates scheduled Tasks for pipelines.
- `create_tasks_streams.sql` — Tasks + Streams wiring (change data capture flows).
- `deploy_stored_procs.sql` — SQL wrapper for creating stored procedures.
- `deploy_stored_procs.py` — Python alternative to deploy procedures.
- `setup_pipeline.py` / `setup_automation.py` — Orchestration helpers and prerequisites.
- `sp_predict_churn.py` — Stored procedure: run batch predictions.
- `sp_retrain_model.py` — Stored procedure: retrain and register the model.
- `STORED_PROC_FIXES.md` — Notes/patches for SPs.
- `test_tasks.sql` — Minimal checks for task scheduling state.

## Safe usage (Windows PowerShell)
```powershell
Set-Location D:\snowpark_churn_project
.\00_setup\snowpark_env_311\Scripts\Activate.ps1
# Review SQL first, then apply intentionally in dev
# Example: deploy stored procedures via Python
python .\04_automation_pipeline\deploy_stored_procs.py
```

## Teaching Notes (Snowpark Concepts)
- Stored procedures with Snowpark handlers to run training/prediction inside Snowflake
- Tasks and Streams orchestration for scheduled automation
- Principle of least privilege: run in DEV; promote with IaC

## Dry-run ideas (no changes)
- List tasks: `SHOW TASKS IN SCHEMA <db>.<schema>;`
- Validate procedures: `SHOW PROCEDURES LIKE 'SP_%' IN SCHEMA <db>.<schema>;`
- Check task state and next run: `DESCRIBE TASK <task_name>;`

## Suggested run order
1) Deploy stored procedures (retrain, predict)
2) Create Streams (if CDC needed)
3) Create Tasks (schedules)
4) Test tasks and permissions

## Troubleshooting
- Insufficient privileges: ensure role has CREATE PROCEDURE/TASK/STREAM on target schema.
- Object name conflicts: drop or rename existing objects before running create scripts.
