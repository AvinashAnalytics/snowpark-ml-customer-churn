"""
Local fallback trainer: pull a sample from Snowflake training/test tables,
train a local sklearn RandomForest model, save artifacts to `models/` and
write `outputs/evaluation_metrics.json`. Uses `config/connection_config.json`.

This is a conservative, minimal script intended to unblock evaluation/registration
when server-side Snowpark-ML training is unavailable.
"""
import json
import os
import time
from pathlib import Path
from datetime import datetime
import joblib

try:
    import pandas as pd
    import numpy as np
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import roc_auc_score, f1_score, precision_score, recall_score
    SKLEARN_OK = True
except Exception as e:
    SKLEARN_OK = False

def load_config():
    # Try project config loader first, fallback to direct file read
    try:
        try:
            from src.utils.config_loader import load_config as _load
        except Exception:
            from utils.config_loader import load_config as _load
        cfg = _load()
        return cfg
    except Exception:
        # Last resort: read config file directly
        cfg_path = Path('config') / 'connection_config.json'
        if cfg_path.exists():
            return json.loads(cfg_path.read_text(encoding='utf-8'))
        raise

def connect_and_fetch(cfg, training_table, test_table, max_train=20000, max_test=5000):
    from snowflake.snowpark import Session
    conn = cfg.get('connection', {})
    session = Session.builder.configs(conn).create()
    try:
        # Pull limited samples into pandas
        q_train = f"SELECT * FROM {training_table} LIMIT {max_train}"
        q_test = f"SELECT * FROM {test_table} LIMIT {max_test}"
        pdf_train = session.sql(q_train).to_pandas()
        pdf_test = session.sql(q_test).to_pandas()
        return session, pdf_train, pdf_test
    except Exception:
        session.close()
        raise

def prepare_xy(pdf, feature_cols):
    X = pdf[feature_cols].copy()
    y = pdf['CHURN_FLAG'].astype(int)
    return X, y

def main():
    if not SKLEARN_OK:
        print('Required sklearn/pandas not available in this environment; aborting local fallback.')
        return 2

    cfg = load_config()
    tables = cfg.get('tables', {})
    training_table = tables.get('training_table', 'CHURN_TRAINING_DATA')
    test_table = tables.get('test_table', 'CHURN_TEST_DATA')

    print('Connecting to Snowflake and fetching sample data...')
    session, pdf_train, pdf_test = connect_and_fetch(cfg, training_table, test_table)
    print(f'  Fetched train={len(pdf_train)} rows, test={len(pdf_test)} rows')

    # Determine feature columns by reading features.json if available in models/latest_model
    feature_cols = None
    latest_ptr = Path('models') / 'latest_model.txt'
    if latest_ptr.exists():
        try:
            latest_path = Path(latest_ptr.read_text(encoding='utf-8').strip())
            feat_file = latest_path / 'features.json'
            if feat_file.exists():
                d = json.loads(feat_file.read_text(encoding='utf-8'))
                feature_cols = d.get('original_features') or d.get('scaled_features')
        except Exception:
            feature_cols = None

    # Fallback to common columns in training table
    if not feature_cols:
        # choose numeric columns except CHURN_FLAG and CUSTOMER_ID
        feature_cols = [c for c in pdf_train.columns if c not in ('CHURN_FLAG','CUSTOMER_ID') and pd.api.types.is_numeric_dtype(pdf_train[c])]

    print(f'Using {len(feature_cols)} features')

    X_train, y_train = prepare_xy(pdf_train, feature_cols)
    X_test, y_test = prepare_xy(pdf_test, feature_cols)

    # Scale
    scaler = StandardScaler()
    X_train_s = scaler.fit_transform(X_train)
    X_test_s = scaler.transform(X_test)

    # Train a lightweight RandomForest
    print('Training RandomForestClassifier locally...')
    clf = RandomForestClassifier(n_estimators=200, random_state=42, n_jobs=-1)
    start = time.time()
    clf.fit(X_train_s, y_train)
    duration = time.time() - start
    print(f'  Trained in {duration:.1f}s')

    # Predict and compute metrics
    y_prob = clf.predict_proba(X_test_s)[:, 1]
    y_pred = (y_prob >= 0.5).astype(int)
    auc = float(roc_auc_score(y_test, y_prob))
    f1 = float(f1_score(y_test, y_pred))
    precision = float(precision_score(y_test, y_pred))
    recall = float(recall_score(y_test, y_pred))

    metrics = {
        'auc_roc': auc,
        'f1_score': f1,
        'precision': precision,
        'recall': recall,
        'training_time_seconds': duration,
        'n_train': int(len(y_train)),
        'n_test': int(len(y_test))
    }

    # Save artifacts
    models_dir = Path('models')
    models_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    model_dir = models_dir / f'local_fallback_model_{ts}'
    model_dir.mkdir(parents=True, exist_ok=True)

    joblib.dump(clf, model_dir / 'model.joblib')
    joblib.dump(scaler, model_dir / 'scaler.joblib')
    with open(model_dir / 'features.json', 'w', encoding='utf-8') as f:
        json.dump({'original_features': feature_cols, 'n_features': len(feature_cols)}, f, indent=2)
    with open(model_dir / 'metadata.json', 'w', encoding='utf-8') as f:
        json.dump({'model_name': 'LOCAL_FALLBACK_RF', 'trained_at': datetime.now().isoformat(), **metrics}, f, indent=2)

    # Update latest pointer
    with open(models_dir / 'latest_model.txt', 'w', encoding='utf-8') as f:
        f.write(str(model_dir.resolve()))

    # Write outputs/evaluation_metrics.json
    out_dir = Path('outputs')
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / 'evaluation_metrics.json', 'w', encoding='utf-8') as f:
        json.dump(metrics, f, indent=2)

    print(f'Model and artifacts saved to: {model_dir}')
    print('Evaluation metrics written to outputs/evaluation_metrics.json')

    # Close session
    try:
        session.close()
    except Exception:
        pass

    return 0

if __name__ == '__main__':
    raise SystemExit(main())
