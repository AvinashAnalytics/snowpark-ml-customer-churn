"""Train a real local XGBoost model using the repo sample CSVs.

Saves artifacts to: models/real_model_local_<timestamp>/
- model.joblib
- scaler.joblib
- features.json
- metadata.json
- updates models/latest_model.txt

Run from repo root: `python tools/train_local_real_model.py`
"""
from pathlib import Path
from datetime import datetime
import json
import joblib
import numpy as np

try:
    import pandas as pd
    from sklearn.preprocessing import StandardScaler
    from xgboost import XGBClassifier
except Exception as e:
    raise SystemExit(f"Required packages missing: {e}")


def main():
    repo_root = Path(__file__).resolve().parents[1]
    data_dir = repo_root / 'data'
    models_dir = repo_root / 'models'
    models_dir.mkdir(parents=True, exist_ok=True)

    # Load sample data
    rfm = pd.read_csv(data_dir / 'sample_rfm_features.csv')
    preds = pd.read_csv(data_dir / 'sample_churn_predictions.csv')

    # Merge on CUSTOMER_ID; use PREDICTED_CHURN as proxy label column for this demo
    df = rfm.merge(preds[['CUSTOMER_ID', 'PREDICTED_CHURN']], on='CUSTOMER_ID', how='inner')

    feature_cols = ['RECENCY', 'FREQUENCY', 'MONETARY']
    X = df[feature_cols].astype(float)
    y = df['PREDICTED_CHURN'].astype(int)

    scaler = StandardScaler()
    Xs = scaler.fit_transform(X)

    model = XGBClassifier(use_label_encoder=False, eval_metric='logloss', random_state=42, n_estimators=50)
    model.fit(Xs, y)

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    model_name = f"real_model_local_{timestamp}"
    model_dir = models_dir / model_name
    model_dir.mkdir(parents=True, exist_ok=True)

    # Save artifacts
    joblib.dump(model, model_dir / 'model.joblib')
    joblib.dump(scaler, model_dir / 'scaler.joblib')

    features = {
        'original_features': feature_cols,
        'scaled_features': [f + '_SCALED' for f in feature_cols],
        'n_features': len(feature_cols)
    }
    with open(model_dir / 'features.json', 'w', encoding='utf-8') as f:
        json.dump(features, f, indent=2)

    metadata = {
        'model_name': model_name,
        'model_type': 'XGBClassifier',
        'model_version': timestamp,
        'trained_at': datetime.now().isoformat()
    }
    with open(model_dir / 'metadata.json', 'w', encoding='utf-8') as f:
        json.dump(metadata, f, indent=2)

    # Update latest_model.txt with absolute path
    latest_ptr = models_dir / 'latest_model.txt'
    with open(latest_ptr, 'w', encoding='utf-8') as f:
        f.write(str(model_dir.resolve()))

    print(f"Saved model artifacts to: {model_dir}")
    print(f"Updated latest pointer: {latest_ptr}")


if __name__ == '__main__':
    main()
