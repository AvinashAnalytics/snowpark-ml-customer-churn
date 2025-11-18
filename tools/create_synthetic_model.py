"""
Create a small synthetic sklearn model and artifacts for local evaluation.
Saves:
 - models/synthetic_model_<timestamp>/model.joblib
 - models/synthetic_model_<timestamp>/scaler.joblib
 - models/synthetic_model_<timestamp>/features.json
 - models/synthetic_model_<timestamp>/metadata.json
 - models/latest_model.txt -> path

Run with project's venv to ensure compatible joblib/sklearn versions.
"""
import json
import os
from pathlib import Path
from datetime import datetime
import joblib
import numpy as np
from sklearn.dummy import DummyClassifier
from sklearn.preprocessing import StandardScaler

models_dir = Path(__file__).resolve().parents[1] / 'models'
models_dir.mkdir(parents=True, exist_ok=True)

timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
model_name = f"synthetic_model_{timestamp}"
model_dir = models_dir / model_name
model_dir.mkdir(parents=True, exist_ok=True)

# Synthetic training data
X = np.random.RandomState(42).randn(200, 5)
y = (np.random.RandomState(7).rand(200) > 0.8).astype(int)

scaler = StandardScaler()
Xs = scaler.fit_transform(X)

model = DummyClassifier(strategy='stratified', random_state=42)
model.fit(Xs, y)

# Save model and scaler
model_file = model_dir / 'model.joblib'
scaler_file = model_dir / 'scaler.joblib'
joblib.dump(model, model_file)
joblib.dump(scaler, scaler_file)

# Write features.json
# Use feature names that align with the project's CHURN_TEST_DATA table
orig = ['RECENCY', 'FREQUENCY', 'MONETARY', 'AVG_ORDER_VALUE', 'MAX_ORDER_VALUE']
scaled = [
    'RECENCY_SCALED', 'FREQUENCY_SCALED', 'MONETARY_SCALED',
    'AVG_ORDER_VALUE_SCALED', 'MAX_ORDER_VALUE_SCALED'
]
features = {
    'original_features': orig[:X.shape[1]],
    'scaled_features': scaled[:X.shape[1]],
    'n_features': X.shape[1]
}
with open(model_dir / 'features.json', 'w', encoding='utf-8') as f:
    json.dump(features, f, indent=2)

# Write metadata
metadata = {
    'model_name': model_name,
    'model_type': 'DummyClassifier',
    'model_version': timestamp,
    'trained_at': datetime.now().isoformat(),
}
with open(model_dir / 'metadata.json', 'w', encoding='utf-8') as f:
    json.dump(metadata, f, indent=2)

# Update latest_model.txt
latest_ptr = models_dir / 'latest_model.txt'
with open(latest_ptr, 'w', encoding='utf-8') as f:
    f.write(str(model_dir.resolve()))

print(f"Synthetic model created: {model_dir}")
print(f"Updated latest pointer: {latest_ptr}")
