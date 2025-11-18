#!/usr/bin/env python
"""
Safe repo reorganizer (non-destructive): copies key files into the desired project layout.

Run this from the repo root. It will create directories and copy files if targets don't exist.
It will NOT delete originals.
"""
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

dirs = [
    ROOT / 'config',
    ROOT / 'data' / 'raw',
    ROOT / 'data' / 'processed',
    ROOT / 'logs',
    ROOT / 'models',
    ROOT / 'outputs',
    ROOT / 'docs',
    ROOT / 'src' / '04_automation',
]

for d in dirs:
    d.mkdir(parents=True, exist_ok=True)

def copy_if_missing(src: Path, dst: Path):
    if not src.exists():
        print(f"SKIP: missing source {src}")
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        print(f"SKIP: target exists {dst}")
        return
    shutil.copy2(src, dst)
    print(f"COPIED: {src} -> {dst}")

# Copy connection config from 00_setup if config not present
copy_if_missing(ROOT / '00_setup' / 'connection_config.json', ROOT / 'config' / 'connection_config.json')
copy_if_missing(ROOT / 'config' / 'connection_config.json', ROOT / 'config' / 'connection_config.json')

# Copy data samples
copy_if_missing(ROOT / 'data' / 'online_retail_II.csv', ROOT / 'data' / 'raw' / 'online_retail_II.csv')
copy_if_missing(ROOT / 'data' / 'online_retail_II.xlsx', ROOT / 'data' / 'raw' / 'online_retail_II.xlsx')
copy_if_missing(ROOT / 'src' / 'data' / 'online_retail_II.csv', ROOT / 'data' / 'raw' / 'online_retail_II.csv')

# Copy key scripts into src layout if missing
copy_if_missing(ROOT / 'src' / '01_data_ingestion' / 'load_dataset_snowpark.py', ROOT / 'src' / '01_data_ingestion' / 'load_dataset_snowpark.py')
copy_if_missing(ROOT / 'src' / '02_feature_engineering' / 'create_churn_labels.py', ROOT / 'src' / '02_feature_engineering' / 'create_churn_labels.py')
copy_if_missing(ROOT / 'src' / '03_ml_model' / 'train_churn_model.py', ROOT / 'src' / '03_ml_model' / 'train_churn_model.py')

# Create helper files
gitignore = ROOT / '.gitignore'
if not gitignore.exists():
    gitignore.write_text("""
# Virtualenvs
00_setup/snowpark_env_311/

# Byte-compiled / cache
__pycache__/
*.py[cod]

# Data and outputs
data/processed/
models/
outputs/
""")
    print("Created .gitignore")

docs_file = ROOT / 'docs' / 'DATA_DICTIONARY.md'
if not docs_file.exists():
    docs_file.write_text("# Data Dictionary\n\nAuto-generated placeholder. Populate with field descriptions and types.")
    print("Created docs/DATA_DICTIONARY.md")

print('\nReorganization complete (non-destructive). Review created files and move originals as desired.')
