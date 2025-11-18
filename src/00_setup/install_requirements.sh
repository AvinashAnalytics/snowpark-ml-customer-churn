#!/bin/bash
################################################################################
# 🧠 Snowpark Churn Prediction Project — Dependency Installer
#
# Author   : Avinash Rai
# Website  : https://analyticswithanand.in
# Platform : Analytics With Anand (AWA)
# Created  : 2025
# 
# Description:
# This script installs all the required dependencies for the 
# "Customer Churn Prediction using Snowflake + Snowpark ML + Streamlit" project.
# 
# Usage:
#   chmod +x install_requirements.sh
#   ./install_requirements.sh
#
################################################################################

set -e  # Exit immediately if any command fails

# ==========================================================
# HEADER
# ==========================================================
echo ""
echo "==============================================="
echo "🚀 Snowpark Churn Project - Environment Setup"
echo "==============================================="
echo "👨‍💻 Created by: Avinash Rai | analyticswithanand.in (AWA)"
echo ""

# ==========================================================
# ENVIRONMENT CHECK
# ==========================================================
if [[ -z "${VIRTUAL_ENV}" ]]; then
  echo "⚠️  WARNING: You are NOT inside a virtual environment."
  echo "Recommended steps:"
  echo "   python -m venv snowpark_env"
  echo "   source snowpark_env/bin/activate  # (Windows: snowpark_env\\Scripts\\activate)"
  echo ""
  read -p "👉 Continue without venv? (y/n): " -n 1 -r
  echo
  if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "❌ Setup aborted. Please activate a virtual environment first."
    exit 1
  fi
fi

echo ""
echo "🐍 Checking Python version..."
python --version
echo ""

# ==========================================================
# CORE PACKAGE SETUP
# ==========================================================
echo "📦 Upgrading pip, setuptools, and wheel..."
pip install --upgrade pip setuptools wheel
echo "✅ Core tools upgraded"
echo ""

# ==========================================================
# SNOWFLAKE & SNOWPARK PACKAGES
# ==========================================================
echo "❄️ Installing Snowflake ecosystem packages..."
pip install snowflake-connector-python==3.4.0 \
            snowflake-snowpark-python==1.11.1 \
            snowflake-ml-python==1.2.0
echo "✅ Snowflake packages installed"
echo ""

# ==========================================================
# DATA PROCESSING LIBRARIES
# ==========================================================
echo "📊 Installing core data processing libraries..."
pip install pandas==2.1.3 numpy==1.24.3 pyarrow==14.0.1 openpyxl==3.1.2
echo "✅ Data processing libraries installed"
echo ""

# ==========================================================
# MACHINE LEARNING LIBRARIES
# ==========================================================
echo "🤖 Installing machine learning packages..."
pip install scikit-learn==1.3.2 xgboost==2.0.2 imbalanced-learn==0.11.0
echo "✅ Machine learning libraries installed"
echo ""

# ==========================================================
# VISUALIZATION LIBRARIES
# ==========================================================
echo "📈 Installing visualization & charting packages..."
pip install matplotlib==3.8.2 seaborn==0.13.0 plotly==5.18.0
echo "✅ Visualization libraries installed"
echo ""

# ==========================================================
# STREAMLIT DASHBOARD
# ==========================================================
echo "🎨 Installing Streamlit dashboard framework..."
pip install streamlit==1.29.0 streamlit-aggrid==0.3.4
echo "✅ Streamlit installed successfully"
echo ""

# ==========================================================
# JUPYTER NOTEBOOK SUPPORT
# ==========================================================
echo "📓 Installing Jupyter Notebook environment..."
pip install jupyter==1.0.0 ipykernel==6.27.1 nbformat==5.9.2
echo "✅ Jupyter installed"
echo ""

# ==========================================================
# KAGGLE API
# ==========================================================
echo "🏆 Installing Kaggle API client..."
pip install kaggle==1.5.16
echo "✅ Kaggle API installed"
echo ""

# ==========================================================
# UTILITIES & SUPPORT TOOLS
# ==========================================================
echo "🔧 Installing utility libraries..."
pip install python-dotenv==1.0.0 pyyaml==6.0.1 tqdm==4.66.1 requests==2.31.0
echo "✅ Utility libraries installed"
echo ""

# ==========================================================
# TESTING & CODE QUALITY TOOLS
# ==========================================================
echo "🧪 Installing testing & code quality tools..."
pip install pytest==7.4.3 black==23.12.0 flake8==6.1.0 mypy==1.7.1
echo "✅ Developer tools installed"
echo ""

# ==========================================================
# GENERATE REQUIREMENTS.TXT
# ==========================================================
echo "💾 Generating requirements.txt..."
pip freeze > requirements.txt
echo "✅ requirements.txt created successfully"
echo ""

# ==========================================================
# VERIFY INSTALLATIONS
# ==========================================================
echo "🔍 Verifying key installations..."
python - <<'EOF'
import importlib

packages = [
    'snowflake.connector',
    'snowflake.snowpark',
    'snowflake.ml',
    'pandas',
    'numpy',
    'sklearn',
    'xgboost',
    'streamlit',
    'kaggle'
]

failed = []
for pkg in packages:
    try:
        mod = importlib.import_module(pkg)
        version = getattr(mod, '__version__', 'unknown')
        print(f"✅ {pkg:30s} (v{version})")
    except ImportError:
        print(f"❌ {pkg:30s} (FAILED)")
        failed.append(pkg)

if failed:
    print(f"\n⚠️  Missing or failed imports: {', '.join(failed)}")
    exit(1)
else:
    print("\n✨ All key packages successfully installed and verified!")
EOF

# ==========================================================
# FOOTER
# ==========================================================
echo ""
echo "==============================================="
echo "✅ Installation Complete!"
echo "==============================================="
echo ""
echo "Next Steps:"
echo "1️⃣  Configure Snowflake connection → 00_setup/connection_config.json"
echo "2️⃣  Set Kaggle credentials → ~/.kaggle/kaggle.json"
echo "3️⃣  Review README.md for full project structure"
echo "4️⃣  Start data ingestion → 01_data_ingestion/"
echo ""
echo "🌐 Created by Avinash Rai | analyticswithanand.in (AWA)"
echo "💡 Project: Snowflake + Snowpark ML + Streamlit"
echo "==============================================="
