"""
📋 Setup Verification Script for Snowpark Churn Prediction Project
==================================================================

Author   : Avinash Rai
Platform : Analytics With Anand (AWA)
Website  : https://analyticswithanand.in
Date     : 2025
Purpose  : Ensure all required packages, credentials, and configurations 
           are set up correctly before starting the project.

Usage:
    python verify_setup.py
"""

import sys
import os
import json
from pathlib import Path

# ===============================================================
# 🧩 UTILITY FUNCTIONS
# ===============================================================

def print_header(text):
    """Print formatted section header"""
    print("\n" + "=" * 65)
    print(f"🧭  {text}")
    print("=" * 65)

def print_check(name, status, msg=""):
    """Formatted output for each check"""
    symbol = "✅" if status else "❌"
    color = "\033[92m" if status else "\033[91m"
    reset = "\033[0m"
    print(f"{color}{symbol} {name:40s}{reset} {msg}")

# ===============================================================
# 🐍 PYTHON VERSION CHECK
# ===============================================================

def verify_python_version():
    print_header("Python Version Check")
    version = sys.version_info
    version_str = f"{version.major}.{version.minor}.{version.micro}"

    if version.major == 3 and 8 <= version.minor <= 12:
        print_check("Python Version", True, f"v{version_str}")
        return True
    else:
        print_check("Python Version", False, f"v{version_str} (Require 3.8–3.12)")
        return False

# ===============================================================
# 📦 PACKAGE CHECK
# ===============================================================

def verify_packages():
    print_header("Package Installation Check")

    packages = {
        'snowflake.connector': 'Snowflake Connector',
        'snowflake.snowpark': 'Snowpark',
        'snowflake.ml': 'Snowflake ML',
        'pandas': 'Pandas',
        'numpy': 'NumPy',
        'sklearn': 'Scikit-Learn',
        'xgboost': 'XGBoost',
        'streamlit': 'Streamlit',
        'kaggle': 'Kaggle API',
        'jupyter': 'Jupyter'
    }

    all_ok = True
    for pkg, name in packages.items():
        try:
            __import__(pkg)
            print_check(name, True)
        except ImportError:
            print_check(name, False, "Missing — run ./install_requirements.sh")
            all_ok = False
    return all_ok

# ===============================================================
# 🏆 KAGGLE CONFIGURATION
# ===============================================================

def verify_kaggle_config():
    print_header("Kaggle API Configuration Check")

    kaggle_path = Path.home() / ".kaggle" / "kaggle.json"
    if kaggle_path.exists():
        print_check("Kaggle credentials file", True, str(kaggle_path))
        try:
            with open(kaggle_path) as f:
                data = json.load(f)
            if all(k in data for k in ["username", "key"]):
                print_check("Kaggle API Keys", True, "Configured correctly")
                return True
            else:
                print_check("Kaggle API Keys", False, "Missing fields")
                return False
        except json.JSONDecodeError:
            print_check("Kaggle file format", False, "Invalid JSON format")
            return False
    else:
        print_check("Kaggle credentials file", False, "Not found")
        print("   👉 Download from: https://www.kaggle.com/settings → API → Create New Token")
        return False

# ===============================================================
# ❄️ SNOWFLAKE CONFIGURATION
# ===============================================================

def verify_snowflake_config():
    print_header("Snowflake Configuration File Check")

    # Try multiple config locations
    project_root = Path(__file__).resolve().parents[2]
    config_locations = [
        project_root / "config" / "connection_config.json",
        Path(__file__).parent / "connection_config.json",
        project_root / "00_setup" / "connection_config.json",
    ]
    
    config_path = None
    for loc in config_locations:
        if loc.exists():
            config_path = loc
            break
    
    if not config_path:
        print_check("Config File", False, "Missing: connection_config.json")
        return False

    print_check("Config File", True, str(config_path))
    try:
        with open(config_path, "r") as f:
            config = json.load(f)
    except json.JSONDecodeError:
        print_check("JSON Format", False, "Invalid JSON in config file")
        return False

    # Extract connection section if nested
    conn_config = config.get("connection", config)
    
    required = ["account", "user", "password", "warehouse", "database", "schema"]
    ok = True

    for key in required:
        val = conn_config.get(key, "")
        if not val or "YOUR_" in str(val).upper():
            print_check(f"  - {key}", False, "Not configured")
            ok = False
        else:
            print_check(f"  - {key}", True)
    return ok

# ===============================================================
# 🔗 SNOWFLAKE CONNECTION TEST
# ===============================================================

def verify_snowflake_connection():
    print_header("Snowflake Connection Test")
    try:
        import snowflake.connector
        
        # Try multiple config locations
        project_root = Path(__file__).resolve().parents[2]
        config_locations = [
            project_root / "config" / "connection_config.json",
            Path(__file__).parent / "connection_config.json",
            project_root / "00_setup" / "connection_config.json",
        ]
        
        config_path = None
        for loc in config_locations:
            if loc.exists():
                config_path = loc
                break

        if not config_path:
            print_check("Config File", False, "connection_config.json not found")
            return False

        with open(config_path) as f:
            cfg = json.load(f)
        
        # Extract connection section if nested
        conn_cfg = cfg.get("connection", cfg)

        if "YOUR_" in str(conn_cfg.get("account", "")).upper():
            print_check("Snowflake Connection", False, "Credentials not configured")
            return False

        print("  Attempting connection...")
        conn = snowflake.connector.connect(
            account=conn_cfg["account"],
            user=conn_cfg["user"],
            password=conn_cfg["password"],
            warehouse=conn_cfg.get("warehouse"),
            database=conn_cfg.get("database"),
            schema=conn_cfg.get("schema"),
        )
        cursor = conn.cursor()
        cursor.execute("SELECT CURRENT_VERSION()")
        version = cursor.fetchone()[0]
        cursor.close()
        conn.close()

        print_check("Snowflake Connection", True, f"Connected (Version: {version})")
        return True

    except Exception as e:
        print_check("Snowflake Connection", False, f"Error: {str(e)[:80]}")
        return False

# ===============================================================
# 🗂️ PROJECT STRUCTURE
# ===============================================================

def verify_project_structure():
    print_header("Project Directory Structure Check")
    project_root = Path(__file__).resolve().parents[2]
    required_dirs = [
        "src/00_setup",
        "src/01_data_ingestion",
        "src/02_feature_engineering",
        "src/03_ml_model",
        "src/04_automation_pipeline",
        "src/05_visualization",
        "data",
        "logs",
        "notebooks"
    ]

    all_exist = True
    for d in required_dirs:
        exists = (project_root / d).exists()
        display_name = d.replace("src/", "")
        print_check(display_name, exists)
        if not exists:
            all_exist = False
    return all_exist

# ===============================================================
# 🚀 MAIN EXECUTION
# ===============================================================

def main():
    print("\n" + "═" * 65)
    print("🧠  Snowpark Churn Prediction Project - Setup Verification")
    print("🌐  analyticswithanand.in | Created by Avinash Rai")
    print("═" * 65)

    results = []
    results.append(("Python Version", verify_python_version()))
    results.append(("Required Packages", verify_packages()))
    results.append(("Kaggle Configuration", verify_kaggle_config()))
    results.append(("Snowflake Config File", verify_snowflake_config()))
    results.append(("Project Structure", verify_project_structure()))

    if results[-2][1]:  # Only attempt connection if config valid
        results.append(("Snowflake Connection", verify_snowflake_connection()))

    print_header("Verification Summary")
    passed = sum(1 for _, ok in results if ok)
    total = len(results)

    for name, ok in results:
        symbol = "✅" if ok else "❌"
        print(f"  {symbol} {name}")

    print(f"\n📊 Result: {passed}/{total} checks passed")

    if passed == total:
        print("\n🎯 All systems go! Your setup is ready for the Snowpark project.")
        print("✅ You can now start data ingestion (01_data_ingestion/).")
        return 0
    else:
        print("\n⚠️  Some checks failed. Please review and fix the above issues.")
        print("📘 Refer to '00_setup/environment_setup.md' for guidance.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
