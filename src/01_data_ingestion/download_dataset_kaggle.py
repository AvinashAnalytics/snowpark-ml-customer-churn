# ================================================================
# 🚀 Kaggle Dataset Downloader | Snowpark Churn Project
# ================================================================
# Project : Customer Churn Prediction (Online Retail II)
# Author  : Avinash Rai  |  analyticswithanand.in (AWA)
# License : CC0 (Public Domain)
# Updated : 2025-11-05
# ================================================================
"""
✨ Interactive Kaggle Dataset Downloader

✅ Features:
    - Interactive prompt asking for dataset name
    - Auto-installs Kaggle module if missing
    - Uses default dataset if left blank
    - Validates Kaggle credentials
    - Logs progress and dataset info
    - Branded banner with your name and AWA
"""

import os
import sys
import json
import subprocess
import logging
from pathlib import Path
from datetime import datetime

# ================================================================
# 🎨 LOGGING CONFIGURATION
# ================================================================
LOG_FILE = Path("../logs/ingestion_log.txt")
LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("KaggleDownloader")


# ================================================================
# 🧩 AUTO-INSTALL HELPER
# ================================================================
def ensure_module(module_name: str):
    """Ensure required module is installed."""
    try:
        __import__(module_name)
        logger.info(f"✅ Module '{module_name}' is already installed.")
    except ImportError:
        logger.warning(f"⚙️ Installing missing module: {module_name}")
        subprocess.check_call([sys.executable, "-m", "pip", "install", module_name])
        logger.info(f"✅ Successfully installed '{module_name}'.")


# ================================================================
# 🏗️ CLASS: KaggleDatasetDownloader
# ================================================================
class KaggleDatasetDownloader:
    """Handles Kaggle dataset authentication, download, and verification.

    Notes:
      - By default the download path is the repository `data/` directory adjacent to
        the project root (resolved relative to this script), not relative to the
        current working directory. This avoids files ending up in the parent folder
        when the script is executed from the repo root.
    """

    def __init__(self, dataset_name=None, download_path: str | None = None):
        self.dataset_name = dataset_name or "lakshmi25npathi/online-retail-dataset"

        # Resolve download path relative to the project root (two levels up from this file)
        if download_path is None:
            script_dir = Path(__file__).resolve().parent
            repo_root = script_dir.parent
            self.download_path = repo_root / "data"
        else:
            self.download_path = Path(download_path)

        self.download_path.mkdir(parents=True, exist_ok=True)

    def verify_kaggle_credentials(self):
        """Check Kaggle API credentials."""
        kaggle_json = Path.home() / ".kaggle" / "kaggle.json"
        logger.info("🔑 Verifying Kaggle API credentials...")

        if not kaggle_json.exists():
            logger.error("❌ Kaggle credentials not found.")
            logger.error("👉 Download from: https://www.kaggle.com/settings → API → Create New Token")
            return False

        try:
            with open(kaggle_json, "r", encoding="utf-8") as f:
                creds = json.load(f)
            if "username" in creds and "key" in creds:
                logger.info(f"✅ Credentials found for user: {creds['username']}")
                return True
            logger.error("❌ Invalid kaggle.json format (missing username/key).")
            return False
        except json.JSONDecodeError:
            logger.error("❌ kaggle.json is not valid JSON.")
            return False

    def download_dataset(self):
        """Download dataset from Kaggle and unzip."""
        try:
            from kaggle.api.kaggle_api_extended import KaggleApi
            api = KaggleApi()
            api.authenticate()
            logger.info(f"🌐 Connecting to Kaggle API → {self.dataset_name}")
            logger.info(f"⬇️ Downloading to {self.download_path.resolve()}")

            api.dataset_download_files(
                self.dataset_name,
                path=self.download_path,
                unzip=True
            )
            logger.info("✅ Dataset download and extraction complete.")
            return True
        except Exception as e:
            logger.error(f"❌ Download failed: {e}")
            return False

    def verify_download(self):
        """Verify downloaded files."""
        files = list(self.download_path.glob("*"))
        if not files:
            logger.error("❌ No files found in download directory.")
            return False
        logger.info("🔍 Downloaded files:")
        for f in files:
            size_mb = f.stat().st_size / (1024 * 1024)
            logger.info(f"📦 {f.name} ({size_mb:.2f} MB)")
        logger.info("✅ File verification successful.")
        return True

    def get_dataset_info(self):
        """Show dataset preview if pandas available."""
        try:
            import pandas as pd
        except ImportError:
            logger.warning("⚠️ Pandas not installed — skipping preview.")
            return

        data_files = list(self.download_path.glob("*.csv")) + list(self.download_path.glob("*.xlsx"))
        if not data_files:
            logger.warning("⚠️ No CSV/XLSX files found for preview.")
            return

        for file in data_files:
            logger.info(f"\n🗂️ File: {file.name}")
            logger.info(f"📏 Size: {file.stat().st_size / (1024 * 1024):.2f} MB")
            logger.info(f"🕒 Modified: {datetime.fromtimestamp(file.stat().st_mtime)}")
            try:
                df = pd.read_excel(file, nrows=5) if file.suffix == ".xlsx" else pd.read_csv(file, nrows=5)
                logger.info(f"🧮 Columns: {list(df.columns)}")
                logger.info("🔹 First 5 rows:")
                logger.info(df.to_string(index=False))
            except Exception as e:
                logger.warning(f"⚠️ Could not preview file: {e}")


# ================================================================
# 🚀 MAIN EXECUTION
# ================================================================
def main():
    banner = r"""
╔════════════════════════════════════════════════════════════════════════════╗
║   🚀  Snowpark Churn Prediction Project - Kaggle Dataset Downloader         ║
║                                                                            ║
║        👨‍💻 Author : Avinash Rai                                            ║
║        🌐 Brand  : Analytics With Anand (AWA)                               ║
║        🎯 Purpose: Download & preview Kaggle datasets dynamically           ║
╚════════════════════════════════════════════════════════════════════════════╝
"""
    print(banner)

    ensure_module("kaggle")

    # Personalized greeting
    print("👋 Hi Avinash! Welcome to your Kaggle dataset downloader 🚀")
    print("💡 Tip: You can paste any Kaggle dataset name, e.g., 'zynicide/wine-reviews'")
    print("Press Enter to use your default dataset: 'lakshmi25npathi/online-retail-dataset'\n")

    dataset_name = input("📥 Please type or paste your Kaggle dataset name: ").strip()
    if not dataset_name:
        dataset_name = "lakshmi25npathi/online-retail-dataset"
        print(f"✨ Using default dataset: {dataset_name}\n")

    downloader = KaggleDatasetDownloader(dataset_name)

    if not downloader.verify_kaggle_credentials():
        logger.error("❌ Kaggle credentials verification failed.")
        return 1

    if not downloader.download_dataset():
        logger.error("❌ Dataset download failed.")
        return 1

    downloader.verify_download()
    downloader.get_dataset_info()

    logger.info("✅ Download process complete.")
    logger.info("📁 Dataset saved to: ../data/")
    logger.info("📘 Next Steps:")
    logger.info("   1️⃣ Review dataset in ../data/")
    logger.info("   2️⃣ Run load_dataset_snowpark.py to push data into Snowflake")
    logger.info("   3️⃣ Proceed with feature engineering in 02_feature_engineering/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
