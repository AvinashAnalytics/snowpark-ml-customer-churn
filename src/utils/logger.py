import json
import sys
from pathlib import Path
from loguru import logger

try:
    try:
        from src.utils.config_loader import load_config as _load
    except Exception:
        from utils.config_loader import load_config as _load
    config = _load()
except Exception:
    config = {}

log_dir = Path(config.get('logging', {}).get('log_directory', 'logs'))
log_dir.mkdir(parents=True, exist_ok=True)

logger.remove()
logger.add(sys.stdout, level="INFO")
logger.add(str(log_dir / "pipeline_{time:YYYYMMDD}.log"), rotation="10 MB")
