from snowflake.snowpark import Session
from pathlib import Path
from .config_v2 import load_config
import os


def create_session(config_path: str | None = None) -> Session:
    """Create a Snowpark Session using configuration.

    `config_path` can be a path string or None (loader will search common locations).
    """
    # Allow env override
    env_cfg = os.getenv('CONFIG_PATH') or os.getenv('CONNECTION_CONFIG')
    cfg = load_config(path=config_path or env_cfg)
    return Session.builder.configs(cfg["connection"]).create()
