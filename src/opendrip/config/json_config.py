import json
from pathlib import Path

from opendrip.config.models import AppConfig


def load_config(config_path: str = "config.json") -> AppConfig:
    """Load and validate config.json."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(path) as f:
        raw = json.load(f)

    return AppConfig(**raw)
