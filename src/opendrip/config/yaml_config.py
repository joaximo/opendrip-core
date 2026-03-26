from pathlib import Path

import yaml

from opendrip.config.models import AppConfig


def load_config(config_path: str = "config.yaml") -> AppConfig:
    """Load and validate config.yaml."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(path) as f:
        raw = yaml.safe_load(f)

    config = AppConfig(**raw)

    # Validate that all schedule exchange references exist
    for schedule_name, schedule in config.schedules.items():
        if schedule.exchange not in config.exchanges:
            raise ValueError(
                f"Schedule '{schedule_name}' references exchange '{schedule.exchange}' "
                f"which is not defined in the exchanges section"
            )

    return config
