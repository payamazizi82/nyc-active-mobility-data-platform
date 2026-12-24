from __future__ import annotations

import os
from urllib.parse import urlparse
from datetime import datetime

from ruamel.yaml import YAML
import pendulum


def load_config() -> dict:
    """
    Load pipeline configuration from a YAML file.

    Uses PIPELINE_CONFIG_PATH if defined; otherwise, resolves the default
    configuration file path relative to the project directory.
    """

    config_path = os.environ.get("PIPELINE_CONFIG_PATH")

    if not config_path:
        config_function = os.path.dirname(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        )
        config_path = os.path.join(config_function, "config", "pipeline_config.yml")

    yaml = YAML(typ="safe", pure=True)

    with open(config_path) as f:
        return yaml.load(f)


cfg = load_config()


def parse_aware_datetime(value: str, timezone: str) -> pendulum.DateTime:
    """
    Parse and convert a timezone-aware ISO-8601 datetime string.

    Validates the input format and ensures timezone information is present.
    Returns the parsed datetime converted to the specified timezone.
    """

    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected a non-empty ISO-8601 datetime string.")

    clean = value.strip()

    try:
        dt = datetime.fromisoformat(clean.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"Invalid ISO-8601 datetime: {value}") from exc

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Timezone information is required: {value}")

    return pendulum.instance(dt).in_timezone(timezone)
