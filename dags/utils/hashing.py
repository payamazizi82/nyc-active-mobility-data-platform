from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

import numpy as np
import pandas as pd


def canonical_value(value: Any) -> Any:
    """
    Normalize values into consistent, JSON-compatible representations.

    Handles missing values, numeric types, dates, timestamps, strings,
    bytes, and nested collections to ensure consistent record serialization.
    """

    if value is None:
        return None

    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    if isinstance(value, (bool, np.bool_)):
        return bool(value)

    if isinstance(value, (int, np.integer)):
        return int(value)

    if isinstance(value, (float, np.floating)):
        value = float(value)

        if not math.isfinite(value):
            return str(value)

        if value.is_integer():
            return int(value)

        return value

    if isinstance(value, Decimal):
        if not value.is_finite():
            return str(value)

        if value == value.to_integral_value():
            return int(value)

        return str(value.normalize())

    if isinstance(value, (datetime, pd.Timestamp)):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)

        return value.isoformat()

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, str):
        stripped = value.strip()
        return stripped if stripped else None

    if isinstance(value, (bytes, bytearray)):
        decoded = value.decode("utf-8", errors="replace").strip()
        return decoded if decoded else None

    if isinstance(value, np.generic):
        return canonical_value(value.item())

    if isinstance(value, dict):
        normalized = {}

        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(
                    f"Dictionary keys must be strings; got {type(key).__name__}."
                )

            normalized[key] = canonical_value(item)

        return normalized

    if isinstance(value, (list, tuple)):
        return [canonical_value(item) for item in value]

    raise TypeError(
        f"Unsupported value type during record hashing: {type(value).__name__}"
    )


def record_hash(record: dict[str, Any]) -> str:
    """
    Generate a deterministic SHA-256 hash for a source record.

    Normalizes record values, serializes the record with sorted keys,
    and hashes the resulting JSON representation for change detection.
    """

    normalized = {}

    for key, value in record.items():
        if not isinstance(key, str):
            raise TypeError(f"Record keys must be strings; got {type(key).__name__}.")

        normalized[key] = canonical_value(value)

    serialized = json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )

    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
