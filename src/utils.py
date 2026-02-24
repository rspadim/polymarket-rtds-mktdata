import datetime as dt
import json
import os
import re
from typing import Any


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def to_iso_timestamp(value: Any) -> str:
    if isinstance(value, (int, float)):
        seconds = float(value)
        if seconds > 1e12:
            seconds = seconds / 1000.0
        return dt.datetime.fromtimestamp(seconds, tz=dt.timezone.utc).isoformat(
            timespec="seconds"
        )
    if isinstance(value, str) and value.strip():
        return value
    return utc_now_iso()


def safe_name(value: str) -> str:
    value = value.strip().lower()
    value = value.replace("/", "_")
    value = re.sub(r"[^a-z0-9._-]+", "_", value)
    return value.strip("_") or "unknown"


def get_env_json(name: str) -> dict[str, Any] | None:
    raw = os.getenv(name)
    if not raw:
        return None
    return json.loads(raw)


def get_by_path(data: Any, path: str) -> Any:
    if not path:
        return data
    current: Any = data
    for part in path.split("."):
        if isinstance(current, list):
            try:
                index = int(part)
            except ValueError:
                return None
            current = current[index] if 0 <= index < len(current) else None
        elif isinstance(current, dict):
            current = current.get(part)
        else:
            return None
    return current
