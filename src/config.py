from dataclasses import dataclass

import commentjson


@dataclass(frozen=True)
class PolymarketConfig:
    output_dir: str
    log_dir: str
    log_level: str
    ws_url: str
    ws_headers: dict | None
    subscribe_messages: list[dict]
    debug: bool
    idle_timeout_seconds: float
    ws_idle_timeouts: dict[int, float]
    reconnect_seconds: float
    filters: dict
    filename_config: dict
    max_open_files: int
    flush_interval_messages: int
    fsync_interval_seconds: float
    file_buffering_size: int
    ping_interval_seconds: float


def load_polymarket_config(path: str) -> PolymarketConfig:
    with open(path, "r", encoding="utf-8") as f:
        payload = commentjson.load(f)
    ws_url = str(payload.get("ws_url", "")).strip()
    if not ws_url:
        raise RuntimeError("ws_url is required in config.json")

    # Normalize subscribe_messages: if old format (list[dict]), convert to new format (list[list[dict]])
    messages = payload.get("subscribe_messages", [])
    if messages and isinstance(messages[0], dict):
        # Old format: wrap in array
        messages = [messages]

    # Parse ws_idle_timeouts: convert string keys to int
    ws_idle_timeouts_raw = payload.get("ws_idle_timeouts", {})
    ws_idle_timeouts = {int(k): float(v) for k, v in ws_idle_timeouts_raw.items()}

    return PolymarketConfig(
        output_dir=str(payload.get("output_dir", "data")).strip(),
        log_dir=str(payload.get("log_dir", "logs")).strip(),
        log_level=str(payload.get("log_level", "INFO")).strip().upper(),
        ws_url=ws_url,
        ws_headers=payload.get("ws_headers") or None,
        subscribe_messages=list(messages),
        debug=bool(payload.get("debug", False)),
        idle_timeout_seconds=float(payload.get("idle_timeout_seconds", 5)),
        ws_idle_timeouts=ws_idle_timeouts,
        reconnect_seconds=float(payload.get("reconnect_seconds", 1)),
        filters=payload.get("filter", {}),
        filename_config=payload.get("filename", {}),
        max_open_files=int(payload.get("max_open_files", 1024)),
        flush_interval_messages=int(payload.get("flush_interval_messages", 100)),
        fsync_interval_seconds=float(payload.get("fsync_interval_seconds", 10.0)),
        file_buffering_size=int(payload.get("file_buffering_size", 65536)),
        ping_interval_seconds=float(payload.get("ping_interval_seconds", 15.0)),
    )
