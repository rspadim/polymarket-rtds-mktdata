import asyncio
import logging
import os
import sys

from .config import load_polymarket_config
from .polymarket_http import (
    iter_polymarket_records_async,
    get_ws_throughput,
    reset_ws_counters,
)
from .storage import append_ndjson_records, _file_cache, init_file_cache

logger = logging.getLogger(__name__)


async def _monitor_throughput() -> None:
    """Monitor and log message throughput per websocket every 30 seconds."""
    while True:
        await asyncio.sleep(30)
        throughput = get_ws_throughput()

        if not throughput:
            continue

        # Format per-websocket throughput
        ws_stats = ", ".join(
            f"ws-{ws_id}: {rate:.2f} msg/s" for ws_id, rate in sorted(throughput.items())
        )
        total_rate = sum(throughput.values())
        logger.info(f"throughput: {total_rate:.2f} msg/s total [{ws_stats}]")

        # Reset counters for next period
        reset_ws_counters()


async def run_async() -> int:
    config_path = os.getenv("RTDS_CONFIG_PATH", "config.json")
    cfg = load_polymarket_config(config_path)
    base_dir = cfg.output_dir

    # Initialize file cache with configured max files and flush/fsync intervals
    init_file_cache(
        cfg.max_open_files,
        cfg.flush_interval_messages,
        cfg.fsync_interval_seconds,
        cfg.file_buffering_size,
    )

    # Start throughput monitoring task
    monitor_task = asyncio.create_task(_monitor_throughput())

    try:
        record_count = 0
        async for record in iter_polymarket_records_async(cfg):
            topic = record.get("topic", "unknown")
            timestamp_ms = record.get("timestamp")
            if timestamp_ms is None:
                continue
            try:
                await append_ndjson_records(
                    base_dir=base_dir,
                    topic=topic,
                    records=[record],
                    timestamp_ms=timestamp_ms,
                    filters=cfg.filters,
                    filename_config=cfg.filename_config,
                )
                record_count += 1
            except Exception as e:
                logger.error(f"ERROR processing record: {type(e).__name__}: {e}")
    finally:
        # Cancel monitoring task
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
            pass

        # Ensure all files are closed on shutdown
        logger.info(f"processed {record_count} records total")
        logger.info("closing all files...")
        await _file_cache.close_all()
        logger.info("shutdown complete")

    return 0


def run() -> int:
    try:
        return asyncio.run(run_async())
    except KeyboardInterrupt:
        logger.info("shutting down gracefully...")
        return 0


if __name__ == "__main__":
    sys.exit(run())
