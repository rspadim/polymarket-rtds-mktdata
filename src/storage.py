import asyncio
import datetime as dt
import json
import logging
import os
from typing import Any, Iterable
from copy import deepcopy
from collections import OrderedDict

import aiofiles

from .utils import safe_name

logger = logging.getLogger(__name__)


class AsyncFileCache:
    """LRU cache for opened aiofiles to avoid "too many open files" errors.

    Supports automatic flush and fsync based on:
    - Number of messages written (flush_interval_messages)
    - Time elapsed (fsync_interval_seconds)
    """

    def __init__(self, max_files: int = 50, flush_interval_messages: int = 100, fsync_interval_seconds: float = 10.0, file_buffering_size: int = 65536):
        self.max_files = max_files
        self.flush_interval_messages = flush_interval_messages
        self.fsync_interval_seconds = fsync_interval_seconds
        self.file_buffering_size = file_buffering_size
        self.cache: dict[str, Any] = {}
        self.lru: OrderedDict[str, None] = OrderedDict()
        # Track message count and last fsync time per file
        self.message_counts: dict[str, int] = {}
        self.last_fsync_time: dict[str, float] = {}

    async def get_or_open(self, path: str, mode: str = "a", encoding: str = "utf-8"):
        """Get file handle from cache or open new one. Maintains LRU order."""
        if path in self.cache:
            # Move to end (most recently used)
            self.lru.move_to_end(path)
            return self.cache[path]

        # Need to open new file
        # If cache is full, close least recently used
        if len(self.cache) >= self.max_files:
            lru_path = next(iter(self.lru))  # Get first (oldest) item
            await self._close_file(lru_path)
            del self.cache[lru_path]
            del self.lru[lru_path]
            self.message_counts.pop(lru_path, None)
            self.last_fsync_time.pop(lru_path, None)

        # Open new file
        file_handle = await aiofiles.open(path, mode, encoding=encoding, buffering=self.file_buffering_size)
        self.cache[path] = file_handle
        self.lru[path] = None
        self.message_counts[path] = 0
        self.last_fsync_time[path] = asyncio.get_event_loop().time()

        return file_handle

    async def record_written(self, path: str) -> None:
        """Call after writing a record. Triggers flush/fsync if needed."""
        self.message_counts[path] = self.message_counts.get(path, 0) + 1
        current_time = asyncio.get_event_loop().time()
        last_fsync = self.last_fsync_time.get(path, current_time)

        # Check if should flush based on message count
        should_flush = self.message_counts[path] >= self.flush_interval_messages

        # Check if should fsync based on time
        should_fsync = (current_time - last_fsync) >= self.fsync_interval_seconds

        if should_flush or should_fsync:
            await self._flush_and_fsync(path, should_fsync)

    async def _flush_and_fsync(self, path: str, do_fsync: bool = True) -> None:
        """Flush buffer to kernel and optionally sync to disk."""
        if path not in self.cache:
            return

        try:
            f = self.cache[path]
            # Flush to kernel
            await f.flush()

            # Sync to disk if requested (using os.fsync with file descriptor)
            if do_fsync:
                try:
                    fd = f.fileno()
                    os.fsync(fd)
                except (AttributeError, ValueError, OSError):
                    # If fsync fails (e.g., on some systems), just continue
                    pass
                self.last_fsync_time[path] = asyncio.get_event_loop().time()

            # Reset message counter after flush
            self.message_counts[path] = 0
        except Exception as e:
            logger.error(f"Error flushing/syncing {path}: {e}")

    async def _close_file(self, path: str) -> None:
        """Close a single file, flushing first."""
        if path in self.cache:
            try:
                f = self.cache[path]
                await f.flush()
                await f.close()
            except Exception:
                pass

    async def close_all(self):
        """Close all opened files, flushing first."""
        for path, file_handle in list(self.cache.items()):
            try:
                await file_handle.flush()
                await file_handle.close()
            except Exception:
                pass
        self.cache.clear()
        self.lru.clear()
        self.message_counts.clear()
        self.last_fsync_time.clear()


# Global file cache instance (will be initialized in app.py with config value)
_file_cache = AsyncFileCache(max_files=1024)


def init_file_cache(max_files: int, flush_interval_messages: int = 100, fsync_interval_seconds: float = 10.0, file_buffering_size: int = 65536) -> None:
    """Initialize the global file cache with max_files limit, flush/fsync intervals, and file buffering size."""
    global _file_cache
    _file_cache = AsyncFileCache(
        max_files=max_files,
        flush_interval_messages=flush_interval_messages,
        fsync_interval_seconds=fsync_interval_seconds,
        file_buffering_size=file_buffering_size,
    )


def _get_field_from_record(record: dict[str, Any], field_path: str) -> str | None:
    """Extract a field from record using dot notation (e.g., 'payload.conditionId')."""
    parts = field_path.split(".")
    value = record
    for part in parts:
        if isinstance(value, dict):
            value = value.get(part)
        else:
            return None
    return str(value) if value is not None else None


def _daily_path(base_dir: str, topic: str, timestamp_ms: int, identifier: str | None = None) -> str:
    """Generate daily NDJSON file path based on timestamp in milliseconds.

    If identifier is provided, includes it in the filename:
    - With identifier: activity.{identifier}.20260109.ndjson
    - Without: activity.20260109.ndjson
    """
    try:
        day = dt.datetime.fromtimestamp(timestamp_ms / 1000, tz=dt.timezone.utc).date()
    except (ValueError, OSError):
        day = dt.datetime.utcnow().date()
    day_token = day.strftime("%Y%m%d")

    if identifier:
        filename = f"{safe_name(topic)}.{safe_name(identifier)}.{day_token}.ndjson"
    else:
        filename = f"{safe_name(topic)}.{day_token}.ndjson"

    return os.path.join(base_dir, day_token, filename)


def apply_filters(record: dict[str, Any], filters: dict, topic: str, msg_type: str) -> dict[str, Any]:
    """
    Apply configured filters to remove unwanted fields from record.
    Returns a modified copy of the record.

    Filter structure:
    - "root_message": {"*": ["field1", "field2"]} - Remove fields from root of message
    - "topic_name": {"*": ["field1"]} - Remove fields from payload for all message types
    - "topic_name": {"type_name": ["field1"]} - Remove fields from payload for specific type
    """
    record = deepcopy(record)

    # Apply root_message filters (remove from root of record)
    root_filters = filters.get("root_message", {})
    if isinstance(root_filters, dict):
        fields_to_remove = None
        if msg_type in root_filters:
            fields_to_remove = root_filters[msg_type]
        elif "*" in root_filters:
            fields_to_remove = root_filters["*"]

        if fields_to_remove and isinstance(fields_to_remove, list):
            for field in fields_to_remove:
                record.pop(field, None)

    # Apply topic-specific filters (remove from payload)
    topic_filters = filters.get(topic, {})
    if isinstance(topic_filters, dict):
        # Check for exact type match or wildcard
        fields_to_remove = None
        if msg_type in topic_filters:
            fields_to_remove = topic_filters[msg_type]
        elif "*" in topic_filters:
            fields_to_remove = topic_filters["*"]

        if fields_to_remove and isinstance(fields_to_remove, list):
            # Remove fields from payload
            payload = record.get("payload", {})
            if isinstance(payload, dict):
                for field in fields_to_remove:
                    payload.pop(field, None)

    return record


async def append_ndjson_records(
    base_dir: str,
    topic: str,
    records: Iterable[dict[str, Any]],
    timestamp_ms: int,
    filters: dict | None = None,
    filename_config: dict | None = None,
    max_retries: int = 3,
) -> str:
    """
    Append raw JSON records as newline-delimited JSON (NDJSON).
    Uses file cache to avoid "too many open files" errors.
    Keeps files open in LRU cache (64KB buffer for high-frequency writes).
    Optionally applies configured filters to remove fields.
    Optionally uses custom filename based on record fields.
    Retries on write errors with exponential backoff.
    """
    if filters is None:
        filters = {}
    if filename_config is None:
        filename_config = {}

    # Extract identifier from record for filename customization
    field_name = filename_config.get(topic)
    identifier = None

    # For getting identifier, peek at first record
    records_list = list(records) if not isinstance(records, list) else records
    if records_list and field_name:
        identifier = _get_field_from_record(records_list[0], field_name)

    path = _daily_path(base_dir, topic, timestamp_ms, identifier)
    os.makedirs(os.path.dirname(path), exist_ok=True)

    # Use file cache to avoid opening/closing repeatedly
    # This prevents "too many open files" errors by maintaining LRU of opened files
    for attempt in range(max_retries):
        try:
            f = await _file_cache.get_or_open(path)
            for record in records_list:
                msg_type = record.get("type", "")
                filtered_record = apply_filters(record, filters, topic, msg_type)
                await f.write(json.dumps(filtered_record) + "\n")
                await _file_cache.record_written(path)
            return path
        except OSError as e:
            if e.errno == 24:  # "Too many open files"
                logger.warning(f"errno 24 (too many files), clearing cache and retrying... (attempt {attempt + 1}/{max_retries})")
                await _file_cache.close_all()
                if attempt == max_retries - 1:
                    logger.error(f"FAILED to write {topic} to {path}: Too many open files after {max_retries} retries")
                    raise
                await asyncio.sleep(0.1 * (attempt + 1))  # Exponential backoff
            else:
                logger.error(f"ERROR writing {topic} to {path}: {e}")
                if attempt == max_retries - 1:
                    logger.error(f"FAILED after {max_retries} retries: {e}")
                    raise
                await asyncio.sleep(0.1 * (attempt + 1))
        except Exception as e:
            logger.exception(f"UNEXPECTED ERROR writing {topic} to {path}: {type(e).__name__}: {e}")
            if attempt == max_retries - 1:
                logger.error(f"FAILED after {max_retries} retries")
                raise
            await asyncio.sleep(0.1 * (attempt + 1))

    return path
