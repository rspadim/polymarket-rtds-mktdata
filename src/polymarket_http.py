import asyncio
import json
import logging
from typing import Any, AsyncIterator

import websockets

try:
    import orjson
except ImportError:
    orjson = None

from .config import PolymarketConfig

logger = logging.getLogger(__name__)


def fast_json_loads(data: str | bytes) -> dict[str, Any]:
    """Parse JSON using orjson if available, fallback to standard json."""
    if orjson is not None:
        try:
            return orjson.loads(data)
        except Exception:
            pass
    return json.loads(data)


# Global stats for per-websocket throughput monitoring
_ws_message_counts: dict[int, int] = {}
_ws_last_reset_time: dict[int, float] = {}


def get_ws_throughput() -> dict[int, float]:
    """Get current throughput for each websocket."""
    throughput = {}
    current_time = asyncio.get_event_loop().time()

    for ws_id, count in _ws_message_counts.items():
        last_reset = _ws_last_reset_time.get(ws_id, current_time)
        elapsed = current_time - last_reset
        throughput[ws_id] = count / elapsed if elapsed > 0 else 0

    return throughput


def reset_ws_counters() -> None:
    """Reset all websocket message counters."""
    global _ws_message_counts, _ws_last_reset_time
    current_time = asyncio.get_event_loop().time()

    for ws_id in _ws_message_counts:
        _ws_message_counts[ws_id] = 0
        _ws_last_reset_time[ws_id] = current_time


async def _handle_single_websocket(
    cfg: PolymarketConfig,
    messages: list[dict],
    queue: asyncio.Queue,
    ws_id: int,
) -> None:
    """Handle a single WebSocket connection, putting records into shared queue."""
    global _ws_message_counts, _ws_last_reset_time

    reconnect_timeout = max(cfg.reconnect_seconds, 0.1)
    # Use ws-specific idle timeout if configured, otherwise use default
    idle_timeout = max(cfg.ws_idle_timeouts.get(ws_id, cfg.idle_timeout_seconds), 1)
    message_count = 0

    # Initialize counters for this websocket
    _ws_message_counts[ws_id] = 0
    _ws_last_reset_time[ws_id] = asyncio.get_event_loop().time()

    while True:
        ws = None
        monitor_task = None
        ping_task = None
        last_message_at = asyncio.get_event_loop().time()
        message_count = 0
        try:
            # Format headers if present
            extra_headers = {}
            if cfg.ws_headers:
                extra_headers = cfg.ws_headers

            logger.info(f"[ws-{ws_id}] connecting... (topics: {[m.get('subscriptions', [{}])[0].get('topic', '?') for m in messages]})")

            async with websockets.connect(cfg.ws_url, extra_headers=extra_headers) as ws:
                # Send subscribe messages
                for message in messages:
                    await ws.send(json.dumps(message))
                    if cfg.debug:
                        logger.debug(f"[ws-{ws_id}] sent: {json.dumps(message)[:100]}")

                logger.info(f"[ws-{ws_id}] connected, subscribed to {len(messages)} topic(s)")

                # Monitor idle timeout in background
                async def monitor_idle():
                    while True:
                        await asyncio.sleep(1)
                        elapsed = asyncio.get_event_loop().time() - last_message_at
                        if elapsed > idle_timeout:
                            logger.warning(f"[ws-{ws_id}] idle timeout after {idle_timeout}s, reconnecting...")
                            try:
                                await ws.close()
                            except Exception:
                                pass
                            break

                monitor_task = asyncio.create_task(monitor_idle())

                # Send PING periodically in background
                last_ping_at = asyncio.get_event_loop().time()

                async def send_ping():
                    nonlocal last_ping_at
                    while True:
                        await asyncio.sleep(1)  # Check every 1 second for responsiveness
                        elapsed = asyncio.get_event_loop().time() - last_ping_at
                        if elapsed >= cfg.ping_interval_seconds:
                            try:
                                await ws.send("PING")
                                last_ping_at = asyncio.get_event_loop().time()
                                if cfg.debug:
                                    logger.debug(f"[ws-{ws_id}] sent PING")
                            except Exception:
                                break

                ping_task = asyncio.create_task(send_ping())

                # Read loop without timeout
                while True:
                    try:
                        raw = await ws.recv()
                    except websockets.exceptions.ConnectionClosed:
                        logger.warning(f"[ws-{ws_id}] connection closed by server")
                        break

                    try:
                        last_message_at = asyncio.get_event_loop().time()
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="ignore")

                        if cfg.debug:
                            logger.debug(f"[ws-{ws_id}] {raw[:500]}")

                        payload = fast_json_loads(raw)
                        await queue.put(payload)
                        message_count += 1
                        _ws_message_counts[ws_id] += 1
                    except (json.JSONDecodeError, ValueError) as exc:
                        logger.error(f"[ws-{ws_id}] failed to parse JSON: {type(exc).__name__}: {exc}, raw: {raw[:500]}")
                        continue

        except asyncio.CancelledError:
            # Graceful cancellation (e.g., from Ctrl+C or shutdown)
            logger.info(f"[ws-{ws_id}] cancelled after {message_count} messages")
            raise
        except websockets.exceptions.ConnectionClosed as exc:
            logger.warning(f"[ws-{ws_id}] connection closed ({message_count} messages received): {exc.rcvd_then_sent}, reconnecting in {reconnect_timeout}s")
        except Exception as exc:
            logger.error(f"[ws-{ws_id}] error ({message_count} messages): {type(exc).__name__}: {exc}, reconnecting in {reconnect_timeout}s")
        finally:
            if ping_task:
                ping_task.cancel()
                try:
                    await ping_task
                except asyncio.CancelledError:
                    pass
            if monitor_task:
                monitor_task.cancel()
                try:
                    await monitor_task
                except asyncio.CancelledError:
                    pass
            if ws is not None:
                try:
                    await asyncio.wait_for(ws.close(), timeout=2.0)
                except asyncio.TimeoutError:
                    logger.warning(f"[ws-{ws_id}] timeout closing websocket (2s), forcing close")
                except Exception:
                    pass

        await asyncio.sleep(reconnect_timeout)


async def iter_polymarket_records_async(cfg: PolymarketConfig) -> AsyncIterator[dict[str, Any]]:
    """
    Create multiple WebSocket connections and yield records from shared queue.
    Each element in subscribe_messages is a separate WebSocket connection.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    tasks = []

    try:
        # Create a task for each WebSocket connection
        for ws_id, messages in enumerate(cfg.subscribe_messages, 1):
            task = asyncio.create_task(
                _handle_single_websocket(cfg, messages, queue, ws_id)
            )
            tasks.append(task)

        logger.info(f"started {len(tasks)} websocket connection(s)")

        # Yield records from the queue indefinitely
        while True:
            record = await queue.get()
            yield record
    except (KeyboardInterrupt, asyncio.CancelledError):
        # Graceful shutdown
        logger.info("shutting down websocket connections...")
    finally:
        # Cleanup: cancel all tasks silently
        for task in tasks:
            task.cancel()
        # Wait for all tasks to finish cancelling
        await asyncio.gather(*tasks, return_exceptions=True)
        logger.info("all websocket connections closed")
