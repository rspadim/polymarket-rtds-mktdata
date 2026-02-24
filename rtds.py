import logging
import logging.handlers
import os
import sys

ROOT = os.path.dirname(__file__)
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from src.app import run
from src.config import load_polymarket_config


def setup_logging(config_path: str = "config.json") -> None:
    """Setup logging with file rotation (10 days roundrobin)."""
    cfg = load_polymarket_config(config_path)

    # Create log directory if it doesn't exist
    os.makedirs(cfg.log_dir, exist_ok=True)

    # Configure logging format
    log_format = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    log_level = getattr(logging, cfg.log_level, logging.INFO)

    # Setup root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)

    # Create console handler (always show on console)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(log_level)
    console_formatter = logging.Formatter(log_format, datefmt="%Y-%m-%d %H:%M:%S")
    console_handler.setFormatter(console_formatter)
    root_logger.addHandler(console_handler)

    # Create file handler with 10-day rotation (roundrobin)
    log_file = os.path.join(cfg.log_dir, "rtds_mktdata.log")
    file_handler = logging.handlers.TimedRotatingFileHandler(
        log_file,
        when="midnight",  # Rotate at midnight every day
        interval=1,
        backupCount=10,  # Keep 10 days of logs (roundrobin)
        utc=True,
    )
    file_handler.setLevel(log_level)
    file_formatter = logging.Formatter(log_format, datefmt="%Y-%m-%d %H:%M:%S")
    file_handler.setFormatter(file_formatter)
    root_logger.addHandler(file_handler)


if __name__ == "__main__":
    # Setup logging before running
    setup_logging()
    raise SystemExit(run())
