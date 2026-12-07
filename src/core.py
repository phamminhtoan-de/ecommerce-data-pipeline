from functools import lru_cache
import json
import logging
from logging.handlers import RotatingFileHandler
import sys
import time
import urllib.request

from sqlalchemy import create_engine, text

from src.config.settings import (
    ALERT_ON_SCRIPT_ERROR,
    ALERT_WEBHOOK_URL,
    LOG_LEVEL_CONSOLE,
    LOG_LEVEL_FILE,
    LOGS_DIR,
    SRC_SQLALCHEMY_URI,
    TGT_SQLALCHEMY_URI,
)


def setup_logging(log_filename="pipeline.log"):
    root = logging.getLogger()
    if root.handlers:
        return root

    logging.Formatter.converter = time.gmtime
    root.setLevel(logging.DEBUG)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, LOG_LEVEL_CONSOLE, logging.INFO))
    console_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s UTC | %(levelname)-7s | %(module)-9s:%(lineno)-4d | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root.addHandler(console_handler)

    file_handler = RotatingFileHandler(
        LOGS_DIR / log_filename, maxBytes=10_000_000, backupCount=5, encoding="utf-8"
    )
    file_handler.setLevel(getattr(logging, LOG_LEVEL_FILE, logging.DEBUG))
    file_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s.%(msecs)03d UTC | %(levelname)-7s | %(name)-14s | %(module)-9s:%(lineno)-4d | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root.addHandler(file_handler)

    return root


def get_logger(name=__name__):
    setup_logging()
    return logging.getLogger(name)


logger = get_logger(__name__)


@lru_cache(maxsize=1)
def get_source_engine():
    return create_engine(
        SRC_SQLALCHEMY_URI,
        pool_pre_ping=True,
    )


@lru_cache(maxsize=1)
def get_target_engine():
    return create_engine(
        TGT_SQLALCHEMY_URI,
        pool_pre_ping=True,
        pool_size=10,
        max_overflow=20,
    )


def dispose_engines(source=False, target=False):
    if source and get_source_engine.cache_info().currsize > 0:
        try:
            get_source_engine().dispose()
        except Exception:
            pass
    if target and get_target_engine.cache_info().currsize > 0:
        try:
            get_target_engine().dispose()
        except Exception:
            pass


def test_source_connection():
    try:
        with get_source_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("Kết nối Source Database thành công!")
        return True
    except Exception as exc:
        logger.error(f"Lỗi kết nối Source Database (SQL Server): {exc}")
        raise


def test_target_connection():
    try:
        with get_target_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("Kết nối Target Database thành công!")
        return True
    except Exception as exc:
        logger.error(f"Lỗi kết nối Target Database (PostgreSQL): {exc}")
        raise


def test_connections():
    test_source_connection()
    test_target_connection()
    return True


def send_alert_webhook(message):
    if not ALERT_ON_SCRIPT_ERROR or not ALERT_WEBHOOK_URL:
        return
    try:
        payload = json.dumps({"content": message, "text": message}).encode("utf-8")
        req = urllib.request.Request(
            ALERT_WEBHOOK_URL,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5):
            pass
        logger.info("Đã gửi thông báo cảnh báo qua Webhook thành công.")
    except Exception as e:
        logger.warning(f"Không thể gửi thông báo qua Webhook: {e}")
