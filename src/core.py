from contextvars import ContextVar
from functools import lru_cache
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from sqlalchemy import create_engine, text

from src.config.settings import (
    ALERT_ON_SCRIPT_ERROR,
    ALERT_WEBHOOK_URL,
    DB_POOL_RECYCLE,
    LOG_LEVEL_CONSOLE,
    LOG_LEVEL_FILE,
    LOGS_DIR,
    SRC_DB_CONNECT_TIMEOUT,
    SRC_SQLALCHEMY_URI,
    TGT_DB_CONNECT_TIMEOUT,
    TGT_DB_LOCK_TIMEOUT_MS,
    TGT_DB_STATEMENT_TIMEOUT_MS,
    TGT_SQLALCHEMY_URI,
)

_LOG_RUN_ID = ContextVar("log_run_id", default="-")
_LOG_BATCH_ID = ContextVar("log_batch_id", default="-")
_LOG_ENTRY_POINT = ContextVar("log_entry_point", default="")

_SECRET_URL_RE = re.compile(r"://[^@\s]+@")
_SECRET_PWD_RE = re.compile(r"(?i)\b(PWD|PASSWORD)\s*=\s*[^;\s]+")


def _default_entry_point():
    return "airflow" if _is_airflow_env() else "cli"


def _is_airflow_env():
    return bool(os.getenv("AIRFLOW_CTX_DAG_ID") or os.getenv("AIRFLOW_HOME"))


class _PipelineContextFilter(logging.Filter):
    def filter(self, record):
        entry = _LOG_ENTRY_POINT.get() or _default_entry_point()
        record.entry_point = entry
        record.run_id = _LOG_RUN_ID.get()
        record.batch_id = _LOG_BATCH_ID.get()
        return True


def set_log_context(run_id=None, batch_id=None, entry_point=None):
    if run_id is not None:
        _LOG_RUN_ID.set(str(run_id))
    if batch_id is not None:
        _LOG_BATCH_ID.set(str(batch_id))
    if entry_point is not None:
        _LOG_ENTRY_POINT.set(str(entry_point))


def setup_logging(log_filename="pipeline.log"):
    root = logging.getLogger()
    if root.handlers:
        return root

    logging.Formatter.converter = time.gmtime
    root.setLevel(logging.DEBUG)

    ctx_filter = _PipelineContextFilter()

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, LOG_LEVEL_CONSOLE, logging.INFO))
    console_handler.addFilter(ctx_filter)
    console_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s UTC | %(levelname)-7s | [%(entry_point)s run=%(run_id)s batch=%(batch_id)s] "
            "| %(module)-9s:%(lineno)-4d | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root.addHandler(console_handler)

    if not _is_airflow_env():
        file_handler = RotatingFileHandler(
            LOGS_DIR / log_filename, maxBytes=10_000_000, backupCount=5, encoding="utf-8"
        )
        file_handler.setLevel(getattr(logging, LOG_LEVEL_FILE, logging.DEBUG))
        file_handler.addFilter(ctx_filter)
        file_handler.setFormatter(
            logging.Formatter(
                "%(asctime)s.%(msecs)03d UTC | %(levelname)-7s | [%(entry_point)s run=%(run_id)s batch=%(batch_id)s] "
                "| %(name)-14s | %(module)-9s:%(lineno)-4d | %(message)s",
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
        pool_recycle=DB_POOL_RECYCLE,
        connect_args={"timeout": SRC_DB_CONNECT_TIMEOUT},
    )


@lru_cache(maxsize=1)
def get_target_engine():
    pg_options = []
    if TGT_DB_STATEMENT_TIMEOUT_MS > 0:
        pg_options.append(f"-c statement_timeout={TGT_DB_STATEMENT_TIMEOUT_MS}")
    if TGT_DB_LOCK_TIMEOUT_MS > 0:
        pg_options.append(f"-c lock_timeout={TGT_DB_LOCK_TIMEOUT_MS}")

    connect_args = {"connect_timeout": TGT_DB_CONNECT_TIMEOUT}
    if pg_options:
        connect_args["options"] = " ".join(pg_options)

    return create_engine(
        TGT_SQLALCHEMY_URI,
        pool_pre_ping=True,
        pool_recycle=DB_POOL_RECYCLE,
        pool_size=10,
        max_overflow=20,
        connect_args=connect_args,
    )


def dispose_engines(source=False, target=False):
    if source and get_source_engine.cache_info().currsize > 0:
        try:
            get_source_engine().dispose()
        except Exception:
            logger.warning("Không thể đóng kết nối Source engine sạch sẽ.", exc_info=True)
    if target and get_target_engine.cache_info().currsize > 0:
        try:
            get_target_engine().dispose()
        except Exception:
            logger.warning("Không thể đóng kết nối Target engine sạch sẽ.", exc_info=True)


def check_source_connection():
    with get_source_engine().connect() as conn:
        conn.execute(text("SELECT 1"))
    logger.info("Kết nối Source Database thành công!")
    return True


def check_target_connection():
    with get_target_engine().connect() as conn:
        conn.execute(text("SELECT 1"))
    logger.info("Kết nối Target Database thành công!")
    return True


def check_db_connections():
    check_source_connection()
    check_target_connection()
    return True


def sanitize_error_for_alert(prefix, exc, run_id=None, batch_id=None):
    first_line = str(exc).splitlines()[0] if str(exc) else ""
    redacted = _SECRET_URL_RE.sub("://***@", first_line)
    redacted = _SECRET_PWD_RE.sub(lambda m: f"{m.group(1)}=***", redacted)
    if len(redacted) > 200:
        redacted = redacted[:200] + "..."

    ctx_parts = []
    if run_id:
        ctx_parts.append(f"run_id={run_id}")
    if batch_id:
        ctx_parts.append(f"batch_id={batch_id}")
    ctx_suffix = f" ({', '.join(ctx_parts)})" if ctx_parts else ""

    exc_type = type(exc).__name__
    detail = f": {redacted}" if redacted else ""
    return f"{prefix}{ctx_suffix} [{exc_type}]{detail}"


def send_alert_webhook(message):
    if not ALERT_ON_SCRIPT_ERROR or not ALERT_WEBHOOK_URL:
        return

    parsed = urllib.parse.urlparse(ALERT_WEBHOOK_URL)
    if parsed.scheme != "https" or not parsed.netloc:
        logger.warning(
            "Từ chối gửi cảnh báo Webhook vì ALERT_WEBHOOK_URL không dùng giao thức https:// hợp lệ "
            f"(scheme='{parsed.scheme}')."
        )
        return

    payload = json.dumps({"content": message, "text": message}).encode("utf-8")
    req = urllib.request.Request(
        ALERT_WEBHOOK_URL,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    backoffs = (1, 2)
    max_attempts = len(backoffs) + 1
    for attempt in range(1, max_attempts + 1):
        try:
            with urllib.request.urlopen(req, timeout=5):
                pass
            logger.info("Đã gửi thông báo cảnh báo qua Webhook thành công.")
            return
        except urllib.error.HTTPError as exc:
            is_retryable = exc.code == 429 or exc.code >= 500
            if not is_retryable or attempt == max_attempts:
                logger.warning(
                    f"Không thể gửi thông báo qua Webhook sau {attempt} lần thử (HTTP {exc.code}).",
                    exc_info=True,
                )
                return
        except (urllib.error.URLError, TimeoutError):
            if attempt == max_attempts:
                logger.warning(
                    f"Không thể gửi thông báo qua Webhook sau {attempt} lần thử.",
                    exc_info=True,
                )
                return
        time.sleep(backoffs[attempt - 1])
