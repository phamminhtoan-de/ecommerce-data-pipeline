import os
from pathlib import Path
from urllib.parse import quote_plus
from dotenv import load_dotenv
import yaml

BASE_DIR = Path(__file__).resolve().parents[2]

LOGS_DIR = BASE_DIR / "logs"
VALIDATE_SQL_PATH = BASE_DIR / "sql" / "validate_table.sql"
BRONZE_DDL_SQL_PATH = BASE_DIR / "sql" / "bronze" / "bronze_ddl.sql"

LOGS_DIR.mkdir(parents=True, exist_ok=True)

load_dotenv(BASE_DIR / ".env")


def _escape_odbc_value(value):
    text_val = "" if value is None else str(value)
    if any(ch in text_val for ch in (";", "{", "}", " ", "\t")):
        return "{" + text_val.replace("}", "}}") + "}"
    return text_val


LOG_LEVEL_CONSOLE = os.getenv("LOG_LEVEL_CONSOLE", "INFO").upper()
LOG_LEVEL_FILE = os.getenv("LOG_LEVEL_FILE", "DEBUG").upper()
ETL_MAX_WORKERS = max(1, int(os.getenv("ETL_MAX_WORKERS", "4") or "4"))
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "").strip()
ALERT_ON_SCRIPT_ERROR = str(os.getenv("ALERT_ON_SCRIPT_ERROR", "true")).lower() in ["yes", "true", "1"]
SRC_DB_TIMEZONE = os.getenv("SRC_DB_TIMEZONE", "UTC").strip() or "UTC"

SRC_DB_CONNECT_TIMEOUT = max(1, int(os.getenv("SRC_DB_CONNECT_TIMEOUT", "30") or "30"))
TGT_DB_CONNECT_TIMEOUT = max(1, int(os.getenv("TGT_DB_CONNECT_TIMEOUT", "15") or "15"))
TGT_DB_STATEMENT_TIMEOUT_MS = max(0, int(os.getenv("TGT_DB_STATEMENT_TIMEOUT_MS", "300000") or "300000"))
TGT_DB_LOCK_TIMEOUT_MS = max(0, int(os.getenv("TGT_DB_LOCK_TIMEOUT_MS", "30000") or "30000"))
DB_POOL_RECYCLE = max(60, int(os.getenv("DB_POOL_RECYCLE", "1800") or "1800"))

SRC_DB_DRIVER = os.getenv("SRC_DB_DRIVER")
SRC_DB_SERVER = os.getenv("SRC_DB_SERVER")
SRC_DB_PORT = os.getenv("SRC_DB_PORT")
SRC_DB_NAME = os.getenv("SRC_DB_NAME")
SRC_DB_TRUSTED_CONNECTION = str(os.getenv("SRC_DB_TRUSTED_CONNECTION", "")).lower() in ["yes", "true", "1"]
SRC_DB_TRUST_SERVER_CERTIFICATE = (os.getenv("SRC_DB_TRUST_SERVER_CERTIFICATE") or "").strip()
SRC_DB_USER = os.getenv("SRC_DB_USER")
SRC_DB_PASSWORD = os.getenv("SRC_DB_PASSWORD")

src_auth = (
    "Trusted_Connection=yes;"
    if SRC_DB_TRUSTED_CONNECTION
    else f"UID={_escape_odbc_value(SRC_DB_USER)};PWD={_escape_odbc_value(SRC_DB_PASSWORD)};"
)

src_server_target = (
    f"{SRC_DB_SERVER},{str(SRC_DB_PORT).strip()}"
    if SRC_DB_PORT and str(SRC_DB_PORT).strip()
    else SRC_DB_SERVER
)

src_cert_clause = (
    f"TrustServerCertificate={_escape_odbc_value(SRC_DB_TRUST_SERVER_CERTIFICATE)};"
    if SRC_DB_TRUST_SERVER_CERTIFICATE
    else ""
)

SRC_DB_CONNECTION_STRING = (
    f"DRIVER={{{SRC_DB_DRIVER}}};"
    f"SERVER={src_server_target};"
    f"DATABASE={SRC_DB_NAME};"
    f"{src_auth}"
    f"{src_cert_clause}"
    f"Connection Timeout={SRC_DB_CONNECT_TIMEOUT};"
)

src_params = quote_plus(SRC_DB_CONNECTION_STRING)
SRC_SQLALCHEMY_URI = f"mssql+pyodbc:///?odbc_connect={src_params}"

TGT_DB_HOST = os.getenv("TGT_DB_HOST")
TGT_DB_PORT = os.getenv("TGT_DB_PORT")
TGT_DB_NAME = os.getenv("TGT_DB_NAME")
TGT_DB_USER = os.getenv("TGT_DB_USER")
TGT_DB_PASSWORD = os.getenv("TGT_DB_PASSWORD")
TGT_DB_SCHEMA = os.getenv("TGT_DB_SCHEMA", "bronze")
CHECKPOINT_SCHEMA = os.getenv("CHECKPOINT_SCHEMA", "etl_metadata")
CHECKPOINT_TABLE = os.getenv("CHECKPOINT_TABLE", "_pipeline_checkpoints")
CHUNK_LOG_TABLE = os.getenv("CHUNK_LOG_TABLE", "_pipeline_chunk_checkpoints")
MONITORING_SCHEMA = os.getenv("MONITORING_SCHEMA", "monitoring")
ERROR_RECORDS_TABLE = os.getenv("ERROR_RECORDS_TABLE", "error_records")

TGT_SQLALCHEMY_URI = (
    f"postgresql+psycopg2://{quote_plus(TGT_DB_USER or '')}:{quote_plus(TGT_DB_PASSWORD or '')}"
    f"@{TGT_DB_HOST}:{TGT_DB_PORT}/{TGT_DB_NAME}"
)

EXTRACT_RULES_FILE = Path(__file__).resolve().parent / "extract_rules.yaml"
with open(EXTRACT_RULES_FILE, "r", encoding="utf-8") as f:
    EXTRACT_PIPELINE_RULES = yaml.safe_load(f)
