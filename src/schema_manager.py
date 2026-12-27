import re

from sqlalchemy import inspect, text
from sqlalchemy.exc import NoSuchTableError

from src.config.settings import BRONZE_DDL_SQL_PATH, TGT_DB_SCHEMA
from src.core import get_logger

logger = get_logger(__name__)

INCREMENTAL_STRATEGIES = ("watermark", "lookback_window", "date_range")
_SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SchemaValidationError(Exception):
    pass


def _raise_schema_error(message):
    raise SchemaValidationError(message)


def init_bronze_schema(tgt_engine, ddl_path=BRONZE_DDL_SQL_PATH, target_schema=TGT_DB_SCHEMA):
    if not _SCHEMA_NAME_RE.match(str(target_schema or "")):
        raise ValueError(f"Tên schema không hợp lệ: {target_schema!r}")

    if not ddl_path.exists():
        raise FileNotFoundError(f"Không tìm thấy file DDL khởi tạo Bronze: {ddl_path}")

    ddl_sql = ddl_path.read_text(encoding="utf-8").replace("{schema}", target_schema)
    with tgt_engine.begin() as conn:
        conn.execute(text(ddl_sql))
    logger.info(f"Đã sẵn sàng cấu trúc tầng Bronze '{target_schema}' (Append-Only mode).")


def parse_columns_config(rule):
    cols = rule.get("columns")
    if not cols or cols == "*":
        return "all", []

    if isinstance(cols, list):
        return "selected", [str(c).strip() for c in cols if str(c).strip()]

    if isinstance(cols, dict):
        mode = str(cols.get("mode", "all")).lower().strip()
        col_list = cols.get("list") or cols.get("selected") or cols.get("exclude") or []
        if isinstance(col_list, list):
            col_list = [str(c).strip() for c in col_list if str(c).strip()]
        else:
            col_list = []
        return mode, col_list

    return "all", []


def resolve_extract_columns(logical_name, actual_table_name, rule, source_columns):
    source_col_map = {c["name"].lower(): c["name"] for c in source_columns}

    pks = rule.get("primary_keys", [])
    missing_pks = [pk for pk in pks if pk.lower() not in source_col_map]
    if missing_pks:
        _raise_schema_error(
            f"Vi phạm Schema Contract bảng '{logical_name}' ({actual_table_name}): "
            f"khóa chính {missing_pks} KHÔNG TỒN TẠI trên nguồn SQL Server "
            f"(có thể cột đã bị xóa hoặc đổi tên)! Dừng pipeline có kiểm soát để bảo vệ dữ liệu."
        )

    wm_col = rule.get("watermark_column")
    strategy = str(rule.get("strategy", "")).lower().strip()
    is_incremental_wm = bool(wm_col and strategy in INCREMENTAL_STRATEGIES)
    if is_incremental_wm and wm_col.lower() not in source_col_map:
        _raise_schema_error(
            f"Vi phạm Schema Contract bảng '{logical_name}' ({actual_table_name}): "
            f"cột watermark '{wm_col}' KHÔNG TỒN TẠI trên nguồn SQL Server! "
            f"Dừng pipeline có kiểm soát."
        )

    mode, col_list = parse_columns_config(rule)

    if mode == "selected":
        if not col_list:
            _raise_schema_error(
                f"Lỗi cấu hình Schema bảng '{logical_name}': "
                f"chế độ 'selected' yêu cầu cung cấp danh sách cột trong 'list'!"
            )

        missing_cols = [c for c in col_list if c.lower() not in source_col_map]
        if missing_cols:
            _raise_schema_error(
                f"Vi phạm Schema Contract bảng '{logical_name}' ({actual_table_name}): "
                f"các cột chỉ định {missing_cols} KHÔNG TỒN TẠI trên bảng nguồn SQL Server "
                f"(cột đã bị xóa hoặc đổi tên)! Dừng pipeline có kiểm soát."
            )

        selected_lower = {c.lower() for c in col_list}
        resolved_cols = [source_col_map[c.lower()] for c in col_list]
        for pk in pks:
            if pk.lower() not in selected_lower:
                logger.warning(
                    f"Cảnh báo Schema Contract bảng '{logical_name}': tự động bổ sung khóa chính '{pk}' "
                    f"vào danh sách trích xuất để đảm bảo tính toàn vẹn dữ liệu!"
                )
                resolved_cols.append(source_col_map[pk.lower()])

    elif mode == "exclude":
        exclude_lower = {c.lower() for c in col_list}
        forbidden_pks = [pk for pk in pks if pk.lower() in exclude_lower]
        if forbidden_pks:
            _raise_schema_error(
                f"Vi phạm Schema Contract bảng '{logical_name}': "
                f"KHÔNG ĐƯỢC PHÉP loại trừ (exclude) các cột khóa chính {forbidden_pks}! Dừng pipeline."
            )

        if is_incremental_wm and wm_col.lower() in exclude_lower:
            _raise_schema_error(
                f"Vi phạm Schema Contract bảng '{logical_name}': "
                f"KHÔNG ĐƯỢC PHÉP loại trừ cột watermark '{wm_col}'!"
            )

        unmatched_excludes = [c for c in col_list if c.lower() not in source_col_map]
        if unmatched_excludes:
            logger.warning(
                f"Schema Contract bảng '{logical_name}': "
                f"các cột loại trừ {unmatched_excludes} không có trên nguồn (đã bỏ qua)."
            )

        resolved_cols = [c["name"] for c in source_columns if c["name"].lower() not in exclude_lower]

    elif mode == "all":
        resolved_cols = [c["name"] for c in source_columns]

    else:
        _raise_schema_error(
            f"Lỗi cấu hình Schema bảng '{logical_name}': "
            f"chế độ lấy cột '{mode}' không hợp lệ (hỗ trợ: all, selected, exclude)!"
        )

    logger.info(
        f"Kiểm tra Schema bảng '{logical_name}' ({actual_table_name}, mode={mode}): "
        f"đã xác nhận hợp lệ {len(resolved_cols)}/{len(source_columns)} cột."
    )
    return resolved_cols, mode


def map_source_type_to_postgres(col_meta):
    if not col_meta:
        return "TEXT"

    type_str = str(col_meta.get("type", "")).upper()

    if "BIGINT" in type_str:
        return "BIGINT"
    if "SMALLINT" in type_str or "TINYINT" in type_str:
        return "SMALLINT"
    if "INT" in type_str:
        return "INTEGER"
    if any(t in type_str for t in ("VARCHAR", "NVARCHAR", "CHAR", "NCHAR")):
        length = getattr(col_meta.get("type"), "length", None)
        return f"VARCHAR({length})" if isinstance(length, int) and length > 0 else "TEXT"
    if "DATETIME" in type_str or "TIMESTAMP" in type_str:
        return "TIMESTAMP"
    if "DATE" in type_str:
        return "DATE"
    if "TIME" in type_str:
        return "TIME"
    if "FLOAT" in type_str or "REAL" in type_str:
        return "DOUBLE PRECISION"
    if any(t in type_str for t in ("NUMERIC", "DECIMAL", "MONEY")):
        return "NUMERIC"
    if "BIT" in type_str or "BOOL" in type_str:
        return "BOOLEAN"
    return "TEXT"


def add_missing_target_columns(tgt_engine, tgt_schema, target_table, chunk_columns, source_columns_meta=None):
    tgt_inspector = inspect(tgt_engine)
    try:
        existing_tgt_cols = {c["name"].lower() for c in tgt_inspector.get_columns(target_table, schema=tgt_schema)}
    except NoSuchTableError:
        logger.debug(f"Bảng '{tgt_schema}.{target_table}' chưa tồn tại khi kiểm tra cột mới.")
        return []

    source_meta_lookup = {c["name"].lower(): c for c in (source_columns_meta or [])}
    columns_to_add = []
    for col in chunk_columns:
        col_lower = col.lower()
        if col_lower in existing_tgt_cols:
            continue
        if col == "_extracted_at":
            pg_type = "TIMESTAMP"
        elif col == "_batch_id":
            pg_type = "VARCHAR(64)"
        else:
            pg_type = map_source_type_to_postgres(source_meta_lookup.get(col_lower))
        columns_to_add.append((col, pg_type))
        existing_tgt_cols.add(col_lower)

    if not columns_to_add:
        return []

    with tgt_engine.begin() as conn:
        quote = conn.dialect.identifier_preparer.quote_identifier
        quoted_table = f"{quote(tgt_schema)}.{quote(target_table)}"
        for col, pg_type in columns_to_add:
            logger.info(
                f"Phát hiện cột mới '{col}' ({pg_type}) từ nguồn! "
                f"Đang tự động cập nhật schema đích {quoted_table}..."
            )
            conn.execute(
                text(f"ALTER TABLE {quoted_table} ADD COLUMN IF NOT EXISTS {quote(col)} {pg_type};")
            )
            logger.info(f"Đã bổ sung thành công cột '{col}' ({pg_type}) vào {quoted_table}.")

    return [col for col, _ in columns_to_add]
