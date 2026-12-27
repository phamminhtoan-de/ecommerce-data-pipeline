from datetime import datetime, timedelta, timezone
import time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import text

from src.config.settings import SRC_DB_TIMEZONE
from src.core import get_logger
from src.schema_manager import parse_columns_config

logger = get_logger(__name__)


def _quote_mssql_identifier(name):
    if name is None:
        raise ValueError("Tên định danh SQL Server không được để trống.")
    text_name = str(name).strip()
    if not text_name:
        raise ValueError("Tên định danh SQL Server không được rỗng.")
    return f"[{text_name.replace(']', ']]')}]"


def _format_batch_cutoff(batch_time):
    if isinstance(batch_time, datetime):
        if batch_time.tzinfo is not None:
            try:
                target_tz = ZoneInfo(SRC_DB_TIMEZONE)
            except ZoneInfoNotFoundError:
                logger.warning(f"Múi giờ SRC_DB_TIMEZONE='{SRC_DB_TIMEZONE}' không hợp lệ -> fallback về UTC.")
                target_tz = timezone.utc
            batch_time = batch_time.astimezone(target_tz)
        return batch_time.strftime("%Y-%m-%d %H:%M:%S")
    return str(batch_time)[:19]


def resolve_table_name(db_tables, candidates):
    lookup = {t.lower(): t for t in db_tables}
    for name in candidates:
        if name.lower() in lookup:
            return lookup[name.lower()]
    return None


def build_extract_query(
    logical_name,
    sql_table_name,
    rule,
    last_watermark=None,
    schema="dbo",
    include_order_by=True,
    resolved_columns=None,
    batch_time=None,
):
    strategy = rule.get("strategy")
    if not strategy:
        logger.error(f"Bảng '{logical_name}' lỗi cấu hình: thiếu 'strategy' trong YAML -> Hủy trích xuất.")
        return None, {}

    strategy = str(strategy).lower().strip()
    if strategy == "cancel":
        logger.warning(f"Bảng '{logical_name}' có chế độ trích xuất 'CANCEL' -> Hủy trích xuất.")
        return None, {}

    if resolved_columns:
        cols_str = ", ".join(_quote_mssql_identifier(c) for c in resolved_columns)
    else:
        mode, col_list = parse_columns_config(rule)
        cols_str = (
            ", ".join(_quote_mssql_identifier(c) for c in col_list)
            if mode == "selected" and col_list
            else "*"
        )

    base_query = f"SELECT {cols_str} FROM {_quote_mssql_identifier(schema)}.{_quote_mssql_identifier(sql_table_name)}"
    if strategy == "full":
        logger.info(f"Bảng '{logical_name}' dùng chế độ trích xuất: FULL")
        return base_query, {}

    col = rule.get("watermark_column")
    params = {}
    cutoff_filter = ""
    if batch_time and col:
        quoted_col = _quote_mssql_identifier(col)
        params["batch_cutoff"] = _format_batch_cutoff(batch_time)
        cutoff_filter = f" AND {quoted_col} <= :batch_cutoff"

    if strategy == "watermark":
        if not col:
            logger.error(
                f"Bảng '{logical_name}' lỗi Watermark: thiếu cấu hình 'watermark_column' "
                f"-> Hủy trích xuất để bảo vệ dữ liệu."
            )
            return None, {}

        mark = last_watermark or rule.get("default_start_watermark")
        if not mark:
            logger.error(
                f"Bảng '{logical_name}' lỗi Watermark: thiếu 'default_start_watermark' và chưa có 'last_watermark' "
                f"-> Hủy trích xuất."
            )
            return None, {}

        op = ">=" if rule.get("resume_in_progress") else ">"
        params["watermark"] = str(mark)
        where_filter = f"{_quote_mssql_identifier(col)} {op} :watermark{cutoff_filter}"
        logger.info(
            f"Bảng '{logical_name}' dùng chế độ trích xuất: WATERMARK "
            f"(op={op}, watermark={mark}, cutoff={params.get('batch_cutoff')})"
        )

    elif strategy == "lookback_window":
        if not col:
            logger.error(
                f"Bảng '{logical_name}' lỗi Lookback: thiếu cấu hình 'watermark_column' "
                f"-> Hủy trích xuất để bảo vệ dữ liệu."
            )
            return None, {}

        mark = last_watermark or rule.get("default_start_watermark")
        if not mark:
            logger.error(
                f"Bảng '{logical_name}' lỗi Lookback: thiếu 'default_start_watermark' và chưa có 'last_watermark' "
                f"-> Hủy trích xuất."
            )
            return None, {}

        days = rule.get("lookback_days")
        if days is None:
            logger.error(
                f"Bảng '{logical_name}' lỗi Lookback: thiếu cấu hình 'lookback_days' "
                f"-> Hủy trích xuất."
            )
            return None, {}

        try:
            dt = datetime.fromisoformat(str(mark)[:19])
            adjusted_mark = (dt - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
        except Exception as exc:
            logger.error(
                f"Bảng '{logical_name}' lỗi Lookback: không parse được mốc thời gian '{mark}' ({exc}) "
                f"-> Hủy trích xuất."
            )
            return None, {}

        params["watermark"] = adjusted_mark
        where_filter = f"{_quote_mssql_identifier(col)} > :watermark{cutoff_filter}"
        logger.info(
            f"Bảng '{logical_name}' dùng chế độ trích xuất: LOOKBACK "
            f"(watermark={adjusted_mark}, cutoff={params.get('batch_cutoff')})"
        )

    elif strategy == "date_range":
        start_d = rule.get("start_date")
        end_d = rule.get("end_date")
        if not col or not start_d or not end_d:
            logger.error(
                f"Bảng '{logical_name}' lỗi Date Range: thiếu 'watermark_column', 'start_date' hoặc 'end_date' "
                f"-> Hủy trích xuất."
            )
            return None, {}
        quoted_col = _quote_mssql_identifier(col)
        params["start_date"] = str(start_d)
        params["end_date"] = str(end_d)
        where_filter = f"{quoted_col} >= :start_date AND {quoted_col} < :end_date"
        logger.info(f"Bảng '{logical_name}' dùng chế độ trích xuất: DATE_RANGE ({start_d} -> {end_d})")

    else:
        logger.error(
            f"Bảng '{logical_name}' lỗi Strategy: chiến lược '{strategy}' không được hỗ trợ "
            f"-> Hủy trích xuất."
        )
        return None, {}

    query = f"{base_query} WHERE {where_filter}"

    if include_order_by and col:
        order_cols = [f"{_quote_mssql_identifier(col)} ASC"]
        for pk in (rule.get("primary_keys") or []):
            if pk != col and (not resolved_columns or pk in resolved_columns):
                order_cols.append(f"{_quote_mssql_identifier(pk)} ASC")
        query = f"{query} ORDER BY {', '.join(order_cols)}"

    return query, params


def extract_table_chunks(
    logical_name,
    sql_table_name,
    rule,
    engine,
    batch_time,
    batch_id,
    last_watermark=None,
    query_str=None,
    query_params=None,
    schema="dbo",
):
    chunksize = rule.get("chunksize")
    if not chunksize:
        logger.error(f"Bảng '{logical_name}' lỗi cấu hình: thiếu 'chunksize' trong YAML -> Hủy trích xuất.")
        return

    if query_str is None:
        query_str, query_params = build_extract_query(logical_name, sql_table_name, rule, last_watermark, schema)

    if not query_str:
        logger.warning(f"Bỏ qua trích xuất bảng '{logical_name}' (không có câu truy vấn).")
        return

    import pandas as pd

    query = text(query_str)
    bound_params = query_params or {}
    total_rows = 0
    chunk_idx = 0
    col_count = 0
    extract_duration = 0.0

    extracted_at_val = (
        batch_time.astimezone(timezone.utc).replace(tzinfo=None)
        if isinstance(batch_time, datetime) and batch_time.tzinfo is not None
        else batch_time
    )

    try:
        with engine.connect().execution_options(stream_results=True) as conn:
            if conn.dialect.name == "mssql":
                conn.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"))
            reader = pd.read_sql(
                query,
                conn,
                params=bound_params,
                chunksize=chunksize,
                dtype_backend="numpy_nullable",
            )
            t0 = time.time()
            for chunk in reader:
                extract_duration += time.time() - t0
                if chunk.empty:
                    t0 = time.time()
                    continue

                chunk_idx += 1
                total_rows += len(chunk)
                col_count = len(chunk.columns)

                chunk = chunk.copy()
                chunk["_extracted_at"] = extracted_at_val
                chunk["_batch_id"] = batch_id

                if chunk_idx == 1 or chunk_idx % 10 == 0:
                    logger.debug(
                        f"Extract chunk #{chunk_idx} '{logical_name}': "
                        f"{len(chunk):,} dòng (lũy kế {total_rows:,} dòng)"
                    )
                yield chunk
                t0 = time.time()
    except Exception:
        logger.exception(
            f"Lỗi trích xuất bảng '{logical_name}' "
            f"(batch_id={batch_id}, chunk={chunk_idx}, rows={total_rows:,})"
        )
        raise

    speed = (total_rows / extract_duration) if extract_duration > 0 else 0
    logger.info(
        f"Hoàn tất trích xuất '{logical_name:<14}': {total_rows:>7,} dòng, "
        f"{col_count:>2} cột ({chunk_idx} chunks, {extract_duration:>5.2f}s, {speed:,.0f} dòng/giây)"
        if extract_duration > 0
        else f"Hoàn tất trích xuất '{logical_name:<14}': {total_rows:>7,} dòng"
    )
