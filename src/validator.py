from sqlalchemy import inspect, text

from src.config.settings import EXTRACT_PIPELINE_RULES, TGT_DB_SCHEMA, VALIDATE_SQL_PATH
from src.core import get_logger, get_source_engine, get_target_engine
from src.ingestion.extractor import build_extract_query, resolve_table_name
from src.schema_manager import resolve_extract_columns

logger = get_logger(__name__)


def query_table_stats(conn, template, schema, table_name, primary_keys, date_column=None, warn_duplicates=True):
    quote = conn.dialect.identifier_preparer.quote_identifier
    table = f"{quote(schema)}.{quote(table_name)}"
    if primary_keys:
        keys = [quote(key) for key in primary_keys]
        query = template.format(
            table=table,
            keys=", ".join(keys),
            null_condition=" OR ".join(f"{key} IS NULL" for key in keys),
        )
        counts = conn.execute(text(query)).mappings().one()
        total_rows = int(counts["total_rows"])
        null_rows = int(counts["null_rows"])
        dup_groups = int(counts["duplicate_groups"])
        if null_rows or (warn_duplicates and dup_groups):
            if warn_duplicates:
                logger.warning(
                    f"{table}: {null_rows:,} dòng có khóa NULL, "
                    f"{dup_groups:,} nhóm khóa trùng lặp."
                )
            else:
                logger.warning(f"{table}: {null_rows:,} dòng có khóa NULL.")
    else:
        total_rows = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()

    date_range = None
    if date_column:
        column = quote(date_column)
        minimum, maximum = conn.execute(text(f"SELECT MIN({column}), MAX({column}) FROM {table}")).one()
        date_range = {
            "column": date_column,
            "min": str(minimum)[:19] if minimum is not None else None,
            "max": str(maximum)[:19] if maximum is not None else None,
        }
    return total_rows, date_range


def measure_source_baseline(
    schema="dbo",
    engine=None,
    watermark_states=None,
    batch_time=None,
    in_progress_tables=None,
    target_tables=None,
    measure_batch=True,
):
    logger.info("=== BẮT ĐẦU ĐO ĐẠC THÔNG SỐ BASELINE TỪ SOURCE ===")
    engine = engine or get_source_engine()
    watermark_states = watermark_states or {}
    in_progress_set = in_progress_tables or set()

    template = VALIDATE_SQL_PATH.read_text(encoding="utf-8")
    source_baseline = {}

    with engine.connect() as conn:
        if conn.dialect.name == "mssql":
            conn.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"))

        inspector = inspect(conn)
        existing_tables = set(inspector.get_table_names(schema=schema))
        target_set = set(target_tables) if target_tables is not None else None

        for logical_name, config in EXTRACT_PIPELINE_RULES.items():
            if target_set is not None and logical_name not in target_set:
                continue

            rule = dict(config)
            rule["resume_in_progress"] = logical_name in in_progress_set
            strategy = str(rule.get("strategy", "full")).lower().strip()
            if strategy == "cancel":
                logger.warning(f"Bỏ qua đo baseline bảng '{logical_name}' do strategy='cancel'.")
                continue

            actual_name = resolve_table_name(existing_tables, rule["candidates"])
            if not actual_name:
                raise ValueError(f"Không tìm thấy bảng '{logical_name}' trên SQL Server!")

            source_columns_meta = inspector.get_columns(actual_name, schema=schema)
            resolved_cols, _ = resolve_extract_columns(
                logical_name=logical_name,
                actual_table_name=actual_name,
                rule=rule,
                source_columns=source_columns_meta,
            )
            primary_keys = rule.get("primary_keys", [])
            expected_row_count, date_range = query_table_stats(
                conn,
                template,
                schema,
                actual_name,
                primary_keys,
                rule.get("watermark_column") if strategy == "full" else None,
                warn_duplicates=True,
            )
            expected_extract_rows = expected_row_count if strategy == "full" else None
            if strategy != "full" and measure_batch:
                dyn_query, dyn_params = build_extract_query(
                    logical_name,
                    actual_name,
                    rule,
                    last_watermark=watermark_states.get(logical_name),
                    schema=schema,
                    include_order_by=False,
                    resolved_columns=resolved_cols,
                    batch_time=batch_time,
                )
                if not dyn_query:
                    raise ValueError(f"Không thể tạo truy vấn trích xuất cho '{logical_name}'.")
                expected_extract_rows = conn.execute(
                    text(f"SELECT COUNT(*) FROM ({dyn_query}) AS _sub"),
                    dyn_params,
                ).scalar_one()

            source_baseline[logical_name] = {
                "actual_table_name": actual_name,
                "target_table_name": rule.get("target_table") or actual_name,
                "strategy": strategy,
                "source_row_count": expected_row_count,
                "expected_extract_rows": expected_extract_rows,
                "source_columns_meta": source_columns_meta,
                "expected_columns": resolved_cols,
                "primary_keys": primary_keys,
                "date_range": date_range,
            }

            logger.info(
                f"Baseline '{logical_name}' ({actual_name}): tổng nguồn {expected_row_count:,} dòng, "
                f"{len(resolved_cols)} cột nguồn (+2 cột audit)."
            )

    logger.info("=== ĐÃ LƯU THÀNH CÔNG THÔNG SỐ BASELINE VÀO BỘ NHỚ ===")
    return source_baseline


def validate_bronze_against_baseline(
    source_baseline,
    pipeline_stats=None,
    tgt_schema=TGT_DB_SCHEMA,
    tgt_engine=None,
):
    logger.info("=== BẮT ĐẦU ĐỐI CHIẾU TẦNG BRONZE VỚI BASELINE ===")
    tgt_engine = tgt_engine or get_target_engine()
    errors = []
    template = VALIDATE_SQL_PATH.read_text(encoding="utf-8")

    with tgt_engine.connect() as conn:
        inspector = inspect(conn)

        for logical_name, base_info in source_baseline.items():
            strategy = base_info.get("strategy", "full")
            if strategy == "cancel":
                continue

            tbl_name = base_info.get("target_table_name") or base_info["actual_table_name"]
            expected_source_rows = base_info["source_row_count"]
            expected_extract_rows = base_info.get("expected_extract_rows")

            stg_cols = {c["name"] for c in inspector.get_columns(tbl_name, schema=tgt_schema)}
            expected_cols = set(base_info.get("expected_columns", [])) | {"_extracted_at", "_batch_id"}
            missing_cols = sorted(expected_cols - stg_cols)
            if missing_cols:
                errors.append(f"Thiếu cột Bronze ở bảng '{tgt_schema}.{tbl_name}': {missing_cols}")
                continue

            src_date = base_info.get("date_range") if strategy == "full" else None
            primary_keys = base_info.get("primary_keys", EXTRACT_PIPELINE_RULES.get(logical_name, {}).get("primary_keys"))
            stg_rows, stg_date = query_table_stats(
                conn,
                template,
                tgt_schema,
                tbl_name,
                primary_keys,
                src_date["column"] if src_date else None,
                warn_duplicates=(strategy == "full"),
            )
            loaded_rows = (pipeline_stats or {}).get(logical_name, {}).get("loaded_rows")
            if pipeline_stats is not None and loaded_rows is None:
                errors.append(f"Thiếu thống kê nạp dữ liệu cho bảng '{logical_name}'.")
                continue
            if loaded_rows is not None and strategy == "full" and loaded_rows != stg_rows:
                errors.append(
                    f"Thất thoát dữ liệu Bronze bảng '{logical_name}': đã nạp {loaded_rows:,} dòng "
                    f"nhưng Bronze chỉ lưu {stg_rows:,} dòng (lệch {abs(loaded_rows - stg_rows):,} dòng)!"
                )

            if strategy == "full":
                if stg_rows < expected_source_rows:
                    errors.append(
                        f"Thiếu dòng nguồn bảng '{logical_name}': nguồn ban đầu có {expected_source_rows:,} dòng "
                        f"nhưng Bronze chỉ nạp {stg_rows:,} dòng (hụt {expected_source_rows - stg_rows:,} dòng)!"
                    )
                elif stg_rows > expected_source_rows:
                    logger.info(
                        f"Nguồn tăng trưởng bảng '{logical_name}': phát sinh thêm {stg_rows - expected_source_rows:,} dòng mới "
                        f"(từ {expected_source_rows:,} lên {stg_rows:,} dòng)."
                    )
                else:
                    logger.info(f"Khớp số dòng bảng '{logical_name}': 100% ({stg_rows:,} dòng).")
            elif loaded_rows is None or expected_extract_rows is None:
                reason = "thiếu --run-id" if loaded_rows is None else "thiếu expected_extract_rows từ baseline"
                logger.warning(
                    f"Bỏ qua đối chiếu số dòng incremental của '{logical_name}' vì {reason}. "
                    "Vẫn kiểm tra cột và khóa chính."
                )
            else:
                if loaded_rows < expected_extract_rows:
                    errors.append(
                        f"Thiếu dòng incremental bảng '{logical_name}': kỳ vọng {expected_extract_rows:,} dòng "
                        f"nhưng chỉ nạp được {loaded_rows:,} dòng (hụt {expected_extract_rows - loaded_rows:,} dòng)!"
                    )
                elif loaded_rows > expected_extract_rows:
                    logger.info(
                        f"Incremental tăng trưởng bảng '{logical_name}': phát sinh thêm {loaded_rows - expected_extract_rows:,} dòng mới "
                        f"trong batch ({expected_extract_rows:,} -> {loaded_rows:,} dòng)."
                    )
                else:
                    logger.info(f"Khớp số dòng bảng '{logical_name}': 100% ({loaded_rows:,} dòng).")

            if src_date:
                min_mismatch = src_date["min"] != stg_date["min"]
                if stg_rows > expected_source_rows:
                    max_mismatch = (
                        src_date["max"] is not None
                        and (stg_date["max"] is None or stg_date["max"] < src_date["max"])
                    )
                else:
                    max_mismatch = src_date["max"] != stg_date["max"]

                if min_mismatch or max_mismatch:
                    errors.append(
                        f"Lệch mốc thời gian bảng '{logical_name}' ({src_date['column']}): "
                        f"Bronze ({stg_date['min']} -> {stg_date['max']}) khác Source ({src_date['min']} -> {src_date['max']})!"
                    )
                else:
                    logger.info(
                        f"Khớp mốc thời gian bảng '{logical_name:<14}': "
                        f"{stg_date['min']} -> {stg_date['max']}"
                    )

            logger.info(
                f"Đối chiếu bảng '{logical_name:<14}' ({tgt_schema}.{tbl_name:<28}): "
                f"{stg_rows:>7,} dòng | {len(stg_cols):>2} cột"
            )

    if errors:
        summary_err = (
            f"\nDừng pipeline: phát hiện {len(errors)} sai lệch giữa Source và Bronze:\n"
            + "\n".join(f"  - {e}" for e in errors)
        )
        raise ValueError(summary_err)

    logger.info("=== Hoàn tất các bước đối chiếu Bronze với baseline. ===")
    return True
