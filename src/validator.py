from sqlalchemy import inspect, text

from src.config.settings import (
    EXTRACT_PIPELINE_RULES,
    OLIST_7_TABLES,
    TGT_DB_SCHEMA,
    VALIDATE_SQL_PATH_BRONZE,
    VALIDATE_SQL_PATH_SOURCE,
)
from src.core import get_logger, get_source_engine, get_target_engine
from src.ingestion.extractor import build_dynamic_query, resolve_table_name
from src.schema_manager import resolve_and_validate_columns

logger = get_logger(__name__)


def parse_sql_statements(sql_text):
    lines = [line for line in sql_text.splitlines() if not line.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def _execute_validation_queries(conn, statements, strip_table_schema=False):
    row_counts = {}
    if len(statements) >= 1:
        for row in conn.execute(text(statements[0])).mappings():
            tbl = row.get("table_name", "")
            key = tbl.split(".")[-1] if strip_table_schema else tbl
            row_counts[key] = row.get("total_rows", 0)

    pk_issues = []
    if len(statements) >= 2:
        for row in conn.execute(text(statements[1])).mappings():
            if row.get("issue_count", 0) > 0:
                pk_issues.append(dict(row))

    date_ranges = {}
    if len(statements) >= 3:
        for row in conn.execute(text(statements[2])).mappings():
            date_ranges[row["table_name"]] = {
                "column": row.get("watermark_column"),
                "min": str(row["min_date"])[:19] if row.get("min_date") else None,
                "max": str(row["max_date"])[:19] if row.get("max_date") else None,
            }

    return row_counts, pk_issues, date_ranges


def measure_source_baseline(
    schema="dbo",
    engine=None,
    watermark_states=None,
    batch_time=None,
    in_progress_tables=None,
    target_tables=None,
):
    logger.info("=== BẮT ĐẦU ĐO ĐẠC THÔNG SỐ BASELINE TỪ SOURCE ===")
    engine = engine or get_source_engine()
    watermark_states = watermark_states or {}
    in_progress_set = in_progress_tables or set()

    if not VALIDATE_SQL_PATH_SOURCE.exists():
        raise FileNotFoundError(f"Không tìm thấy file SQL chuẩn: {VALIDATE_SQL_PATH_SOURCE}")

    statements = parse_sql_statements(VALIDATE_SQL_PATH_SOURCE.read_text(encoding="utf-8"))
    source_baseline = {}

    with engine.connect() as conn:
        try:
            conn.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"))
        except Exception:
            pass

        row_counts, pk_issues, date_ranges = _execute_validation_queries(conn, statements)
        if pk_issues:
            logger.warning(f"Cảnh báo Baseline: phát hiện {len(pk_issues)} cảnh báo khóa chính tại nguồn: {pk_issues}")
        else:
            logger.info("Baseline Source: 0 lỗi khóa chính (NULL & Duplicate đều bằng 0).")

        inspector = inspect(engine)
        existing_tables = set(inspector.get_table_names(schema=schema))
        target_set = set(target_tables) if target_tables is not None else None

        for logical_name, candidates in OLIST_7_TABLES.items():
            if target_set is not None and logical_name not in target_set:
                continue

            rule = dict(EXTRACT_PIPELINE_RULES.get(logical_name, {}))
            rule["resume_in_progress"] = logical_name in in_progress_set
            strategy = str(rule.get("strategy", "full")).lower().strip()
            if strategy == "cancel":
                logger.warning(f"Bỏ qua đo baseline bảng '{logical_name}' do strategy='cancel'.")
                continue

            actual_name = resolve_table_name(existing_tables, candidates)
            if not actual_name:
                raise ValueError(f"Không tìm thấy bảng '{logical_name}' trên SQL Server!")

            source_columns_meta = inspector.get_columns(actual_name, schema=schema)
            source_cols = [c["name"] for c in source_columns_meta]
            resolved_cols, _ = resolve_and_validate_columns(
                logical_name=logical_name,
                actual_table_name=actual_name,
                rule=rule,
                source_columns=source_columns_meta,
            )
            expected_columns = list(resolved_cols)

            expected_row_count = row_counts.get(actual_name)
            if expected_row_count is None:
                expected_row_count = conn.execute(
                    text(f"SELECT COUNT(*) FROM [{schema}].[{actual_name}]")
                ).scalar()

            expected_extract_rows = expected_row_count
            if strategy != "full":
                dyn_query = build_dynamic_query(
                    logical_name,
                    actual_name,
                    rule,
                    last_watermark=watermark_states.get(logical_name),
                    schema=schema,
                    include_order_by=False,
                    resolved_columns=resolved_cols,
                    batch_time=batch_time,
                )
                if dyn_query:
                    expected_extract_rows = conn.execute(
                        text(f"SELECT COUNT(*) FROM ({dyn_query}) AS _sub")
                    ).scalar()

            source_baseline[logical_name] = {
                "actual_table_name": actual_name,
                "target_table_name": rule.get("target_table") or actual_name,
                "strategy": strategy,
                "source_row_count": expected_row_count,
                "expected_extract_rows": expected_extract_rows,
                "source_columns": source_cols,
                "source_columns_meta": source_columns_meta,
                "expected_columns": expected_columns,
                "source_col_count": len(source_cols),
                "expected_col_count": len(expected_columns) + 2,
                "date_range": date_ranges.get(actual_name),
            }

            logger.info(
                f"Baseline '{logical_name:<14}' ({actual_name:<28}): "
                f"tổng nguồn {expected_row_count:>7,} dòng | kỳ vọng trích xuất {expected_extract_rows:>7,} dòng | "
                f"{len(expected_columns):>2} cột nguồn (+2 cột audit)"
            )

    logger.info("=== ĐÃ LƯU THÀNH CÔNG THÔNG SỐ BASELINE VÀO BỘ NHỚ ===")
    return source_baseline


def validate_staging_against_baseline(
    source_baseline,
    pipeline_stats=None,
    tgt_schema=TGT_DB_SCHEMA,
    tgt_engine=None,
):
    logger.info("=== BẮT ĐẦU ĐỐI CHIẾU TẦNG BRONZE VỚI BASELINE ===")
    tgt_engine = tgt_engine or get_target_engine()
    pipeline_stats = pipeline_stats or {}
    errors = []

    if not VALIDATE_SQL_PATH_BRONZE.exists():
        raise FileNotFoundError(f"Không tìm thấy file SQL kiểm định Bronze: {VALIDATE_SQL_PATH_BRONZE}")

    content = VALIDATE_SQL_PATH_BRONZE.read_text(encoding="utf-8").replace("{schema}", tgt_schema)
    statements = parse_sql_statements(content)

    with tgt_engine.connect() as conn:
        stg_row_counts, stg_pk_issues, stg_date_ranges = _execute_validation_queries(
            conn, statements, strip_table_schema=True
        )

        if stg_pk_issues:
            for issue in stg_pk_issues:
                logger.warning(
                    f"Kiểm toán Bronze ({issue['check_type']}): phát hiện {issue['issue_count']:,} dòng trong tầng Bronze "
                    f"-> Dữ liệu được bảo toàn nguyên bản; dbt Silver sẽ tự động làm sạch & dedup."
                )
        else:
            logger.info("Kiểm tra khóa chính tầng Bronze: 0 NULL & 0 trùng lặp trên toàn bộ 7 bảng.")

        inspector = inspect(tgt_engine)

        for logical_name, base_info in source_baseline.items():
            strategy = base_info.get("strategy", "full")
            if strategy == "cancel":
                continue

            tbl_name = base_info.get("target_table_name") or base_info["actual_table_name"]
            expected_source_rows = base_info["source_row_count"]
            expected_extract_rows = base_info.get("expected_extract_rows", expected_source_rows)

            stg_rows = stg_row_counts.get(tbl_name)
            if stg_rows is None:
                stg_rows = conn.execute(text(f'SELECT COUNT(*) FROM "{tgt_schema}"."{tbl_name}";')).scalar()

            loaded_rows = pipeline_stats.get(logical_name, {}).get("loaded_rows", 0)
            if logical_name in pipeline_stats and strategy == "full" and loaded_rows != stg_rows:
                err = (
                    f"Thất thoát dữ liệu Bronze bảng '{logical_name}': đã nạp {loaded_rows:,} dòng "
                    f"nhưng Bronze chỉ lưu {stg_rows:,} dòng (lệch {abs(loaded_rows - stg_rows):,} dòng)!"
                )
                errors.append(err)
                logger.error(err)

            if strategy == "full":
                if stg_rows < expected_source_rows:
                    err = (
                        f"Thiếu dòng nguồn bảng '{logical_name}': nguồn ban đầu có {expected_source_rows:,} dòng "
                        f"nhưng Bronze chỉ nạp {stg_rows:,} dòng (hụt {expected_source_rows - stg_rows:,} dòng)!"
                    )
                    errors.append(err)
                    logger.error(err)
                elif stg_rows > expected_source_rows:
                    logger.info(
                        f"Nguồn tăng trưởng bảng '{logical_name}': phát sinh thêm {stg_rows - expected_source_rows:,} dòng mới "
                        f"(từ {expected_source_rows:,} lên {stg_rows:,} dòng)."
                    )
                else:
                    logger.info(f"Khớp số dòng bảng '{logical_name}': 100% ({stg_rows:,} dòng).")
            else:
                if loaded_rows < expected_extract_rows:
                    err = (
                        f"Thiếu dòng incremental bảng '{logical_name}': kỳ vọng {expected_extract_rows:,} dòng "
                        f"nhưng chỉ nạp được {loaded_rows:,} dòng (hụt {expected_extract_rows - loaded_rows:,} dòng)!"
                    )
                    errors.append(err)
                    logger.error(err)
                elif loaded_rows > expected_extract_rows:
                    logger.info(
                        f"Incremental tăng trưởng bảng '{logical_name}': phát sinh thêm {loaded_rows - expected_extract_rows:,} dòng mới "
                        f"trong batch ({expected_extract_rows:,} -> {loaded_rows:,} dòng)."
                    )
                else:
                    logger.info(f"Khớp số dòng bảng '{logical_name}': 100% ({loaded_rows:,} dòng).")

            stg_cols = {c["name"] for c in inspector.get_columns(tbl_name, schema=tgt_schema)}
            expected_cols = set(base_info.get("expected_columns", [])) | {"_extracted_at", "_batch_id"}
            missing_cols = sorted(expected_cols - stg_cols)
            if missing_cols:
                err = f"Thiếu cột Bronze ở bảng '{tgt_schema}.{tbl_name}': {missing_cols}"
                errors.append(err)
                logger.error(err)

            src_date = base_info.get("date_range")
            stg_date = stg_date_ranges.get(tbl_name)
            if strategy == "full" and src_date and stg_date:
                if src_date["min"] != stg_date["min"] or src_date["max"] != stg_date["max"]:
                    err = (
                        f"Lệch mốc thời gian bảng '{logical_name}' ({src_date['column']}): "
                        f"Bronze ({stg_date['min']} -> {stg_date['max']}) khác Source ({src_date['min']} -> {src_date['max']})!"
                    )
                    errors.append(err)
                    logger.error(err)
                else:
                    logger.info(
                        f"Khớp 100% mốc thời gian bảng '{logical_name:<14}': "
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
        logger.error(summary_err)
        raise ValueError(summary_err)

    logger.info("=== Đối chiếu thành công: dữ liệu đã nạp an toàn vào Bronze và khớp 100% với Baseline! ===")
    return True
