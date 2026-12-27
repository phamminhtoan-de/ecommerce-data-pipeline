import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import os
import re
import sys
import time

from src.config.settings import ETL_MAX_WORKERS, EXTRACT_PIPELINE_RULES, LOGS_DIR, TGT_DB_SCHEMA
from src.core import (
    check_db_connections,
    check_source_connection,
    check_target_connection,
    dispose_engines,
    get_logger,
    get_source_engine,
    get_target_engine,
    sanitize_error_for_alert,
    send_alert_webhook,
    set_log_context,
)
from src.ingestion.extractor import build_extract_query, extract_table_chunks
from src.ingestion.loader import load_table
from src.quality_monitor import enforce_quality_gate, init_monitoring_schema, sync_dbt_errors
from src.schema_manager import SchemaValidationError, init_bronze_schema
from src.state_store import (
    fetch_checkpoints,
    fetch_watermarks,
    init_checkpoint_schema,
    mark_checkpoints_completed,
    save_pipeline_run_history,
)
from src.validator import measure_source_baseline, validate_bronze_against_baseline

logger = get_logger(__name__)

REQUIRED_TABLES = [
    name
    for name, rule in EXTRACT_PIPELINE_RULES.items()
    if str(rule.get("strategy", "")).lower().strip() != "cancel"
]


def assert_all_tables_loaded(pipeline_stats, required_tables=None):
    expected_tables = REQUIRED_TABLES if required_tables is None else required_tables
    failed = {n: s["status"] for n, s in pipeline_stats.items() if s["status"] != "SUCCESS"}
    skipped = [n for n in expected_tables if n not in pipeline_stats]

    if failed or skipped:
        details = [f"  - {n}: {status}" for n, status in failed.items()]
        details += [f"  - {n}: SKIPPED (không được extract/load)" for n in skipped]
        raise RuntimeError(
            f"Có {len(failed) + len(skipped)} bảng không nạp thành công -> DỪNG PIPELINE:\n" + "\n".join(details)
        )


def _sanitize_run_id(run_id):
    return re.sub(r"[^A-Za-z0-9_-]+", "_", str(run_id)).strip("_") or "default"


def build_run_state_dir(run_id):
    base_dir = (LOGS_DIR / "run_state").resolve()
    state_dir = (base_dir / _sanitize_run_id(run_id)).resolve()
    if not state_dir.is_relative_to(base_dir):
        raise ValueError(f"Đường dẫn run_state không hợp lệ cho run_id={run_id!r}")
    return state_dir


def save_validation_snapshots(run_id, source_baseline, pipeline_stats):
    state_dir = build_run_state_dir(run_id)
    state_dir.mkdir(parents=True, exist_ok=True)
    for logical_name, base_info in source_baseline.items():
        payload = {
            "baseline": {
                "actual_table_name": base_info.get("actual_table_name"),
                "target_table_name": base_info.get("target_table_name"),
                "strategy": base_info.get("strategy"),
                "source_row_count": base_info.get("source_row_count"),
                "expected_extract_rows": base_info.get("expected_extract_rows"),
                "expected_columns": list(base_info.get("expected_columns", [])),
                "primary_keys": base_info.get("primary_keys", []),
                "date_range": base_info.get("date_range"),
            },
            "stat": pipeline_stats.get(logical_name),
        }
        target_path = state_dir / f"{logical_name}.json"
        tmp_path = state_dir / f"{logical_name}.{os.getpid()}.json.tmp"
        try:
            tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp_path, target_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
    return state_dir


def read_validation_snapshots(run_id, expected_tables):
    state_dir = build_run_state_dir(run_id)
    source_baseline = {}
    pipeline_stats = {}
    missing = []
    for logical_name in expected_tables:
        snapshot_path = state_dir / f"{logical_name}.json"
        if not snapshot_path.exists():
            missing.append(logical_name)
            continue
        data = json.loads(snapshot_path.read_text(encoding="utf-8"))
        source_baseline[logical_name] = data["baseline"]
        if data.get("stat") is not None:
            pipeline_stats[logical_name] = data["stat"]

    if missing:
        raise RuntimeError(f"Thiếu file snapshot đối soát cho bảng {missing} trong run_id='{run_id}'")
    return source_baseline, pipeline_stats


def _init_all_schemas(tgt_engine, target_schema=TGT_DB_SCHEMA):
    init_bronze_schema(tgt_engine, target_schema=target_schema)
    init_checkpoint_schema(tgt_engine)
    init_monitoring_schema(tgt_engine)


def _run_cli_action(
    error_prefix,
    action,
    dispose_source=False,
    dispose_target=False,
    alert_on_error=True,
    run_id=None,
):
    try:
        action()
    except Exception as exc:
        logger.exception(f"{error_prefix} (run_id={run_id or '-'})")
        if alert_on_error:
            send_alert_webhook(sanitize_error_for_alert(error_prefix, exc, run_id=run_id))
        sys.exit(1)
    finally:
        dispose_engines(source=dispose_source, target=dispose_target)


def _parse_cli_args(argv=None):
    parser = argparse.ArgumentParser(description="Olist E-Commerce Medallion Pipeline CLI")
    parser.add_argument("--preflight", action="store_true", help="Kiểm tra kết nối Source và Target DB rồi thoát")
    parser.add_argument("--preflight-source", action="store_true", help="Chỉ kiểm tra kết nối Source DB (SQL Server)")
    parser.add_argument("--preflight-target", action="store_true", help="Chỉ kiểm tra kết nối Target DB (PostgreSQL)")
    parser.add_argument(
        "--init-schema",
        action="store_true",
        help="Khởi tạo trước schema Bronze và bảng metadata (chạy độc lập hoặc cùng --preflight)",
    )
    parser.add_argument(
        "--skip-init-schema",
        action="store_true",
        help="Dùng khi task --init-schema đã chuẩn bị Bronze và checkpoint trước khi nạp",
    )
    parser.add_argument(
        "--skip-validate",
        action="store_true",
        help="Bỏ qua bước đối chiếu Bronze trong tiến trình EL để chạy ở task validate riêng",
    )
    parser.add_argument("--validate-only", action="store_true", help="Chỉ chạy đối chiếu tầng Bronze với baseline nguồn")
    parser.add_argument("--collect-errors", action="store_true", help="Thu thập các lỗi từ dbt run_results/test_failures")
    parser.add_argument("--quality-gate", action="store_true", help="Kiểm tra ngưỡng lỗi monitoring để quyết định PASS/FAIL")
    parser.add_argument("--layer", choices=["bronze", "silver", "gold"], default=None, help="Tầng Medallion cho monitoring")
    parser.add_argument("--target-dir", nargs="+", default=None, help="Danh sách thư mục --target-path của dbt test")
    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help="Định danh lần chạy dùng cho snapshot đối soát và monitoring",
    )
    parser.add_argument("--sequential", action="store_true", help="Chạy tuần tự thay vì ThreadPoolExecutor")
    parser.add_argument(
        "--table",
        action="append",
        dest="tables",
        default=None,
        help="Tên logical bảng cần nạp (lặp lại hoặc phân tách dấu phẩy, vd: --table orders)",
    )
    args = parser.parse_args(argv)

    if args.collect_errors or args.quality_gate:
        if not args.run_id:
            parser.error("Cần truyền --run-id khi chạy --collect-errors hoặc --quality-gate.")
        if not args.target_dir:
            parser.error("Cần truyền --target-dir khi chạy --collect-errors hoặc --quality-gate.")
        if args.quality_gate and not args.layer:
            parser.error("Cần truyền --layer khi chạy --quality-gate.")

    target_tables = None
    if args.tables:
        parsed_tables = []
        for raw in args.tables:
            for item in raw.split(","):
                cleaned = item.strip()
                if cleaned and cleaned not in parsed_tables:
                    parsed_tables.append(cleaned)
        invalid = [t for t in parsed_tables if t not in EXTRACT_PIPELINE_RULES]
        if invalid:
            parser.error(
                f"Bảng không hợp lệ: {invalid}. Giá trị hợp lệ: {sorted(EXTRACT_PIPELINE_RULES.keys())}"
            )
        target_tables = parsed_tables

    return args, target_tables


def ingest_table(
    logical_name,
    base_info,
    rule_template,
    watermark_states,
    batch_time,
    batch_id,
    src_engine,
    tgt_engine,
    target_schema,
    in_progress_tables=None,
):
    rule = dict(rule_template)
    actual_name = base_info["actual_table_name"]
    resolved_columns = base_info["expected_columns"]
    rule["resolved_columns"] = resolved_columns
    rule["source_columns"] = base_info.get("source_columns_meta", [])
    rule["resume_in_progress"] = logical_name in (in_progress_tables or set())
    last_wm = watermark_states.get(logical_name)

    query_str, query_params = build_extract_query(
        logical_name=logical_name,
        sql_table_name=actual_name,
        rule=rule,
        last_watermark=last_wm,
        resolved_columns=resolved_columns,
        batch_time=batch_time,
    )
    if not query_str:
        logger.warning(f"Bỏ qua bảng '{logical_name}' do bị hủy theo cơ chế/cancel.")
        return logical_name, None

    chunk_stream = extract_table_chunks(
        logical_name=logical_name,
        sql_table_name=actual_name,
        rule=rule,
        engine=src_engine,
        batch_time=batch_time,
        batch_id=batch_id,
        last_watermark=last_wm,
        query_str=query_str,
        query_params=query_params,
    )
    stat = load_table(
        logical_name=logical_name,
        actual_name=actual_name,
        rule=rule,
        chunk_stream=chunk_stream,
        tgt_engine=tgt_engine,
        tgt_schema=target_schema,
        batch_id=batch_id,
    )
    return logical_name, stat


def _run_monitoring_cli(args):
    set_log_context(run_id=args.run_id)

    def _action():
        tgt_engine = get_target_engine()
        if args.collect_errors:
            sync_dbt_errors(
                target_dirs=args.target_dir,
                run_id=args.run_id,
                layer=args.layer,
                tgt_engine=tgt_engine,
            )
        if args.quality_gate:
            enforce_quality_gate(
                run_id=args.run_id,
                layer=args.layer,
                target_dirs=args.target_dir,
                tgt_engine=tgt_engine,
            )

    _run_cli_action(
        "Lỗi tại monitoring collector/quality gate",
        _action,
        dispose_target=True,
        alert_on_error=False,
        run_id=args.run_id,
    )


def run_bronze_validation(args, target_tables):
    set_log_context(run_id=args.run_id)
    expected_tables = (
        [t for t in target_tables if t in REQUIRED_TABLES] if target_tables is not None else REQUIRED_TABLES
    )
    scope_label = "toàn bộ 7 bảng" if target_tables is None else target_tables

    def _action():
        logger.info(f"Đang chạy đối chiếu tầng Bronze với baseline ({scope_label})...")
        tgt_engine = get_target_engine()
        if args.run_id:
            source_baseline, pipeline_stats = read_validation_snapshots(args.run_id, expected_tables)
        else:
            check_db_connections()
            source_baseline = measure_source_baseline(target_tables=target_tables, measure_batch=False)
            pipeline_stats = None

        validate_bronze_against_baseline(
            source_baseline=source_baseline,
            pipeline_stats=pipeline_stats,
            tgt_schema=TGT_DB_SCHEMA,
            tgt_engine=tgt_engine,
        )
        logger.info("Đối chiếu tầng Bronze hoàn tất!")

    _run_cli_action(
        "Lỗi đối chiếu tầng Bronze (--validate-only)",
        _action,
        dispose_source=not args.run_id,
        dispose_target=True,
        run_id=args.run_id,
    )


def _build_batch_id(batch_time, run_id=None):
    ts_suffix = batch_time.strftime("%Y%m%d_%H%M%S_%f")
    if run_id:
        return f"{_sanitize_run_id(run_id)[:40]}_{ts_suffix}"[:64]
    return ts_suffix


def _run_bronze_pipeline(args, target_tables):
    pipeline_start = time.time()
    batch_time = datetime.now(timezone.utc)
    batch_id = _build_batch_id(batch_time, args.run_id)
    set_log_context(run_id=args.run_id, batch_id=batch_id)
    pipeline_stats = {}

    target_schema = TGT_DB_SCHEMA
    sequential_mode = args.sequential or ETL_MAX_WORKERS <= 1
    expected_tables = (
        [t for t in target_tables if t in REQUIRED_TABLES] if target_tables is not None else REQUIRED_TABLES
    )
    scope_desc = f"bảng {target_tables}" if target_tables is not None else "toàn bộ 7 bảng"

    logger.info(f"BẮT ĐẦU CHẠY PIPELINE ({scope_desc} | BATCH ID: {batch_id})")

    try:
        check_db_connections()
        tgt_engine = get_target_engine()
        src_engine = get_source_engine()

        if not args.skip_init_schema:
            init_bronze_schema(tgt_engine, target_schema=target_schema)
            init_checkpoint_schema(tgt_engine)
        active_checkpoints = fetch_checkpoints(tgt_engine)
        in_progress_tables = {
            name for name, cp in active_checkpoints.items()
            if name in expected_tables and cp.get("status") == "IN_PROGRESS"
        }
        if in_progress_tables:
            logger.warning(
                f"Phát hiện bảng chưa hoàn tất ở lần chạy trước: {sorted(in_progress_tables)} "
                f"-> Kích hoạt chế độ resume (>= watermark)..."
            )

        watermark_states = fetch_watermarks(tgt_engine, tgt_schema=target_schema, target_tables=expected_tables)
        source_baseline = measure_source_baseline(
            watermark_states=watermark_states,
            batch_time=batch_time,
            in_progress_tables=in_progress_tables,
            target_tables=target_tables,
        )

        worker_args = [
            (
                logical_name,
                base_info,
                EXTRACT_PIPELINE_RULES.get(logical_name, {}),
                watermark_states,
                batch_time,
                batch_id,
                src_engine,
                tgt_engine,
                target_schema,
                in_progress_tables,
            )
            for logical_name, base_info in source_baseline.items()
        ]

        if sequential_mode or len(worker_args) <= 1:
            for w_args in worker_args:
                logical_name, stat = ingest_table(*w_args)
                if stat is not None:
                    pipeline_stats[logical_name] = stat
        else:
            logger.info(f"Kích hoạt trích xuất & nạp song song ({ETL_MAX_WORKERS} workers)...")
            executor = ThreadPoolExecutor(max_workers=min(ETL_MAX_WORKERS, len(worker_args)))
            failed = False
            try:
                futures = [executor.submit(ingest_table, *w_args) for w_args in worker_args]
                for future in as_completed(futures):
                    logical_name, stat = future.result()
                    if stat is not None:
                        pipeline_stats[logical_name] = stat
            except Exception:
                failed = True
                executor.shutdown(wait=True, cancel_futures=True)
                raise
            finally:
                if not failed:
                    executor.shutdown(wait=True)

        assert_all_tables_loaded(pipeline_stats, required_tables=expected_tables)

        if args.run_id:
            save_validation_snapshots(args.run_id, source_baseline, pipeline_stats)

        if not args.skip_validate:
            validate_bronze_against_baseline(
                source_baseline=source_baseline,
                pipeline_stats=pipeline_stats,
                tgt_schema=target_schema,
                tgt_engine=tgt_engine,
            )

        mark_checkpoints_completed(tgt_engine, pipeline_stats=pipeline_stats, batch_id=batch_id)
        save_pipeline_run_history(
            tgt_engine=tgt_engine,
            tgt_schema=target_schema,
            batch_id=batch_id,
            pipeline_stats=pipeline_stats,
        )

        for name, stat in pipeline_stats.items():
            logger.debug(
                f"{name:<16} | {stat['target_table']:<32} | {str(stat['strategy']):<8} | "
                f"{stat['loaded_rows']:>12,} | {stat['elapsed_sec']:>8.2f}s | {stat['status']}"
            )

        total_rows = sum(s["loaded_rows"] for s in pipeline_stats.values())
        total_elapsed = time.time() - pipeline_start
        logger.info(
            f"TỔNG CỘNG BRONZE: {len(pipeline_stats)} bảng | {total_rows:,} dòng | Thời gian nạp: {total_elapsed:.2f}s"
        )
        logger.info("NẠP TẦNG BRONZE THÀNH CÔNG 100%!")

    except SchemaValidationError as sve:
        total_elapsed = time.time() - pipeline_start
        prefix = f"Lỗi Schema Contract sau {total_elapsed:.2f}s ({scope_desc})"
        logger.exception(prefix)
        send_alert_webhook(
            sanitize_error_for_alert(prefix, sve, run_id=args.run_id, batch_id=batch_id)
        )
        sys.exit(1)
    except Exception as exc:
        total_elapsed = time.time() - pipeline_start
        prefix = f"PIPELINE THẤT BẠI SAU {total_elapsed:.2f}s ({scope_desc})"
        logger.exception(prefix)
        send_alert_webhook(
            sanitize_error_for_alert(prefix, exc, run_id=args.run_id, batch_id=batch_id)
        )
        logger.warning(
            f"Dữ liệu các chunk đã commit được bảo toàn trong '{target_schema}'. "
            f"Checkpoint được lưu trong metadata, hệ thống sẽ tự động khôi phục ở lần chạy sau!"
        )
        sys.exit(1)
    finally:
        dispose_engines(source=True, target=True)


def main():
    args, target_tables = _parse_cli_args(sys.argv[1:])

    if args.collect_errors or args.quality_gate:
        _run_monitoring_cli(args)
        return

    if args.preflight:
        set_log_context(run_id=args.run_id)

        def _preflight():
            logger.info("Đang kiểm tra kết nối Source (SQL Server) và Target (PostgreSQL)...")
            check_db_connections()
            if args.init_schema:
                logger.info("Đang khởi tạo trước schema Bronze và metadata (--init-schema)...")
                _init_all_schemas(get_target_engine())
            logger.info("Kết nối Source và Target Database đều sẵn sàng!")

        _run_cli_action(
            "Lỗi kết nối Database khi preflight check",
            _preflight,
            dispose_source=True,
            dispose_target=True,
            run_id=args.run_id,
        )
        return

    if args.preflight_source:
        set_log_context(run_id=args.run_id)

        def _preflight_source():
            logger.info("Đang kiểm tra kết nối Source Database (SQL Server)...")
            check_source_connection()
            logger.info("Kết nối Source Database (SQL Server) sẵn sàng!")

        _run_cli_action(
            "Lỗi kết nối Source Database (SQL Server)",
            _preflight_source,
            dispose_source=True,
            run_id=args.run_id,
        )
        return

    if args.preflight_target:
        set_log_context(run_id=args.run_id)

        def _preflight_target():
            logger.info("Đang kiểm tra kết nối Target Database (PostgreSQL)...")
            check_target_connection()
            logger.info("Kết nối Target Database (PostgreSQL) sẵn sàng!")

        _run_cli_action(
            "Lỗi kết nối Target Database (PostgreSQL)",
            _preflight_target,
            dispose_target=True,
            run_id=args.run_id,
        )
        return

    if args.init_schema:
        set_log_context(run_id=args.run_id)

        def _init_only():
            logger.info("Đang khởi tạo độc lập schema Bronze và metadata (--init-schema)...")
            _init_all_schemas(get_target_engine())
            logger.info("Khởi tạo schema Bronze và metadata hoàn tất!")

        _run_cli_action(
            "Lỗi khởi tạo schema Bronze (--init-schema)",
            _init_only,
            dispose_target=True,
            run_id=args.run_id,
        )
        return

    if args.validate_only:
        run_bronze_validation(args, target_tables)
        return

    _run_bronze_pipeline(args, target_tables)


if __name__ == "__main__":
    main()
