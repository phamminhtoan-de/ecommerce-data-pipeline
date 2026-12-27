import json
from pathlib import Path

from sqlalchemy import inspect, text

from src.config.settings import ERROR_RECORDS_TABLE, MONITORING_SCHEMA
from src.core import get_logger, get_target_engine

logger = get_logger(__name__)

SINGULAR_RULE_REASONS = {
    "assert_delivered_orders_have_delivery_date": (
        "Đơn hàng trạng thái 'delivered' nhưng thiếu ngày giao hàng thực tế (delivered_date_key NULL hoặc < 0)"
    ),
    "assert_fact_orders_match_sales_amount": (
        "Tổng tiền mặt hàng trên fact_orders bị lệch so với tổng item_price trên fact_sales (> 0.01)"
    ),
    "assert_fact_orders_match_sales_items_count": (
        "Số lượng mặt hàng trên fact_orders không khớp số dòng thực tế trên fact_sales"
    ),
    "assert_order_dates_chronology": (
        "Thứ tự thời gian đơn hàng không hợp lệ (approved_date_key hoặc delivered_date_key nhỏ hơn purchase_date_key)"
    ),
    "assert_sales_amounts_positive": (
        "Giá trị doanh thu hoặc phí vận chuyển âm (< 0) trên fact_sales"
    ),
    "assert_valid_review_score": (
        "Điểm đánh giá review_score nằm ngoài khoảng hợp lệ 1.0 - 5.0"
    ),
}


def _quote_table(conn, schema_name, table_name):
    quote = conn.dialect.identifier_preparer.quote_identifier
    return f"{quote(schema_name)}.{quote(table_name)}"


def infer_layer(node, fallback_layer=None):
    if node.get("sources"):
        return "bronze"

    attached = str(node.get("attached_node") or "").lower()
    refs = [str(r.get("name") or "").lower() for r in (node.get("refs") or []) if isinstance(r, dict)]
    fqn = [str(x).lower() for x in (node.get("fqn") or [])]

    if "staging" in fqn or ".stg_" in attached or ".snp_" in attached:
        return "silver"
    if any(name.startswith(("stg_", "snp_")) for name in refs):
        return "silver"

    if "marts" in fqn or ".dim_" in attached or ".fact_" in attached:
        return "gold"
    if any(name.startswith(("dim_", "fact_")) for name in refs):
        return "gold"

    return fallback_layer if fallback_layer in ("bronze", "silver", "gold") else "gold"


def infer_table_name(node):
    sources = node.get("sources") or []
    if sources and isinstance(sources[0], list) and sources[0]:
        return str(sources[0][-1])

    attached = str(node.get("attached_node") or "")
    if attached:
        return attached.split(".")[-1]

    refs = [str(r.get("name")) for r in (node.get("refs") or []) if isinstance(r, dict) and r.get("name")]
    if refs:
        unique_refs = list(dict.fromkeys(refs))
        return unique_refs[0] if len(unique_refs) == 1 else " & ".join(unique_refs)

    return str(node.get("name") or "unknown")


def infer_test_info(node):
    test_meta = node.get("test_metadata") or {}
    col_name = node.get("column_name")

    if not test_meta:
        test_name = str(node.get("name") or "singular_test")
        reason = SINGULAR_RULE_REASONS.get(test_name, f"Vi phạm quy tắc nghiệp vụ '{test_name}'")
        return test_name, col_name, reason

    kwargs = test_meta.get("kwargs") or {}
    if not col_name and kwargs.get("column_name"):
        col_name = str(kwargs["column_name"])
    short_name = str(test_meta.get("name") or node.get("name") or "generic_test")

    if short_name == "not_null":
        reason = f"Cột '{col_name}' bị NULL" if col_name else "Giá trị bắt buộc bị NULL"
    elif short_name == "unique":
        reason = f"Giá trị cột '{col_name}' bị trùng lặp" if col_name else "Khóa chính bị trùng lặp"
    elif short_name == "unique_combination":
        cols = kwargs.get("combination_of_columns") or []
        if not col_name and cols:
            col_name = ", ".join(str(c) for c in cols)
        reason = f"Tổ hợp cột ({col_name}) bị trùng lặp" if col_name else "Tổ hợp khóa bị trùng lặp"
    elif short_name == "accepted_values":
        reason = f"Giá trị cột '{col_name}' nằm ngoài tập hợp lệ {kwargs.get('values') or []}"
    elif short_name == "relationships":
        reason = f"Vi phạm khóa ngoại '{col_name}' -> {kwargs.get('to') or ''}({kwargs.get('field') or ''})"
    else:
        reason = f"Vi phạm kiểm định '{short_name}'" + (f" trên cột '{col_name}'" if col_name else "")

    return short_name, col_name, reason


def normalize_failure_row(row_dict, run_id, layer, node, severity="error"):
    clean_row = {k: v for k, v in row_dict.items() if k != "_duplicate_count"}
    table_name = infer_table_name(node)
    test_name, column_name, error_reason = infer_test_info(node)

    return {
        "run_id": str(run_id),
        "layer": str(layer),
        "table_name": str(table_name),
        "test_name": str(test_name),
        "column_name": str(column_name) if column_name is not None else None,
        "error_reason": str(error_reason),
        "severity": str(severity),
        "row_data_json": json.dumps(clean_row, ensure_ascii=False, default=str),
    }


def init_monitoring_schema(tgt_engine, monitoring_schema=MONITORING_SCHEMA):
    with tgt_engine.begin() as conn:
        quote = conn.dialect.identifier_preparer.quote_identifier
        schema_sql = quote(monitoring_schema)
        table_sql = _quote_table(conn, monitoring_schema, ERROR_RECORDS_TABLE)
        ddl_sql = text(
            f"""
            CREATE SCHEMA IF NOT EXISTS {schema_sql};

            CREATE TABLE IF NOT EXISTS {table_sql} (
                error_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                run_id VARCHAR(255) NOT NULL,
                layer VARCHAR(20) NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
                table_name VARCHAR(255) NOT NULL,
                test_name VARCHAR(255) NOT NULL,
                column_name VARCHAR(255),
                error_reason TEXT NOT NULL,
                severity VARCHAR(20) NOT NULL DEFAULT 'error',
                row_data JSONB NOT NULL,
                detected_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            );

            CREATE INDEX IF NOT EXISTS idx_error_records_run_layer
                ON {table_sql} (run_id, layer);

            CREATE INDEX IF NOT EXISTS idx_error_records_layer_table
                ON {table_sql} (layer, table_name);
            """
        )
        conn.execute(ddl_sql)
    logger.debug(f"Đã sẵn sàng bảng giám sát lỗi '{monitoring_schema}.{ERROR_RECORDS_TABLE}'.")


def _resolve_failure_relation(node, failure_schema=None):
    rel_schema = failure_schema or node.get("schema") or "test_failures"
    rel_table = node.get("alias") or node.get("name")
    if not rel_table and node.get("relation_name"):
        parts = [p.strip('"') for p in str(node["relation_name"]).split(".") if p.strip('"')]
        if len(parts) >= 2:
            rel_schema = failure_schema or parts[-2]
            rel_table = parts[-1]
    return rel_schema, rel_table


def _read_test_artifacts(directory, layer=None):
    directory = Path(directory)
    artifacts = []
    for filename in ("manifest.json", "run_results.json"):
        path = directory / filename
        try:
            artifacts.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError) as exc:
            raise RuntimeError(
                f"Quality Gate tầng {layer}: không đọc được {path}. Kiểm tra bước dbt test."
            ) from exc
    manifest, report = artifacts
    invocation = report.get("metadata", {}).get("invocation_id")
    if not invocation or invocation != manifest.get("metadata", {}).get("invocation_id"):
        raise RuntimeError(f"Thiếu hoặc sai invocation_id của dbt tại {directory}")
    nodes = manifest.get("nodes", {})
    results = report.get("results")
    if not isinstance(results, list) or not results:
        raise RuntimeError(f"Không có kết quả dbt test tại {directory}")
    for result in results:
        if result.get("unique_id") not in nodes or result.get("status") not in (
            "pass", "warn", "fail", "error"
        ):
            raise RuntimeError(f"Kết quả dbt test không hợp lệ tại {directory}: {result.get('unique_id')}")
    return nodes, results


def sync_dbt_errors(
    target_dirs,
    run_id,
    layer=None,
    tgt_engine=None,
    monitoring_schema=MONITORING_SCHEMA,
    failure_schema=None,
):
    tgt_engine = tgt_engine or get_target_engine()
    init_monitoring_schema(tgt_engine, monitoring_schema=monitoring_schema)

    error_tests_count = 0
    warn_tests_count = 0
    all_rows = []

    with tgt_engine.begin() as conn:
        table_sql = _quote_table(conn, monitoring_schema, ERROR_RECORDS_TABLE)
        insert_sql = text(
            f"""
            INSERT INTO {table_sql}
                (run_id, layer, table_name, test_name, column_name, error_reason, severity, row_data)
            VALUES
                (:run_id, :layer, :table_name, :test_name, :column_name, :error_reason, :severity, CAST(:row_data_json AS JSONB));
            """
        )

        inspector = inspect(conn)
        for dir_item in target_dirs:
            nodes, results = _read_test_artifacts(dir_item, layer)
            for res in results:
                status = str(res.get("status") or "").lower()
                if status not in ("fail", "warn", "error"):
                    continue

                severity = "warn" if status == "warn" else "error"
                if severity == "warn":
                    warn_tests_count += 1
                else:
                    error_tests_count += 1

                node = nodes.get(res.get("unique_id", ""), {})
                resolved_layer = infer_layer(node, fallback_layer=layer)
                rel_schema, rel_table = _resolve_failure_relation(node, failure_schema=failure_schema)

                normalized_batch = []
                if (res.get("failures") or 0) > 0 and rel_table and inspector.has_table(rel_table, schema=rel_schema):
                    rel_sql = _quote_table(conn, rel_schema, rel_table)
                    rows = conn.execute(text(f"SELECT * FROM {rel_sql};")).mappings().all()
                    normalized_batch = [
                        normalize_failure_row(dict(r), run_id=run_id, layer=resolved_layer, node=node, severity=severity)
                        for r in rows
                    ]

                if status in ("fail", "error") and not normalized_batch:
                    fallback_row = {"message": res.get("message") or f"dbt test {status}"}
                    normalized_batch = [
                        normalize_failure_row(fallback_row, run_id=run_id, layer=resolved_layer, node=node, severity="error")
                    ]

                all_rows.extend(normalized_batch)

        if layer is None:
            conn.execute(text(f"DELETE FROM {table_sql} WHERE run_id = :run_id;"), {"run_id": str(run_id)})
        else:
            layers_to_delete = {layer} | {r["layer"] for r in all_rows}
            for target_layer in layers_to_delete:
                conn.execute(
                    text(f"DELETE FROM {table_sql} WHERE run_id = :run_id AND layer = :layer;"),
                    {"run_id": str(run_id), "layer": target_layer},
                )

        if all_rows:
            conn.execute(insert_sql, all_rows)

    total_error_rows = len(all_rows)
    logger.info(
        f"Thu thập lỗi dbt hoàn tất (run_id='{run_id}', layer='{layer or 'all'}'): "
        f"{total_error_rows} dòng vi phạm ({error_tests_count} test fail/error, {warn_tests_count} test warn)."
    )
    return {
        "run_id": str(run_id),
        "layer": layer,
        "total_error_rows": total_error_rows,
        "error_tests_count": error_tests_count,
        "warn_tests_count": warn_tests_count,
    }


def enforce_quality_gate(
    run_id,
    layer,
    target_dirs=None,
    tgt_engine=None,
    monitoring_schema=MONITORING_SCHEMA,
):
    failed_tests = []
    for directory in target_dirs or ():
        _, results = _read_test_artifacts(directory, layer)
        failed_tests.extend(
            result["unique_id"] for result in results if result["status"] in ("fail", "error")
        )

    tgt_engine = tgt_engine or get_target_engine()
    init_monitoring_schema(tgt_engine, monitoring_schema=monitoring_schema)

    with tgt_engine.connect() as conn:
        table_sql = _quote_table(conn, monitoring_schema, ERROR_RECORDS_TABLE)
        summary_sql = text(
            f"""
            SELECT table_name, test_name, severity, error_reason, COUNT(*) AS cnt
            FROM {table_sql}
            WHERE run_id = :run_id AND layer = :layer
            GROUP BY table_name, test_name, severity, error_reason
            ORDER BY severity DESC, cnt DESC, table_name;
            """
        )
        rows = conn.execute(summary_sql, {"run_id": str(run_id), "layer": layer}).mappings().all()

    error_rows = 0
    warn_rows = 0
    error_details = []

    for r in rows:
        cnt = int(r["cnt"])
        if r["severity"] == "error":
            error_rows += cnt
            error_details.append(f"  - [{r['table_name']}.{r['test_name']}] {cnt} dòng: {r['error_reason']}")
        else:
            warn_rows += cnt
            logger.warning(
                f"Quality Gate cảnh báo (layer='{layer}'): "
                f"[{r['table_name']}.{r['test_name']}] {cnt} dòng -> {r['error_reason']}"
            )

    if failed_tests and not error_rows:
        raise RuntimeError(f"Quality Gate: dbt báo lỗi chưa ghi vào monitoring: {failed_tests}")
    if error_rows > 0:
        raise RuntimeError(
            f"Quality Gate tầng '{layer}' KHÔNG ĐẠT (run_id='{run_id}'): "
            f"phát hiện {error_rows} dòng lỗi mức ERROR (và {warn_rows} dòng WARN), "
            f"đã lưu chi tiết vào '{monitoring_schema}.{ERROR_RECORDS_TABLE}':\n"
            + "\n".join(error_details)
        )

    logger.info(
        f"Quality Gate tầng '{layer}' ĐẠT (run_id='{run_id}'): "
        f"0 dòng lỗi nghiêm trọng ({warn_rows} dòng cảnh báo)."
    )
    return {
        "run_id": str(run_id),
        "layer": layer,
        "error_rows": error_rows,
        "warn_rows": warn_rows,
    }
