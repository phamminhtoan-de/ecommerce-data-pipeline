from datetime import timedelta
import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import pendulum

try:
    from airflow.sdk import DAG, Param, TaskGroup
except ImportError:
    from airflow.models.dag import DAG
    from airflow.models.param import Param
    from airflow.utils.task_group import TaskGroup

try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

PROJECT_DIR = os.getenv("ETL_PROJECT_DIR", "/opt/project")
ETL_PYTHON = os.getenv("ETL_PYTHON_BIN", "/opt/etl_venv/bin/python")
DBT_PROJECT_DIR = f"{PROJECT_DIR}/dbt_transform"
DBT_CLI = f"{ETL_PYTHON} -m dbt.cli.main --no-use-colors --log-path ../logs"
DBT_ENSURE_DEPS = f'if [ ! -d "{DBT_PROJECT_DIR}/dbt_packages/dbt_utils" ]; then {DBT_CLI} deps; fi'

TASK_TIMEOUT_MINUTES = max(1, int(os.getenv("AIRFLOW_TASK_TIMEOUT_MINUTES", "30") or "30"))
DAGRUN_TIMEOUT_MINUTES = max(1, int(os.getenv("AIRFLOW_DAGRUN_TIMEOUT_MINUTES", "120") or "120"))

BRONZE_TABLES = [
    "customers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
]

SILVER_MODELS = [
    "stg_customers",
    "stg_orders",
    "stg_order_items",
    "stg_order_payments",
    "stg_order_reviews",
    "stg_products",
    "stg_sellers",
]

GOLD_DIM_BASE_MODELS = ["dim_date", "dim_location", "dim_product"]
GOLD_DIM_DEPENDENT_MODELS = ["dim_customer", "dim_seller"]
GOLD_FACT_MODELS = ["fact_orders", "fact_sales"]
GOLD_ALL_MODELS = GOLD_DIM_BASE_MODELS + GOLD_DIM_DEPENDENT_MODELS + GOLD_FACT_MODELS

GOLD_BUSINESS_RULES = [
    "assert_delivered_orders_have_delivery_date",
    "assert_fact_orders_match_sales_amount",
    "assert_fact_orders_match_sales_items_count",
    "assert_order_dates_chronology",
    "assert_sales_amounts_positive",
    "assert_valid_review_score",
]

SAFE_TEST_DIR_CMD = (
    'SAFE_RUN_ID="$(printf %s "$RUN_ID" | tr -cs \'A-Za-z0-9_-\' \'_\' | sed \'s/^_*//;s/_*$//\')"; '
    'TEST_DIR="/tmp/olist/${SAFE_RUN_ID:-default}"'
)
GOLD_RULE_TARGET_DIRS = " ".join(f'"$TEST_DIR/dbt_test_{rule_name}"' for rule_name in GOLD_BUSINESS_RULES)


def _run_id_env():
    return {"RUN_ID": "{{ run_id }}"}


def send_task_failure_alert(context):
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return

    parsed = urllib.parse.urlparse(webhook_url)
    if parsed.scheme != "https" or not parsed.netloc:
        logger.warning(
            "Từ chối gửi cảnh báo Airflow vì ALERT_WEBHOOK_URL không dùng https:// hợp lệ "
            f"(scheme='{parsed.scheme}')."
        )
        return

    ti = context.get("task_instance") or context.get("ti")
    dag = context.get("dag")
    dag_id = ti.dag_id if ti else (dag.dag_id if dag else "olist_medallion_elt")
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    logical_date = context.get("logical_date") or context.get("execution_date")
    try_number = getattr(ti, "try_number", "?")

    message = (
        f"Airflow DAG thất bại tại task `{task_id}` sau tất cả các lần retry\n"
        f"- DAG: `{dag_id}`\n"
        f"- Run ID: `{run_id}`\n"
        f"- Logical Date: `{logical_date}`\n"
        f"- Số lần thử: {try_number}"
    )
    payload = json.dumps({"content": message, "text": message}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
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
            return
        except urllib.error.HTTPError as exc:
            is_retryable = exc.code == 429 or exc.code >= 500
            if not is_retryable or attempt == max_attempts:
                logger.warning(
                    f"Không thể gửi cảnh báo Airflow sau {attempt} lần thử (HTTP {exc.code}).",
                    exc_info=True,
                )
                return
        except (urllib.error.URLError, TimeoutError):
            if attempt == max_attempts:
                logger.warning(
                    f"Không thể gửi cảnh báo Airflow sau {attempt} lần thử.",
                    exc_info=True,
                )
                return
        time.sleep(backoffs[attempt - 1])


def _build_error_gate(layer, target_dirs):
    collect_task = BashOperator(
        task_id=f"collect_{layer}_errors",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{ETL_PYTHON} main.py --collect-errors --layer {layer} '
            f'--run-id "$RUN_ID" --target-dir {target_dirs}'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=PROJECT_DIR,
        trigger_rule="all_done",
        retries=1,
        retry_delay=timedelta(seconds=15),
    )
    gate_task = BashOperator(
        task_id=f"{layer}_quality_gate",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{ETL_PYTHON} main.py --quality-gate --layer {layer} '
            f'--run-id "$RUN_ID" --target-dir {target_dirs}'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=PROJECT_DIR,
        retries=0,
    )
    collect_task >> gate_task
    return collect_task, gate_task


def _build_bronze_stage():
    check_source_sqlserver = BashOperator(
        task_id="check_source_sqlserver",
        bash_command=f"{ETL_PYTHON} main.py --preflight-source",
        cwd=PROJECT_DIR,
        retries=3,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )
    check_target_postgres = BashOperator(
        task_id="check_target_postgres",
        bash_command=f"{ETL_PYTHON} main.py --preflight-target",
        cwd=PROJECT_DIR,
        retries=3,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )
    init_bronze_schema = BashOperator(
        task_id="init_bronze_schema",
        bash_command=f"{ETL_PYTHON} main.py --init-schema",
        cwd=PROJECT_DIR,
        retries=2,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )

    with TaskGroup(
        group_id="extract_load_bronze",
        tooltip="Trích xuất và nạp song song 7 bảng từ SQL Server vào PostgreSQL Bronze",
    ) as extract_load_bronze:
        for table_name in BRONZE_TABLES:
            BashOperator(
                task_id=f"bronze_{table_name}",
                bash_command=(
                    f'{ETL_PYTHON} main.py --skip-init-schema --table {table_name} '
                    f'--skip-validate --run-id "$RUN_ID"'
                ),
                env=_run_id_env(),
                append_env=True,
                cwd=PROJECT_DIR,
                retries=2,
                retry_delay=timedelta(minutes=1),
                retry_exponential_backoff=True,
                max_retry_delay=timedelta(minutes=5),
            )

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command=f'{ETL_PYTHON} main.py --validate-only --run-id "$RUN_ID"',
        env=_run_id_env(),
        append_env=True,
        cwd=PROJECT_DIR,
        retries=1,
        retry_delay=timedelta(seconds=30),
    )
    dbt_test_bronze_source = BashOperator(
        task_id="dbt_test_bronze_source",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{DBT_CLI} test --select source:* --target-path "$TEST_DIR/dbt_test_bronze_source"'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=DBT_PROJECT_DIR,
        retries=0,
    )
    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{DBT_CLI} source freshness --target-path "$TEST_DIR/dbt_source_freshness"'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=DBT_PROJECT_DIR,
        retries=0,
    )
    collect_bronze_errors, bronze_quality_gate = _build_error_gate("bronze", '"$TEST_DIR/dbt_test_bronze_source"')

    check_target_postgres >> init_bronze_schema
    [check_source_sqlserver, init_bronze_schema] >> extract_load_bronze
    extract_load_bronze >> [validate_bronze, dbt_test_bronze_source, dbt_source_freshness]
    dbt_test_bronze_source >> collect_bronze_errors

    return {
        "dbt_test_bronze_source": dbt_test_bronze_source,
        "dbt_source_freshness": dbt_source_freshness,
        "validate_bronze": validate_bronze,
        "bronze_quality_gate": bronze_quality_gate,
    }


def _build_silver_stage():
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=DBT_ENSURE_DEPS,
        cwd=DBT_PROJECT_DIR,
        retries=1,
        retry_delay=timedelta(seconds=30),
    )

    with TaskGroup(
        group_id="dbt_silver",
        tooltip="Làm sạch, chuẩn hóa & dedup song song 7 model tầng Silver",
    ) as dbt_silver:
        for model_name in SILVER_MODELS:
            BashOperator(
                task_id=f"silver_{model_name}",
                bash_command=(
                    f"{SAFE_TEST_DIR_CMD}; "
                    f'{DBT_CLI} run --select {model_name} --target-path "$TEST_DIR/dbt_{model_name}" '
                    "{{ '--full-refresh' if params.full_refresh else '' }}"
                ),
                env=_run_id_env(),
                append_env=True,
                cwd=DBT_PROJECT_DIR,
                retries=1,
                retry_delay=timedelta(minutes=1),
            )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{DBT_CLI} test --select staging --exclude source:* --target-path "$TEST_DIR/dbt_test_silver"'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=DBT_PROJECT_DIR,
        retries=0,
    )
    collect_silver_errors, silver_quality_gate = _build_error_gate("silver", '"$TEST_DIR/dbt_test_silver"')
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{DBT_CLI} snapshot --target-path "$TEST_DIR/dbt_snapshot"'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=DBT_PROJECT_DIR,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    dbt_silver >> dbt_test_silver >> collect_silver_errors
    silver_quality_gate >> dbt_snapshot

    return {
        "dbt_deps": dbt_deps,
        "dbt_silver": dbt_silver,
        "dbt_snapshot": dbt_snapshot,
    }


def _build_gold_stage():
    with TaskGroup(
        group_id="dbt_gold",
        tooltip="Xây dựng Star Schema tầng Gold theo thứ tự phụ thuộc Dimension -> Fact",
    ) as dbt_gold:
        gold_tasks = {}
        for model_name in GOLD_ALL_MODELS:
            gold_tasks[model_name] = BashOperator(
                task_id=f"gold_{model_name}",
                bash_command=(
                    f"{SAFE_TEST_DIR_CMD}; "
                    f'{DBT_CLI} run --select {model_name} --target-path "$TEST_DIR/dbt_{model_name}" '
                    "{{ '--full-refresh' if params.full_refresh else '' }}"
                ),
                env=_run_id_env(),
                append_env=True,
                cwd=DBT_PROJECT_DIR,
                retries=1,
                retry_delay=timedelta(minutes=1),
            )

        gold_tasks["dim_location"] >> [gold_tasks["dim_customer"], gold_tasks["dim_seller"]]
        [
            gold_tasks["dim_date"],
            gold_tasks["dim_location"],
            gold_tasks["dim_customer"],
        ] >> gold_tasks["fact_orders"]
        [
            gold_tasks["dim_date"],
            gold_tasks["dim_location"],
            gold_tasks["dim_customer"],
            gold_tasks["dim_product"],
            gold_tasks["dim_seller"],
        ] >> gold_tasks["fact_sales"]

    dbt_test_gold_schema = BashOperator(
        task_id="dbt_test_gold_schema",
        bash_command=(
            f"{SAFE_TEST_DIR_CMD}; "
            f'{DBT_CLI} test --select marts,test_type:generic --target-path "$TEST_DIR/dbt_test_gold_schema"'
        ),
        env=_run_id_env(),
        append_env=True,
        cwd=DBT_PROJECT_DIR,
        retries=0,
    )

    with TaskGroup(
        group_id="dbt_test_business_rules",
        tooltip="Kiểm tra riêng từng quy tắc nghiệp vụ tầng Gold (6 singular tests)",
    ) as dbt_test_business_rules:
        for rule_name in GOLD_BUSINESS_RULES:
            BashOperator(
                task_id=f"rule_{rule_name}",
                bash_command=(
                    f"{SAFE_TEST_DIR_CMD}; "
                    f'{DBT_CLI} test --select {rule_name} --target-path "$TEST_DIR/dbt_test_{rule_name}"'
                ),
                env=_run_id_env(),
                append_env=True,
                cwd=DBT_PROJECT_DIR,
                retries=0,
            )

    collect_gold_errors, gold_quality_gate = _build_error_gate(
        "gold", f'"$TEST_DIR/dbt_test_gold_schema" {GOLD_RULE_TARGET_DIRS}'
    )

    dbt_gold >> [dbt_test_gold_schema, dbt_test_business_rules]
    [dbt_test_gold_schema, dbt_test_business_rules] >> collect_gold_errors

    return {
        "dbt_gold": dbt_gold,
        "gold_quality_gate": gold_quality_gate,
    }


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "execution_timeout": timedelta(minutes=TASK_TIMEOUT_MINUTES),
    "on_failure_callback": send_task_failure_alert,
}

with DAG(
    dag_id="olist_medallion_elt",
    description="Olist E-Commerce Medallion Data Pipeline (Bronze -> Silver -> Snapshot -> Gold)",
    default_args=default_args,
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    dagrun_timeout=timedelta(minutes=DAGRUN_TIMEOUT_MINUTES),
    tags=["olist", "medallion", "elt", "dbt", "bronze-silver-gold"],
    params={
        "full_refresh": Param(
            False,
            type="boolean",
            description="Chạy dbt với cờ --full-refresh để tái tạo toàn bộ bảng Silver & Gold",
        ),
    },
) as dag:
    bronze = _build_bronze_stage()
    silver = _build_silver_stage()
    gold = _build_gold_stage()

    silver["dbt_deps"] >> [bronze["dbt_test_bronze_source"], bronze["dbt_source_freshness"]]
    [bronze["validate_bronze"], bronze["bronze_quality_gate"], bronze["dbt_source_freshness"]] >> silver["dbt_silver"]
    silver["dbt_snapshot"] >> gold["dbt_gold"]
