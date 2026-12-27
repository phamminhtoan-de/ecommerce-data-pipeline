import ast
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


class TestAirflowOrchestration(unittest.TestCase):
    def test_airflow_dag_ast_structure_and_tasks(self):
        dags_dir = Path(__file__).resolve().parents[1] / "airflow" / "dags"
        dag_path = dags_dir / "olist_medallion_elt.py"

        self.assertTrue(dag_path.exists(), "Thiếu file DAG olist_medallion_elt.py")
        self.assertFalse((dags_dir / "olist_tasks").exists(), "Thư mục olist_tasks/ phải được gộp gọn")

        source = dag_path.read_text(encoding="utf-8")
        compact = " ".join(source.split())

        dag_call = None
        task_ids = []
        group_ids = []
        gate_layers = []
        constants = {}

        tree = ast.parse(source, filename=str(dag_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.RShift, ast.LShift)):
                self.assertFalse(
                    isinstance(node.left, ast.List) and isinstance(node.right, ast.List),
                    f"Không được nối trực tiếp list >> list trong {dag_path.name}",
                )
            elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                name = node.targets[0].id
                if name in {
                    "BRONZE_TABLES",
                    "SILVER_MODELS",
                    "GOLD_DIM_BASE_MODELS",
                    "GOLD_DIM_DEPENDENT_MODELS",
                    "GOLD_FACT_MODELS",
                    "GOLD_BUSINESS_RULES",
                }:
                    constants[name] = ast.literal_eval(node.value)
            elif isinstance(node, ast.Call):
                func_name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
                if func_name == "DAG":
                    dag_call = node
                elif func_name == "BashOperator":
                    for kw in node.keywords:
                        if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                            task_ids.append(kw.value.value)
                elif func_name == "TaskGroup":
                    for kw in node.keywords:
                        if kw.arg == "group_id" and isinstance(kw.value, ast.Constant):
                            group_ids.append(kw.value.value)
                elif func_name == "_build_error_gate" and node.args and isinstance(node.args[0], ast.Constant):
                    gate_layers.append(node.args[0].value)

        self.assertIsNotNone(dag_call, "Không tìm thấy khai báo DAG trong olist_medallion_elt.py")
        dag_kwargs = {
            kw.arg: kw.value.value
            for kw in dag_call.keywords
            if kw.arg and isinstance(kw.value, ast.Constant)
        }
        self.assertEqual(dag_kwargs.get("dag_id"), "olist_medallion_elt")
        self.assertEqual(dag_kwargs.get("schedule"), "0 2 * * *")
        self.assertIs(dag_kwargs.get("catchup"), False)
        self.assertEqual(dag_kwargs.get("max_active_runs"), 1)
        self.assertEqual(dag_kwargs.get("max_active_tasks"), 3)

        self.assertEqual(
            group_ids,
            ["extract_load_bronze", "dbt_silver", "dbt_gold", "dbt_test_business_rules"],
        )
        self.assertEqual(
            task_ids,
            [
                "check_source_sqlserver",
                "check_target_postgres",
                "init_bronze_schema",
                "validate_bronze",
                "dbt_test_bronze_source",
                "dbt_source_freshness",
                "dbt_deps",
                "dbt_test_silver",
                "dbt_snapshot",
                "dbt_test_gold_schema",
            ],
        )
        self.assertEqual(gate_layers, ["bronze", "silver", "gold"])
        self.assertEqual(
            constants.get("BRONZE_TABLES"),
            ["customers", "orders", "order_items", "order_payments", "order_reviews", "products", "sellers"],
        )
        self.assertEqual(
            constants.get("SILVER_MODELS"),
            [
                "stg_customers",
                "stg_orders",
                "stg_order_items",
                "stg_order_payments",
                "stg_order_reviews",
                "stg_products",
                "stg_sellers",
            ],
        )
        self.assertEqual(constants.get("GOLD_DIM_BASE_MODELS"), ["dim_date", "dim_location", "dim_product"])
        self.assertEqual(constants.get("GOLD_DIM_DEPENDENT_MODELS"), ["dim_customer", "dim_seller"])
        self.assertEqual(constants.get("GOLD_FACT_MODELS"), ["fact_orders", "fact_sales"])
        self.assertEqual(len(constants.get("GOLD_BUSINESS_RULES", [])), 6)

        for dep_edge in (
            "collect_task >> gate_task",
            "check_target_postgres >> init_bronze_schema",
            "[check_source_sqlserver, init_bronze_schema] >> extract_load_bronze",
            "extract_load_bronze >> [validate_bronze, dbt_test_bronze_source, dbt_source_freshness]",
            "dbt_test_bronze_source >> collect_bronze_errors",
            "dbt_silver >> dbt_test_silver >> collect_silver_errors",
            "silver_quality_gate >> dbt_snapshot",
            "dbt_gold >> [dbt_test_gold_schema, dbt_test_business_rules]",
            "[dbt_test_gold_schema, dbt_test_business_rules] >> collect_gold_errors",
            'silver["dbt_deps"] >> [bronze["dbt_test_bronze_source"], bronze["dbt_source_freshness"]]',
            '[bronze["validate_bronze"], bronze["bronze_quality_gate"], bronze["dbt_source_freshness"]] >> silver["dbt_silver"]',
            'silver["dbt_snapshot"] >> gold["dbt_gold"]',
        ):
            self.assertIn(dep_edge, compact)

        for expected_flag in (
            "--preflight-source",
            "--preflight-target",
            "--init-schema",
            "--skip-init-schema --table {table_name}",
            '--skip-validate --run-id "$RUN_ID"',
            "--validate-only --run-id \"$RUN_ID\"",
            '--target-path "$TEST_DIR/dbt_{model_name}"',
            '--select source:* --target-path "$TEST_DIR/dbt_test_bronze_source"',
            'source freshness --target-path "$TEST_DIR/dbt_source_freshness"',
            '--select staging --exclude source:* --target-path "$TEST_DIR/dbt_test_silver"',
            '--target-path "$TEST_DIR/dbt_snapshot"',
            '--select marts,test_type:generic --target-path "$TEST_DIR/dbt_test_gold_schema"',
            '--select {rule_name} --target-path "$TEST_DIR/dbt_test_{rule_name}"',
            "main.py --collect-errors --layer {layer}",
            "main.py --quality-gate --layer {layer}",
            "append_env=True",
            '"execution_timeout":',
            "dagrun_timeout=",
            "send_task_failure_alert",
            'trigger_rule="all_done"',
        ):
            self.assertIn(expected_flag, source)

        self.assertNotIn("{{ run_id }}\"", source.split("def _run_id_env", 1)[1].split("def send_task_failure_alert", 1)[0].replace('{"RUN_ID": "{{ run_id }}"}', ""))
        self.assertNotIn("/tmp/olist/{{ run_id }}", source)
        self.assertIn('gold_tasks["dim_location"] >> [gold_tasks["dim_customer"], gold_tasks["dim_seller"]]', compact)
        self.assertIn('>> gold_tasks["fact_orders"]', compact)
        self.assertIn('>> gold_tasks["fact_sales"]', compact)
        self.assertIn("dbt.cli.main", source)
        self.assertNotIn("src.monitoring.collect_errors", source)
        self.assertNotIn("src.transformation.dbt_runner", source)
        self.assertIn("retry_exponential_backoff=True", source)

    def test_sanitize_run_id_blocks_path_traversal(self):
        import main

        with tempfile.TemporaryDirectory() as tmp_dir, patch.object(main, "LOGS_DIR", Path(tmp_dir)):
            self.assertEqual(main._sanitize_run_id(".."), "default")
            self.assertEqual(main._sanitize_run_id("../../etc/passwd"), "etc_passwd")
            state_dir = main.build_run_state_dir("..")
            base_dir = (Path(tmp_dir) / "run_state").resolve()
            self.assertTrue(state_dir.is_relative_to(base_dir))

    def test_main_imports_cleanly_without_pandas_for_lightweight_ci(self):
        project_root = Path(__file__).resolve().parents[1]
        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys; sys.modules['pandas'] = None; import main; main._parse_cli_args(['--collect-errors', '--layer', 'bronze', '--run-id', 'ci_1', '--target-dir', '/tmp/t'])",
            ],
            cwd=project_root,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"main.py không được phụ thuộc pandas lúc import: {proc.stderr}")

    def test_main_skip_validate_and_validate_only_roundtrip(self):
        import main

        run_id = "manual__2026-11-19T16:00:00+00:00"
        fake_baseline = {
            "orders": {
                "actual_table_name": "olist_orders_dataset",
                "target_table_name": "olist_orders_dataset",
                "strategy": "lookback_window",
                "source_row_count": 5,
                "expected_extract_rows": 5,
                "expected_columns": ["order_id", "customer_id"],
                "source_columns_meta": [{"name": "order_id", "type": object()}],
                "date_range": {"column": "order_purchase_timestamp", "min": "2018-01-01", "max": "2018-01-02"},
            }
        }
        fake_stat = {
            "target_table": "olist_orders_dataset",
            "strategy": "lookback_window",
            "loaded_rows": 5,
            "elapsed_sec": 0.1,
            "status": "SUCCESS",
        }

        with tempfile.TemporaryDirectory() as tmp_dir, patch.object(main, "LOGS_DIR", Path(tmp_dir)):
            with patch.object(
                sys, "argv", ["main.py", "--skip-init-schema", "--table", "orders", "--skip-validate", "--run-id", run_id]
            ), \
                 patch.object(main, "check_db_connections"), \
                 patch.object(main, "get_source_engine"), \
                 patch.object(main, "get_target_engine"), \
                 patch.object(main, "init_bronze_schema") as mock_init_bronze, \
                 patch.object(main, "init_checkpoint_schema") as mock_init_ckpt, \
                 patch.object(main, "fetch_checkpoints", return_value={}), \
                 patch.object(main, "fetch_watermarks", return_value={}), \
                 patch.object(main, "measure_source_baseline", return_value=fake_baseline), \
                 patch.object(main, "ingest_table", return_value=("orders", fake_stat)), \
                 patch.object(main, "validate_bronze_against_baseline") as mock_validate_el, \
                 patch.object(main, "mark_checkpoints_completed"), \
                 patch.object(main, "save_pipeline_run_history"), \
                 patch.object(main, "dispose_engines"):
                main.main()

            mock_validate_el.assert_not_called()
            mock_init_bronze.assert_not_called()
            mock_init_ckpt.assert_not_called()
            snapshot_file = Path(tmp_dir) / "run_state" / "manual__2026-11-19T16_00_00_00_00" / "orders.json"
            self.assertTrue(snapshot_file.exists())

            with patch.object(
                sys, "argv", ["main.py", "--validate-only", "--table", "orders", "--run-id", run_id]
            ), \
                 patch.object(main, "get_target_engine"), \
                 patch.object(main, "validate_bronze_against_baseline") as mock_validate_only, \
                 patch.object(main, "dispose_engines") as mock_dispose:
                main.main()

            mock_validate_only.assert_called_once()
            passed_baseline = mock_validate_only.call_args.kwargs["source_baseline"]
            passed_stats = mock_validate_only.call_args.kwargs["pipeline_stats"]
            self.assertEqual(passed_baseline["orders"]["source_row_count"], 5)
            self.assertEqual(passed_baseline["orders"]["expected_columns"], ["order_id", "customer_id"])
            self.assertEqual(passed_stats, {"orders": fake_stat})
            mock_dispose.assert_called_once_with(source=False, target=True)


if __name__ == "__main__":
    unittest.main()
