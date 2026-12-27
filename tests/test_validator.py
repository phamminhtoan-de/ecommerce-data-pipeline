import unittest
from unittest.mock import patch

from sqlalchemy import create_engine, event

from src.config.settings import EXTRACT_PIPELINE_RULES
from src.state_store import fetch_watermarks
from src.validator import measure_source_baseline, validate_bronze_against_baseline


class TestTableValidation(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        self.addCleanup(self.engine.dispose)
        with self.engine.begin() as conn:
            conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS bronze")
            conn.exec_driver_sql("CREATE TABLE orders (order_id TEXT, order_purchase_timestamp TEXT)")
            conn.exec_driver_sql("INSERT INTO orders VALUES ('a', '2018-01-01'), ('b', '2018-01-02')")
            conn.exec_driver_sql(
                "CREATE TABLE bronze.olist_orders_dataset AS "
                "SELECT *, '2018-01-03' AS _extracted_at, 'batch' AS _batch_id FROM orders"
            )

    def baseline(self, measure_batch=True):
        return measure_source_baseline(
            schema="main", engine=self.engine, target_tables=["orders"], measure_batch=measure_batch
        )

    def validate(self, baseline, stats=None):
        return validate_bronze_against_baseline(baseline, stats, tgt_schema="bronze", tgt_engine=self.engine)

    def test_selected_table_and_incremental_counts(self):
        queries = []
        event.listen(self.engine, "before_cursor_execute", lambda *args: queries.append(args[2]))
        baseline = self.baseline()
        self.assertEqual(list(baseline), ["orders"])
        self.assertEqual(baseline["orders"]["actual_table_name"], "orders")
        self.assertEqual(baseline["orders"]["expected_extract_rows"], 2)
        self.assertTrue(self.validate(baseline, {"orders": {"loaded_rows": 2}}))
        self.assertFalse(any("MIN(" in sql or "MAX(" in sql for sql in queries))
        with self.assertRaisesRegex(ValueError, "Thiếu dòng incremental"):
            self.validate(baseline, {"orders": {"loaded_rows": 0}})
        with self.assertRaisesRegex(ValueError, "Thiếu thống kê"):
            self.validate(baseline, {})

    def test_no_run_id_still_checks_columns(self):
        with patch("src.validator.build_extract_query") as query:
            baseline = self.baseline(measure_batch=False)
        query.assert_not_called()
        with self.assertLogs("src.validator", level="WARNING") as logs:
            self.assertTrue(self.validate(baseline))
        self.assertIn("--run-id", " ".join(logs.output))
        baseline["orders"]["expected_columns"].append("missing_column")
        with self.assertRaisesRegex(ValueError, "missing_column"):
            self.validate(baseline)

    def test_expected_extract_rows_none_skips_batch_check_without_type_error(self):
        baseline = self.baseline(measure_batch=False)
        with self.assertLogs("src.validator", level="WARNING") as logs:
            self.assertTrue(self.validate(baseline, {"orders": {"loaded_rows": 2}}))
        self.assertIn("expected_extract_rows", " ".join(logs.output))

    def test_full_load_checks_dates_and_total_rows(self):
        with patch.dict(EXTRACT_PIPELINE_RULES["orders"], strategy="full"):
            baseline = self.baseline()
        self.assertTrue(self.validate(baseline))
        with self.engine.begin() as conn:
            conn.exec_driver_sql(
                "INSERT INTO bronze.olist_orders_dataset VALUES ('c', '2018-01-05', '2018-01-06', 'batch2')"
            )
        self.assertTrue(self.validate(baseline))
        with self.engine.begin() as conn:
            conn.exec_driver_sql("DELETE FROM bronze.olist_orders_dataset WHERE order_id = 'c'")
            conn.exec_driver_sql("UPDATE bronze.olist_orders_dataset SET order_purchase_timestamp = '2018-01-03'")
        with self.assertRaisesRegex(ValueError, "Lệch mốc thời gian"):
            self.validate(baseline)
        with self.engine.begin() as conn:
            conn.exec_driver_sql("DELETE FROM bronze.olist_orders_dataset")
        with self.assertRaisesRegex(ValueError, "Thiếu dòng nguồn"):
            self.validate(baseline)

    def test_composite_keys_count_null_rows_and_duplicate_groups(self):
        with self.engine.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE order_items (order_id TEXT, order_item_id INTEGER)")
            conn.exec_driver_sql("INSERT INTO order_items VALUES ('a', 1), ('a', 1), ('a', 2), ('b', NULL), (NULL, 2)")
        with self.assertLogs("src.validator", level="WARNING") as logs:
            baseline = measure_source_baseline(schema="main", engine=self.engine, target_tables=["order_items"])
        self.assertEqual(baseline["order_items"]["source_row_count"], 5)
        self.assertIn("2 dòng có khóa NULL, 1 nhóm khóa trùng lặp", " ".join(logs.output))

    def test_watermark_fallback_only_reads_selected_table(self):
        with self.engine.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE bronze._etl_watermarks (logical_name TEXT, last_watermark TEXT)")
            conn.exec_driver_sql("INSERT INTO bronze._etl_watermarks VALUES ('order_reviews', '2018-02-01')")
        with self.assertNoLogs("src.state_store", level="WARNING"):
            states = fetch_watermarks(self.engine, tgt_schema="bronze", target_tables=["orders"])
        self.assertEqual(states, {"orders": "2018-01-02"})
