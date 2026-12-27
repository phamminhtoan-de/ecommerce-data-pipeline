import unittest
from src.schema_manager import (
    SchemaValidationError,
    resolve_extract_columns,
)


class TestSchemaContractAndEvolution(unittest.TestCase):
    def test_missing_primary_key_raises_schema_validation_error(self):
        rule = {
            "strategy": "full",
            "primary_keys": ["order_id"],
            "columns": {"mode": "all"},
        }
        source_columns = [{"name": "customer_id"}, {"name": "order_status"}]
        with self.assertRaises(SchemaValidationError):
            resolve_extract_columns("orders", "olist_orders_dataset", rule, source_columns)

    def test_exclude_primary_key_is_forbidden(self):
        rule = {
            "strategy": "full",
            "primary_keys": ["order_id"],
            "columns": {"mode": "exclude", "list": ["order_id"]},
        }
        source_columns = [{"name": "order_id"}, {"name": "order_status"}]
        with self.assertRaises(SchemaValidationError):
            resolve_extract_columns("orders", "olist_orders_dataset", rule, source_columns)

    def test_selected_mode_auto_includes_primary_key(self):
        rule = {
            "strategy": "full",
            "primary_keys": ["order_id"],
            "columns": {"mode": "selected", "list": ["order_status"]},
        }
        source_columns = [{"name": "order_id"}, {"name": "order_status"}, {"name": "customer_id"}]
        resolved_cols, mode = resolve_extract_columns(
            "orders", "olist_orders_dataset", rule, source_columns
        )
        self.assertEqual(mode, "selected")
        self.assertIn("order_id", resolved_cols)
        self.assertIn("order_status", resolved_cols)
        self.assertNotIn("customer_id", resolved_cols)


if __name__ == "__main__":
    unittest.main()
