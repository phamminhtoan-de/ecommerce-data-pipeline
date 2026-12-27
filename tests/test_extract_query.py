import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from src.ingestion.extractor import build_extract_query


class TestExtractQueryBuilder(unittest.TestCase):
    def test_build_extract_query_watermark_and_date_range(self):
        wm_rule = {
            "strategy": "watermark",
            "watermark_column": "order_purchase_timestamp",
            "default_start_watermark": "2017-01-01 00:00:00",
        }
        q_wm, p_wm = build_extract_query(
            logical_name="orders",
            sql_table_name="olist_orders_dataset",
            rule=wm_rule,
            last_watermark="2018-01-01 00:00:00",
            resolved_columns=["order_id", "order_purchase_timestamp"],
            batch_time=datetime(2018, 6, 1, 12, 0, 0),
        )
        self.assertIn("[order_purchase_timestamp] > :watermark", q_wm)
        self.assertIn("AND [order_purchase_timestamp] <= :batch_cutoff", q_wm)
        self.assertIn("ORDER BY [order_purchase_timestamp] ASC", q_wm)
        self.assertEqual(p_wm["watermark"], "2018-01-01 00:00:00")
        self.assertEqual(p_wm["batch_cutoff"], "2018-06-01 12:00:00")

        dr_rule = {
            "strategy": "date_range",
            "watermark_column": "order_purchase_timestamp",
            "start_date": "2017-01-01",
            "end_date": "2018-01-01",
        }
        q_dr, p_dr = build_extract_query(
            logical_name="orders",
            sql_table_name="olist_orders_dataset",
            rule=dr_rule,
            resolved_columns=["order_id", "order_purchase_timestamp"],
        )
        self.assertIn(
            "[order_purchase_timestamp] >= :start_date AND [order_purchase_timestamp] < :end_date",
            q_dr,
        )
        self.assertEqual(p_dr, {"start_date": "2017-01-01", "end_date": "2018-01-01"})

    def test_build_extract_query_resume_and_deterministic_order_by(self):
        wm_rule = {
            "strategy": "watermark",
            "watermark_column": "order_purchase_timestamp",
            "default_start_watermark": "2017-01-01 00:00:00",
            "primary_keys": ["order_id"],
            "resume_in_progress": True,
        }
        q_resume, p_resume = build_extract_query(
            logical_name="orders",
            sql_table_name="olist_orders_dataset",
            rule=wm_rule,
            last_watermark="2018-01-01 00:00:00",
            resolved_columns=["order_id", "order_purchase_timestamp"],
            batch_time=datetime(2018, 6, 1, 12, 0, 0),
        )
        self.assertIn("[order_purchase_timestamp] >= :watermark", q_resume)
        self.assertIn("ORDER BY [order_purchase_timestamp] ASC, [order_id] ASC", q_resume)
        self.assertEqual(p_resume["watermark"], "2018-01-01 00:00:00")

    def test_build_extract_query_timezone_aware_cutoff(self):
        import src.ingestion.extractor as extract_mod

        wm_rule = {
            "strategy": "watermark",
            "watermark_column": "order_purchase_timestamp",
            "default_start_watermark": "2017-01-01 00:00:00",
            "primary_keys": ["order_id"],
        }
        with patch.object(extract_mod, "SRC_DB_TIMEZONE", "Asia/Ho_Chi_Minh"):
            q_tz, p_tz = build_extract_query(
                logical_name="orders",
                sql_table_name="olist_orders_dataset",
                rule=wm_rule,
                last_watermark="2026-01-01 00:00:00",
                resolved_columns=["order_id", "order_purchase_timestamp"],
                batch_time=datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc),
            )
        self.assertIn("AND [order_purchase_timestamp] <= :batch_cutoff", q_tz)
        self.assertEqual(p_tz["batch_cutoff"], "2026-06-01 19:00:00")

    def test_build_extract_query_escapes_identifiers_and_parameterizes_quotes(self):
        wm_rule = {
            "strategy": "watermark",
            "watermark_column": "order_purchase_timestamp",
            "default_start_watermark": "2017-01-01 00:00:00",
        }
        q_sec, p_sec = build_extract_query(
            logical_name="orders",
            sql_table_name="olist_orders]dataset",
            rule=wm_rule,
            last_watermark="2018-01-01' OR '1'='1",
            resolved_columns=["order]id", "order_purchase_timestamp"],
        )
        self.assertIn("[order]]id]", q_sec)
        self.assertIn("[olist_orders]]dataset]", q_sec)
        self.assertNotIn("OR '1'='1", q_sec)
        self.assertEqual(p_sec["watermark"], "2018-01-01' OR '1'='1")


if __name__ == "__main__":
    unittest.main()
