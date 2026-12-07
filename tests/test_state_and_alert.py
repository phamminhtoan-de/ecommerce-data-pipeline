import unittest
from unittest.mock import patch


class TestStateAndAlert(unittest.TestCase):
    def test_checkpoint_schema_and_table_definitions(self):
        from src.state_store import CHECKPOINT_SCHEMA, CHECKPOINT_TABLE, CHUNK_LOG_TABLE

        self.assertEqual(CHECKPOINT_SCHEMA, "etl_metadata")
        self.assertEqual(CHECKPOINT_TABLE, "_pipeline_checkpoints")
        self.assertEqual(CHUNK_LOG_TABLE, "_pipeline_chunk_checkpoints")

    def test_alert_webhook_respects_alert_on_script_error_flag(self):
        import src.core as core_mod

        with patch.object(core_mod, "ALERT_ON_SCRIPT_ERROR", False), \
             patch.object(core_mod, "ALERT_WEBHOOK_URL", "https://example.com/webhook"), \
             patch.object(core_mod.urllib.request, "urlopen") as mock_urlopen:
            core_mod.send_alert_webhook("test error")

        mock_urlopen.assert_not_called()


if __name__ == "__main__":
    unittest.main()
