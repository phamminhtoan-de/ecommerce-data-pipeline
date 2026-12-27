import io
import unittest
from unittest.mock import MagicMock, patch
import urllib.error

from sqlalchemy import create_engine


class TestStateAndAlert(unittest.TestCase):
    def test_alert_webhook_rejects_non_https_urls(self):
        import src.core as core_mod

        for bad_url in ("file:///etc/passwd", "http://example.com/webhook"):
            with self.subTest(url=bad_url), \
                 patch.object(core_mod, "ALERT_ON_SCRIPT_ERROR", True), \
                 patch.object(core_mod, "ALERT_WEBHOOK_URL", bad_url), \
                 patch.object(core_mod.urllib.request, "urlopen") as mock_urlopen:
                core_mod.send_alert_webhook("test error")
                mock_urlopen.assert_not_called()

    def test_alert_webhook_retries_transient_http_error(self):
        import src.core as core_mod

        transient_err = urllib.error.HTTPError(
            "https://example.com/webhook", 503, "Service Unavailable", hdrs=None, fp=io.BytesIO(b"")
        )
        ok_resp = MagicMock()
        ok_resp.__enter__.return_value = ok_resp
        ok_resp.__exit__.return_value = False

        with patch.object(core_mod, "ALERT_ON_SCRIPT_ERROR", True), \
             patch.object(core_mod, "ALERT_WEBHOOK_URL", "https://example.com/webhook"), \
             patch.object(core_mod.time, "sleep") as mock_sleep, \
             patch.object(core_mod.urllib.request, "urlopen", side_effect=[transient_err, ok_resp]) as mock_urlopen:
            core_mod.send_alert_webhook("transient failure")

        self.assertEqual(mock_urlopen.call_count, 2)
        mock_sleep.assert_called_once_with(1)

    def test_sanitize_error_for_alert_redacts_secrets(self):
        from src.core import sanitize_error_for_alert

        exc = RuntimeError("Failed postgresql://admin:supersecret@db:5432/olist PWD=my_pass;\nnext line SQL")
        msg = sanitize_error_for_alert("Pipeline failed", exc, run_id="r1", batch_id="b1")
        self.assertNotIn("supersecret", msg)
        self.assertNotIn("my_pass", msg)
        self.assertNotIn("next line SQL", msg)
        self.assertIn("run_id=r1", msg)
        self.assertIn("batch_id=b1", msg)

    def test_fetch_checkpoints_and_watermarks_fail_fast_by_default(self):
        from src.state_store import fetch_checkpoints, fetch_watermarks

        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)

        with self.assertRaises(Exception):
            fetch_checkpoints(engine)
        self.assertEqual(fetch_checkpoints(engine, allow_missing=True), {})

        with self.assertRaises(Exception):
            fetch_watermarks(engine, tgt_schema="main", target_tables=["orders"])
        self.assertEqual(fetch_watermarks(engine, tgt_schema="main", target_tables=["orders"], allow_missing=True), {})


if __name__ == "__main__":
    unittest.main()
