import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from src.quality_monitor import _read_test_artifacts, evaluate_quality_gate


class TestDbtArtifacts(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.report = {
            "metadata": {"invocation_id": "current"},
            "results": [{"unique_id": "test.example", "status": "pass"}],
        }
        self.manifest = {"metadata": {"invocation_id": "current"}, "nodes": {"test.example": {}}}

    def write(self, filename, data):
        (self.directory / filename).write_text(json.dumps(data), encoding="utf-8")

    def test_gate_rejects_missing_manifest_even_with_results(self):
        self.report["results"][0]["status"] = "fail"
        self.write("run_results.json", self.report)
        with self.assertRaisesRegex(RuntimeError, r"gold.*manifest\.json"):
            evaluate_quality_gate("run", "gold", [self.directory])

    def test_gate_rejects_missing_results(self):
        self.write("manifest.json", self.manifest)
        with self.assertRaisesRegex(RuntimeError, r"gold.*run_results\.json"):
            evaluate_quality_gate("run", "gold", [self.directory])

    def test_rejects_mixed_invocations(self):
        self.manifest["metadata"]["invocation_id"] = "old"
        self.write("manifest.json", self.manifest)
        self.write("run_results.json", self.report)
        with self.assertRaisesRegex(RuntimeError, "invocation_id"):
            _read_test_artifacts(self.directory)

    def test_rejects_empty_skipped_and_unknown_tests(self):
        self.write("manifest.json", self.manifest)
        for results in ([], [{"unique_id": "test.example", "status": "skipped"}],
                        [{"unique_id": "test.unknown", "status": "pass"}]):
            with self.subTest(results=results):
                self.write("run_results.json", dict(self.report, results=results))
                with self.assertRaises(RuntimeError):
                    _read_test_artifacts(self.directory)
