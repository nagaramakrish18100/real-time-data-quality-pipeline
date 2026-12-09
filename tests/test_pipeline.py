import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dq_pipeline.consumer import JsonlFileConsumer, LocalQueueConsumer
from dq_pipeline.pipeline import run_pipeline


class TestConsumers(unittest.TestCase):
    def test_local_queue_consumer_drains_in_order(self):
        events = [{"event_id": "a"}, {"event_id": "b"}]
        consumer = LocalQueueConsumer(events)
        self.assertEqual(list(consumer), events)
        self.assertEqual(len(consumer), 0)

    def test_jsonl_file_consumer(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.jsonl"
            path.write_text('{"event_id": "a"}\n\n{"event_id": "b"}\n', encoding="utf-8")
            self.assertEqual(
                [e["event_id"] for e in JsonlFileConsumer(path)], ["a", "b"]
            )


class TestPipelineQuarantinePath(unittest.TestCase):
    def test_end_to_end_outputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            metrics = run_pipeline(output_dir=tmp, num_events=200,
                                   bad_fraction=0.08, seed=42)
            out = Path(tmp)
            self.assertEqual(metrics["total_events"], 200)
            self.assertEqual(
                metrics["clean_events"] + metrics["quarantined_events"], 200
            )
            # Deliberately corrupted events must land in quarantine.
            self.assertGreater(metrics["quarantined_events"], 0)
            self.assertLess(metrics["pass_rate"], 1.0)
            self.assertTrue(metrics["per_rule_failure_counts"])

            clean = (out / "clean_events.jsonl").read_text(encoding="utf-8").strip().splitlines()
            quarantine = (out / "quarantine.jsonl").read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(clean), metrics["clean_events"])
            self.assertEqual(len(quarantine), metrics["quarantined_events"])

            # Every quarantined record carries per-event failure reasons.
            for line in quarantine:
                item = json.loads(line)
                self.assertTrue(item["failures"])
                self.assertTrue(item["rules_failed"])
                self.assertIn("event", item)

            saved_metrics = json.loads((out / "metrics.json").read_text(encoding="utf-8"))
            self.assertEqual(saved_metrics["total_events"], 200)


if __name__ == "__main__":
    unittest.main()
