import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dq_pipeline.generator import generate_events
from dq_pipeline.validation import Validator

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def good_event(**overrides):
    event = {
        "event_id": "evt-1",
        "order_id": "ord-123456",
        "customer_id": "cust-1234",
        "event_type": "order_created",
        "amount": 49.99,
        "currency": "USD",
        "timestamp": NOW.isoformat(),
        "product_id": "prod-123",
        "quantity": 1,
    }
    event.update(overrides)
    return event


def validator():
    return Validator(reference_time=NOW)


class TestSchemaRule(unittest.TestCase):
    def test_valid_event_passes(self):
        self.assertTrue(validator().validate(good_event()).is_valid)

    def test_missing_field_fails_schema(self):
        event = good_event()
        del event["customer_id"]
        result = validator().validate(event)
        self.assertFalse(result.is_valid)
        self.assertIn("schema", result.rules_failed)

    def test_wrong_type_fails_schema(self):
        result = validator().validate(good_event(amount="not-a-number"))
        self.assertIn("schema", result.rules_failed)


class TestCompletenessRule(unittest.TestCase):
    def test_empty_string_fails_completeness(self):
        result = validator().validate(good_event(customer_id=""))
        self.assertIn("completeness", result.rules_failed)

    def test_null_field_fails(self):
        result = validator().validate(good_event(amount=None))
        self.assertFalse(result.is_valid)
        self.assertTrue(
            "completeness" in result.rules_failed or "schema" in result.rules_failed
        )


class TestFreshnessRule(unittest.TestCase):
    def test_stale_event_fails_freshness(self):
        stale = (NOW - timedelta(days=3)).isoformat()
        result = validator().validate(good_event(timestamp=stale))
        self.assertIn("freshness", result.rules_failed)

    def test_future_event_fails_freshness(self):
        future = (NOW + timedelta(hours=2)).isoformat()
        result = validator().validate(good_event(timestamp=future))
        self.assertIn("freshness", result.rules_failed)

    def test_unparseable_timestamp_fails(self):
        result = validator().validate(good_event(timestamp="not-a-date"))
        self.assertIn("freshness", result.rules_failed)


class TestAnomalyRules(unittest.TestCase):
    def test_amount_out_of_range_fails_anomaly(self):
        result = validator().validate(good_event(amount=999999.99))
        self.assertIn("anomaly", result.rules_failed)

    def test_negative_amount_fails_anomaly(self):
        result = validator().validate(good_event(amount=-5.0))
        self.assertIn("anomaly", result.rules_failed)

    def test_duplicate_event_id_fails(self):
        v = validator()
        self.assertTrue(v.validate(good_event()).is_valid)
        result = v.validate(good_event())  # same event_id
        self.assertIn("duplicate", result.rules_failed)


class TestGenerator(unittest.TestCase):
    def test_deterministic_and_sized(self):
        a = generate_events(num_events=50, seed=7, now=NOW)
        b = generate_events(num_events=50, seed=7, now=NOW)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 50)

    def test_bad_fraction_produces_some_invalid(self):
        events = generate_events(num_events=200, bad_fraction=0.08, seed=42, now=NOW)
        v = Validator(reference_time=NOW)
        for e in events:
            v.observe(e)
        invalid = [e for e in events if not v.validate(e).is_valid]
        self.assertGreater(len(invalid), 0)


if __name__ == "__main__":
    unittest.main()
