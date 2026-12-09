"""Validation engine: schema, completeness, freshness, and anomaly rules."""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timezone

REQUIRED_FIELDS = {
    "event_id": str,
    "order_id": str,
    "customer_id": str,
    "event_type": str,
    "amount": (int, float),
    "currency": str,
    "timestamp": str,
    "product_id": str,
    "quantity": int,
}

AMOUNT_MIN = 0.0
AMOUNT_MAX = 10_000.0
ZSCORE_THRESHOLD = 4.0


@dataclass
class ValidationResult:
    event: dict
    failures: list[str] = field(default_factory=list)        # human-readable reasons
    rules_failed: list[str] = field(default_factory=list)    # rule category names

    @property
    def is_valid(self) -> bool:
        return not self.failures

    def _fail(self, rule: str, reason: str) -> None:
        self.failures.append(reason)
        if rule not in self.rules_failed:
            self.rules_failed.append(rule)


def _parse_ts(value) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


class Validator:
    """Stateful across a batch: tracks seen event IDs and amount statistics."""

    def __init__(self, freshness_window_seconds: int = 3600,
                 reference_time: datetime | None = None):
        self.freshness_window_seconds = freshness_window_seconds
        self.reference_time = reference_time  # defaults to max ts seen / now
        self._seen_ids: set[str] = set()
        self._amounts: list[float] = []

    # -- batch statistics for the z-score anomaly check -------------------
    def observe(self, event: dict) -> None:
        amount = event.get("amount")
        if isinstance(amount, (int, float)) and not isinstance(amount, bool):
            self._amounts.append(float(amount))

    def _zscore(self, amount: float) -> float:
        if len(self._amounts) < 2:
            return 0.0
        mean = sum(self._amounts) / len(self._amounts)
        var = sum((a - mean) ** 2 for a in self._amounts) / len(self._amounts)
        std = math.sqrt(var)
        return 0.0 if std == 0 else (amount - mean) / std

    # -- main entry point ---------------------------------------------------
    def validate(self, event: dict) -> ValidationResult:
        result = ValidationResult(event=event)

        # 1. Schema: required fields present, correct types.
        for fname, ftype in REQUIRED_FIELDS.items():
            if fname not in event:
                result._fail("schema", f"schema: missing required field '{fname}'")
            elif isinstance(event[fname], bool) or not isinstance(event[fname], ftype):
                result._fail(
                    "schema",
                    f"schema: field '{fname}' has wrong type "
                    f"{type(event[fname]).__name__}",
                )

        # 2. Completeness: present fields must not be null / empty.
        for fname in REQUIRED_FIELDS:
            if fname in event:
                value = event[fname]
                if value is None:
                    result._fail("completeness", f"completeness: field '{fname}' is null")
                elif isinstance(value, str) and value.strip() == "":
                    result._fail("completeness", f"completeness: field '{fname}' is empty")

        # 3. Freshness: timestamp parseable and within the window.
        raw_ts = event.get("timestamp")
        parsed = _parse_ts(raw_ts)
        if raw_ts is not None and parsed is None:
            result._fail("freshness", "freshness: timestamp is not valid ISO-8601")
        elif parsed is not None:
            ref = self.reference_time or datetime.now(timezone.utc)
            age = (ref - parsed).total_seconds()
            if age > self.freshness_window_seconds:
                result._fail(
                    "freshness",
                    f"freshness: event is {int(age)}s old, window is "
                    f"{self.freshness_window_seconds}s",
                )
            elif age < -300:  # more than 5 minutes in the future
                result._fail("freshness", "freshness: timestamp is in the future")

        # 4a. Anomaly: amount range and z-score.
        amount = event.get("amount")
        if isinstance(amount, (int, float)) and not isinstance(amount, bool):
            if not (AMOUNT_MIN <= float(amount) <= AMOUNT_MAX):
                result._fail(
                    "anomaly",
                    f"anomaly: amount {amount} outside range "
                    f"[{AMOUNT_MIN}, {AMOUNT_MAX}]",
                )
            z = self._zscore(float(amount))
            if abs(z) > ZSCORE_THRESHOLD:
                result._fail("anomaly", f"anomaly: amount {amount} z-score {z:.2f}")

        # 4b. Anomaly: duplicate event IDs.
        event_id = event.get("event_id")
        if isinstance(event_id, str) and event_id:
            if event_id in self._seen_ids:
                result._fail("duplicate", f"duplicate: event_id '{event_id}' already seen")
            else:
                self._seen_ids.add(event_id)

        return result
