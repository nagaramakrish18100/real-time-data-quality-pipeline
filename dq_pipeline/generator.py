"""Synthetic e-commerce / order event generator.

Produces synthetic data only — no real customer, order, or employer data.
A small, deliberate fraction of events are corrupted in known ways so the
validation engine and quarantine path can be demonstrated end-to-end.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

EVENT_TYPES = ["order_created", "order_paid", "order_shipped", "order_refunded"]
CURRENCIES = ["USD", "USD", "USD", "EUR", "GBP"]


def _base_event(rng: random.Random, index: int, now: datetime) -> dict:
    return {
        "event_id": f"evt-{index:06d}",
        "order_id": f"ord-{rng.randint(100000, 999999)}",
        "customer_id": f"cust-{rng.randint(1000, 9999)}",
        "event_type": rng.choice(EVENT_TYPES),
        "amount": round(rng.uniform(9.99, 499.99), 2),
        "currency": rng.choice(CURRENCIES),
        "timestamp": (now - timedelta(seconds=rng.randint(0, 1800))).isoformat(),
        "product_id": f"prod-{rng.randint(100, 999)}",
        "quantity": rng.randint(1, 5),
    }


def _corrupt(event: dict, kind: str, now: datetime) -> dict:
    event = dict(event)
    if kind == "missing_field":
        event.pop("customer_id", None)
    elif kind == "wrong_type":
        event["amount"] = "not-a-number"
    elif kind == "empty_field":
        event["customer_id"] = ""
    elif kind == "null_field":
        event["amount"] = None
    elif kind == "stale":
        event["timestamp"] = (now - timedelta(days=3)).isoformat()
    elif kind == "amount_outlier":
        event["amount"] = 999999.99
    elif kind == "duplicate":
        event["event_id"] = "evt-000000"  # duplicates the first event's id
    return event


CORRUPTION_KINDS = [
    "missing_field", "wrong_type", "empty_field", "null_field",
    "stale", "amount_outlier", "duplicate",
]


def generate_events(num_events: int = 200, bad_fraction: float = 0.08,
                    seed: int = 42, now: datetime | None = None) -> list[dict]:
    """Return a deterministic list of synthetic events.

    Approximately ``bad_fraction`` of events are deliberately corrupted,
    cycling through CORRUPTION_KINDS so every failure mode is represented.
    """
    if num_events <= 0:
        raise ValueError("num_events must be positive")
    if not 0.0 <= bad_fraction <= 1.0:
        raise ValueError("bad_fraction must be between 0 and 1")
    rng = random.Random(seed)
    now = now or datetime.now(timezone.utc)
    num_bad = int(round(num_events * bad_fraction))
    # Spread bad events evenly through the batch (never index 0, which the
    # 'duplicate' corruption targets).
    bad_indices = set()
    if num_bad:
        step = max(1, num_events // max(1, num_bad))
        candidate = step
        while len(bad_indices) < num_bad and candidate < num_events:
            bad_indices.add(candidate)
            candidate += step
        candidate = 1
        while len(bad_indices) < num_bad and candidate < num_events:
            bad_indices.add(candidate)
            candidate += 1

    events = []
    bad_counter = 0
    for i in range(num_events):
        event = _base_event(rng, i, now)
        if i in bad_indices:
            kind = CORRUPTION_KINDS[bad_counter % len(CORRUPTION_KINDS)]
            bad_counter += 1
            event = _corrupt(event, kind, now)
        events.append(event)
    return events
