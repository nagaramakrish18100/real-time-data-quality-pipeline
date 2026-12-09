"""Pipeline orchestration: generate -> consume -> validate -> write outputs."""
from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from .consumer import LocalQueueConsumer
from .generator import generate_events
from .validation import Validator


def run_pipeline(output_dir: str | Path = "output", num_events: int = 200,
                 bad_fraction: float = 0.08, seed: int = 42) -> dict:
    """Run the full pipeline and return the metrics dict.

    Writes ``clean_events.jsonl``, ``quarantine.jsonl`` and ``metrics.json``
    under ``output_dir``.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.now(timezone.utc)
    events = generate_events(num_events=num_events, bad_fraction=bad_fraction,
                             seed=seed, now=now)
    consumer = LocalQueueConsumer(events)

    # Materialise the stream so amount statistics (for z-scores) cover the
    # whole batch before validation, mirroring a micro-batch consumer.
    batch = list(consumer)
    validator = Validator(reference_time=now)
    for event in batch:
        validator.observe(event)

    clean, quarantined = [], []
    rule_counts: Counter = Counter()
    for event in batch:
        result = validator.validate(event)
        if result.is_valid:
            clean.append(event)
        else:
            rule_counts.update(result.rules_failed)
            quarantined.append({"event": event, "failures": result.failures,
                                "rules_failed": result.rules_failed})

    total = len(batch)
    metrics = {
        "total_events": total,
        "clean_events": len(clean),
        "quarantined_events": len(quarantined),
        "pass_rate": round(len(clean) / total, 4) if total else 0.0,
        "per_rule_failure_counts": dict(sorted(rule_counts.items())),
        "generated_at": now.isoformat(),
        "note": "Synthetic demo run only; figures describe this run, not any production system.",
    }

    with (output_dir / "clean_events.jsonl").open("w", encoding="utf-8") as fh:
        for event in clean:
            fh.write(json.dumps(event) + "\n")
    with (output_dir / "quarantine.jsonl").open("w", encoding="utf-8") as fh:
        for item in quarantined:
            fh.write(json.dumps(item) + "\n")
    with (output_dir / "metrics.json").open("w", encoding="utf-8") as fh:
        json.dump(metrics, fh, indent=2)

    return metrics


def format_summary(metrics: dict) -> str:
    lines = [
        "=== Data Quality Pipeline — Metrics Summary ===",
        f"Total events:        {metrics['total_events']}",
        f"Clean events:        {metrics['clean_events']}",
        f"Quarantined events:  {metrics['quarantined_events']}",
        f"Pass rate:           {metrics['pass_rate']:.2%}",
        "Per-rule failure counts:",
    ]
    if metrics["per_rule_failure_counts"]:
        for rule, count in metrics["per_rule_failure_counts"].items():
            lines.append(f"  - {rule}: {count}")
    else:
        lines.append("  (none)")
    return "\n".join(lines)
