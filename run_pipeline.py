#!/usr/bin/env python3
"""Single entry point.

Usage:
    python3 run_pipeline.py [--events N] [--bad-fraction F] [--seed S]

Generates a synthetic batch (with a deliberate small % of bad events),
validates it, writes output/clean_events.jsonl, output/quarantine.jsonl
and output/metrics.json, and prints the metrics summary.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from dq_pipeline.pipeline import format_summary, run_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=200)
    parser.add_argument("--bad-fraction", type=float, default=0.08)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default=str(Path(__file__).parent / "output"))
    args = parser.parse_args()

    metrics = run_pipeline(output_dir=args.output, num_events=args.events,
                           bad_fraction=args.bad_fraction, seed=args.seed)
    print(format_summary(metrics))
    print(f"Outputs written to: {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
