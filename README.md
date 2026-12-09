# Real-Time Data Quality Pipeline

A portfolio implementation of a real-time data quality pipeline of the kind
built professionally — a small, runnable, standard-library-only Python project
that generates synthetic e-commerce/order events, consumes them through a
Kafka-style consumer abstraction (no broker required), validates every event
against schema, completeness, freshness, and anomaly rules, and routes
failures to a quarantine file with per-event reasons alongside a metrics
report.

> **Truthfulness note:** This is a self-contained portfolio/demo project built
> on synthetic data. It is not an employer's production system, and it contains
> no real customer or company data. Any figures in this README are properties
> of this demo's synthetic run (see the example output below), not production
> or career metrics.

## Architecture

```
                ┌──────────────────┐
                │  Event generator │  synthetic order events (JSON),
                │   (generator.py) │  incl. a deliberate % of bad events
                └────────┬─────────┘
                         ▼
                ┌──────────────────┐
                │ Consumer interface│  Kafka-style abstraction;
                │   (consumer.py)  │  LocalQueueConsumer / JsonlFileConsumer
                └────────┬─────────┘    run locally — a real Kafka consumer
                         ▼              implements the same interface
                ┌──────────────────┐
                │ Validation engine │  schema · completeness ·
                │  (validation.py) │  freshness · anomaly / duplicate
                └────┬────────┬────┘
                     ▼        ▼
            clean_events   quarantine.jsonl        metrics.json +
            .jsonl         (event + failure        printed summary
                            reasons per event)
```

`dq_pipeline/pipeline.py` orchestrates a micro-batch run: it materialises the
stream, computes batch amount statistics (for the z-score check), validates
each event, and writes all outputs.

## Validation rules

| Rule | Category key | What it checks |
|---|---|---|
| Schema | `schema` | All required fields (`event_id`, `order_id`, `customer_id`, `event_type`, `amount`, `currency`, `timestamp`, `product_id`, `quantity`) are present and have the expected types |
| Completeness | `completeness` | Present fields are not null and strings are not empty/blank |
| Freshness | `freshness` | Timestamp is valid ISO-8601, no more than 1 hour old relative to the batch reference time, and not in the future |
| Anomaly — amount | `anomaly` | `amount` is within [0, 10000] and its batch z-score is within ±4.0 |
| Anomaly — duplicates | `duplicate` | `event_id` has not already been seen in the batch |

An event can fail multiple rules; every failure reason is recorded on its
quarantine record.

## Tech stack

- Python 3.10+ — **standard library only** (no dependencies, no broker, no network)
- `unittest` for tests (also runnable under pytest)
- JSON / JSONL for event and output formats

## How to run

```bash
python3 run_pipeline.py                      # 200 events, 8% deliberately bad, seed 42
python3 run_pipeline.py --events 500 --bad-fraction 0.05 --seed 7
python3 -m unittest discover -s tests -v     # run the test suite
```

Outputs are written to `output/` (git-ignored):

- `output/clean_events.jsonl` — events that passed every rule
- `output/quarantine.jsonl` — failed events, each with `failures` (reasons) and `rules_failed`
- `output/metrics.json` — totals, pass rate, and per-rule failure counts

## Example metrics output

From the default run of this demo (`python3 run_pipeline.py`, 200 synthetic
events, seed 42):

```
=== Data Quality Pipeline — Metrics Summary ===
Total events:        200
Clean events:        184
Quarantined events:  16
Pass rate:           92.00%
Per-rule failure counts:
  - anomaly: 2
  - completeness: 4
  - duplicate: 2
  - freshness: 2
  - schema: 8
```

These numbers describe only this synthetic demo run; per-rule counts can sum
to more than the quarantined total because one event can fail several rules.

## Using a real Kafka broker

The pipeline depends only on the `Consumer` interface in
`dq_pipeline/consumer.py`. To consume from Kafka, implement that interface
with `kafka-python` or `confluent-kafka` (deserialise each message value to a
dict and yield it) and pass that consumer's events in place of
`LocalQueueConsumer` — the validation engine and outputs are unchanged. A
sketch is included in the `consumer.py` module docstring.

## Project structure

```
real-time-data-quality-pipeline/
├── run_pipeline.py            # single entry point (CLI)
├── dq_pipeline/
│   ├── __init__.py
│   ├── generator.py           # synthetic event generator + deliberate corruptions
│   ├── consumer.py            # Consumer interface, LocalQueueConsumer, JsonlFileConsumer
│   ├── validation.py          # validation engine (schema/completeness/freshness/anomaly)
│   └── pipeline.py            # orchestration, outputs, metrics + summary formatting
├── tests/
│   ├── test_validation.py     # one test class per rule type + generator tests
│   └── test_pipeline.py       # consumer tests + end-to-end quarantine path
├── requirements.txt           # stdlib only — nothing to install
├── .gitignore
└── README.md
```
