"""Kafka-style consumer abstraction.

The pipeline depends only on the ``Consumer`` interface, so the local
implementations below can be swapped for a real broker consumer without
touching the validation engine.

How a real Kafka consumer would slot in
-----------------------------------------
Implement ``Consumer`` with e.g. ``kafka-python`` or ``confluent-kafka``::

    class KafkaConsumer(Consumer):
        def __init__(self, bootstrap_servers, topic, group_id):
            from kafka import KafkaConsumer as _KC  # not a dependency here
            self._consumer = _KC(
                topic,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                auto_offset_reset="earliest",
            )

        def __iter__(self):
            for message in self._consumer:
                yield message.value

That class is intentionally *not* shipped as runnable code: this demo is
standard-library only and must run with no broker. The two implementations
below cover local runs and tests.
"""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from collections import deque
from pathlib import Path
from typing import Iterable, Iterator


class Consumer(ABC):
    """A stream of event dicts. One pass = one iteration."""

    @abstractmethod
    def __iter__(self) -> Iterator[dict]:
        raise NotImplementedError


class LocalQueueConsumer(Consumer):
    """In-memory queue consumer — the no-broker stand-in for Kafka."""

    def __init__(self, events: Iterable[dict] | None = None):
        self._queue: deque[dict] = deque(events or [])

    def publish(self, event: dict) -> None:
        self._queue.append(event)

    def __iter__(self) -> Iterator[dict]:
        while self._queue:
            yield self._queue.popleft()

    def __len__(self) -> int:
        return len(self._queue)


class JsonlFileConsumer(Consumer):
    """Reads events one per line (JSONL) from a file on disk."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def __iter__(self) -> Iterator[dict]:
        with self.path.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    yield json.loads(line)
