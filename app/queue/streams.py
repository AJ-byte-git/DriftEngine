"""
app/queue/streams.py
────────────────────
Single definition of the Redis Streams naming used by the ingestion queue.

Written in Phase 2 (B2) because the backpressure guard (``app.gateway.backpressure``)
must read the very streams that the Phase 3 workers (B3) consume.

.. important::
   **B3 must use exactly these names** — import ``STREAM_PREFIX``,
   ``CONSUMER_GROUP`` and ``worker_stream_names()`` / ``worker_stream_name()``
   from this module and never re-spell them.  If the producer, the workers and
   the backpressure guard disagree on a name, the guard silently reads depth 0.

Layout (plan.md Amendment A3): one stream per worker,

    ingestion_jobs:worker-0 … ingestion_jobs:worker-{worker_count-1}

and one consumer group, ``drift-workers``, created on each stream (each stream
has exactly one consumer: its worker).  The stream is chosen at enqueue time by
a consistent hash of ``target_table`` (B3).
"""

from __future__ import annotations

from app.config import settings

# Every worker stream is ``{STREAM_PREFIX}:worker-{i}``.
STREAM_PREFIX = "ingestion_jobs"

# The consumer group created on every worker stream.
CONSUMER_GROUP = "drift-workers"


def worker_stream_name(worker_index: int) -> str:
    """``ingestion_jobs:worker-{worker_index}``."""
    return f"{STREAM_PREFIX}:worker-{worker_index}"


def worker_stream_names() -> list[str]:
    """Names of all worker streams: ``worker-0`` … ``worker-{settings.worker_count-1}``."""
    return [worker_stream_name(i) for i in range(settings.worker_count)]
