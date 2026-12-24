"""
app/queue/streams.py
────────────────────
Single definition of the Redis Streams naming used by the ingestion queue.

Shared by the producer (``app.queue.jobs``), the workers (``app.workers``) and the
backpressure guard (``app.gateway.backpressure``).

.. important::
   Import the names from this module and never re-spell them.  If the producer,
   the workers and the backpressure guard disagree on a name, the guard silently
   reads depth 0.

Layout (plan.md Amendment A3): one stream per worker,

    ingestion_jobs:worker-0 … ingestion_jobs:worker-{worker_count-1}

and one consumer group, ``drift-workers``, created on each stream (each stream
has exactly one consumer: its worker).  The stream is chosen at enqueue time by
``assign_worker(target_table)``, so every job of one table goes to one worker.

Next to each stream:

    ingestion_jobs:worker-{i}:delayed   ZSET of re-queued jobs, score = due time
    ingestion_jobs:worker-{i}:lease     owner token of the process consuming the stream

``WORKER_COUNT`` must be the same for the app and the worker process.  Changing it
re-maps tables to workers, so drain the queue first (``GET /queue/depth``):
otherwise jobs of one table can sit on two streams.
"""

from __future__ import annotations

import hashlib

from app.config import settings

# Every worker stream is ``{STREAM_PREFIX}:worker-{i}``.
STREAM_PREFIX = "ingestion_jobs"

# The consumer group created on every worker stream.
CONSUMER_GROUP = "drift-workers"


def worker_name(worker_index: int) -> str:
    """``worker-{worker_index}`` — also the consumer name and ``ingestion_jobs.worker_id``."""
    return f"worker-{worker_index}"


def worker_stream_name(worker_index: int) -> str:
    """``ingestion_jobs:worker-{worker_index}``."""
    return f"{STREAM_PREFIX}:{worker_name(worker_index)}"


def delayed_set_name(worker_index: int) -> str:
    """ZSET of jobs waiting out their re-queue delay for this worker."""
    return f"{worker_stream_name(worker_index)}:delayed"


def lease_name(worker_index: int) -> str:
    """Key held by the one process allowed to consume this worker's stream."""
    return f"{worker_stream_name(worker_index)}:lease"


def assign_worker(target_table: str, worker_count: int | None = None) -> int:
    """Worker index owning *target_table*: a stable hash, identical in every process."""
    count = settings.worker_count if worker_count is None else worker_count
    return int(hashlib.md5(target_table.encode()).hexdigest(), 16) % count


def worker_stream_names() -> list[str]:
    """Names of all worker streams: ``worker-0`` … ``worker-{settings.worker_count-1}``."""
    return [worker_stream_name(i) for i in range(settings.worker_count)]
