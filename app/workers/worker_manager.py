"""
app/workers/worker_manager.py
─────────────────────────────
Entry point of the ``worker`` process:

    python -m app.workers.worker_manager

Runs ``settings.worker_count`` GraphWorkers as asyncio tasks, one per stream, and
restarts any that dies.  A worker reclaims its own abandoned entries (same stream
only), so recovery always happens after the restart, by the restarted worker.

SIGTERM / SIGINT: workers stop taking jobs and finish the current one, for at most
``worker_shutdown_grace_s``.  A job cut off after that stays pending and is
reclaimed by the next process.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import time
import uuid
from pathlib import Path

from app.cache import close_redis, get_redis
from app.config import settings
from app.db.connection import close_pool, get_connection, init_pool
from app.db.metadata_tables import bootstrap_metadata_tables
from app.observability import metrics, tracing
from app.queue.streams import STREAM_PREFIX, worker_name, worker_stream_names
from app.workers.graph_worker import GraphWorker

logger = logging.getLogger(__name__)

_CHECK_INTERVAL_S = 5.0
_MAX_BACKOFF_S = 30.0
_HEALTHY_AFTER_S = 60.0


class WorkerManager:
    """Supervises one GraphWorker per stream."""

    def __init__(self) -> None:
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self.workers: dict[int, GraphWorker] = {}
        self.tasks: dict[int, asyncio.Task] = {}
        self._started: dict[int, float] = {}
        self._failures: dict[int, int] = {}
        self._restart_at: dict[int, float] = {}
        self._stop = asyncio.Event()

    def request_stop(self) -> None:
        self._stop.set()

    async def supervise(self) -> None:
        """Run the workers until ``request_stop``, then shut them down."""
        for index in range(settings.worker_count):
            self._spawn(index)
        logger.info("worker manager: %d workers running (owner %s)",
                    settings.worker_count, self.owner)
        stop_wait = asyncio.create_task(self._stop.wait())
        try:
            while not self._stop.is_set():
                self._check()
                timeout = _CHECK_INTERVAL_S
                if self._restart_at:
                    soonest = min(self._restart_at.values()) - time.monotonic()
                    timeout = max(0.0, min(timeout, soonest))
                await asyncio.wait({stop_wait, *self.tasks.values()}, timeout=timeout,
                                   return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop_wait.cancel()
            await self._shutdown()

    def _spawn(self, index: int) -> None:
        worker = GraphWorker(index, self.owner)
        self.workers[index] = worker
        self.tasks[index] = asyncio.create_task(worker.run(), name=worker.name)
        self._started[index] = time.monotonic()

    def _check(self) -> None:
        """Schedule restarts of dead workers, start the ones that are due."""
        now = time.monotonic()
        for index, task in list(self.tasks.items()):
            if not task.done():
                if now - self._started[index] > _HEALTHY_AFTER_S:
                    self._failures.pop(index, None)
                continue
            del self.tasks[index]
            failures = self._failures[index] = self._failures.get(index, 0) + 1
            delay = min(2.0 ** (failures - 1), _MAX_BACKOFF_S)
            self._restart_at[index] = now + delay
            error = None if task.cancelled() else task.exception()
            logger.error("%s died; restarting in %gs", worker_name(index), delay, exc_info=error)
        for index, due in list(self._restart_at.items()):
            if due <= now:
                del self._restart_at[index]
                self._spawn(index)
        if len(self.tasks) == settings.worker_count:
            self._touch_alive_file()

    def _touch_alive_file(self) -> None:
        if settings.worker_alive_file:
            try:
                Path(settings.worker_alive_file).touch()
            except OSError as exc:
                logger.warning("cannot touch %s: %s", settings.worker_alive_file, exc)

    async def _shutdown(self) -> None:
        logger.info("worker manager: stopping, up to %gs for running jobs",
                    settings.worker_shutdown_grace_s)
        for worker in self.workers.values():
            worker.stop()
        tasks = list(self.tasks.values())
        if tasks:
            _, running = await asyncio.wait(tasks, timeout=settings.worker_shutdown_grace_s)
            for task in running:
                logger.warning("%s: job still running; abandoned (will be reclaimed)", task.get_name())
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        self.tasks.clear()


async def _bootstrap(stop: asyncio.Event) -> bool:
    """Create the metadata tables, waiting for the database if necessary."""
    delay = 1.0
    while not stop.is_set():
        try:
            async with get_connection() as conn:
                await bootstrap_metadata_tables(conn)
            return True
        except Exception as exc:  # noqa: BLE001 — jobs wait in their streams meanwhile
            logger.warning("worker manager: database not ready (%s: %s); retrying in %gs",
                           type(exc).__name__, exc, delay)
        try:
            await asyncio.wait_for(stop.wait(), delay)
        except asyncio.TimeoutError:
            delay = min(delay * 2, _MAX_BACKOFF_S)
    return False


async def warn_about_stranded_streams() -> None:
    """After WORKER_COUNT was lowered, some streams have no worker any more."""
    known = set(worker_stream_names())
    try:
        async for key in get_redis().scan_iter(match=f"{STREAM_PREFIX}:worker-*", _type="stream"):
            if key not in known and (left := await get_redis().xlen(key)):
                logger.error("%d job(s) in %s, which no worker reads: WORKER_COUNT was lowered "
                             "before the queue was drained", left, key)
    except Exception as exc:  # noqa: BLE001 — a diagnostic only
        logger.warning("worker manager: could not check for stranded streams (%s)", exc)


async def main() -> None:
    manager = WorkerManager()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, manager.request_stop)
    tracing.setup("driftengine-worker")
    metrics.set_worker_count(settings.worker_count)
    metrics_server = metrics.start_worker_server(
        settings.worker_metrics_port, settings.worker_metrics_host)
    await init_pool()
    try:
        if await _bootstrap(manager._stop):
            await warn_about_stranded_streams()
            await manager.supervise()
    finally:
        await close_redis()
        await close_pool()
        await metrics.stop_worker_server(metrics_server)
        await asyncio.to_thread(tracing.shutdown)
        logger.info("worker manager: stopped")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
    )
    asyncio.run(main())
