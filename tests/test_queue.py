"""
tests/test_queue.py
────────────────────
Tests for app/queue/fcfs.py — FCFS per-table concurrency queue.

Coverage targets (docs/architecture/guide.md § Testing Expectations):
  ✓ Two concurrent coroutines on the same table serialize
    (second waits until first releases)
  ✓ Different tables do not block each other
    (concurrent coroutines on different tables run in parallel)
  ✓ Second request re-runs inspector after lock release
    (i.e. the graph can detect NO_DRIFT on the second pass)
  ✓ Lock is not held outside the context manager block
  ✓ reset_locks() clears the lock registry (test isolation helper)
  ✓ is_locked() reflects current lock state
  ✓ get_active_tables() lists registered tables

All tests are pure asyncio — no DB connection required.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from app.queue.fcfs import (
    get_active_tables,
    is_locked,
    reset_locks,
    table_lock,
)


# ── Auto-reset locks between tests ───────────────────────────────────────────

@pytest.fixture(autouse=True)
def _reset():
    """Clear all table locks before every test for isolation."""
    reset_locks()
    yield
    reset_locks()


# ═══════════════════════════════════════════════════════════════════════════════
# Basic lock behaviour
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestBasicLockBehaviour:

    async def test_lock_acquired_and_released(self):
        """Lock is held inside the block and released after exit."""
        async with table_lock("orders"):
            assert is_locked("orders") is True
        assert is_locked("orders") is False

    async def test_lock_not_held_before_entering(self):
        assert is_locked("orders") is False
        async with table_lock("orders"):
            pass

    async def test_separate_tables_have_independent_locks(self):
        async with table_lock("orders"):
            assert is_locked("orders") is True
            assert is_locked("products") is False

    async def test_get_active_tables_registers_on_first_use(self):
        assert "orders" not in get_active_tables()
        async with table_lock("orders"):
            assert "orders" in get_active_tables()

    async def test_lock_released_on_exception(self):
        """Lock must be released even if the body raises."""
        try:
            async with table_lock("orders"):
                raise ValueError("simulated error")
        except ValueError:
            pass
        assert is_locked("orders") is False

    async def test_same_table_different_calls_reuse_lock(self):
        """Two sequential acquisitions of the same table lock both succeed."""
        async with table_lock("orders"):
            pass
        async with table_lock("orders"):
            pass
        assert is_locked("orders") is False


# ═══════════════════════════════════════════════════════════════════════════════
# Serialization — same table
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestSameTableSerializes:

    async def test_two_concurrent_coroutines_serialize(self):
        """Second coroutine on the same table must wait until the first exits."""
        execution_order: list[str] = []

        async def first():
            async with table_lock("orders"):
                execution_order.append("first:enter")
                await asyncio.sleep(0.05)   # hold the lock briefly
                execution_order.append("first:exit")

        async def second():
            # Small delay to ensure 'first' acquires the lock before 'second' tries.
            await asyncio.sleep(0.01)
            async with table_lock("orders"):
                execution_order.append("second:enter")

        await asyncio.gather(first(), second())

        # second must only enter AFTER first has exited
        assert execution_order.index("first:exit") < execution_order.index("second:enter")

    async def test_second_waits_while_first_holds_lock(self):
        """is_locked() returns True while the first coroutine holds the lock."""
        lock_seen_held = False

        async def first():
            async with table_lock("orders"):
                await asyncio.sleep(0.05)

        async def observer():
            await asyncio.sleep(0.02)  # check mid-way through first's hold
            nonlocal lock_seen_held
            lock_seen_held = is_locked("orders")

        await asyncio.gather(first(), observer())
        assert lock_seen_held is True

    async def test_serial_total_time_exceeds_sum_of_individual(self):
        """Serialized execution takes at least as long as the sum of each task."""
        sleep_time = 0.04
        start = asyncio.get_event_loop().time()

        async def task():
            async with table_lock("orders"):
                await asyncio.sleep(sleep_time)

        await asyncio.gather(task(), task())

        elapsed = asyncio.get_event_loop().time() - start
        # Two serialised tasks of sleep_time each → elapsed >= 2 * sleep_time
        assert elapsed >= 2 * sleep_time * 0.9  # 10% tolerance for scheduler jitter

    async def test_three_concurrent_coroutines_all_run(self):
        """All three coroutines complete even though they share the same table lock."""
        results: list[int] = []

        async def task(n: int):
            async with table_lock("orders"):
                await asyncio.sleep(0.01)
                results.append(n)

        await asyncio.gather(task(1), task(2), task(3))
        assert sorted(results) == [1, 2, 3]

    async def test_order_is_fcfs(self):
        """Tasks acquire the lock in the order they were scheduled (FCFS)."""
        order: list[int] = []
        ready = asyncio.Event()

        async def task(n: int, delay: float):
            await asyncio.sleep(delay)
            async with table_lock("orders"):
                order.append(n)
                await asyncio.sleep(0.01)

        # Tasks 1, 2, 3 start at t=0, t=0.005, t=0.010 respectively.
        # asyncio.Lock is FIFO for waiting coroutines so order should be preserved.
        await asyncio.gather(
            task(1, 0.000),
            task(2, 0.005),
            task(3, 0.010),
        )
        assert order == [1, 2, 3]


# ═══════════════════════════════════════════════════════════════════════════════
# No blocking — different tables
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestDifferentTablesDoNotBlock:

    async def test_different_tables_run_concurrently(self):
        """Coroutines on different tables acquire locks without blocking each other."""
        execution_order: list[str] = []

        async def task_orders():
            async with table_lock("orders"):
                execution_order.append("orders:enter")
                await asyncio.sleep(0.05)
                execution_order.append("orders:exit")

        async def task_products():
            await asyncio.sleep(0.01)  # slight delay so orders enters first
            async with table_lock("products"):
                execution_order.append("products:enter")
                await asyncio.sleep(0.01)
                execution_order.append("products:exit")

        await asyncio.gather(task_orders(), task_products())

        # products should enter while orders is still holding its lock
        assert execution_order.index("products:enter") < execution_order.index("orders:exit")

    async def test_different_tables_parallel_total_time(self):
        """Two different-table tasks run in parallel → total time ≈ max, not sum."""
        sleep_time = 0.05
        start = asyncio.get_event_loop().time()

        async def task(tbl: str):
            async with table_lock(tbl):
                await asyncio.sleep(sleep_time)

        await asyncio.gather(task("orders"), task("customers"))

        elapsed = asyncio.get_event_loop().time() - start
        # Parallel: elapsed ≈ sleep_time, not 2 * sleep_time
        assert elapsed < sleep_time * 1.8  # well under 2x

    async def test_many_tables_all_independent(self):
        """N tables can all be locked simultaneously with no contention."""
        tables = [f"table_{i}" for i in range(10)]
        results: list[str] = []

        async def task(tbl: str):
            async with table_lock(tbl):
                await asyncio.sleep(0.01)
                results.append(tbl)

        await asyncio.gather(*[task(t) for t in tables])
        assert sorted(results) == sorted(tables)


# ═══════════════════════════════════════════════════════════════════════════════
# Re-inspection after lock acquire
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestReInspectionAfterLockAcquire:

    async def test_second_request_reruns_inspector(self):
        """Simulate: first request adds a column; second request should see NO_DRIFT.

        The inspector is always the first step inside the lock scope.
        This test verifies that the second coroutine executes its own inspector
        pass after acquiring the lock (not before).
        """
        inspector_runs: list[str] = []
        column_added = False

        async def inspector(label: str):
            """Simulated inspector: returns NEW_SCALAR first time, NO_DRIFT second."""
            nonlocal column_added
            inspector_runs.append(label)
            if column_added:
                return "NO_DRIFT"
            return "NEW_SCALAR"

        async def first_request():
            nonlocal column_added
            async with table_lock("orders"):
                drift = await inspector("first")
                assert drift == "NEW_SCALAR"
                # Simulate DDL execution adding the column
                await asyncio.sleep(0.02)
                column_added = True

        async def second_request():
            await asyncio.sleep(0.01)  # ensure first acquires first
            async with table_lock("orders"):
                # Inspector runs AFTER acquiring lock — sees the column already added
                drift = await inspector("second")
                assert drift == "NO_DRIFT"

        await asyncio.gather(first_request(), second_request())

        assert inspector_runs == ["first", "second"]

    async def test_inspector_run_count_equals_request_count(self):
        """Each request runs its own inspector pass — N requests → N inspector calls."""
        inspector_call_count = 0

        async def run_request(delay: float):
            await asyncio.sleep(delay)
            async with table_lock("orders"):
                nonlocal inspector_call_count
                inspector_call_count += 1
                await asyncio.sleep(0.01)

        await asyncio.gather(
            run_request(0.00),
            run_request(0.005),
            run_request(0.010),
        )
        assert inspector_call_count == 3


# ═══════════════════════════════════════════════════════════════════════════════
# Lock registry helpers
# ═══════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
class TestLockRegistryHelpers:

    async def test_reset_locks_clears_registry(self):
        async with table_lock("orders"):
            pass
        assert "orders" in get_active_tables()
        reset_locks()
        assert "orders" not in get_active_tables()

    async def test_is_locked_false_before_any_use(self):
        assert is_locked("never_used_table") is False

    async def test_is_locked_true_while_held(self):
        results: list[bool] = []

        async def check():
            await asyncio.sleep(0.01)
            results.append(is_locked("orders"))

        async def holder():
            async with table_lock("orders"):
                await asyncio.sleep(0.05)

        await asyncio.gather(holder(), check())
        assert True in results  # lock was seen as held

    async def test_get_active_tables_grows_with_usage(self):
        async with table_lock("a"):
            pass
        async with table_lock("b"):
            pass
        active = get_active_tables()
        assert "a" in active
        assert "b" in active

    async def test_reset_locks_allows_fresh_lock_creation(self):
        async with table_lock("orders"):
            pass
        reset_locks()
        # After reset a new lock is created cleanly
        async with table_lock("orders"):
            assert is_locked("orders") is True
        assert is_locked("orders") is False
