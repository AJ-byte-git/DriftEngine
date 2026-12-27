"""
tests/test_review.py
────────────────────
Session H4: PATCH /dashboard/migration/{id}/review never claims that a change ran when it
did not, and /dashboard/review/pending says which items can be approved.

A PENDING_REVIEW row with column_name set was never executed; one without (older
versions) was.

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.
"""

from __future__ import annotations

import asyncio

import pytest

from tests.test_connectivity_guard import live_primary  # noqa: F401 — fixture
from tests.test_ingest_hardening import _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    client,
    fake_embeddings,
    table,
    workers,
)

NOT_RUN = "Approving is not available yet: this change has not been run."


async def _row(table: str, column: str | None, status: str = "PENDING_REVIEW") -> int:
    rows = await _query(
        "INSERT INTO schema_migration_log (table_name, column_name, ddl_statement, "
        "drift_type, status) VALUES (%s, %s, 'x', 'LLM_GENERATED', %s) RETURNING id",
        table, column, status)
    return rows[0][0]


async def _state(migration_id: int) -> tuple:
    rows = await _query(
        "SELECT status, reviewed_by FROM schema_migration_log WHERE id = %s", migration_id)
    return rows[0]


async def _review(client, migration_id: int, action: str, name: str = "sam"):
    return await client.patch(f"/dashboard/migration/{migration_id}/review",
                              json={"action": action, "reviewer_name": name})


async def test_an_unexecuted_proposal_cannot_be_approved(table, client):
    row = await _row(table, "amount")
    r = await _review(client, row, "approve")
    assert (r.status_code, r.json()) == (409, {"detail": NOT_RUN})
    assert await _state(row) == ("PENDING_REVIEW", None)


async def test_an_old_executed_row_can_still_be_approved(table, client):
    row = await _row(table, None)
    r = await _review(client, row, "approve", "  sam  ")
    assert r.status_code == 200, r.text
    assert r.json() == {"id": row, "status": "APPLIED", "reviewed_by": "sam"}
    assert await _state(row) == ("APPLIED", "sam")


@pytest.mark.parametrize("column", ["amount", None])
async def test_both_kinds_can_be_rejected(table, client, column):
    row = await _row(table, column)
    r = await _review(client, row, "reject")
    assert r.status_code == 200, r.text
    assert await _state(row) == ("ROLLED_BACK", "sam")


@pytest.mark.parametrize("action", ["approve", "reject"])
@pytest.mark.parametrize("status", ["APPLIED", "ROLLED_BACK"])
@pytest.mark.parametrize("column", ["amount", None])
async def test_only_a_pending_row_can_be_reviewed(table, client, action, status, column):
    row = await _row(table, column, status)
    r = await _review(client, row, action)
    assert r.status_code == 409
    assert r.json()["detail"] == (
        f"Migration {row} is not waiting for review (status {status}).")
    assert await _state(row) == (status, None)


async def test_of_two_reviews_only_one_wins(table, client):
    row = await _row(table, None)
    first, second = await asyncio.gather(
        _review(client, row, "approve", "a"), _review(client, row, "reject", "b"))
    assert sorted([first.status_code, second.status_code]) == [200, 409]
    winner = first if first.status_code == 200 else second
    assert await _state(row) == (winner.json()["status"], winner.json()["reviewed_by"])


async def test_an_unknown_migration_is_404(table, client):
    assert (await _review(client, 2**62, "approve")).status_code == 404


async def test_pending_items_say_whether_they_can_be_approved(table, client):
    proposal, executed = await _row(table, "amount"), await _row(table, None)
    r = await client.get("/dashboard/review/pending")
    items = {m["id"]: m["approvable"] for m in r.json()["pending_migrations"]
             if m["table_name"] == table}
    assert items == {proposal: False, executed: True}
