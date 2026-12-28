"""
tests/test_type_conflicts.py
────────────────────────────
Session H3: the LLM's proposal for a TYPE_CONFLICT is recorded for review and never
executed; the payload is dead-lettered; a second conflict on the column does not ask the
LLM again.  What counts as a conflict: test_column_fit.py.

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.  LLM stubbed.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock

import psycopg
import pytest

from app.agent import llm_agent
from app.agent.prompts import PROMPT_TYPE_CONFLICT
from app.agent.rule_engine import DDLProposal
from app.cache import get_redis
from app.execution.ddl_runner import DDLExecutionError, run_ddl
from app.graph.nodes import ddl_node as ddl_node_mod
from app.graph.nodes import execution_node as execution_node_mod

from tests.test_connectivity_guard import _PLAIN_DSN, live_primary  # noqa: F401 — fixture
from tests.test_exact_values import _send, _types, no_heal  # noqa: F401 — fixture
from tests.test_ingest_hardening import _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    client,
    fake_embeddings,
    table,
    workers,
)


async def _log(table: str) -> list[tuple]:
    return await _query(
        "SELECT column_name, status, ddl_statement, llm_generated, reviewed_by "
        "FROM schema_migration_log WHERE table_name = %s ORDER BY id", table)


async def _dlq(table: str) -> list[tuple]:
    return await _query(
        "SELECT failure_reason, retry_count, raw_payload, last_attempted_sql, resolved "
        "FROM dlq_ingestion_failures WHERE target_table = %s ORDER BY id", table)


@pytest.fixture
def llm(monkeypatch) -> AsyncMock:
    """Conflict DDL: the conflicting column becomes TEXT."""
    async def propose(table_name, item, schema_columns, rag_examples):
        return f"ALTER TABLE {table_name} ALTER COLUMN {item.column_name} TYPE TEXT"
    mock = AsyncMock(side_effect=propose)
    monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", mock)
    return mock


@pytest.fixture
async def orders(table):
    await _query(f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
                 "ingested_at TIMESTAMPTZ DEFAULT now(), amount numeric(18,4), "
                 "amount_usd bigint, note text)")
    return table


ORDERS = {"amount": "numeric(18,4)", "amount_usd": "bigint", "note": "text"}


class TestConflict:

    async def test_the_proposal_waits_and_the_payload_is_dead_lettered(
        self, orders, client, no_heal, monkeypatch,
    ):
        ddl = f"ALTER TABLE {orders} ALTER COLUMN amount TYPE TEXT"
        monkeypatch.setattr(
            ddl_node_mod, "generate_conflict_ddl", AsyncMock(return_value=ddl))
        payload = {"amount": "pending", "note": "x"}
        body = await _send(client, orders, payload)

        assert body["terminal_status"] == "DLQ"
        assert body["terminal_reason"] == (
            "TYPE_CONFLICT: amount is numeric, got TEXT. The proposed change is waiting for "
            "review; nothing was executed.")
        assert body["trace_validation"]["passed"] is True
        assert body["trace_execution"] is None
        assert body["trace_healing"] is None
        assert await _types(orders) == ORDERS
        assert await _query(f"SELECT count(*) FROM {orders}") == [(0,)]
        assert await _log(orders) == [("amount", "PENDING_REVIEW", ddl, True, None)]
        assert await _dlq(orders) == [("TYPE_CONFLICT", 0, payload, None, False)]
        no_heal.assert_not_awaited()

    async def test_nothing_else_in_the_payload_is_executed_either(
        self, orders, client, no_heal, llm, monkeypatch,
    ):
        nested = AsyncMock(side_effect=AssertionError("pointless LLM call"))
        monkeypatch.setattr(ddl_node_mod, "generate_nested_ddl", nested)
        body = await _send(client, orders, {
            "brand_new": 1, "meta": {"a": 1}, "amount": "pending"})
        assert body["terminal_status"] == "DLQ"
        assert await _types(orders) == ORDERS
        assert [r[0] for r in await _log(orders)] == ["amount"]

    async def test_a_proposal_is_never_remembered_as_valid_ddl(
        self, orders, client, no_heal, llm,
    ):
        await _send(client, orders, {"amount": "pending"})
        kinds = await _query(
            "SELECT record_type, content FROM vector_drift_memory "
            "WHERE metadata->>'table' = %s", orders)
        assert sorted(k for k, _ in kinds) == ["DLQ_RECORD", "DRIFT_EVENT"]
        assert not any("ALTER TABLE" in content for _, content in kinds)
        assert await get_redis().keys("idempotency:ddl:*") == []

    async def test_the_second_conflict_does_not_ask_again(self, orders, client, no_heal, llm):
        for value in ("pending", "waived", "free"):
            body = await _send(client, orders, {"amount": value})
            assert body["terminal_status"] == "DLQ"
        assert body["terminal_reason"] == (
            "TYPE_CONFLICT: amount is numeric, got TEXT. A proposed change is already waiting "
            "for review; nothing was executed.")
        assert body["trace_ddl"] is None and body["trace_validation"] is None
        assert llm.await_count == 1
        assert len(await _log(orders)) == 1
        assert [(r[0], r[2]["amount"]) for r in await _dlq(orders)] == [
            ("TYPE_CONFLICT", "pending"), ("TYPE_CONFLICT", "waived"), ("TYPE_CONFLICT", "free")]

        # Good payloads go on as before.
        body = await _send(client, orders, {"amount": 5})
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]

    @pytest.mark.parametrize("first,second", [
        ("amount_usd", "amount"), ("amount", "amount_usd")])
    async def test_a_pending_proposal_counts_for_its_own_column_only(
        self, orders, client, no_heal, llm, first, second,
    ):
        """The names overlap: amount and amount_usd are still separate columns."""
        for column in (first, second, first, second):
            await _send(client, orders, {column: "x"})
        assert llm.await_count == 2
        assert [r[0] for r in await _log(orders)] == [first, second]

    async def test_a_payload_with_one_known_and_one_new_conflict(
        self, orders, client, no_heal, llm,
    ):
        await _send(client, orders, {"amount": "x"})
        body = await _send(client, orders, {"amount": "x", "amount_usd": "y"})
        assert body["terminal_reason"].startswith(
            "TYPE_CONFLICT: amount is numeric, got TEXT, amount_usd is bigint, got TEXT.")
        assert [c.kwargs["item"].column_name for c in llm.await_args_list] == [
            "amount", "amount_usd"]
        assert [r[0] for r in await _log(orders)] == ["amount", "amount_usd"]
        assert len(await _dlq(orders)) == 2

    async def test_an_applied_change_does_not_block(self, orders, client, no_heal, llm):
        await _send(client, orders, {"amount": "x"})
        await _query("UPDATE schema_migration_log SET status = 'APPLIED' "
                     "WHERE table_name = %s", orders)
        await _send(client, orders, {"amount": "x"})
        assert llm.await_count == 2
        assert [r[1] for r in await _log(orders)] == ["APPLIED", "PENDING_REVIEW"]

    async def test_another_table_is_not_affected(self, orders, client, no_heal, llm):
        await _query("INSERT INTO schema_migration_log (table_name, column_name, "
                     "ddl_statement, drift_type, status) VALUES (%s, 'amount', 'x', 'x', "
                     "'PENDING_REVIEW')", f"{orders}_other")
        try:
            await _send(client, orders, {"amount": "x"})
        finally:
            await _query("DELETE FROM schema_migration_log WHERE table_name = %s",
                         f"{orders}_other")
        assert llm.await_count == 1


def test_the_prompt_asks_only_for_a_type_change():
    prompt = PROMPT_TYPE_CONFLICT
    assert "ALTER COLUMN {column_name} TYPE" in prompt
    assert "shadow" not in prompt.lower() and "ADD COLUMN" not in prompt


async def _add_row(table: str, column: str | None, status: str,
                   drift_type: str = "LLM_GENERATED") -> None:
    await _query("INSERT INTO schema_migration_log (table_name, column_name, "
                 "ddl_statement, drift_type, status) VALUES (%s, %s, 'x', %s, %s)",
                 table, column, drift_type, status)


REJECTED = ("TYPE_CONFLICT: amount is numeric, got TEXT. A proposed change to amount was "
            "rejected; nothing was executed.")


class TestRejection:

    async def test_a_rejected_proposal_is_not_made_again(
        self, orders, client, no_heal, llm,
    ):
        await _send(client, orders, {"amount": "x"})
        [(row,)] = await _query(
            "SELECT id FROM schema_migration_log WHERE table_name = %s", orders)
        r = await client.patch(f"/dashboard/migration/{row}/review",
                               json={"action": "reject", "reviewer_name": "sam"})
        assert r.status_code == 200, r.text

        for value in ("x", "waived"):
            body = await _send(client, orders, {"amount": value, "brand_new": 1})
            assert body["terminal_status"] == "DLQ"
            assert body["terminal_reason"] == REJECTED
        assert body["trace_ddl"] is None and body["trace_validation"] is None
        assert llm.await_count == 1
        assert [r[1] for r in await _log(orders)] == ["ROLLED_BACK"]
        assert await _types(orders) == ORDERS
        assert [(r[0], r[2]["amount"]) for r in await _dlq(orders)] == [
            ("TYPE_CONFLICT", "x"), ("TYPE_CONFLICT", "x"), ("TYPE_CONFLICT", "waived")]

        # A value the column holds still goes in.
        body = await _send(client, orders, {"amount": 5})
        assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]

    async def test_rejected_and_a_newer_pending_row(self, orders, client, no_heal, llm):
        """Versions that forgot a rejection could leave both."""
        await _add_row(orders, "amount", "ROLLED_BACK")
        await _add_row(orders, "amount", "PENDING_REVIEW")
        body = await _send(client, orders, {"amount": "x"})
        assert body["terminal_reason"] == REJECTED
        llm.assert_not_awaited()
        assert [r[1] for r in await _log(orders)] == ["ROLLED_BACK", "PENDING_REVIEW"]

    async def test_rejected_and_new_conflicts_in_one_payload(
        self, orders, client, no_heal, llm,
    ):
        await _add_row(orders, "amount", "ROLLED_BACK")
        body = await _send(client, orders, {"amount": "x", "amount_usd": "y"})
        assert body["terminal_reason"] == (
            "TYPE_CONFLICT: amount is numeric, got TEXT, amount_usd is bigint, got TEXT. "
            "A proposed change to amount was rejected. The proposed change is waiting for "
            "review; nothing was executed.")
        assert [c.kwargs["item"].column_name for c in llm.await_args_list] == ["amount_usd"]
        assert [r[:2] for r in await _log(orders)] == [
            ("amount", "ROLLED_BACK"), ("amount_usd", "PENDING_REVIEW")]

    async def test_rejected_and_pending_conflicts_in_one_payload(
        self, orders, client, no_heal, llm,
    ):
        await _add_row(orders, "amount", "ROLLED_BACK")
        await _add_row(orders, "amount_usd", "PENDING_REVIEW")
        body = await _send(client, orders, {"amount": "x", "amount_usd": "y"})
        assert body["terminal_reason"].endswith(
            "A proposed change to amount was rejected. A proposed change is already "
            "waiting for review; nothing was executed.")
        llm.assert_not_awaited()

    @pytest.mark.parametrize("column,drift_type", [
        (None, "LLM_GENERATED"),            # older versions: the DDL had run
        ("amount", "TYPE_WIDENING"),        # an executed change, marked rolled back
    ])
    async def test_a_rolled_back_change_that_had_run_is_not_a_rejection(
        self, orders, client, no_heal, llm, column, drift_type,
    ):
        await _add_row(orders, column, "ROLLED_BACK", drift_type)
        await _send(client, orders, {"amount": "x"})
        assert llm.await_count == 1


class TestRefusedProposal:
    """A conflict proposal that fails validation: dead-lettered, never run or recorded."""

    @pytest.mark.parametrize("ddl,stage", [
        ("not sql", "SYNTAX"),
        ("DROP TABLE {t}", "ALLOWLIST"),
        ("ALTER TABLE {t} ADD COLUMN amount_text TEXT", "ALLOWLIST"),
        ("ALTER TABLE {t} ADD COLUMN amount TEXT", "ALLOWLIST"),
        ("ALTER TABLE {t} ALTER COLUMN amount TYPE bigint", "SCHEMA_DIFF")])
    async def test_the_payload_is_dead_lettered(
        self, orders, client, no_heal, monkeypatch, ddl, stage,
    ):
        monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
            return_value=ddl.format(t=orders)))
        payload = {"amount": "pending", "brand_new": 1}
        body = await _send(client, orders, payload)

        assert body["terminal_status"] == "DLQ"
        assert body["terminal_reason"].startswith(
            "TYPE_CONFLICT: amount is numeric, got TEXT. The proposed change failed "
            f"validation; nothing was executed. Validation failed ({stage}) for amount: ")
        assert body["trace_validation"]["passed"] is False
        assert body["trace_validation"]["failure_stage"] == stage
        assert body["trace_validation"]["failure_reason"] in body["terminal_reason"]
        assert body["trace_execution"] is None and body["trace_healing"] is None
        assert await _types(orders) == ORDERS
        assert await _query(f"SELECT count(*) FROM {orders}") == [(0,)]
        assert await _log(orders) == []
        assert await _dlq(orders) == [("TYPE_CONFLICT", 0, payload, None, False)]
        kinds = await _query(
            "SELECT record_type FROM vector_drift_memory WHERE metadata->>'table' = %s",
            orders)
        assert sorted({k for (k,) in kinds}) == ["DLQ_RECORD", "DRIFT_EVENT"]
        no_heal.assert_not_awaited()

    async def test_every_repeat_is_kept(self, orders, client, no_heal, monkeypatch):
        """Nothing is recorded, so the LLM is asked again."""
        llm = AsyncMock(return_value=f"ALTER TABLE {orders} ADD COLUMN amount_text TEXT")
        monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", llm)
        for value in ("pending", "waived"):
            assert (await _send(client, orders, {"amount": value}))["terminal_status"] == "DLQ"
        assert llm.await_count == 2
        assert [r[2]["amount"] for r in await _dlq(orders)] == ["pending", "waived"]

    async def test_one_refused_of_two_records_neither(
        self, orders, client, no_heal, monkeypatch,
    ):
        monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(side_effect=[
            f"ALTER TABLE {orders} ALTER COLUMN amount TYPE TEXT",
            f"ALTER TABLE {orders} ADD COLUMN amount_usd_text TEXT"]))
        body = await _send(client, orders, {"amount": "x", "amount_usd": "y"})
        assert body["terminal_status"] == "DLQ"
        assert "Validation failed (ALLOWLIST) for amount_usd: " in body["terminal_reason"]
        assert await _types(orders) == ORDERS
        assert await _log(orders) == []
        assert [r[0] for r in await _dlq(orders)] == ["TYPE_CONFLICT"]

    async def test_a_rejected_column_is_still_named(
        self, orders, client, no_heal, monkeypatch,
    ):
        await _add_row(orders, "amount", "ROLLED_BACK")
        monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
            return_value="not sql"))
        body = await _send(client, orders, {"amount": "x", "amount_usd": "y"})
        assert ("A proposed change to amount was rejected. The proposed change failed "
                "validation; nothing was executed.") in body["terminal_reason"]


class TestUnchangedPaths:

    async def test_other_drift_that_fails_validation_is_dead_lettered(
        self, orders, client, no_heal, monkeypatch,
    ):
        monkeypatch.setattr(ddl_node_mod, "generate_nested_ddl", AsyncMock(
            return_value=f"DROP TABLE {orders}"))
        body = await _send(client, orders, {"meta": {"a": 1}})
        assert body["terminal_status"] == "DLQ"
        assert body["terminal_reason"].startswith("Validation failed (ALLOWLIST): ")
        assert await _types(orders) == ORDERS
        assert await _log(orders) == []
        assert [r[0] for r in await _dlq(orders)] == ["VALIDATION_REJECTED"]

    async def test_llm_unavailable(self, orders, client, no_heal, monkeypatch):
        monkeypatch.setattr(ddl_node_mod, "generate_conflict_ddl", AsyncMock(
            side_effect=llm_agent.LLMUnavailableError("down")))
        body = await _send(client, orders, {"amount": "pending"})
        assert body["terminal_status"] == "DLQ"
        assert body["terminal_reason"].startswith("LLM unavailable for amount")
        assert await _log(orders) == []
        assert [r[0] for r in await _dlq(orders)] == ["LLM_UNAVAILABLE"]


async def test_the_payload_is_kept_if_the_proposal_cannot_be_recorded(
    orders, client, no_heal, llm, monkeypatch, caplog,
):
    monkeypatch.setattr(execution_node_mod, "record_for_review", AsyncMock(
        side_effect=psycopg.OperationalError("secret-value")))
    body = await _send(client, orders, {"amount": "secret-value"})
    assert body["terminal_status"] == "DLQ"
    assert "could not be recorded for review; nothing was executed" in body["terminal_reason"]
    assert [r[0] for r in await _dlq(orders)] == ["TYPE_CONFLICT"]
    assert await _types(orders) == ORDERS
    errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert errors and "secret-value" not in json.dumps(errors)


async def test_run_ddl_refuses_a_proposal_that_needs_a_review(orders):
    proposal = DDLProposal(
        ddl_statement=f"ALTER TABLE {orders} ALTER COLUMN amount TYPE TEXT",
        drift_type_label="LLM_GENERATED", llm_generated=True, requires_human_review=True,
        column_name="amount", target_table=orders)
    async with await psycopg.AsyncConnection.connect(_PLAIN_DSN) as conn:
        with pytest.raises(DDLExecutionError, match="human review"):
            await run_ddl(proposal, {}, None, conn)
    assert await _types(orders) == ORDERS
    assert await _log(orders) == []
