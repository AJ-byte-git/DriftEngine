"""
tests/test_column_fit.py
────────────────────────
Session H3: a value the existing column holds exactly is not drift.  One that does not fit
is a TYPE_WIDENING if a wider type holds it, else a TYPE_CONFLICT; it never becomes an
INSERT error.

Postgres: etl_test (localhost:5433).  Redis: DB 15 on localhost:6380.  LLM stubbed.
"""

from __future__ import annotations

import pytest

from app.execution.insert_builder import InsertStatement, bind_value
from app.execution.query_runner import InsertExecutionError
from app.execution.verified_insert import execute_verified_insert
from app.inspector.catalog import ColumnDefinition, get_columns
from app.inspector.column_fit import column_holds
from app.inspector.drift import DriftType, classify_drift, infer_pg_type

from tests.test_connectivity_guard import live_primary  # noqa: F401 — fixture
from tests.test_exact_values import (  # noqa: F401 — fixtures
    _send,
    _types,
    no_conflict,
    no_heal,
)
from tests.test_ingest_hardening import _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    client,
    fake_embeddings,
    table,
    workers,
)

UUID = "6f9619ff-8b86-d011-b42d-00c04fc964ff"

# column type → (values it holds, values it does not)
VALUES: dict[str, tuple[list, list]] = {
    "smallint": ([7, "7", 32767, 3.0], [32768, "32768", 1.5, "x"]),
    "integer": ([5, "42", " 42 ", -(2**31), 2.0], [2**31, "2147483648", 1.5, "1.0", "1e3"]),
    "bigint": (
        [42, "42", "-5", "0", 2.0, 2**63 - 1, str(2**63 - 1)],
        ["pending", 1.5, "1.5", "007", "+15551234", "1_000", "٤٢", "", 2**63, 1e19, True,
         float("nan"), {"a": 1}]),
    "numeric": (
        [50, 49.99, 1.2345678, "50", "0.30000000000000004", "1e3", ".5", 1e300, 2**70],
        ["pending", "12 USD", "1,000", "NaN", "007", True, "1e200000", "1e-20000", [1]]),
    "numeric(18,4)": (
        [50, 49.99, "19.990", "50", 0, -0.0001, 10**14 - 1, "1E-2", "0.00000"],
        ["pending", 1.2345678, "1.2345678", 10**14, "100000000000000", 1e-5]),
    "numeric(5,0)": ([99999, 12.0, "7"], [100000, 1.5, "1.5"]),
    "numeric(2,5)": ([0.00012, 0], [0.001, 1]),
    "double precision": (
        [7, 0.1, "0.1", "42", 1e300, 2**53, "1e22"],
        ["n/a", "Infinity", 2**53 + 1, "9007199254740993", "1e400", "1e-400", 10**400, False]),
    "real": ([1.5, 2, "0.25", 65536], [0.1, 16777217, 2147483648, 1e39, "x"]),
    "boolean": (
        [True, False, "true", "FALSE", "yes", "off", "t", "1", " no "],
        ["maybe", "of", "", 1, 0, 1.0]),
    "text": (["x", "", 42, 0.1, 1e300, True, "2026-01-02T03:04:05Z", {"a": [1]}, [1]], []),
    "varchar(5)": (["hello", "", 12345, 1.5, True, "日本語です"], ["hello!", 123456, {"a": 1}]),
    "char(5)": (["ab", "ab ", 7, True], ["abcdef"]),
    "date": (
        ["2026-01-02", "0001-01-01"],
        ["2026-02-30", "2026-01-02T00:00:00", "20260102", "01/02/2026", "today", 20260102]),
    "time": (["03:04", "03:04:05.123456"], ["25:00", "03:04:05.1234567", "3:04", "noon"]),
    "timestamp": (
        ["2026-01-02T03:04:05", "2026-01-02 03:04", "2026-01-02", "2026-01-02T03:04:05Z"],
        ["2026-01-02T03:04:05+05:30", "2026-13-01T00:00:00", "now", 1767323045]),
    "timestamptz": (
        ["2026-01-02T03:04:05", "2026-01-02 03:04:05", "2026-01-02", "2026-01-02T03:04:05Z",
         "2026-01-02T03:04:05.123456+05:30", "2026-01-02T03:04:05.1234560Z"],
        ["2026-13-45T00:00:00Z", "2026-01-02T03:04:05.1234567Z", "2026-01-02T03:04:05+16:00",
         "0001-01-01T00:00:00+05:00", "infinity", "soon", "", 1767323045, True]),
    "timestamptz(0)": (["2026-01-02T03:04:05.000Z"], ["2026-01-02T03:04:05.5Z"]),
    "uuid": (
        [UUID, UUID.upper(), UUID.replace("-", ""), f"{{{UUID}}}"],
        ["not-a-uuid", UUID[:-1], f"urn:uuid:{UUID}", f" {UUID}", f"{{{UUID}", 5]),
    "jsonb": (
        [{"a": 1}, [1, "x"], {}, '{"a": 1}', "[1, 2]"],
        ["plain", "", '{"a": 1, "a": 2}', '{"a": NaN}', '{"a": 1e400}', '{"a": "\\u0000"}',
         '"text"', "5", 5, True]),
    "json": ([{"a": 1}, [1]], ["plain", 5]),
    "interval": ([], ["1 day"]),        # not a type we can vouch for: still a conflict
}


_KINDS = {f"c{i}": kind for i, kind in enumerate([*VALUES, "numeric(5,2)"])}
_definitions: dict[str, ColumnDefinition] = {}


async def _make_grid(conn) -> None:
    await conn.execute("CREATE TABLE tc_grid (id BIGSERIAL PRIMARY KEY, "
                       + ", ".join(f"{c} {kind}" for c, kind in _KINDS.items()) + ")")


@pytest.fixture
async def live_column(db_conn):
    """Column type → its definition as read from the real catalog (one table, read once)."""
    if not _definitions:
        await _make_grid(db_conn)
        for column in (await get_columns("tc_grid", db_conn))[1:]:
            _definitions[_KINDS[column.column_name]] = column
    return _definitions.__getitem__


@pytest.mark.parametrize("kind", VALUES)
def test_what_a_column_holds(live_column, kind):
    column = live_column(kind)
    for values, holds in zip(VALUES[kind], (True, False)):
        wrong = [v for v in values if column_holds(column, v) is not holds]
        assert not wrong, f"{kind} should {'' if holds else 'not '}hold {wrong}"
        assert {classify_drift("v", v, column).drift_type == DriftType.NO_DRIFT
                for v in values} <= {holds}


async def test_postgresql_stores_every_value_said_to_fit(db_conn):
    """Every value above against every type above, through a real INSERT and read-back: one
    row per value, filling each column the value is said to fit."""
    await _make_grid(db_conn)
    columns = (await get_columns("tc_grid", db_conn))[1:]
    assert [c.column_name for c in columns] == list(_KINDS)
    stored = 0
    for value in (v for lists in VALUES.values() for values in lists for v in values):
        fits = [c.column_name for c in columns if column_holds(c, value)]
        if not fits:
            continue
        stmt = InsertStatement(
            f"INSERT INTO tc_grid ({', '.join(fits)}) "
            f"VALUES ({', '.join(['%s'] * len(fits))}) RETURNING id",
            [bind_value(value)] * len(fits))
        try:
            await execute_verified_insert(stmt, "tc_grid", dict.fromkeys(fits, value), db_conn)
        except InsertExecutionError as exc:
            pytest.fail(f"{value!r} is said to fit {[_KINDS[c] for c in fits]}: {exc}")
        stored += len(fits)
    assert stored > 800


@pytest.mark.parametrize("kind,value,expected", [
    # wider only when the column cannot hold the value, and only if the wider type can
    ("numeric(18,4)", 1.2345678, "numeric"),
    ("numeric(18,4)", 10**15, "numeric"),
    ("numeric(5,2)", 2**70, "numeric"),
    ("integer", 2**31, "BIGINT"),
    ("smallint", 40000, "BIGINT"),
    ("real", 0.1, "DOUBLE PRECISION"),
    ("real", 16777217, "DOUBLE PRECISION"),
    ("varchar(5)", "longer", "TEXT"),
    ("varchar(5)", "2026-01-02T03:04:05Z", "TEXT"),
    # nothing wider holds it, or a string: a conflict
    ("integer", 2**63, None),
    ("integer", "2147483648", None),
    ("integer", 1.5, None),
    ("real", 2**53 + 1, None),
    ("numeric(18,4)", "1.2345678", None),
    ("numeric(18,4)", "pending", None),
    ("bigint", 2**63, None),
    ("double precision", 2**53 + 1, None),
    ("varchar(5)", 123456, None),
])
def test_when_a_column_is_widened(live_column, kind, value, expected):
    item = classify_drift("v", value, live_column(kind))
    if expected is None:
        assert item.drift_type == DriftType.TYPE_CONFLICT
    else:
        assert (item.drift_type, item.inferred_pg_type) == (DriftType.TYPE_WIDENING, expected)


@pytest.mark.parametrize("value,expected", [
    (2**63 - 1, "BIGINT"), (2**63, "NUMERIC"), (-(2**63) - 1, "NUMERIC"),
    ("2026-01-02T03:04:05Z", "TIMESTAMPTZ"), ("2026-13-45T00:00:00Z", "TEXT"),
    ("2026-01-02T03:04:05.1234567Z", "TEXT"),
])
def test_the_inferred_type_can_hold_the_value(value, expected):
    assert infer_pg_type(value) == expected


async def _log(table: str) -> list[tuple]:
    return await _query(
        "SELECT drift_type FROM schema_migration_log WHERE table_name = %s ORDER BY id", table)


class TestEndToEnd:

    async def test_one_payload_with_every_kind_of_value(
        self, table, client, no_heal, no_conflict,
    ):
        payload = {
            "whole": 50, "price": 49.99, "price_text": "19.99", "day": "2026-01-02",
            "seen": "2026-01-02 03:04:05", "naive": "2026-01-02T03:04:05",
            "midnight": "2026-01-02", "n": "42", "ratio": "0.5", "flag": "true", "key": UUID,
            "zip": 94105, "stamp": "2026-01-02T03:04:05Z", "label": "short",
        }
        await _query(
            f"CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, "
            "ingested_at TIMESTAMPTZ DEFAULT now(), whole numeric(18,4), price numeric(18,4), "
            "price_text numeric, day date, seen timestamptz, naive timestamp, "
            "midnight timestamptz, n bigint, ratio double precision, flag boolean, key uuid, "
            "zip text, stamp text, label varchar(10))")
        before = await _types(table)
        for _ in range(3):              # the second used to end in SHADOW_COLUMN_EXISTS
            body = await _send(client, table, payload)
            assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
            assert body["trace_inspector"]["has_drift"] is False
        assert await _types(table) == before
        assert await _log(table) == []
        assert await _query(
            f"SELECT whole::text, price::text, day::text, n, flag, key::text, zip FROM {table}"
        ) == [("50.0000", "49.9900", "2026-01-02", 42, True, UUID, "94105")] * 3

    async def test_a_decimal_does_not_alter_a_numeric_column(
        self, table, client, no_heal, no_conflict,
    ):
        """It used to run ALTER TABLE and add a log row for every payload."""
        for price in (49.99, 50, 51.5):
            body = await _send(client, table, {"unit_price": price})
            assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert await _types(table) == {"unit_price": "numeric(18,4)"}
        assert await _log(table) == [("ADDITIVE_SCALAR",)]

        for price in (1.2345678, 2.3456789):
            body = await _send(client, table, {"unit_price": price})
            assert body["terminal_status"] == "SUCCESS", body["terminal_reason"]
        assert await _types(table) == {"unit_price": "numeric"}
        assert await _log(table) == [("ADDITIVE_SCALAR",), ("TYPE_WIDENING",)]     # altered once
