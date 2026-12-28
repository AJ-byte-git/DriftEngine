"""
tests/test_source_adapters.py
─────────────────────────────
The nested_json and key_value source adapters.

  - what each accepts, and the exact conversions of a key_value ``type``
  - every rejection: nothing is dropped or altered silently, messages never quote values
  - the same data in all three formats gives an identical NormalizedPayload
  - both formats through the real route, queue, worker and graph (no LLM: scalar columns)

Route tests: Postgres etl_test (localhost:5433), Redis DB 15 on localhost:6380.
"""

from __future__ import annotations

import json

import pytest

from app.config import settings
from app.ingestion import schema_normalizer
from app.ingestion.adapters.flat_json_adapter import FlatJsonAdapter
from app.ingestion.adapters.key_value_adapter import KeyValueAdapter
from app.ingestion.adapters.nested_json_adapter import NestedJsonAdapter
from app.ingestion.errors import MalformedBodyError, PayloadValidationError
from app.ingestion.models import NormalizedPayload

from tests.test_connectivity_guard import live_primary  # noqa: F401 — fixture
from tests.test_ingest_hardening import ROUTES, _query
from tests.test_ingest_route import (  # noqa: F401 — fixtures
    _assert_detail_only,
    client,
    fake_embeddings,
    spy,
    table,
    workers,
)

SECRET = "s3cr3t-value"


def _nested(data: object = None, **extra) -> bytes:
    body = {"meta": {"table": "orders"}, "data": {"a": 1} if data is None else data, **extra}
    return json.dumps(body).encode()


def _kv(*fields: object, **extra) -> bytes:
    return json.dumps({"table": "orders", "fields": list(fields), **extra}).encode()


def _field(value: object, kind: str | None = None, key: str = "amount") -> dict:
    return {"key": key, "value": value} | ({} if kind is None else {"type": kind})


def _converted(raw_value: str, kind: str | None) -> object:
    """The value key_value produces for the JSON text *raw_value*."""
    typed = "" if kind is None else f', "type": "{kind}"'
    raw = f'{{"table": "t", "fields": [{{"key": "amount", "value": {raw_value}{typed}}}]}}'
    return KeyValueAdapter().normalize(raw.encode()).payload["amount"]


def _rejected(adapter, raw: bytes) -> str:
    with pytest.raises(PayloadValidationError) as exc:
        adapter().normalize(raw)
    assert exc.value.status_code == 422
    assert SECRET not in exc.value.detail
    return exc.value.detail


# ═══════════════════════════════════════════════════════════════════════════════
# nested_json
# ═══════════════════════════════════════════════════════════════════════════════

class TestNestedJson:

    def test_table_from_meta_and_payload_from_data(self):
        data = {"b": 1, "a": None, "deep": {"x": [1, {"y": "z"}]}}
        got = NestedJsonAdapter().normalize(_nested(data, source_id="crm"))
        assert got == NormalizedPayload(target_table="orders", payload=data, source_id="crm")
        assert list(got.payload) == ["b", "a", "deep"]

    @pytest.mark.parametrize("extra", [{}, {"source_id": None}])
    def test_source_id_is_optional(self, extra):
        assert NestedJsonAdapter().normalize(_nested(**extra)).source_id == "default"

    def test_other_meta_keys_are_ignored(self):
        raw = json.dumps({"meta": {"table": "orders", "source": "crm", "data": 1}, "data": {"a": 1}})
        got = NestedJsonAdapter().normalize(raw.encode())
        assert got == NormalizedPayload(target_table="orders", payload={"a": 1}, source_id="default")

    @pytest.mark.parametrize("key", ["table", "payload", "Meta", "extra", "fields"])
    def test_another_top_level_key_is_named(self, key):
        assert repr(key) in _rejected(NestedJsonAdapter, _nested(**{key: SECRET}))

    @pytest.mark.parametrize("meta", [None, SECRET, [], 5])
    def test_meta_must_be_an_object(self, meta):
        raw = json.dumps({"meta": meta, "data": {"a": 1}}).encode()
        assert "'meta'" in _rejected(NestedJsonAdapter, raw)

    @pytest.mark.parametrize("data", [SECRET, [], [1], {}, 5])
    def test_data_must_be_a_non_empty_object(self, data):
        assert "'data'" in _rejected(NestedJsonAdapter, _nested(data))

    @pytest.mark.parametrize("raw", [b"{}", b'{"meta": {"table": "t"}}', b'{"data": {"a": 1}}'])
    def test_missing_parts(self, raw):
        _rejected(NestedJsonAdapter, raw)

    def test_a_missing_table_is_left_to_the_normalizer(self):
        got = NestedJsonAdapter().normalize(b'{"meta": {}, "data": {"a": 1}}')
        with pytest.raises(PayloadValidationError, match="'table'"):
            schema_normalizer.validate(got)


# ═══════════════════════════════════════════════════════════════════════════════
# key_value
# ═══════════════════════════════════════════════════════════════════════════════

class TestKeyValue:

    def test_fields_become_the_payload_in_order(self):
        raw = _kv(_field("9.5", "float"), _field("3", "integer", "qty"),
                  _field("x", None, "note"), source_id="iot")
        got = KeyValueAdapter().normalize(raw)
        assert got == NormalizedPayload(
            target_table="orders", payload={"amount": 9.5, "qty": 3, "note": "x"}, source_id="iot")
        assert list(got.payload) == ["amount", "qty", "note"]

    @pytest.mark.parametrize("extra", [{}, {"source_id": None}])
    def test_source_id_is_optional(self, extra):
        assert KeyValueAdapter().normalize(_kv(_field(1), **extra)).source_id == "default"

    @pytest.mark.parametrize("value", [
        "9.5", "007", "true", "", 5, 5.5, True, None, [1, "2"], {"a": {"b": None}}])
    def test_without_a_type_the_value_is_used_as_sent(self, value):
        got = KeyValueAdapter().normalize(_kv(_field(value))).payload["amount"]
        assert got == value and type(got) is type(value)

    @pytest.mark.parametrize("kind", ["string", "integer", "float", "boolean"])
    def test_null_is_allowed_with_any_type(self, kind):
        assert KeyValueAdapter().normalize(_kv(_field(None, kind))).payload == {"amount": None}

    @pytest.mark.parametrize("kind,raw,expected", [
        ("string", '""', ""),
        ("string", '"007"', "007"),
        ("integer", "5", 5),
        ("integer", '"-42"', -42),
        ("integer", '"007"', 7),
        ("integer", '"123456789012345678901234567890"', 123456789012345678901234567890),
        ("float", "9.5", 9.5),
        ("float", "9.50", 9.5),
        ("float", "1E2", 100.0),
        ("float", "5", 5.0),
        ("float", '"9.5"', 9.5),
        ("float", '"9.50"', 9.5),
        ("float", '"0.1"', 0.1),
        ("float", '"-0.25"', -0.25),
        ("float", '"1e2"', 100.0),
        ("float", '"5"', 5.0),
        ("boolean", "true", True),
        ("boolean", "false", False),
        ("boolean", '"true"', True),
        ("boolean", '"false"', False),
    ])
    def test_exact_conversions(self, kind, raw, expected):
        got = _converted(raw, kind)
        assert got == expected and type(got) is type(expected)

    @pytest.mark.parametrize("kind,raw", [
        ("string", "5"), ("string", "true"), ("string", "[]"), ("string", "{}"),
        ("integer", "5.0"), ("integer", "1e3"), ("integer", '"5.0"'), ("integer", '"1e3"'),
        ("integer", '"+5"'), ("integer", '" 5"'), ("integer", '"5\\n"'), ("integer", '"1_000"'),
        ("integer", '"\\u0665"'), ("integer", '""'), ("integer", '"-"'), ("integer", "true"),
        ("integer", "[1]"), ("integer", f'"{"9" * 5000}"'),
        ("float", '"nan"'), ("float", '"inf"'), ("float", '"-Infinity"'),
        ("float", "NaN"), ("float", "Infinity"), ("float", "-Infinity"),
        ("float", "1e400"), ("float", '"1e400"'), ("float", '"1e-400"'), ("float", "1e-400"),
        ("float", '"1e-999999999999999999999"'),
        ("float", "12345678901234567.89"), ("float", '"12345678901234567.89"'),
        ("float", "1.00000000000000000001"), ("float", '"1.00000000000000000001"'),
        ("float", "9007199254740993"), ("float", '"9007199254740993"'),
        ("float", f"1{'0' * 400}"),
        ("float", '"+1"'), ("float", '".5"'), ("float", '"1."'), ("float", '" 1.5"'),
        ("float", '"1_000"'), ("float", '""'), ("float", f'"{SECRET}"'),
        ("float", "true"), ("float", "[1.5]"), ("float", '{"a": 1}'),
        ("boolean", "1"), ("boolean", "0"), ("boolean", '"True"'), ("boolean", '"yes"'),
        ("boolean", '""'), ("boolean", "1.0"), ("boolean", "[]"),
    ])
    def test_inexact_conversions_are_422(self, kind, raw):
        with pytest.raises(PayloadValidationError) as exc:
            _converted(raw, kind)
        assert exc.value.detail == (
            f"Field 'amount' has a value that cannot be converted to {kind} exactly.")

    def test_the_sent_number_is_judged_in_the_right_field(self):
        raw = (b'{"table": "t", "fields": [{"key": "a", "value": 1.5, "type": "float"},'
               b' {"key": "b", "value": 1.00000000000000000001, "type": "float"}]}')
        assert "'b'" in _rejected(KeyValueAdapter, raw)

    @pytest.mark.parametrize("field,needle", [
        (SECRET, "fields[0]"),
        ([SECRET], "fields[0]"),
        ({"value": SECRET}, "fields[0]"),
        ({"key": None, "value": SECRET}, "fields[0]"),
        ({"key": 5, "value": SECRET}, "fields[0]"),
        ({"key": ["a"], "value": SECRET}, "fields[0]"),
        ({"key": "amount"}, "'amount' has no 'value'"),
        ({"key": "amount", "value": SECRET, "unit": SECRET}, "'unit'"),
        ({"key": "amount", "value": SECRET, "Type": "float"}, "'Type'"),
        ({"key": "amount", "value": SECRET, "type": "decimal"}, "'amount' has an unknown type"),
        ({"key": "amount", "value": SECRET, "type": "Float"}, "unknown type"),
        ({"key": "amount", "value": SECRET, "type": None}, "unknown type"),
        ({"key": "amount", "value": SECRET, "type": ["float"]}, "unknown type"),
        ({"key": "amount", "value": None, "type": SECRET}, "unknown type"),
    ])
    def test_bad_field(self, field, needle):
        assert needle in _rejected(KeyValueAdapter, _kv(field))

    def test_a_duplicate_field_key_is_named(self):
        raw = _kv(_field(SECRET), _field(SECRET))
        assert "'amount' appears twice" in _rejected(KeyValueAdapter, raw)

    def test_keys_that_differ_in_case_are_left_to_the_normalizer(self):
        got = KeyValueAdapter().normalize(_kv(_field(1, key="a"), _field(2, key="A")))
        assert got.payload == {"a": 1, "A": 2}
        with pytest.raises(PayloadValidationError, match="same column name"):
            schema_normalizer.validate(got)

    @pytest.mark.parametrize("raw", [
        b'{"table": "t"}', b'{"table": "t", "fields": []}', b'{"table": "t", "fields": null}',
        b'{"table": "t", "fields": {}}', b'{"table": "t", "fields": "a"}',
    ])
    def test_fields_must_be_a_non_empty_array(self, raw):
        assert "'fields'" in _rejected(KeyValueAdapter, raw)

    @pytest.mark.parametrize("key", ["payload", "meta", "data", "Table", "extra"])
    def test_another_top_level_key_is_named(self, key):
        assert repr(key) in _rejected(KeyValueAdapter, _kv(_field(1), **{key: SECRET}))

    def test_a_long_key_is_cut(self):
        assert len(_rejected(KeyValueAdapter, _kv({"key": "k" * 100_000}))) < 300
        assert len(_rejected(KeyValueAdapter, _kv(_field(1), **{"k" * 100_000: 1}))) < 300


# ═══════════════════════════════════════════════════════════════════════════════
# JSON handling, shared with flat_json
# ═══════════════════════════════════════════════════════════════════════════════

ADAPTERS = [FlatJsonAdapter, NestedJsonAdapter, KeyValueAdapter]


@pytest.mark.parametrize("adapter", ADAPTERS)
@pytest.mark.parametrize("raw", [b"", b"{", b"not json", b"\xff\xfe\x00", b"1" * 5000,
                                 b'{"a": ' + b"1" * 5000 + b"}"])
def test_malformed_json_is_400(adapter, raw):
    with pytest.raises(MalformedBodyError) as exc:
        adapter().normalize(raw)
    assert exc.value.status_code == 400


@pytest.mark.parametrize("adapter", [NestedJsonAdapter, KeyValueAdapter])
def test_a_non_object_body_is_422(adapter):
    assert "JSON object" in _rejected(adapter, b"[1]")


@pytest.mark.parametrize("adapter,raw", [
    (NestedJsonAdapter, '{"meta": {"table": "t", "table": "u"}, "data": {"a": 1}}'),
    (NestedJsonAdapter, f'{{"meta": {{"table": "t"}}, "data": {{"a": 1, "a": "{SECRET}"}}}}'),
    (NestedJsonAdapter, '{"meta": {"table": "t"}, "data": {"a": 1}, "data": {"b": 2}}'),
    (KeyValueAdapter, f'{{"table": "t", "fields": [{{"key": "a", "value": 1, "value": "{SECRET}"}}]}}'),
    (KeyValueAdapter, '{"table": "t", "fields": [{"key": "a", "value": {"x": 1, "x": 2}}]}'),
])
def test_a_duplicate_json_key_is_422(adapter, raw):
    assert "Duplicate key" in _rejected(adapter, raw.encode())


# ═══════════════════════════════════════════════════════════════════════════════
# One record, three formats
# ═══════════════════════════════════════════════════════════════════════════════

def _three_bodies(table: str) -> dict[str, dict]:
    data = {"Amount": 9.5, "qty": 3, "Flag": True, "note": "9.5", "tags": [1, {"A": None}]}
    fields = [
        {"key": "Amount", "value": "9.5", "type": "float"},
        {"key": "qty", "value": "3", "type": "integer"},
        {"key": "Flag", "value": "true", "type": "boolean"},
        {"key": "note", "value": "9.5", "type": "string"},
        {"key": "tags", "value": [1, {"A": None}]},
    ]
    return {
        "flat_json": {"table": table, "payload": data, "source_id": "same"},
        "nested_json": {"meta": {"table": table, "v": 2}, "data": data, "source_id": "same"},
        "key_value": {"table": table, "fields": fields, "source_id": "same"},
    }


def test_the_same_data_gives_an_identical_normalized_payload():
    adapters = {"flat_json": FlatJsonAdapter, "nested_json": NestedJsonAdapter,
                "key_value": KeyValueAdapter}
    got = [
        schema_normalizer.validate(adapters[name]().normalize(json.dumps(body).encode()))
        for name, body in _three_bodies("Orders").items()
    ]
    assert got[0] == got[1] == got[2]
    # == treats 1, 1.0 and True as equal; the JSON text also pins types and key order.
    assert len({json.dumps([n.target_table, n.payload, n.source_id]) for n in got}) == 1


# ═══════════════════════════════════════════════════════════════════════════════
# Through the route and the graph
# ═══════════════════════════════════════════════════════════════════════════════

def _scalar_bodies(table: str) -> dict[str, dict]:
    """As above without the array, which would go to the LLM."""
    bodies = _three_bodies(table)
    del bodies["flat_json"]["payload"]["tags"]           # nested_json shares the dict
    del bodies["key_value"]["fields"][-1]
    return bodies


class TestThroughTheRoute:

    async def test_three_formats_store_identical_rows(self, table, client, spy, monkeypatch):
        for name, body in _scalar_bodies(table).items():
            monkeypatch.setattr(settings, "source_adapters", {"same": name})
            r = await client.post("/ingest/sync", json=body)
            assert r.status_code == 200, r.text
            assert r.json()["terminal_status"] == "SUCCESS", r.text
            assert r.json()["trace_semantic"] is None
        states = {json.dumps([s["target_table"], s["payload"], s["source_id"]]) for s in spy.states}
        assert spy.calls == 3 and len(states) == 1
        rows = await _query(f"SELECT amount, qty, flag, note FROM {table}")
        assert len(rows) == 3 and len(set(rows)) == 1
        assert rows[0][1:] == (3, True, "9.5") and float(rows[0][0]) == 9.5

    async def test_a_key_is_replayed_across_formats(self, table, client, spy, monkeypatch):
        """The idempotency hash is of the normalized request."""
        headers = {"X-Idempotency-Key": "one-record"}
        jobs = []
        for name, body in _scalar_bodies(table).items():
            monkeypatch.setattr(settings, "source_adapters", {"same": name})
            r = await client.post("/ingest/sync", json=body, headers=headers)
            assert r.status_code == 200, r.text
            jobs.append(r.headers["X-Job-ID"])
        assert len(set(jobs)) == 1 and spy.calls == 1

    @ROUTES
    @pytest.mark.parametrize("adapter", ["nested_json", "key_value"])
    async def test_the_header_chooses_the_adapter(self, table, client, monkeypatch, adapter, route):
        monkeypatch.setattr(settings, "source_adapters", {"from-header": adapter})
        body = _scalar_bodies(table)[adapter]                     # says source_id "same"
        r = await client.post(route, json=body, headers={"X-Source-ID": "from-header"})
        assert r.status_code == (202 if route == "/ingest" else 200), r.text

    @ROUTES
    @pytest.mark.parametrize("adapter,change", [
        ("nested_json", {"extra": SECRET}),
        ("nested_json", {"data": {}}),
        ("key_value", {"extra": SECRET}),
        ("key_value", {"fields": [{"key": "amount", "value": SECRET, "type": "float"}]}),
        ("key_value", {"fields": [{"key": "id", "value": SECRET}]}),
    ])
    async def test_a_rejection_enqueues_nothing(
        self, table, client, spy, monkeypatch, route, adapter, change,
    ):
        monkeypatch.setattr(settings, "source_adapters", {"same": adapter})
        r = await client.post(route, json=_scalar_bodies(table)[adapter] | change)
        assert SECRET not in _assert_detail_only(r, 422)["detail"]
        assert spy.calls == 0
        assert not await _query("SELECT 1 FROM ingestion_jobs WHERE target_table = %s", table)

    async def test_a_flat_body_to_a_key_value_source_is_422(self, table, client, spy, monkeypatch):
        monkeypatch.setattr(settings, "source_adapters", {"same": "key_value"})
        r = await client.post("/ingest/sync", json=_scalar_bodies(table)["flat_json"])
        assert "'payload'" in _assert_detail_only(r, 422)["detail"]
        assert spy.calls == 0
