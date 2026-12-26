"""
tests/test_ingestion.py
───────────────────────
Extended-architecture Phase 2: app/ingestion — source router, adapters and
schema normalizer.  Pure logic: no Redis, no Postgres.

  - flat_json adapter passthrough
  - source_id precedence (header → body → "default") and validation
  - malformed JSON → 400; missing/invalid table or payload → 422
  - nested_json / key_value stubs (selected through SOURCE_ADAPTERS) → 501
"""

from __future__ import annotations

import json
import pathlib

import pytest

from app.config import Settings, settings
from app.ingestion import schema_normalizer, source_router
from app.ingestion.adapters.base_adapter import SourceAdapter
from app.ingestion.adapters.flat_json_adapter import FlatJsonAdapter
from app.ingestion.adapters.key_value_adapter import KeyValueAdapter
from app.ingestion.adapters.nested_json_adapter import NestedJsonAdapter
from app.ingestion.errors import (
    AdapterNotImplementedError,
    InvalidSourceIdError,
    IngestionError,
    MalformedBodyError,
    PayloadValidationError,
)
from app.ingestion.models import NormalizedPayload


def _body(**fields) -> bytes:
    return json.dumps(fields).encode()


# ═══════════════════════════════════════════════════════════════════════════════
# flat_json adapter
# ═══════════════════════════════════════════════════════════════════════════════

class TestFlatJsonAdapter:

    def test_passthrough(self):
        raw = _body(table="orders", payload={"id": 1, "nested": {"a": [1, 2]}})
        got = FlatJsonAdapter().normalize(raw)
        assert got == NormalizedPayload(
            target_table="orders",
            payload={"id": 1, "nested": {"a": [1, 2]}},
            source_id="default",
        )

    def test_body_source_id_is_carried(self):
        got = FlatJsonAdapter().normalize(_body(table="t", payload={"a": 1}, source_id="crm"))
        assert got.source_id == "crm"

    def test_payload_is_not_altered(self):
        payload = {"B": 1, "a": None, "z": {"y": True}}
        got = FlatJsonAdapter().normalize(_body(table="t", payload=payload))
        assert got.payload == payload
        assert list(got.payload) == ["B", "a", "z"]

    def test_missing_fields_are_left_for_the_normalizer(self):
        # The adapter shapes; schema_normalizer judges.
        got = FlatJsonAdapter().normalize(b"{}")
        assert got.target_table is None and got.payload is None

    def test_top_level_array_is_422(self):
        with pytest.raises(PayloadValidationError):
            FlatJsonAdapter().normalize(b'[{"table":"t"}]')

    @pytest.mark.parametrize("raw", [b"", b"{", b"not json", b'{"table": }', b"\xff\xfe\x00"])
    def test_malformed_json_is_400(self, raw):
        with pytest.raises(MalformedBodyError) as exc:
            FlatJsonAdapter().normalize(raw)
        assert exc.value.status_code == 400

    def test_abstract_interface(self):
        with pytest.raises(TypeError):
            SourceAdapter()  # type: ignore[abstract]
        assert issubclass(FlatJsonAdapter, SourceAdapter)
        assert issubclass(NestedJsonAdapter, SourceAdapter)
        assert issubclass(KeyValueAdapter, SourceAdapter)


# ═══════════════════════════════════════════════════════════════════════════════
# source_id resolution
# ═══════════════════════════════════════════════════════════════════════════════

class TestSourceId:

    def test_header_wins_over_body(self):
        raw = _body(table="t", payload={"a": 1}, source_id="from-body")
        assert source_router.resolve_source_id(raw, "from-header") == "from-header"

    def test_body_used_without_header(self):
        raw = _body(table="t", payload={"a": 1}, source_id="from-body")
        assert source_router.resolve_source_id(raw, None) == "from-body"

    def test_defaults(self):
        assert source_router.resolve_source_id(_body(table="t", payload={"a": 1}), None) == "default"
        assert source_router.resolve_source_id(b'{"source_id": null}', None) == "default"
        # a non-object body has no source_id; the adapter reports it
        assert source_router.resolve_source_id(b"[1]", None) == "default"

    @pytest.mark.parametrize("value", ["a", "A_b-1.2", "x" * 64, "0", "src.v2", "-", "."])
    def test_valid(self, value):
        assert source_router.validate_source_id(value) == value
        assert source_router.resolve_source_id(b"{}", value) == value

    @pytest.mark.parametrize(
        "value",
        ["", "x" * 65, "has space", "a/b", "a:b", "naïve", "a\nb", "a\n", "a\x00", "tab\t", "*", "a,b"],
    )
    def test_invalid_header_is_400(self, value):
        with pytest.raises(InvalidSourceIdError) as exc:
            source_router.resolve_source_id(b"{}", value)
        assert exc.value.status_code == 400

    @pytest.mark.parametrize("value", ["", "x" * 65, "a b", 123, True, ["a"], {"a": 1}])
    def test_invalid_body_source_id_is_400(self, value):
        raw = json.dumps({"table": "t", "payload": {"a": 1}, "source_id": value}).encode()
        with pytest.raises(InvalidSourceIdError):
            source_router.resolve_source_id(raw, None)

    def test_malformed_json_without_header_is_400(self):
        with pytest.raises(MalformedBodyError):
            source_router.resolve_source_id(b"{oops", None)

    def test_header_makes_the_body_irrelevant_to_source_resolution(self):
        # With a header the body is not parsed by the router (the adapter will report it).
        assert source_router.resolve_source_id(b"{oops", "crm") == "crm"


# ═══════════════════════════════════════════════════════════════════════════════
# adapter selection (SOURCE_ADAPTERS)
# ═══════════════════════════════════════════════════════════════════════════════

class TestAdapterSelection:

    def test_unknown_source_uses_flat_json(self):
        assert isinstance(source_router.select_adapter("never-heard-of-it"), FlatJsonAdapter)
        assert isinstance(source_router.select_adapter("default"), FlatJsonAdapter)

    def test_configured_sources(self, monkeypatch):
        monkeypatch.setattr(
            settings, "source_adapters",
            {"crm": "nested_json", "iot": "key_value", "plain": "flat_json"},
        )
        assert isinstance(source_router.select_adapter("crm"), NestedJsonAdapter)
        assert isinstance(source_router.select_adapter("iot"), KeyValueAdapter)
        assert isinstance(source_router.select_adapter("plain"), FlatJsonAdapter)
        assert isinstance(source_router.select_adapter("other"), FlatJsonAdapter)

    @pytest.mark.parametrize("adapter", [NestedJsonAdapter, KeyValueAdapter])
    def test_stub_adapters_raise_not_implemented(self, adapter):
        with pytest.raises(AdapterNotImplementedError) as exc:
            adapter().normalize(_body(table="t", payload={"a": 1}))
        assert exc.value.status_code == 501
        assert isinstance(exc.value, IngestionError)

    def test_stub_selected_through_settings_raises(self, monkeypatch):
        monkeypatch.setattr(settings, "source_adapters", {"stub-src": "nested_json"})
        raw = _body(table="t", payload={"a": 1})
        sid = source_router.resolve_source_id(raw, "stub-src")
        with pytest.raises(AdapterNotImplementedError):
            source_router.select_adapter(sid).normalize(raw)

    def test_source_adapters_setting_parses_json_env(self, monkeypatch):
        monkeypatch.setenv("SOURCE_ADAPTERS", '{"crm": "nested_json"}')
        assert Settings().source_adapters == {"crm": "nested_json"}

    def test_source_adapters_rejects_unknown_adapter_name(self, monkeypatch):
        monkeypatch.setenv("SOURCE_ADAPTERS", '{"crm": "xml"}')
        with pytest.raises(Exception):
            Settings()


# ═══════════════════════════════════════════════════════════════════════════════
# schema_normalizer
# ═══════════════════════════════════════════════════════════════════════════════

def _np(table, payload, source="default") -> NormalizedPayload:
    return NormalizedPayload(target_table=table, payload=payload, source_id=source)


class TestSchemaNormalizer:

    def test_valid_is_returned_unchanged(self):
        n = _np("orders_2", {"b": 1, "a": None}, "crm")
        got = schema_normalizer.validate(n)
        assert got == n and list(got.payload) == ["b", "a"]

    def test_table_and_top_level_keys_are_lower_cased(self):
        value = {"innerKey": 1, "innerkey": 2, "not an identifier": [{"Deep": 1}]}
        n = _np("Orders", {"userName": value, "QTY": 1})
        got = schema_normalizer.validate(n)
        assert got.target_table == "orders"
        assert got.payload == {"username": value, "qty": 1}
        assert got.payload["username"] is value          # nested keys are data
        assert list(n.payload) == ["userName", "QTY"]    # the input is not modified

    @pytest.mark.parametrize("key", [
        "", " ", "1a", "a b", "a-b", "a.b", "a\n", "\n", "a\x00", "ünï", "K\u212a", 'q"t', "$1", "a;",
        "note TEXT; DROP TABLE demo_victim; --", "k" * 64,
    ])
    def test_unsafe_key_is_named(self, key):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np("t", {"ok": 1, key: 1}))
        assert exc.value.status_code == 422
        assert repr(key) in exc.value.detail

    def test_a_huge_key_is_cut_in_the_message(self):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np("t", {"k" * 100_000: 1}))
        assert len(exc.value.detail) < 300

    def test_63_characters_is_the_limit(self):
        schema_normalizer.validate(_np("t" * 63, {"k" * 63: 1}))
        with pytest.raises(PayloadValidationError):
            schema_normalizer.validate(_np("t" * 64, {"a": 1}))

    @pytest.mark.parametrize("keys", [("userName", "username"), ("A", "a"), ("aB", "x", "Ab")])
    def test_keys_that_collide_after_lower_casing(self, keys):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np("t", dict.fromkeys(keys, 1)))
        assert repr(keys[0]) in exc.value.detail and repr(keys[-1]) in exc.value.detail

    @pytest.mark.parametrize("table", ["ingestion_jobs", "Schema_Migration_Log", "pg_authid"])
    def test_system_tables_are_rejected(self, table):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np(table, {"a": 1}))
        assert "system table" in exc.value.detail

    @pytest.mark.parametrize("table", ["a", "_x", "Orders", "t1", "a_b_c"])
    def test_valid_identifiers(self, table):
        schema_normalizer.validate(_np(table, {"a": 1}))

    @pytest.mark.parametrize("table", [None, "", "   ", 5, ["t"], {"a": 1}])
    def test_missing_or_non_string_table(self, table):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np(table, {"a": 1}))
        assert exc.value.status_code == 422
        assert exc.value.detail == "Field 'table' must be a non-empty string."

    @pytest.mark.parametrize(
        "table", ["1abc", "has space", "a-b", "a.b", "orders; DROP TABLE x", "a\n", "ünï", 'q"t']
    )
    def test_unsafe_identifier(self, table):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np(table, {"a": 1}))
        assert exc.value.status_code == 422
        assert "not safe" in exc.value.detail

    @pytest.mark.parametrize("payload", [None, {}, [], [1], "x", 5, True])
    def test_missing_empty_or_non_dict_payload(self, payload):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np("t", payload))
        assert exc.value.status_code == 422
        assert exc.value.detail == "Field 'payload' must be a non-empty object."

    def test_table_is_checked_before_payload(self):
        with pytest.raises(PayloadValidationError) as exc:
            schema_normalizer.validate(_np("", {}))
        assert "'table'" in exc.value.detail

    def test_returns_dataclass(self):
        assert schema_normalizer.NormalizedPayload is NormalizedPayload
        with pytest.raises(Exception):
            _np("t", {"a": 1}).source_id = "x"  # frozen


# ═══════════════════════════════════════════════════════════════════════════════
# Settings / .env.example
# ═══════════════════════════════════════════════════════════════════════════════

class TestGatewaySettings:

    def test_defaults(self):
        f = Settings.model_fields
        assert f["rate_limit_per_minute"].default == 100
        assert f["rate_limit_burst"].default == 20
        assert f["rate_limit_burst_window_s"].default == 10
        assert f["idempotency_req_ttl_s"].default == 86400
        assert f["idempotency_inflight_ttl_s"].default == 300
        assert f["idempotency_ddl_ttl_s"].default == 3600
        assert f["max_queue_depth"].default == 500
        assert f["worker_count"].default == 4
        assert f["source_adapters"].default == {}

    def test_env_example_documents_every_gateway_setting(self):
        text = (pathlib.Path(__file__).resolve().parent.parent / ".env.example").read_text()
        for name in (
            "RATE_LIMIT_PER_MINUTE", "RATE_LIMIT_BURST", "RATE_LIMIT_BURST_WINDOW_S",
            "IDEMPOTENCY_REQ_TTL_S", "IDEMPOTENCY_INFLIGHT_TTL_S", "IDEMPOTENCY_DDL_TTL_S",
            "MAX_QUEUE_DEPTH", "WORKER_COUNT", "SOURCE_ADAPTERS",
        ):
            assert f"{name}=" in text, name
