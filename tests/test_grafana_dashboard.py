"""
tests/test_grafana_dashboard.py
───────────────────────────────
The provisioned Grafana dashboard and the Prometheus alert rules only query metrics the
code defines, and Prometheus scrapes both processes.  No Grafana or Prometheus needed, so
no PromQL is executed here.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from app.config import Settings
from app.observability import metrics

REPO_ROOT = Path(__file__).resolve().parent.parent
INFRA = REPO_ROOT / "infra"
BOARD = json.loads(
    (INFRA / "grafana/provisioning/dashboards/json/driftengine.json").read_text())

# PromQL words that are not metric names and are not followed by "(".
_KEYWORDS = {"by", "without", "on", "ignoring", "and", "or", "unless"}

_SUFFIXES = {"counter": ["_total"], "gauge": [""], "histogram": ["_bucket", "_sum", "_count"]}


def _defined() -> set[str]:
    return {
        family.name + suffix
        for registry in (metrics.API_REGISTRY, metrics.WORKER_REGISTRY)
        for family in registry.collect()
        for suffix in _SUFFIXES[family.type]
    }


def _queried(expr: str) -> set[str]:
    """Metric names in a PromQL expression."""
    expr = re.sub(r'\{[^}]*\}|\[[^\]]*\]|"[^"]*"', "", expr)           # selectors, ranges
    expr = re.sub(r"\b(by|without)\s*\([^)]*\)", "", expr)             # grouping labels
    names = re.findall(r"(?<![\w$.])([A-Za-z_]\w*)\b(?!\s*\()", expr)
    return set(names) - _KEYWORDS


EXPRESSIONS = [
    (panel["title"], target["expr"])
    for panel in BOARD["panels"] for target in panel.get("targets", [])
]


@pytest.mark.parametrize("title, expr", EXPRESSIONS, ids=[t for t, _ in EXPRESSIONS])
def test_every_queried_metric_exists(title, expr):
    names = _queried(expr)
    assert names, expr
    assert names <= _defined(), names - _defined()


def test_the_name_check_catches_an_unknown_metric():
    assert _queried('sum by (a) (rate(no_such_total{a="b"}[5m]))') == {"no_such_total"}
    assert "no_such_total" not in _defined()


def test_three_sections():
    assert [p["title"] for p in BOARD["panels"] if p["type"] == "row"] == [
        "Ingestion Pipeline Health", "Schema Drift Activity", "Resilience State"]


def test_panels_have_unique_ids_and_use_the_provisioned_datasource():
    ids = [p["id"] for p in BOARD["panels"]]
    assert len(ids) == len(set(ids))
    datasource = (INFRA / "grafana/provisioning/datasources/prometheus.yml").read_text()
    for panel in BOARD["panels"]:
        if panel["type"] != "row":
            assert f"uid: {panel['datasource']['uid']}" in datasource


def test_prometheus_scrapes_both_processes():
    config = (INFRA / "prometheus/prometheus.yml").read_text()
    assert 'targets: ["app:8000"]' in config
    port = Settings.model_fields["worker_metrics_port"].default
    assert f'targets: ["worker:{port}"]' in config


# ── Alert rules ───────────────────────────────────────────────────────────────

RULES = [
    rule for group in yaml.safe_load((INFRA / "prometheus/alerts.yml").read_text())["groups"]
    for rule in group["rules"]
]


def test_prometheus_loads_the_rules_file():
    path = "/etc/prometheus/alerts.yml"
    config = yaml.safe_load((INFRA / "prometheus/prometheus.yml").read_text())
    assert config["rule_files"] == [path]
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text())
    assert f"./infra/prometheus/alerts.yml:{path}:ro" in compose["services"]["prometheus"]["volumes"]


@pytest.mark.parametrize("rule", RULES, ids=lambda r: r["alert"])
def test_alert_rule(rule):
    assert set(rule) <= {"alert", "expr", "for", "labels", "annotations"}
    assert _queried(rule["expr"]) <= _defined()
    grouped = re.search(r"by \(([^)]*)\)", rule["expr"])[1].replace(" ", "").split(",")
    used = set(re.findall(r"\$labels\.(\w+)", " ".join(rule["annotations"].values())))
    assert used <= set(grouped)


def test_a_failed_dead_letter_write_shows_on_the_worker_with_its_first_occurrence():
    """The rule compares the counter with 0, so it needs no second failure to fire."""
    from prometheus_client import generate_latest

    assert [r["expr"] for r in RULES if r["alert"] == "DeadLetterWriteFailed"] == [
        "sum by (table, failure_reason) (dlq_write_failures_total) > 0"]
    metrics.record_dlq_write_failure("alert_rule_test", "TYPE_CONFLICT")
    text = generate_latest(metrics.WORKER_REGISTRY).decode()
    assert re.search(r'dlq_write_failures_total\{failure_reason="TYPE_CONFLICT",'
                     r'table="(alert_rule_test|other)"\} [1-9]', text)


def test_every_published_port_is_loopback_only():
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text())
    ports = [p for service in compose["services"].values() for p in service.get("ports", [])]
    assert len(ports) == 5
    assert all(str(p).startswith("127.0.0.1:") for p in ports)
