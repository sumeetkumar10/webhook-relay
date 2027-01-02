"""The dashboard is a file that nobody compiles, so these tests compare it with the code."""

import json
import re
from typing import Any

import pytest
from conftest import PROJECT_ROOT
from prometheus_client import CollectorRegistry

from webhook_relay.metrics import ApiMetrics, WorkerMetrics
from webhook_relay.services.queue_metrics import QueueMetrics

DASHBOARD = PROJECT_ROOT / "monitoring" / "grafana" / "dashboards" / "webhook-relay.json"
DATA_SOURCE = {"type": "prometheus", "uid": "prometheus"}
# What section 10 of PLAN.md asks for, with the panel and the metric that show it.
REQUIRED = {
    "accepted events": ("Accepted events", "events_accepted_total"),
    "delivery outcomes": ("Deliveries by outcome", "delivery_outcomes_total"),
    "delivery delay": ("Accepted to succeeded", "accepted_to_succeeded_seconds"),
    "queue depth": ("Queue depth", "queue_deliveries"),
    "age of the oldest due delivery": ("Age of the oldest due delivery", "oldest_due_age_seconds"),
    "in-flight counts": ("In flight and send slots", 'queue_deliveries{state="in_flight"}'),
    "claim duration": ("Claim duration", "claim_duration_seconds"),
    "empty claims": ("Claims by result", "claim_duration_seconds_count"),
    "reclaimed leases": ("Reclaimed leases", "leases_reclaimed_total"),
    "dropped late results": ("Dropped and released", "results_dropped_total"),
}


# Any, because this is the JSON of Grafana.
@pytest.fixture(scope="module")
def panels() -> dict[str, dict[str, Any]]:
    found = json.loads(DASHBOARD.read_text())["panels"]
    return {panel["title"]: panel for panel in found if panel["type"] != "row"}


def queries(panel: dict[str, Any]) -> list[str]:
    return [target["expr"] for target in panel["targets"]]


def known_metrics() -> dict[str, set[str]]:
    """Every name that our processes show, with its labels."""
    queue = CollectorRegistry()
    QueueMetrics(queue)
    known: dict[str, set[str]] = {
        "process_cpu_seconds_total": {"job", "instance"},
        "process_resident_memory_bytes": {"job", "instance"},
        "webhook_relay_queue_deliveries": {"state"},
    }
    for registry in (ApiMetrics().registry, WorkerMetrics().registry, queue):
        for metric in registry.collect():
            labels = {label for sample in metric.samples for label in sample.labels}
            endings = {
                "counter": ("_total",),
                "histogram": ("_bucket", "_count", "_sum"),
            }.get(metric.type, ("",))
            for ending in endings:
                known.setdefault(metric.name + ending, set()).update(labels)
    # These two start without any series.
    known["webhook_relay_http_requests_total"] |= {"method", "route", "status"}
    for ending in ("_bucket", "_count", "_sum"):
        known[f"webhook_relay_http_request_duration_seconds{ending}"] |= {"route", "le"}
    return known


def test_every_metric_and_label_exists(panels: dict[str, dict[str, Any]]) -> None:
    known = known_metrics()
    for title, panel in panels.items():
        for query in queries(panel):
            names = set(re.findall(r"\b(?:webhook_relay|process)_\w+", query))
            assert names <= set(known), title
            allowed = set().union(*(known[name] for name in names))
            for group in re.findall(r"by \(([^)]*)\)", query):
                assert {label.strip() for label in group.split(",")} <= allowed, title
            assert set(re.findall(r"[{,]\s*(\w+)[=!]", query)) <= allowed, title


@pytest.mark.parametrize("item", REQUIRED)
def test_required_panels(panels: dict[str, dict[str, Any]], item: str) -> None:
    title, metric = REQUIRED[item]
    assert any(f"webhook_relay_{metric}" in query for query in queries(panels[title]))


def test_queue_values_are_never_summed(panels: dict[str, dict[str, Any]]) -> None:
    """A second exporter, started by mistake, must not double them."""
    for panel in panels.values():
        for query in queries(panel):
            if re.search(r"queue_deliveries|oldest_due|last_refresh", query):
                assert "max" in query
                assert "sum" not in query


def test_data_source(panels: dict[str, dict[str, Any]]) -> None:
    provisioned = DASHBOARD.parents[1] / "provisioning" / "datasources" / "prometheus.yml"
    assert "uid: prometheus\n" in provisioned.read_text()
    for panel in panels.values():
        assert panel["datasource"] == DATA_SOURCE
        assert all(target["datasource"] == DATA_SOURCE for target in panel["targets"])
