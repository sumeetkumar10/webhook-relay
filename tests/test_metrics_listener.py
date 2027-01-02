"""The port that shows the metrics, and that nothing else does."""

import json
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
from conftest import PROJECT_ROOT, api_settings, running_client
from prometheus_client import CollectorRegistry
from queue_world import QueueWorld, queue_world
from worker_world import until, worker_process, worker_settings

from webhook_relay.api.app import create_app
from webhook_relay.clock import SystemClock
from webhook_relay.metrics import MetricsPortError, listening
from webhook_relay.settings import (
    ConfigurationError,
    DatabaseSettings,
    ExporterSettings,
    WorkerSettings,
    load_settings,
)


@pytest.fixture
async def world(own_database: DatabaseSettings) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, SystemClock()) as world:
        yield world


async def scrape(port: int) -> httpx.Response:
    async with httpx.AsyncClient(trust_env=False) as client:
        return await client.get(f"http://127.0.0.1:{port}/metrics", timeout=5)


async def test_api_shows_metrics_only_on_the_second_port(
    database: DatabaseSettings, unused_tcp_port: int
) -> None:
    app = create_app(api_settings(database, metrics_port=unused_tcp_port))
    async with running_client(app) as client:
        for path in ("/metrics", "/metrics/", "/v1/metrics"):
            assert (await client.get(path)).status_code == 404
        response = await scrape(unused_tcp_port)
        assert response.status_code == 200
        assert 'route="(no route)",status="404"} 3.0' in response.text
        assert "process_cpu_seconds_total" in response.text
    with pytest.raises(httpx.ConnectError):
        await scrape(unused_tcp_port)


async def test_worker_shows_metrics(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path, unused_tcp_port: int
) -> None:
    settings = worker_settings(own_database, world, metrics_port=unused_tcp_port)
    async with worker_process(settings, tmp_path) as worker:
        await until(lambda: "Worker started" in worker.text)
        response = await scrape(unused_tcp_port)
        worker.terminate()
        assert await worker.exit_code(settings.shutdown_seconds()) == 0
    assert "webhook_relay_send_slots 50.0" in response.text


async def test_taken_port_stops_the_start(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path, unused_tcp_port: int
) -> None:
    with listening(CollectorRegistry(), "127.0.0.1", unused_tcp_port):
        app = create_app(api_settings(own_database, metrics_port=unused_tcp_port))
        with pytest.raises(MetricsPortError, match=f"metrics port {unused_tcp_port}"):
            async with running_client(app):
                pass
        settings = worker_settings(own_database, world, metrics_port=unused_tcp_port)
        async with worker_process(settings, tmp_path) as worker:
            assert await worker.exit_code(10) == 1
        assert f"Cannot open the metrics port {unused_tcp_port}" in worker.text


def test_no_listener_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("DATABASE_PASSWORD", "ENCRYPTION_KEY"):
        monkeypatch.setenv(f"WEBHOOK_RELAY_{name}", "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=")
    monkeypatch.delenv("WEBHOOK_RELAY_METRICS_PORT", raising=False)
    settings = load_settings(WorkerSettings)
    assert (settings.metrics_host, settings.metrics_port) == ("127.0.0.1", None)
    monkeypatch.setenv("WEBHOOK_RELAY_METRICS_PORT", "")
    assert load_settings(WorkerSettings).metrics_port is None
    with pytest.raises(ConfigurationError, match="METRICS_PORT"):
        load_settings(ExporterSettings)
    monkeypatch.setenv("WEBHOOK_RELAY_METRICS_PORT", "9200")
    assert load_settings(WorkerSettings).metrics_port == 9200


def test_locust_changes_nothing_in_this_run(request: pytest.FixtureRequest) -> None:
    """Locust brings a pytest plugin, and importing Locust replaces sockets with those of gevent.

    conftest.py checks the same once more after the last test.
    """
    assert not request.config.pluginmanager.has_plugin("locust")
    assert not {"locust", "gevent", "pytest_locust.plugin"} & set(sys.modules)


def test_only_these_ports_are_published() -> None:
    """Metrics never, everything else only on this machine."""
    command = ["docker", "compose", "-f", "compose.yaml", "--profile", "*", "config"]
    environment = {"WEBHOOK_RELAY_DATABASE_PASSWORD": "x", "WEBHOOK_RELAY_ENCRYPTION_KEY": "x"}
    done = subprocess.run(
        [*command, "--format", "json"],
        cwd=PROJECT_ROOT,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin", **environment},
        capture_output=True,
        check=True,
    )
    services = json.loads(done.stdout)["services"]
    ports = {
        (name, port["host_ip"], port["target"])
        for name, service in services.items()
        for port in service.get("ports", [])
    }
    assert ports == {
        ("postgres", "127.0.0.1", 5432),
        ("api", "127.0.0.1", 8000),
        ("prometheus", "127.0.0.1", 9090),
        ("grafana", "127.0.0.1", 3000),
    }
    assert {name for name, service in services.items() if service.get("profiles")} == {
        *("metrics", "prometheus", "grafana"),
    }
    for name in ("api", "worker"):
        assert services[name]["environment"]["WEBHOOK_RELAY_METRICS_PORT"] == "9100"
