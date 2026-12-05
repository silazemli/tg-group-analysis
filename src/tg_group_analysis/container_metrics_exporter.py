from __future__ import annotations

import http.client
import json
import logging
import os
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import quote

from prometheus_client import start_http_server
from prometheus_client.core import GaugeMetricFamily, REGISTRY

DOCKER_SOCKET = "/var/run/docker.sock"
DOCKER_API_VERSION = "v1.41"
PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"

logger = logging.getLogger(__name__)


class DockerSocketConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(DOCKER_SOCKET)


def docker_get(path: str) -> Any:
    connection = DockerSocketConnection("localhost", timeout=10)
    try:
        connection.request("GET", f"/{DOCKER_API_VERSION}{path}")
        response = connection.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError(
                f"Docker API GET {path} returned {response.status}: "
                f"{body.decode(errors='replace')}"
            )
        return json.loads(body)
    finally:
        connection.close()


def working_set_bytes(stats: dict[str, Any]) -> int:
    memory_stats = stats["memory_stats"]
    usage = memory_stats["usage"]
    stats_values = memory_stats.get("stats", {})
    inactive = stats_values.get(
        "inactive_file", stats_values.get("total_inactive_file")
    )
    if inactive is None:
        raise ValueError("Docker stats did not include inactive file memory")
    return max(usage - inactive, 0)


def container_working_set(container: dict[str, Any]) -> int:
    stats = docker_get(
        f"/containers/{quote(container['Id'], safe='')}/stats?stream=false"
    )
    return working_set_bytes(stats)


class ContainerMetricsCollector:
    def collect(self):
        project = os.environ.get("DOCKER_COMPOSE_PROJECT", "tg-group-analysis")
        containers = docker_get("/containers/json?all=0&size=1")

        writable_layer = GaugeMetricFamily(
            "docker_container_writable_layer_bytes",
            "Writable filesystem layer size for a running Compose container.",
            labels=["name", "service"],
        )
        memory_working_set = GaugeMetricFamily(
            "docker_container_memory_working_set_bytes",
            "Working-set memory usage for a running Compose container.",
            labels=["name", "service"],
        )

        selected = [
            container
            for container in containers
            if (container.get("Labels") or {}).get(PROJECT_LABEL) == project
        ]
        with ThreadPoolExecutor(max_workers=min(16, max(1, len(selected)))) as pool:
            memory_values = list(pool.map(container_working_set, selected))

        for container, memory_bytes in zip(selected, memory_values):
            labels = container.get("Labels") or {}
            names = container.get("Names") or []
            if not names or container.get("SizeRw") is None:
                raise ValueError("Docker container response omitted name or SizeRw")
            name = names[0].lstrip("/")
            service = labels.get(SERVICE_LABEL, name)

            writable_layer.add_metric(
                [name, service], float(container["SizeRw"])
            )
            memory_working_set.add_metric(
                [name, service], float(memory_bytes)
            )

        yield writable_layer
        yield memory_working_set


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    REGISTRY.register(ContainerMetricsCollector())
    _, thread = start_http_server(9400, addr="0.0.0.0", registry=REGISTRY)
    logger.info("Container metrics exporter listening on port 9400")
    try:
        while thread.is_alive():
            time.sleep(60)
    except KeyboardInterrupt:
        logger.info("Container metrics exporter stopped")


if __name__ == "__main__":
    main()
