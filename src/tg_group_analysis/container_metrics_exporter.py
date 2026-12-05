from __future__ import annotations

import http.client
import json
import logging
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import quote

from prometheus_client import start_http_server
from prometheus_client.core import REGISTRY, GaugeMetricFamily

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


def volume_usage_bytes(
    volume_name: str, volumes_path: str = "/host/volumes"
) -> int:
    volume_path = os.path.join(volumes_path, volume_name, "_data")
    total_bytes = 0
    pending_paths = [volume_path]
    while pending_paths:
        current_path = pending_paths.pop()
        try:
            with os.scandir(current_path) as entries:
                for entry in entries:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            pending_paths.append(entry.path)
                        elif entry.is_file(follow_symlinks=False):
                            file_stat = entry.stat(follow_symlinks=False)
                            total_bytes += getattr(
                                file_stat,
                                "st_blocks",
                                (file_stat.st_size + 511) // 512,
                            ) * 512
                    except OSError:
                        continue
        except OSError:
            continue
    return total_bytes


def compose_volume_names(project: str) -> list[str]:
    volumes = docker_get("/volumes")
    return sorted(
        volume["Name"]
        for volume in volumes.get("Volumes") or []
        if (volume.get("Labels") or {}).get(PROJECT_LABEL) == project
        and volume.get("Name")
    )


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
        volume_usage = GaugeMetricFamily(
            "docker_volume_usage_bytes",
            "Total size of regular files in a Docker volume.",
            labels=["volume"],
        )
        for volume_name in compose_volume_names(project):
            volume_usage.add_metric(
                [volume_name], float(volume_usage_bytes(volume_name))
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
        yield volume_usage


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
