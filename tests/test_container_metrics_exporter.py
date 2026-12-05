import pytest

from tg_group_analysis.container_metrics_exporter import (
    ContainerMetricsCollector,
    compose_volume_names,
    volume_usage_bytes,
    working_set_bytes,
)


def test_working_set_bytes_uses_inactive_file() -> None:
    assert working_set_bytes(
        {"memory_stats": {"usage": 1000, "stats": {"inactive_file": 250}}}
    ) == 750


def test_working_set_bytes_supports_legacy_inactive_file_key() -> None:
    assert working_set_bytes(
        {"memory_stats": {"usage": 1000, "stats": {"total_inactive_file": 250}}}
    ) == 750


def test_volume_usage_bytes_sums_regular_files(tmp_path) -> None:
    volume = tmp_path / "project_postgres_data" / "_data"
    nested = volume / "nested"
    nested.mkdir(parents=True)
    (volume / "root.dat").write_bytes(b"root")
    (nested / "nested.dat").write_bytes(b"nested-data")
    assert volume_usage_bytes("project_postgres_data", str(tmp_path)) >= 15


def test_compose_volume_names_filters_by_project(monkeypatch) -> None:
    from tg_group_analysis import container_metrics_exporter

    monkeypatch.setattr(
        container_metrics_exporter,
        "docker_get",
        lambda _path: {
            "Volumes": [
                {"Name": "project_pg", "Labels": {"com.docker.compose.project": "project"}},
                {"Name": "other_pg", "Labels": {"com.docker.compose.project": "other"}},
            ]
        },
    )

    assert compose_volume_names("project") == ["project_pg"]


def test_collector_exports_volume_usage(monkeypatch, tmp_path) -> None:
    from tg_group_analysis import container_metrics_exporter

    volume = tmp_path / "project_data" / "_data"
    volume.mkdir(parents=True)
    (volume / "data.bin").write_bytes(b"volume-data")
    monkeypatch.setenv("DOCKER_COMPOSE_PROJECT", "project")
    monkeypatch.setattr(
        container_metrics_exporter,
        "compose_volume_names",
        lambda _project: ["project_data"],
    )
    monkeypatch.setattr(
        container_metrics_exporter,
        "volume_usage_bytes",
        lambda name: volume_usage_bytes(name, str(tmp_path)),
    )
    monkeypatch.setattr(container_metrics_exporter, "docker_get", lambda _path: [])

    metrics = {metric.name: metric for metric in ContainerMetricsCollector().collect()}

    assert metrics["docker_volume_usage_bytes"].samples[0].value == 512


def test_working_set_bytes_requires_inactive_file_metric() -> None:
    with pytest.raises(ValueError, match="inactive file memory"):
        working_set_bytes({"memory_stats": {"usage": 1000, "stats": {}}})
