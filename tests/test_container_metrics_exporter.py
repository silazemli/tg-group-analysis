import pytest

from tg_group_analysis.container_metrics_exporter import working_set_bytes


def test_working_set_bytes_uses_inactive_file() -> None:
    assert working_set_bytes(
        {"memory_stats": {"usage": 1000, "stats": {"inactive_file": 250}}}
    ) == 750


def test_working_set_bytes_supports_legacy_inactive_file_key() -> None:
    assert working_set_bytes(
        {"memory_stats": {"usage": 1000, "stats": {"total_inactive_file": 250}}}
    ) == 750


def test_working_set_bytes_requires_inactive_file_metric() -> None:
    with pytest.raises(ValueError, match="inactive file memory"):
        working_set_bytes({"memory_stats": {"usage": 1000, "stats": {}}})
