import json
import logging
from datetime import UTC, datetime

from tg_group_analysis.logging_setup import JsonFormatter


def test_json_formatter_includes_structured_fields(monkeypatch) -> None:
    monkeypatch.setenv("TG_SERVICE_NAME", "api")
    record = logging.LogRecord(
        "tg-group-analysis",
        logging.WARNING,
        __file__,
        1,
        "Request failed",
        (),
        None,
    )
    record.event = "request.failed"
    record.task_id = "run-123"

    payload = json.loads(JsonFormatter().format(record))

    assert payload == {
        "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
        "level": "WARNING",
        "service": "api",
        "event": "request.failed",
        "task_id": "run-123",
        "message": "Request failed",
    }


def test_json_formatter_identifies_uvicorn_access_events() -> None:
    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        __file__,
        1,
        "GET / HTTP/1.1",
        (),
        None,
    )

    payload = json.loads(JsonFormatter().format(record))

    assert payload["event"] == "http.access"
