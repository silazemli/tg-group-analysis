from .logging_setup import JsonFormatter


def main() -> None:
    import uvicorn

    uvicorn.run(
        "tg_group_analysis.app:create_app",
        factory=True,
        host="0.0.0.0",
        port=8000,
        log_config={
            "version": 1,
            "disable_existing_loggers": False,
            "formatters": {"json": {"()": JsonFormatter}},
            "handlers": {
                "json": {
                    "class": "logging.StreamHandler",
                    "formatter": "json",
                    "stream": "ext://sys.stdout",
                }
            },
            "loggers": {
                "uvicorn": {
                    "handlers": ["json"],
                    "level": "INFO",
                    "propagate": False,
                },
                "uvicorn.error": {
                    "handlers": ["json"],
                    "level": "INFO",
                    "propagate": False,
                },
                "uvicorn.access": {
                    "handlers": ["json"],
                    "level": "INFO",
                    "propagate": False,
                },
            },
        },
    )
