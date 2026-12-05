import os
from pathlib import Path

from alembic.config import Config

from alembic import command

# Force a separate SQLite database before application modules are imported.
os.environ["DATABASE_URL"] = "sqlite:///./tg_group_analysis_test.db"
os.environ["DEMO_MODE"] = "true"
os.environ["COOKIE_SECURE"] = "false"
os.environ.setdefault("SESSION_SECRET", "test-only-session-secret")
os.environ.setdefault("METRICS_TOKEN", "test-only-metrics-token")

project_root = Path(__file__).resolve().parents[1]
alembic_config = Config(str(project_root / "alembic.ini"))
command.upgrade(alembic_config, "head")
