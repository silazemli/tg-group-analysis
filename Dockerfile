FROM python:3.13-slim

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
COPY config ./config
COPY alembic.ini alembic.ini
COPY alembic ./alembic
RUN pip install --no-cache-dir --upgrade pip uv && uv sync --frozen --no-dev

ENV PATH="/app/.venv/bin:$PATH"
EXPOSE 8000
CMD ["tg-group-analysis"]
