FROM python:3.12.10-slim

COPY --from=ghcr.io/astral-sh/uv:0.10.2 /uv /uvx /bin/

RUN groupadd -r dbt && useradd -r -g dbt -m dbt

# Install pinned dependencies outside /workspace so host bind mounts never
# shadow the container virtual environment on Windows or Linux.
WORKDIR /opt/dbt-deps
COPY pyproject.toml uv.lock ./

ENV UV_PROJECT_ENVIRONMENT=/opt/venv
RUN uv sync --frozen --no-install-project \
    && chown -R dbt:dbt /opt/venv /opt/dbt-deps

WORKDIR /workspace/dbt_lakehouse

ENV PATH="/opt/venv/bin:$PATH" \
    DBT_TARGET_PATH=/tmp/dbt-target \
    DBT_LOG_PATH=/tmp/dbt-logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=False \
    PYTHONDONTWRITEBYTECODE=1

USER dbt
