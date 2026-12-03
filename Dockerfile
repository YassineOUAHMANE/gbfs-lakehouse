FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster/home \
    GBFS_PROJECT_ROOT=/app \
    DATA_DIR=/data

WORKDIR /app

# Dependencies first for layer caching.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --upgrade pip && pip install .

COPY dbt ./dbt
COPY config ./config
COPY docker/dagster.yaml ${DAGSTER_HOME}/dagster.yaml

# Build the dbt manifest at image build time so Dagster loads instantly.
RUN cd dbt && dbt parse --profiles-dir . \
    && useradd --create-home --uid 1000 dagster \
    && mkdir -p /data ${DAGSTER_HOME} \
    && chown -R dagster /data ${DAGSTER_HOME} /app/dbt

USER dagster
EXPOSE 3000

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "gbfs_lakehouse.definitions"]
