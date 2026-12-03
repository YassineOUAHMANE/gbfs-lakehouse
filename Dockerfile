FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster/home \
    GBFS_PROJECT_ROOT=/app \
    DATA_DIR=/data

WORKDIR /app

# Dependencies first, in their own layer: a code change does not reinstall them.
# An empty package stands in for src/ so that pip can resolve the project's dependencies.
COPY pyproject.toml README.md constraints.txt ./
RUN mkdir -p src/gbfs_lakehouse && touch src/gbfs_lakehouse/__init__.py \
    && pip install --upgrade pip && pip install -c constraints.txt . \
    && rm -rf src build

COPY src ./src
RUN pip install --no-deps --force-reinstall .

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
