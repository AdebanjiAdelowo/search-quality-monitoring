FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir uv==0.11.16
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,id=search-quality-monitoring-uv,target=/root/.cache/uv uv sync --locked --no-dev --extra airflow --extra spark
ENV PATH="/app/.venv/bin:$PATH" PYTHONPATH="/app" PYTHONUNBUFFERED=1 \
    SQM_DATA="/data" AIRFLOW_HOME="/airflow" SPARK_LOCAL_IP="127.0.0.1" \
    AIRFLOW__CORE__DAGS_FOLDER="/app/dags" AIRFLOW__CORE__LOAD_EXAMPLES="False"
COPY sqm ./sqm
COPY dags ./dags
