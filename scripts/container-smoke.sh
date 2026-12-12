#!/bin/sh
# Exercise the real Airflow scheduler, Spark, API and dashboard on the local ARM64 engine.
set -eu

cd "$(dirname "$0")/.."
mkdir -p data
SQM_HOST_DATA=$(mktemp -d "$PWD/data/compose-smoke.XXXXXX")
SQM_AIRFLOW_PORT=${SQM_AIRFLOW_PORT:-18080}
SQM_API_PORT=${SQM_API_PORT:-18000}
SQM_DASHBOARD_PORT=${SQM_DASHBOARD_PORT:-18501}
SQM_RETRY_SECONDS=${SQM_RETRY_SECONDS:-30}
export SQM_RETRY_SECONDS
export SQM_HOST_DATA SQM_AIRFLOW_PORT SQM_API_PORT SQM_DASHBOARD_PORT
mkdir -p "$SQM_HOST_DATA/esci"
for input in examples.parquet products_projection.parquet products.parquet; do
    if [ -f "data/esci/$input" ]; then
        ln "data/esci/$input" "$SQM_HOST_DATA/esci/$input"
    fi
done
project="sqm-smoke-$(basename "$SQM_HOST_DATA" | tr '[:upper:]' '[:lower:]' | cut -d. -f2)"
dag=search_quality_monitoring
day=2025-01-08
logical_date="${day}T00:00:00+00:00"

compose() { docker compose --project-name "$project" "$@"; }
airflow() { compose exec -T airflow airflow "$@"; }
wait_for() {
    attempt=0
    until "$@"; do
        attempt=$((attempt + 1))
        if [ "$attempt" -ge 60 ]; then
            echo "Timed out waiting for $*" >&2
            return 1
        fi
        sleep 3
    done
}

compose config --quiet
compose build airflow
test "$(docker image inspect search-quality-monitoring:local --format '{{.Os}}/{{.Architecture}}')" = linux/arm64
trap 'compose stop' EXIT
compose up -d --no-build

wait_for curl -fsS -o /dev/null "http://127.0.0.1:$SQM_API_PORT/health"
wait_for curl -fsS -o /dev/null "http://127.0.0.1:$SQM_DASHBOARD_PORT/_stcore/health"
wait_for curl -fsS -o /dev/null "http://127.0.0.1:$SQM_AIRFLOW_PORT/api/v2/monitor/health"
dag_available() { airflow dags details "$dag" >/dev/null 2>&1; }
wait_for dag_available
airflow dags unpause --yes "$dag"
airflow backfill create --dag-id "$dag" --from-date "$logical_date" --to-date "$logical_date" --max-active-runs 1
report_ready() {
    curl -fsS "http://127.0.0.1:$SQM_API_PORT/reports/$day" -o "$SQM_HOST_DATA/api-report.json" 2>/dev/null
}
wait_for report_ready
dag_succeeded() { airflow dags state "$dag" "$logical_date" 2>/dev/null | grep -qx success; }
wait_for dag_succeeded
compose exec -T api python - "$day" <<'PY'
import json
import sys
from pathlib import Path

day = sys.argv[1]
root = Path("/data")
report = json.loads((root / "api-report.json").read_text())
assert report["day"] == day
assert report["behavioral_source"] == "synthetic"
assert report["integrity"] == {"passed": True, "rows": 1200}
assert set(report["experiments"]) == set("ABCDEF")
assert all(item["advisory"] for item in report["decisions"].values())
if (root / "esci" / "examples.parquet").is_file():
    assert report["relevance"]["rankings"][0]["queries"] == 180
print("Verified ARM64 Compose services and the Spark DAG report")
PY
python3 scripts/scheduler_recovery.py --project "$project" --data "$SQM_HOST_DATA" \
    --day "$day" --out evidence/reliability.json
printf 'Smoke artifacts saved under %s\n' "$SQM_HOST_DATA"
