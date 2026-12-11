# Search Quality Monitoring and Experimentation

A CPU-only reference platform for daily search-quality monitoring and evidence-based release reviews. It combines lexical ranking against public Amazon ESCI relevance judgments with synthetic search impressions, controlled degradation scenarios, and simulated user-randomized experiments. All behavioral and experiment reports identify their source as synthetic. Deployment recommendations are advisory and simulation-only.

## Quick start

Requires Python 3.11 and uv. The lightweight path uses DuckDB and Arrow on a single machine.

```bash
uv sync --locked
uv run --no-sync python -m sqm.pipeline run 2025-01-01 --days 8 --degrade-final
uv run --no-sync python -m sqm.pipeline benchmark
uv run --no-sync python -m streamlit run sqm/dashboard.py
```

Serve reports in a separate terminal with `uv run --no-sync python -m uvicorn sqm.api:app`. The API exposes `GET /health`, `GET /reports`, and `GET /reports/{YYYY-MM-DD}`. `SQM_DATA` selects the local data root. The CLI also accepts `--root` before the subcommand.

## Public relevance benchmark

The [Amazon Shopping Queries Dataset](https://github.com/amazon-science/esci-data) is published under Apache 2.0. The downloader pins the release to a Git commit and checks both files against the repository's LFS SHA-256 digests. The full download needs about 1.16 GB of disk, with room for query spill. Pass `--judgments-only` for the 51 MB profile, which builds product text from training queries and evaluates against the held-out test split. DuckDB's configured benchmark memory limit is 768 MB. The run selects up to 60 test queries per locale and ranks already judged products using token overlap and a weighted lexical candidate. It measures candidate re-ranking. Recall counts Exact products and NDCG uses graded ESCI judgments. See the [technical report](docs/technical-report.md) for formulas and interpretation.

```bash
uv run --no-sync python scripts/fetch_esci.py --judgments-only
uv run --no-sync python scripts/project_esci.py
uv run --no-sync python -m sqm.pipeline run 2025-01-08 --degrade-final
```

The projection fetches about 146 MB of official catalogue columns on a fresh checkout. It checks the pinned server ETag, returned ranges and projected row count. The full downloader also verifies the whole-file SHA-256.

With judgments only, the release report records missing catalogue evidence. With no judgments, behavioral monitoring and experiment simulation remain available and the gate records missing relevance evidence. Parquet inputs, cached environments, and generated reports stay local.

## Spark and Airflow

Use a native JDK 11 or 17 and set `JAVA_HOME` to its root. Spark uses two local workers, a 512 MiB driver heap, and a single date snapshot per invocation. Use the same entry points with either engine.

```bash
uv sync --locked --extra spark --extra airflow
export SPARK_LOCAL_IP=127.0.0.1
uv run --no-sync python -m sqm.pipeline run 2025-01-08 --engine spark --degrade-final
export AIRFLOW_HOME="$PWD/airflow-home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export PYTHONPATH="$PWD"
export SQM_DATA="$PWD/data"
uv run --no-sync airflow standalone
```

Airflow's daily UTC DAG derives each partition from the data interval and allows one active run. It retries failed tasks twice with exponential backoff and blocks downstream publication on failed dependencies. Failed tasks and exceptions are visible in Airflow. After a successful earlier-date correction, rerun affected later intervals to refresh rolling references. Use Airflow's explicit backfill flow with an unpaused DAG and a bounded range, or use the local CLI:

```bash
uv run --no-sync airflow backfill create --dag-id search_quality_monitoring \
  --from-date 2025-01-01 --to-date 2025-01-08 --reprocess-behavior completed \
  --max-active-runs 1
```

Compose runs Airflow standalone with local metadata, the API, and the dashboard. The Python base image is pinned to a verified multi-platform manifest. Services bind to localhost. Run the lightweight CLI and dashboard if container resources are constrained.

```bash
mkdir -p data
docker compose config --quiet
docker compose up --build
```

On an ARM64 Docker engine, `sh scripts/container-smoke.sh` builds an isolated Compose stack on alternate localhost ports, triggers a Spark interval through the scheduler, checks the services and report, and stops the smoke services.

## Metrics and review policy

| Evidence | Contents |
| --- | --- |
| Public offline judgments | Recall@10, NDCG@10, language and query-length splits, missing title, brand and color counts |
| Synthetic daily search | Impressions, zero-result rate, CTR, cart and conversion rates, error rate, missing-attribute exposure rate, p50/p95/p99 latency, language and product category |
| Synthetic detection benchmark | PSI, Jensen-Shannon divergence, corrected distribution tests, rolling control limits and CUSUM |
| Synthetic experiment | A/A, lift, loss, sample-ratio mismatch, latency regression and segment harm, with user-level effects and intervals |
| Advisory release policy | Relevance, integrity, SRM, usable sample size, conversion interval, latency and error bounds, and a multiplicity-adjusted segment check |

Override decision thresholds with `SQM_POLICY=/absolute/path/to/policy.json`. An example override is `{"min_conversion_gain": 0.005, "max_latency_increase_ms": 8}`. Reports retain the interpreted policy and the outcome of every check.

## Verification

```bash
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv run --no-sync python -m pytest -q
```

Tests do not require external data, GPU or outbound network. Install both extras to include Spark and DAG checks. See the [architecture](docs/architecture.md) and [technical report](docs/technical-report.md).

Dataset reference by Reddy et al., *Shopping Queries Dataset: A Large-Scale ESCI Benchmark for Improving Product Search*, 2022. [Paper](https://arxiv.org/abs/2206.06588)
