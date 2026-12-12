# Limitations

## Data

- Behavioral events, experiments and drift scenarios are synthetic. They test the method and the software, and they establish no business effect.
- Relevance uses 180 ESCI test queries chosen by query ID, 60 per locale. Only already judged products are ranked, so the benchmark measures re-ranking and not retrieval. Five of the 180 queries have two terms or fewer.
- The weighted ranker scores lower than plain token overlap with catalogue text. It is a simple lexical candidate that exercises the gate, not a recommended ranker.

## Statistics

- Simulated users are independent, with one observation each. Repeat visits, interference, novelty effects and ratio metrics are not modelled.
- Welch intervals rely on large samples. Sequential monitoring is not supported, and checking results early would inflate false positives.
- The measured unsafe GO rate in the segment-harm scenario is 0.6%, with a 95% interval of 0.3% to 1.3%. A true rate slightly above the 1% target is not excluded.
- Experiment validation fixed offline relevance at passing values. The rates are conditional on that.
- The offline relevance check compares point estimates. The paired interval is reported but does not affect the decision.

## Drift

- Validation used a fixed reference. The daily monitor uses a rolling seven-day reference, which absorbs slow drift and can be contaminated by earlier incidents.
- Seasonality, correlated users and changing traffic volume were not simulated.
- Relevance drift was validated on simulated per-query NDCG, but daily events carry no relevance field. The daily monitor therefore does not detect relevance degradation.

## Engineering

- Spark runs in local mode and performs ingestion only. Cluster behavior is untested.
- Airflow runs standalone with SQLite metadata. There is no authentication design, high availability, alert delivery or deployment path.
- Decisions are advisory and are never executed.

## Licensing

| Component | License |
| --- | --- |
| Amazon Shopping Queries Dataset (ESCI) | Apache 2.0 |
| Spark, Airflow, PyArrow, Streamlit | Apache 2.0 |
| DuckDB, FastAPI, Ruff, pytest | MIT |
| NumPy, SciPy, pandas, Uvicorn, HTTPX, psutil | BSD 3-Clause, with additional permissive terms for bundled NumPy code |
| OpenJDK runtime in the container image | GPL 2.0 with Classpath Exception |

The repository contains no ESCI rows. It stores aggregate metrics only. Transitive dependencies are pinned in `uv.lock` and were not individually reviewed.
