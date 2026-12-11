# Architecture

```mermaid
flowchart LR
    Events["Seeded synthetic impressions"] --> Raw["Daily raw Parquet"]
    Raw --> Ingest["Spark or DuckDB ingestion"]
    Ingest --> Clean["Validated daily Parquet"]
    Clean --> Aggregate["DuckDB aggregate metrics"]
    Clean --> Drift["Daily drift comparison"]
    History["Earlier clean partitions"] --> Drift
    ESCI["Pinned Amazon ESCI Parquet"] --> Rank["Lexical reranking and relevance metrics"]
    Simulation["Seeded user randomization and A–F simulation"] --> Review
    Rank --> Review["Advisory release policy"]
    Check["Integrity checks"] --> Review
    Clean --> Check
    Review --> Reports["Atomic dated JSON report"]
    Drift --> Reports
    Aggregate --> Reports
    Reports --> API["FastAPI"]
    Reports --> UI["Streamlit"]
    Airflow["Airflow daily UTC interval"] -. orchestrates .-> Ingest
    Airflow -. orchestrates .-> Reports
```

The same stage functions serve Airflow and the CLI. Atomic replacement publishes each completed local Parquet or JSON file. The Airflow graph serializes active intervals. Schedule Spark workers, Airflow and direct CLI writes to different roots if running concurrent experiments. DuckDB is embedded for bounded local SQL. Airflow standalone uses its own metadata database and shares the report volume with the two readers.
