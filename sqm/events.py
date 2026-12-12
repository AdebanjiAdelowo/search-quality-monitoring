"""One row per search impression with attributed outcomes."""

import hashlib
import random
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

LANGUAGES = ("en", "es", "ja")
CATEGORIES = ("electronics", "home", "clothing")
SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("day", pa.string()),
        ("user_id", pa.string()),
        ("source", pa.string()),
        ("language", pa.string()),
        ("category", pa.string()),
        ("query_terms", pa.int64()),
        ("results", pa.int64()),
        ("clicked", pa.bool_()),
        ("cart", pa.bool_()),
        ("purchased", pa.bool_()),
        ("latency_ms", pa.float64()),
        ("error", pa.bool_()),
        ("missing_attribute", pa.bool_()),
    ]
)


def write_partition(table, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{uuid4().hex}.tmp")
    try:
        pq.write_table(table, temporary)
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)


def generate(day, count=1200, seed=41, degraded=False, *, shift=None, start=0):
    date.fromisoformat(day)
    query_shift = degraded or shift == "query"
    catalogue_shift = degraded or shift == "catalogue"
    latency_shift = degraded or shift == "latency"
    rng = random.Random(f"{seed}:{day}:{start}" if start else f"{seed}:{day}")
    rows = []
    for i in range(start, start + count):
        language = rng.choices(LANGUAGES, [5, 3, 2] if not query_shift else [2, 3, 5])[0]
        category = rng.choice(CATEGORIES)
        error = rng.random() < (0.06 if degraded else 0.01)
        results = 0 if error or rng.random() < (0.2 if degraded else 0.04) else rng.randint(1, 50)
        clicked = bool(results) and rng.random() < 0.32
        cart = clicked and rng.random() < 0.28
        rows.append(
            dict(
                event_id=hashlib.sha256(f"{day}:{i}".encode()).hexdigest(),
                day=day,
                user_id=f"user-{i % 800}",
                source="synthetic",
                language=language,
                category=category,
                query_terms=rng.randint(1, 7 if query_shift else 5),
                results=results,
                clicked=clicked,
                cart=cart,
                purchased=cart and rng.random() < 0.5,
                latency_ms=round(rng.lognormvariate(5.3 if latency_shift else 4.7, 0.3), 3),
                error=error,
                missing_attribute=rng.random() < (0.22 if catalogue_shift else 0.04),
            )
        )
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def ingest(root, day, spark=None):
    """Replace one complete input-date snapshot atomically after validation."""
    date.fromisoformat(day)
    paths = sorted((root / "raw" / day).glob("*.parquet"))
    if not paths:
        raise FileNotFoundError(f"No input files for {day}")
    for path in paths:
        if pq.read_schema(path) != SCHEMA:
            raise ValueError(f"Unexpected schema in {path}")
    destination = root / "clean" / f"{day}.parquet"
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as work:
        stage = Path(work) / "snapshot.parquet"
        with duckdb.connect(
            config={"threads": 2, "memory_limit": "512MB", "temp_directory": work}
        ) as db:
            if spark is None:
                db.read_parquet(list(map(str, paths))).create_view("raw_events")
                db.sql("SELECT DISTINCT * FROM raw_events ORDER BY event_id").write_parquet(
                    str(stage)
                )
            else:
                frame = spark.read.parquet(*map(str, paths)).dropDuplicates().orderBy("event_id")
                frame.coalesce(1).write.parquet(str(stage))
                stage = next(stage.glob("part-*.parquet"))
            db.read_parquet(str(stage)).create_view("event_table")
            records = check_rows(db, day)
        stage.replace(destination)
    return {"input_files": len(paths), "unique_events": records}


def validate(table, day):
    if table.schema != SCHEMA:
        raise ValueError("Invalid schema")
    with duckdb.connect() as db:
        db.register("event_table", table)
        check_rows(db, day)


def check_rows(db, day):
    null_expression = " OR ".join(f"{field} IS NULL" for field in SCHEMA.names)
    count, bad, duplicates = db.execute(
        f"""
        SELECT count(*), count(*) FILTER (WHERE {null_expression}
            OR day <> ? OR source <> 'synthetic'
            OR language NOT IN ('en','es','ja')
            OR category NOT IN ('electronics','home','clothing')
            OR length(event_id) = 0 OR length(user_id) = 0
            OR NOT isfinite(latency_ms) OR latency_ms < 0 OR query_terms < 1 OR results < 0
            OR (clicked AND results = 0) OR (cart AND NOT clicked)
            OR (purchased AND NOT cart) OR (error AND results > 0)),
            count(*) - count(DISTINCT event_id)
        FROM event_table
        """,
        [day],
    ).fetchone()
    if not count:
        raise ValueError("Empty partition")
    if bad or duplicates:
        raise ValueError(f"{bad} invalid events and {duplicates} conflicting duplicate IDs")
    return count


def aggregate(path: Path):
    with duckdb.connect() as db:
        cursor = db.execute(
            """
            SELECT language, category, count(*) AS impressions,
                avg((results = 0)::INT) AS zero_result_rate, avg(clicked::INT) AS ctr,
                avg(cart::INT) AS cart_rate, avg(purchased::INT) AS conversion_rate,
                avg(error::INT) AS error_rate, avg(missing_attribute::INT) AS missing_attribute_rate,
                quantile_cont(latency_ms, .50) AS p50_ms,
                quantile_cont(latency_ms, .95) AS p95_ms,
                quantile_cont(latency_ms, .99) AS p99_ms
            FROM read_parquet(?)
            GROUP BY GROUPING SETS ((), (language), (category), (language, category))
            ORDER BY language NULLS FIRST, category NULLS FIRST
        """,
            [str(path)],
        )
        names = [col[0] for col in cursor.description]
        return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
