"""Shared entry points for local execution and the Airflow DAG."""

import argparse
import json
import os
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq

from sqm.drift import benchmark, monitor
from sqm.events import aggregate, generate, ingest, validate, write_partition
from sqm.experiment import SCENARIOS, calibration, simulate
from sqm.gates import Policy, decide
from sqm.relevance import evaluate


def root_directory():
    return Path(os.getenv("SQM_DATA", "data")).resolve()


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{uuid4().hex}.json")
    try:
        temporary.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
    return value


def spark_session():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master(f"local[{int(os.getenv('SQM_SPARK_WORKERS', '2'))}]")
        .appName("search-quality-monitoring")
        .config("spark.driver.memory", os.getenv("SQM_SPARK_MEMORY", "512m"))
        .config("spark.sql.shuffle.partitions", os.getenv("SQM_SPARK_SHUFFLES", "2"))
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )


def ingest_day(root, day, engine="duckdb", inject=False):
    date.fromisoformat(day)
    if engine not in {"duckdb", "spark"}:
        raise ValueError(f"Unknown ingestion engine: {engine}")
    write_partition(generate(day, degraded=inject), root / "raw" / day / "synthetic.parquet")
    spark = spark_session() if engine == "spark" else None
    try:
        return ingest(root, day, spark)
    finally:
        if spark is not None:
            spark.stop()


def validate_day(root, day):
    table = pq.read_table(root / "clean" / f"{day}.parquet")
    validate(table, day)
    return {"passed": True, "rows": table.num_rows}


def metrics_day(root, day):
    return aggregate(root / "clean" / f"{day}.parquet")


def relevance_day(root):
    examples = root / "esci" / "examples.parquet"
    if not examples.is_file():
        return None
    catalogue = root / "esci" / "products.parquet"
    projection = root / "esci" / "products_projection.parquet"
    if catalogue.is_file():
        return evaluate(examples, catalogue)
    if projection.is_file():
        result = evaluate(examples, projection)
        result["catalogue_input"] = "official_column_projection"
        return result
    return evaluate(examples, None)


def experiment_day():
    return {scenario: simulate(scenario) for scenario in SCENARIOS}


def report_day(root, day, integrity, metrics, relevance, drift, experiments):
    policy_file = os.environ.get("SQM_POLICY")
    policy = Policy(**json.loads(Path(policy_file).read_text())) if policy_file else Policy()
    decisions = {
        scenario: decide(relevance, experiment, integrity["passed"], policy)
        for scenario, experiment in experiments.items()
    }
    report = dict(
        day=day,
        behavioral_source="synthetic",
        integrity=integrity,
        behavioral=metrics,
        relevance=relevance,
        drift=drift,
        experiments=experiments,
        decisions=decisions,
        policy=asdict(policy),
    )
    return write_json(root / "reports" / f"{day}.json", report)


def run(root, day, engine="duckdb", inject=False):
    ingest_day(root, day, engine, inject)
    return report_day(
        root,
        day,
        validate_day(root, day),
        metrics_day(root, day),
        relevance_day(root),
        monitor(root, day),
        experiment_day(),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=root_directory())
    sub = parser.add_subparsers(dest="command", required=True)
    daily = sub.add_parser("run")
    daily.add_argument("day", type=date.fromisoformat)
    daily.add_argument("--days", type=int, default=1)
    daily.add_argument("--engine", choices=["duckdb", "spark"], default="duckdb")
    daily.add_argument("--degrade-final", action="store_true")
    sub.add_parser("benchmark")
    args = parser.parse_args()
    if args.command == "benchmark":
        write_json(
            args.root / "benchmarks" / "calibration.json",
            dict(
                source="synthetic",
                drift={
                    shift: benchmark(shift=shift)
                    for shift in ("compound", "query", "catalogue", "latency")
                },
                experiments=calibration(),
            ),
        )
        print(args.root / "benchmarks" / "calibration.json")
    else:
        if args.days < 1:
            parser.error("--days must be positive")
        for index in range(args.days):
            day = (args.day + timedelta(days=index)).isoformat()
            run(args.root, day, args.engine, args.degrade_final and index == args.days - 1)
            print(args.root / "reports" / f"{day}.json", flush=True)


if __name__ == "__main__":
    main()
