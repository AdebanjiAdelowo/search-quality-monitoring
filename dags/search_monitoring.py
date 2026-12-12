"""Replayable daily UTC data interval, including scheduled backfills."""

import os
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable


def day():
    return get_current_context()["data_interval_start"].in_timezone("UTC").date().isoformat()


@dag(
    dag_id="search_quality_monitoring",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=int(os.getenv("SQM_RETRY_SECONDS", "120"))),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["search", "synthetic"],
)
def search_quality_monitoring():
    @task
    def ingest():
        from sqm.pipeline import ingest_day, root_directory

        ingest_day(root_directory(), day(), os.getenv("SQM_ENGINE", "spark"))

    @task
    def validate():
        from sqm.pipeline import root_directory, validate_day

        return validate_day(root_directory(), day())

    @task
    def aggregate():
        from sqm.pipeline import metrics_day, root_directory

        return metrics_day(root_directory(), day())

    @task
    def evaluate():
        from sqm.pipeline import relevance_day, root_directory

        return {"relevance": relevance_day(root_directory())}

    @task
    def drift():
        from sqm.drift import monitor
        from sqm.pipeline import root_directory

        return monitor(root_directory(), day())

    @task
    def experiments():
        from sqm.pipeline import experiment_day

        return experiment_day()

    @task
    def report(integrity, metrics, relevance, detection, results):
        from sqm.pipeline import report_day, root_directory

        report_day(
            root_directory(), day(), integrity, metrics, relevance["relevance"], detection, results
        )

    ingestion = ingest()
    integrity = validate()
    metrics, relevance, detection, results = aggregate(), evaluate(), drift(), experiments()
    ingestion >> integrity
    integrity >> [metrics, relevance, detection, results]
    report(integrity, metrics, relevance, detection, results)


search_quality_monitoring()
