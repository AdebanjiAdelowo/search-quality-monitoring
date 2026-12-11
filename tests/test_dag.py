from pathlib import Path

import pytest


def test_dag_graph():
    pytest.importorskip("airflow")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(
        dag_folder=str(Path(__file__).resolve().parents[1] / "dags"), include_examples=False
    )
    assert not bag.import_errors
    dag = bag.dags["search_quality_monitoring"]
    assert set(dag.task_ids) == {
        "ingest",
        "validate",
        "aggregate",
        "evaluate",
        "drift",
        "experiments",
        "report",
    }
    assert dag.get_task("report").upstream_task_ids == {
        "validate",
        "aggregate",
        "evaluate",
        "drift",
        "experiments",
    }
    assert dag.get_task("ingest").retries == 2
    assert dag.max_active_runs == 1
