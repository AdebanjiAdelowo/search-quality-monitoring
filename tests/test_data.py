import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from sqm.api import app
from sqm.events import SCHEMA, generate, ingest, validate, write_partition
from sqm.pipeline import run, spark_session
from sqm.relevance import evaluate, ranking_metrics


def test_replay_and_conflicting_duplicates(tmp_path):
    day = "2025-01-01"
    table = generate(day, 25)
    assert table.equals(generate(day, 25))
    for batch in ("a", "b"):
        write_partition(table, tmp_path / "raw" / day / f"{batch}.parquet")
    assert ingest(tmp_path, day) == {"input_files": 2, "unique_events": 25}
    path = tmp_path / "clean" / f"{day}.parquet"
    before = path.read_bytes()
    rows = table.to_pylist()
    rows[0]["latency_ms"] += 1
    write_partition(pa.Table.from_pylist(rows, schema=SCHEMA), tmp_path / "raw" / day / "b.parquet")
    with pytest.raises(ValueError, match="conflicting duplicate"):
        ingest(tmp_path, day)
    assert path.read_bytes() == before


def test_quality_validation():
    day = "2025-01-01"
    rows = generate(day, 5).to_pylist()
    rows[0]["source"] = "customer"
    with pytest.raises(ValueError, match="1 invalid"):
        validate(pa.Table.from_pylist(rows, schema=SCHEMA), day)
    with pytest.raises(ValueError, match="schema"):
        validate(pa.table({"unknown": [1]}), day)


def test_spark_parity(tmp_path, monkeypatch):
    pytest.importorskip("pyspark")
    monkeypatch.setenv("SPARK_LOCAL_IP", "127.0.0.1")
    day = "2025-01-01"
    table = generate(day, 28)
    for batch in ("a", "b"):
        write_partition(table, tmp_path / "raw" / day / f"{batch}.parquet")
    ingest(tmp_path, day)
    path = tmp_path / "clean" / f"{day}.parquet"
    expected = pq.read_table(path)
    spark = spark_session()
    try:
        assert ingest(tmp_path, day, spark)["unique_events"] == 28
        assert pq.read_table(path).equals(expected)
    finally:
        spark.stop()


@pytest.fixture
def esci(tmp_path):
    a, b = [tmp_path / f"{name}.parquet" for name in ("examples", "products")]
    pq.write_table(
        pa.table(
            {
                "product_locale": ["us"] * 3,
                "query_id": [1, 1, 2],
                "query": ["red mug", "red mug", "boots"],
                "product_id": ["a", "b", "c"],
                "esci_label": ["E", "I", "S"],
                "split": ["test"] * 3,
                "small_version": [1] * 3,
            }
        ),
        a,
    )
    pq.write_table(
        pa.table(
            {
                "product_locale": ["us"] * 3,
                "product_id": ["a", "b", "c"],
                "product_title": ["red mug", "blue charger", "boots"],
                "product_brand": ["", "acme", "acme"],
                "product_color": ["red", "blue", ""],
            }
        ),
        b,
    )
    return a, b


def test_relevance(esci):
    assert ranking_metrics([0, 3], [3, 0], 1) == (0, 0)
    report = evaluate(*esci, per_locale=2, k=1)
    assert report["rankings"][0]["queries"] == 2
    assert report["rankings"][0]["recall_queries"] == 1
    assert report["rankings"][0]["ndcg"] == 1
    assert report["catalogue_missing"]["brand"] == 1
    assert evaluate(*esci, per_locale=1)["rankings"][0]["queries"] == 1
    fallback = evaluate(esci[0], None, per_locale=2, k=1)
    assert fallback["profile"] == "training_query_text"
    assert fallback["represented_products"] == 0
    assert fallback["catalogue_missing"] is None


def test_end_to_end_and_backfill(tmp_path, monkeypatch):
    day = "2025-01-01"
    report = run(tmp_path, day)
    assert report["behavioral_source"] == "synthetic"
    assert report["behavioral"][0]["impressions"] == 1200
    assert report["relevance"] is None
    assert report["decisions"]["B"]["recommendation"] == "INCONCLUSIVE"
    for i in range(2, 9):
        newest = run(tmp_path, f"2025-01-0{i}", inject=i == 8)
    assert newest["drift"]["alerts"]["cusum"]
    before = (tmp_path / "reports" / "2025-01-08.json").read_bytes()
    assert run(tmp_path, day) == report
    assert (tmp_path / "reports" / "2025-01-08.json").read_bytes() == before
    assert json.loads(before) == newest
    monkeypatch.setenv("SQM_DATA", str(tmp_path))
    client = TestClient(app)
    assert client.get("/health").json() == {"status": "ok"}
    assert len(client.get("/reports").json()) == 8
    assert client.get(f"/reports/{day}").json() == report
    assert client.get("/reports/2025-02-01").status_code == 404


def test_dashboard_smoke(tmp_path, monkeypatch):
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("SQM_DATA", str(tmp_path))
    run(tmp_path, "2025-01-01")
    dashboard = Path(__file__).resolve().parents[1] / "sqm" / "dashboard.py"
    app_test = AppTest.from_file(str(dashboard)).run()
    assert not app_test.exception
    app_test.selectbox[1].select("B").run()
    assert not app_test.exception
    assert "INCONCLUSIVE" in app_test.subheader[0].value
