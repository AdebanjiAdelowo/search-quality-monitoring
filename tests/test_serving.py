"""Displayed and served values compared with independently recomputed data."""

import json
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient
from streamlit.testing.v1 import AppTest

from sqm.api import app
from sqm.pipeline import run
from sqm.validation import RELEVANCE

DAY = "2025-01-05"
DASHBOARD = Path(__file__).resolve().parents[1] / "sqm" / "dashboard.py"
RATES = dict(
    ctr="clicked",
    cart_rate="cart",
    conversion_rate="purchased",
    error_rate="error",
    missing_attribute_rate="missing_attribute",
)


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    path = tmp_path_factory.mktemp("serving")
    rankings = [dict(row, queries=180, segment="all") for row in RELEVANCE["rankings"]]
    relevance = RELEVANCE | dict(
        source="fixture",
        k=10,
        rankings=rankings,
        catalogue_missing={"title": 0, "brand": 2, "color": 5},
        paired_difference={"ndcg": dict(mean=0.0, lower=-0.01, upper=0.01, queries=180)},
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("sqm.pipeline.relevance_day", lambda root: relevance)
        for i in range(1, 6):
            run(path, f"2025-01-0{i}", inject=i == 5)
    return path


@pytest.fixture
def report(root, monkeypatch):
    monkeypatch.setenv("SQM_DATA", str(root))
    return json.loads((root / "reports" / f"{DAY}.json").read_text())


def test_behavior_matches_pandas(root, report):
    events = pd.read_parquet(root / "clean" / f"{DAY}.parquet")
    assert len(report["behavioral"]) == 16
    for row in report["behavioral"]:
        subset = events
        for field in ("language", "category"):
            if row[field] is not None:
                subset = subset[subset[field] == row[field]]
        assert row["impressions"] == len(subset)
        expected = {name: subset[column].mean() for name, column in RATES.items()}
        expected["zero_result_rate"] = (subset["results"] == 0).mean()
        for q in (50, 95, 99):
            expected[f"p{q}_ms"] = subset["latency_ms"].quantile(q / 100)
        for name, value in expected.items():
            assert row[name] == pytest.approx(value, abs=1e-9), name


def test_api_body_matches_persisted_report(report):
    client = TestClient(app)
    assert client.get("/reports").json()[-1] == DAY
    assert client.get(f"/reports/{DAY}").json() == report
    assert client.get("/reports/not-a-date").status_code == 422


def shown(app_test, expected):
    expected = pd.DataFrame(expected)
    for element in app_test.dataframe:
        frame = element.value
        if list(frame.columns) == list(expected.columns) and len(frame) == len(expected):
            if list(frame.index) == list(expected.index):
                try:
                    pd.testing.assert_frame_equal(
                        frame, expected, check_dtype=False, check_exact=False, atol=1e-12, rtol=0
                    )
                    return True
                except AssertionError:
                    continue
    return False


def test_dashboard_tables_match_report(report):
    page = AppTest.from_file(str(DASHBOARD), default_timeout=30).run()
    assert not page.exception
    assert page.selectbox[0].value == DAY
    assert shown(page, report["behavioral"])
    assert shown(page, report["relevance"]["rankings"])
    assert shown(page, pd.DataFrame(report["relevance"]["paired_difference"]).T)
    assert shown(page, pd.DataFrame(report["drift"]["distributions"]).T)
    raised = [name for name, flag in report["drift"]["alerts"].items() if flag]
    assert raised
    assert page.warning[0].value == "Alerts raised by " + ", ".join(raised)
    expected = dict(A="INCONCLUSIVE", B="GO", C="NO-GO", D="NO-GO", E="NO-GO", F="NO-GO")
    for scenario, recommendation in expected.items():
        page.selectbox[1].select(scenario).run()
        assert not page.exception
        decision = report["decisions"][scenario]
        assert decision["recommendation"] == recommendation
        assert page.subheader[0].value == f"{recommendation} · advisory simulation"
        errors = [item.value for item in page.error]
        blocked = ["Blocked by " + ", ".join(decision["blockers"])]
        assert errors == (blocked if decision["blockers"] else [])
        assert shown(page, pd.DataFrame(report["experiments"][scenario]["metrics"]).T)
        assert shown(page, pd.DataFrame(report["experiments"][scenario]["segment_conversion"]).T)
        assert shown(page, pd.Series(decision["checks"], name="passed").to_frame())
