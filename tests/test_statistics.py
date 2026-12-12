import pytest

from sqm.drift import benchmark, divergence
from sqm.experiment import calibration, design, holm, simulate, treatment
from sqm.gates import decide


def test_drift():
    assert divergence([6, 8], [6, 8]) == (0, 0)
    results = benchmark(4)
    for row in results.values():
        assert row["detection_rate"] > 0.8
        assert row["false_alert_rate"] < 0.25
        assert row["mean_delay_windows"] <= 1


def test_design_and_assignment():
    assert design()["power"] >= 0.80
    assert design(n=100)["power"] < 0.80
    assert holm({"a": 0.02, "b": 0.03, "c": 0.01}) == {"c": 0.03, "a": 0.04, "b": 0.04}
    assignments = [treatment(str(i)) for i in range(1000)]
    assert assignments == [treatment(str(i)) for i in range(1000)]
    assert 0.45 < sum(assignments) / len(assignments) < 0.55


@pytest.mark.parametrize(
    ("scenario", "failed", "expected"),
    [
        ("A", "conversion", "INCONCLUSIVE"),
        ("B", None, "GO"),
        ("C", "conversion", "NO-GO"),
        ("D", "sample_ratio", "NO-GO"),
        ("E", "latency", "NO-GO"),
        ("F", "segments", "NO-GO"),
    ],
)
def test_scenarios(scenario, failed, expected):
    relevance = {
        "profile": "catalogue_text",
        "rankings": [
            {
                "variant": v,
                "dimension": "overall",
                "recall": 0.8,
                "recall_queries": 90,
                "ndcg": 0.8,
                "ndcg_queries": 100,
            }
            for v in ("overlap", "weighted")
        ],
    }
    experiment = simulate(scenario)
    assert experiment["source"] == "synthetic"
    decision = decide(relevance, experiment, True)
    assert decision["recommendation"] == expected
    assert (failed in decision["blockers"]) == (expected == "NO-GO")
    if failed:
        assert failed in decision["failed"]
    else:
        assert decide(relevance, experiment, False)["recommendation"] == "NO-GO"


def test_repeated_calibration():
    evidence = calibration(200)
    assert 0.015 <= evidence["A"]["rejection"]["rate"] <= 0.095
    for result in evidence.values():
        assert result["estimable"] == 200
        assert 0.90 <= result["coverage"]["rate"] <= 0.99
