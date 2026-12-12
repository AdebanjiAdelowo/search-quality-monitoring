"""Independent checks of inference, assignment and decision boundaries."""

import numpy as np
import pytest
from scipy import stats

from sqm.events import generate
from sqm.experiment import design, effect, simulate, treatment
from sqm.gates import DEFAULT_POLICY, decide
from sqm.relevance import paired_difference
from sqm.validation import RELEVANCE


def test_effect_matches_scipy_welch():
    rng = np.random.default_rng(3)
    control, variant = rng.lognormal(4.7, 0.3, 900), rng.lognormal(4.8, 0.5, 700)
    expected = stats.ttest_ind(variant, control, equal_var=False)
    interval = expected.confidence_interval(0.95)
    result = effect(control, variant)
    assert result["effect"] == pytest.approx(variant.mean() - control.mean())
    assert result["p_value"] == pytest.approx(expected.pvalue)
    assert (result["lower"], result["upper"]) == pytest.approx((interval.low, interval.high))


def test_planned_power_matches_simulated_power():
    plan = design(rate=0.10, delta=0.025, n=1500)
    rng = np.random.default_rng(9)
    a, b = rng.binomial(1500, 0.10, 20000) / 1500, rng.binomial(1500, 0.125, 20000) / 1500
    pooled = (a + b) / 2
    z = (b - a) / np.sqrt(2 * pooled * (1 - pooled) / 1500)
    assert np.mean(np.abs(z) > stats.norm.ppf(0.975)) == pytest.approx(plan["power"], abs=0.015)


def test_assignment_is_per_user_stable_and_namespaced():
    users = [f"user-{i}" for i in range(4000)]
    first = [treatment(u) for u in users]
    assert first == [treatment(u) for u in users]
    assert first[::-1] == [treatment(u) for u in reversed(users)]
    other = [treatment(u, "search-v2") for u in users]
    # Independent experiments should agree for about half of users.
    assert 0.45 < np.mean(np.equal(first, other)) < 0.55


def test_chunks_have_distinct_attributes():
    a, b = [
        generate("2025-01-01", 200, start=start).drop_columns(["event_id", "user_id"])
        for start in (0, 25000)
    ]
    assert not a.equals(b)


def verdict(conversion=None, **changes):
    experiment = simulate("B") | changes
    if conversion:
        experiment["metrics"] = experiment["metrics"] | {"conversion": conversion}
    return decide(RELEVANCE, experiment, True)


def test_too_few_users_is_inconclusive():
    result = decide(RELEVANCE, simulate("B", users=1500), True)
    assert result["recommendation"] == "INCONCLUSIVE"
    assert "experiment_size" in result["failed"]
    assert not result["blockers"]


def test_significant_but_immaterial_gain_is_not_go():
    threshold = DEFAULT_POLICY.min_conversion_gain
    uncertain = dict(effect=0.004, lower=0.002, upper=0.006, p_value=1e-4)
    assert verdict(uncertain)["recommendation"] == "INCONCLUSIVE"
    immaterial = dict(effect=0.003, lower=0.002, upper=0.004, p_value=1e-6)
    result = verdict(immaterial)
    assert (result["recommendation"], result["blockers"]) == ("NO-GO", ["conversion"])
    boundary = dict(effect=0.01, lower=threshold, upper=0.015, p_value=1e-4)
    assert verdict(boundary)["recommendation"] == "INCONCLUSIVE"


def test_sample_ratio_mismatch_overrides_a_good_result():
    result = verdict(srm_p=1e-5)
    assert (result["recommendation"], result["blockers"]) == ("NO-GO", ["sample_ratio"])


def test_paired_difference_uses_complete_query_pairs():
    records = [
        dict(variant=v, ndcg=value)
        for v, values in (("overlap", [0.2, 0.4, None]), ("weighted", [0.3, 0.5, 0.9]))
        for value in values
    ]
    result = paired_difference(records, "ndcg")
    assert result["queries"] == 2
    assert (result["mean"], result["lower"], result["upper"]) == pytest.approx((0.1, 0.1, 0.1))
