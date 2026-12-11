"""Fixed-horizon inference at the randomisation unit."""

import hashlib
import math

import numpy as np
from scipy import stats

SCENARIOS = dict(
    A="A/A",
    B="positive",
    C="negative",
    D="sample-ratio mismatch",
    E="latency regression",
    F="segment degradation",
)


def treatment(user_id, experiment="search-v1"):
    key = f"{experiment}\0{user_id}".encode()
    return int.from_bytes(hashlib.sha256(key).digest()[:8], "big") < 2**63


def design(rate=0.10, delta=0.02, alpha=0.05, target_power=0.80, n=None):
    if not (0 < rate < rate + delta < 1 and 0 < alpha < 1 and 0 < target_power < 1):
        raise ValueError("Invalid rates, effect, alpha or target power")
    pooled = rate + delta / 2
    null_sd = math.sqrt(2 * pooled * (1 - pooled))
    alt_sd = math.sqrt(rate * (1 - rate) + (rate + delta) * (1 - rate - delta))
    critical = stats.norm.ppf(1 - alpha / 2)
    required = math.ceil(
        ((critical * null_sd + stats.norm.ppf(target_power) * alt_sd) / delta) ** 2
    )
    shift = math.sqrt(n if n is not None else required) * delta
    power = stats.norm.sf((critical * null_sd - shift) / alt_sd)
    power += stats.norm.cdf((-critical * null_sd - shift) / alt_sd)
    return dict(
        users_per_arm=required,
        evaluated_users_per_arm=n or required,
        power=float(power),
        baseline=rate,
        absolute_effect=delta,
        alpha=alpha,
    )


def effect(control, variant):
    if min(len(control), len(variant)) < 2:
        raise ValueError("Each arm requires at least two users")
    a, b = [np.var(arm, ddof=1) / len(arm) for arm in (control, variant)]
    estimate = float(np.mean(variant) - np.mean(control))
    se = math.sqrt(a + b)
    if not se:
        # Degenerate variance cannot support a reliable asymptotic interval.
        return dict(effect=estimate, lower=None, upper=None, p_value=None)
    df = (a + b) ** 2 / (a * a / (len(control) - 1) + b * b / (len(variant) - 1))
    width = stats.t.ppf(0.975, df) * se
    return dict(
        effect=estimate,
        lower=float(estimate - width),
        upper=float(estimate + width),
        p_value=float(2 * stats.t.sf(abs(estimate / se), df)),
    )


def holm(p_values):
    ranked = sorted(p_values, key=p_values.get)
    running = 0.0
    adjusted = {}
    for i, key in enumerate(ranked):
        running = max(running, (len(ranked) - i) * p_values[key])
        adjusted[key] = min(1.0, running)
    return adjusted


def simulate(scenario, seed=41, users=12000):
    if scenario not in SCENARIOS or users < 100:
        raise ValueError("Unknown scenario or insufficient users")
    rng = np.random.default_rng(seed)
    arm = np.fromiter((treatment(f"{seed}:{i}") for i in range(users)), dtype=bool)
    language = rng.choice(["en", "es", "ja"], users, p=[0.5, 0.3, 0.2])
    rate = np.full(users, 0.10)
    if scenario in ("B", "C", "E", "F"):
        rate[arm] += -0.025 if scenario == "C" else 0.025
    if scenario == "F":
        rate[arm & (language == "ja")] = 0.055
    conversion = rng.random(users) < rate
    latency = rng.lognormal(4.7, 0.3, users) + arm * (40 if scenario == "E" else 0)
    error = rng.random(users) < 0.02
    observed = ~(arm & (rng.random(users) < 0.28)) if scenario == "D" else np.ones(users, bool)
    controls, variants = observed & ~arm, observed & arm
    n_control, n_variant = int(controls.sum()), int(variants.sum())
    results = {
        name: effect(values[controls], values[variants])
        for name, values in (
            ("conversion", conversion),
            ("latency_ms", latency),
            ("error_rate", error),
        )
    }
    segments = {
        lang: effect(
            conversion[controls & (language == lang)], conversion[variants & (language == lang)]
        )
        for lang in ("en", "es", "ja")
    }
    adjusted = holm(
        {lang: row["p_value"] for lang, row in segments.items() if row["p_value"] is not None}
    )
    for lang, row in segments.items():
        row["adjusted_p"] = adjusted.get(lang)
    srm = stats.binomtest(n_variant, n_control + n_variant, 0.5)
    return dict(
        source="synthetic",
        scenario=scenario,
        description=SCENARIOS[scenario],
        control_users=n_control,
        treatment_users=n_variant,
        srm_p=float(srm.pvalue),
        metrics=results,
        segment_conversion=segments,
        design=design(n=users // 2),
    )


def calibration(repeats=200, users=3000):
    output = {}
    for scenario, truth in (("A", 0), ("B", 0.025)):
        rejected = covered = estimable = 0
        for seed in range(repeats):
            row = simulate(scenario, seed, users)["metrics"]["conversion"]
            if row["p_value"] is not None:
                estimable += 1
                rejected += row["p_value"] < 0.05
                covered += row["lower"] <= truth <= row["upper"]

        def proportion(successes, estimable):
            if not estimable:
                return None
            interval = stats.binomtest(successes, estimable).proportion_ci(method="wilson")
            return dict(rate=successes / estimable, lower=interval.low, upper=interval.high)

        output[scenario] = dict(
            repeats=repeats,
            estimable=estimable,
            rejection=proportion(rejected, estimable),
            coverage=proportion(covered, estimable),
        )
    return output
