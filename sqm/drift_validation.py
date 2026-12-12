"""Paired fixed-reference trajectories with held-out seeds."""

import numpy as np
import pyarrow as pa

from sqm.drift import METHODS, alarms
from sqm.events import CATEGORIES, LANGUAGES

SIGNALS = (
    "stable",
    "gradual",
    "abrupt",
    "category",
    "locale",
    "zero_result",
    "catalogue",
    "relevance",
)


def window(rng, size, signal, strength):
    latency_shift = strength if signal in ("gradual", "abrupt") else 0
    category_shift = strength if signal == "category" else 0
    locale_shift = strength if signal == "locale" else 0
    return pa.table(
        {
            "language": rng.choice(
                LANGUAGES, size, p=[0.5 - 0.3 * locale_shift, 0.3, 0.2 + 0.3 * locale_shift]
            ),
            "category": rng.choice(
                CATEGORIES, size, p=[0.4 - 0.3 * category_shift, 0.3, 0.3 + 0.3 * category_shift]
            ),
            "missing_attribute": rng.random(size)
            < 0.04 + (0.20 * strength if signal == "catalogue" else 0),
            "results": (
                rng.random(size) >= 0.055 + (0.15 * strength if signal == "zero_result" else 0)
            ).astype(int),
            "latency_ms": rng.lognormal(4.7, 0.3, size) + 32 * latency_shift,
            "query_terms": rng.integers(1, 6, size),
            "ndcg": np.clip(
                rng.normal(0.70 - (0.16 * strength if signal == "relevance" else 0), 0.12, size),
                0,
                1,
            ),
        }
    )


def evaluate_drift(cfg):
    repeats, count = cfg["repeats"], cfg["count"]
    length, onset = cfg["evaluation_windows"], cfg["onset"]
    results = {}
    for signal in SIGNALS:
        results[signal] = {}
        for amplitude in [0] if signal == "stable" else cfg["magnitudes"]:
            counters = {
                m: {"tp": 0, "fp": 0, "tn": 0, "fn": 0, "delays": [], "seed_recall": []}
                for m in METHODS
            }
            for seed in range(cfg["seed_start"], cfg["seed_start"] + repeats):
                rng = np.random.default_rng(seed)
                baseline = [window(rng, count, "stable", 0) for _ in range(cfg["baseline_windows"])]
                reference = pa.concat_tables(baseline)
                history = [float(t["latency_ms"].to_numpy().mean()) for t in baseline]
                cumulative = 0.0
                detections = {m: [] for m in METHODS}
                for offset in range(length):
                    shifted = offset >= onset and signal != "stable"
                    strength = amplitude if shifted else 0
                    if signal == "gradual" and shifted:
                        strength *= (offset - onset + 1) / (length - onset)
                    current = window(rng, count, signal, strength)
                    flags, cumulative = alarms(reference, current, history, cumulative)
                    for method, flag in flags.items():
                        counters[method][
                            ("tp" if flag else "fn") if shifted else ("fp" if flag else "tn")
                        ] += 1
                        if flag and shifted:
                            detections[method].append(offset - onset)
                if signal != "stable":
                    for method, found in detections.items():
                        counters[method]["seed_recall"].append(len(found) / (length - onset))
                        if found:
                            counters[method]["delays"].append(found[0])
            for row in counters.values():
                delays = row.pop("delays")
                seed_recall = row.pop("seed_recall")
                tp, fp, tn, fn = (row[k] for k in ("tp", "fp", "tn", "fn"))
                row.update(
                    precision=tp / (tp + fp) if tp + fp else None,
                    recall=tp / (tp + fn) if tp + fn else None,
                    false_alert_rate=fp / (fp + tn),
                    mean_delay=float(np.mean(delays)) if delays else None,
                    missed_seeds=repeats - len(delays) if seed_recall else None,
                    seed_recall_p10_p90=np.quantile(seed_recall, [0.1, 0.9]).tolist()
                    if seed_recall
                    else None,
                )
            results[signal][str(amplitude)] = counters
    stable = results["stable"]["0"]
    eligible = {m for m, row in stable.items() if row["false_alert_rate"] <= cfg["max_false_alert"]}
    checks = {"stationary_" + m: m in eligible for m in METHODS}
    checks.update(
        {
            signal: any(
                results[signal]["1.0"][m]["recall"] >= cfg["min_full_recall"] for m in eligible
            )
            for signal in SIGNALS
            if signal != "stable"
        }
    )
    return {"signals": results, "checks": checks}
