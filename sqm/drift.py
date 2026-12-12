"""Fixed-support distribution comparisons and sequential latency detectors."""

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.spatial.distance import jensenshannon
from scipy.stats import chi2_contingency, ks_2samp

from sqm.events import CATEGORIES, LANGUAGES, generate

METHODS = ("psi", "js", "statistical", "control", "cusum")


def divergence(reference, current):
    p = np.asarray(reference, dtype=float) + 0.5
    q = np.asarray(current, dtype=float) + 0.5
    p /= p.sum()
    q /= q.sum()
    return float(sum((q - p) * np.log(q / p))), float(jensenshannon(p, q) ** 2)


def compare(reference, current):
    output = {}
    reference, current = [
        t.append_column("zero_result", pa.array(t["results"].to_numpy() == 0))
        if "results" in t.column_names
        else t
        for t in (reference, current)
    ]
    for field, categories in (
        ("language", LANGUAGES),
        ("category", CATEGORIES),
        ("missing_attribute", (False, True)),
        ("zero_result", (False, True)),
    ):
        if field not in reference.column_names or field not in current.column_names:
            continue
        counts = [[t[field].to_pylist().count(k) for k in categories] for t in (reference, current)]
        observed = np.asarray(counts)
        observed = observed[:, observed.sum(axis=0) > 0]
        if observed.shape[1] > 1:
            test = chi2_contingency(observed, correction=False)
            p_value = float(test.pvalue) if test.expected_freq.min() >= 5 else None
        else:
            p_value = 1.0
        psi, js = divergence(*counts)
        output[field] = dict(psi=psi, js=js, p_value=p_value)
    for field, bins in (
        ("latency_ms", [0, 80, 110, 150, 200, 300, np.inf]),
        ("query_terms", [0, 2, 4, 6, np.inf]),
        ("ndcg", [0, 0.35, 0.50, 0.65, 0.80, 1.01]),
    ):
        if field not in reference.column_names or field not in current.column_names:
            continue
        a, b = [t[field].to_numpy() for t in (reference, current)]
        psi, js = divergence(np.histogram(a, bins)[0], np.histogram(b, bins)[0])
        output[field] = dict(psi=psi, js=js, p_value=float(ks_2samp(a, b).pvalue))
    return output


def alarms(reference, current, history, cumulative=0.0, comparison=None):
    if len(history) < 3:
        raise ValueError("At least three historical windows are required")
    comparisons = comparison if comparison is not None else compare(reference, current)
    mean = float(np.mean(current["latency_ms"].to_numpy()))
    scale = max(float(np.std(history, ddof=1)), 1.0)
    z = (mean - float(np.mean(history))) / scale
    cumulative = max(0.0, cumulative + z - 0.5)
    flags = {
        "psi": any(row["psi"] >= 0.2 for row in comparisons.values()),
        "js": any(row["js"] >= 0.025 for row in comparisons.values()),
        "statistical": any(
            row["p_value"] is not None and row["p_value"] < 0.01 / len(comparisons)
            for row in comparisons.values()
        ),
        "control": abs(z) >= 3,
        "cusum": cumulative >= 5,
    }
    return flags, cumulative


def monitor(root, day, window=7):
    paths = sorted(p for p in (root / "clean").glob("*.parquet") if p.stem < day)[-window:]
    if len(paths) < 3:
        return {"status": "insufficient_history", "reference_days": [p.stem for p in paths]}
    tables = [pq.read_table(path) for path in paths]
    reference = pa.concat_tables(tables)
    current = pq.read_table(root / "clean" / f"{day}.parquet")
    comparison = compare(reference, current)
    means = [float(np.mean(t["latency_ms"].to_numpy())) for t in tables]
    # Recompute the trailing CUSUM to keep backfills independent of previous report state.
    state = 0.0
    for prior, table in enumerate(tables[3:], start=3):
        prior_means = means[:prior]
        scale = max(float(np.std(prior_means, ddof=1)), 1.0)
        z = (float(np.mean(table["latency_ms"].to_numpy())) - float(np.mean(prior_means))) / scale
        state = max(0.0, state + z - 0.5)
    flags, _ = alarms(reference, current, means, state, comparison)
    return dict(
        status="evaluated",
        reference_days=[p.stem for p in paths],
        distributions=comparison,
        alerts=flags,
    )


def benchmark(repeats=20, shift="compound"):
    if repeats < 1 or shift not in {"compound", "query", "catalogue", "latency"}:
        raise ValueError("Invalid benchmark scenario or repeat count")
    summary = {method: {"tp": 0, "fp": 0, "tn": 0, "fn": 0, "delays": []} for method in METHODS}
    for seed in range(repeats):
        baseline = [generate(f"2025-01-{i:02}", 350, seed) for i in range(1, 8)]
        reference = pa.concat_tables(baseline)
        history = [float(np.mean(t["latency_ms"].to_numpy())) for t in baseline]
        detected = set()
        state = 0.0
        for offset in range(12):
            shifted = offset >= 6
            current = generate(
                f"2025-02-{offset + 1:02}",
                350,
                seed,
                degraded=shifted and shift == "compound",
                shift=shift if shifted else None,
            )
            flags, state = alarms(reference, current, history, state)
            for method, flag in flags.items():
                row = summary[method]
                row[("tp" if flag else "fn") if shifted else ("fp" if flag else "tn")] += 1
                if shifted and flag and method not in detected:
                    row["delays"].append(offset - 6)
                    detected.add(method)
    for row in summary.values():
        delays = row.pop("delays")
        row["detection_rate"] = row["tp"] / (row["tp"] + row["fn"])
        row["false_alert_rate"] = row["fp"] / (row["fp"] + row["tn"])
        row["accuracy"] = (row["tp"] + row["tn"]) / (12 * repeats)
        row["missed_runs"] = repeats - len(delays)
        row["mean_delay_windows"] = float(np.mean(delays)) if delays else None
    return summary
