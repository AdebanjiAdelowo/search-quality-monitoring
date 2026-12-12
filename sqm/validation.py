"""Fixed-seed validation, with aggregate synthetic measurements only."""

import argparse
import hashlib
import json
from pathlib import Path
from time import perf_counter

import numpy as np
from scipy.stats import binomtest

from sqm.experiment import SCENARIOS, design, simulate
from sqm.gates import Policy, decide
from sqm.pipeline import write_json

RELEVANCE = {
    "profile": "catalogue_text",
    "rankings": [
        {
            "variant": v,
            "dimension": "overall",
            "ndcg": 0.7,
            "ndcg_queries": 180,
            "recall": 0.55,
            "recall_queries": 180,
        }
        for v in ("overlap", "weighted")
    ],
}


def proportion(count, n):
    count = int(count)
    limits = binomtest(count, n).proportion_ci(method="wilson")
    return {"count": count, "n": n, "rate": count / n, "wilson95": [limits.low, limits.high]}


def experiments(cfg):
    policy = Policy(min_conversion_gain=cfg["minimum_gain"])
    repeats, users = cfg["repeats"], cfg["users"]
    truth = dict(zip(SCENARIOS, (0, 0.025, -0.025, 0, 0.025, 0.011), strict=True))
    output = {}
    for index, scenario in enumerate(SCENARIOS):
        counters = dict(
            rejection=0, coverage=0, srm=0, segment_flag=0, latency_block=0, incorrect=0, holm_any=0
        )
        decisions = dict.fromkeys(("GO", "NO-GO", "INCONCLUSIVE"), 0)
        estimates = []
        for i in range(repeats):
            experiment = simulate(scenario, cfg["seed_start"] + index * repeats + i, users)
            result = decide(RELEVANCE, experiment, True, policy)
            row = experiment["metrics"]["conversion"]
            estimates.append(row["effect"])
            counters["rejection"] += row["p_value"] is not None and row["p_value"] < 0.05
            counters["coverage"] += (
                row["lower"] is not None and row["lower"] <= truth[scenario] <= row["upper"]
            )
            counters["srm"] += "sample_ratio" in result["blockers"]
            counters["segment_flag"] += "segments" in result["blockers"]
            counters["latency_block"] += "latency" in result["blockers"]
            counters["holm_any"] += any(
                x["adjusted_p"] is not None and x["adjusted_p"] < 0.05
                for x in experiment["segment_conversion"].values()
            )
            go = result["recommendation"] == "GO"
            counters["incorrect"] += go != (scenario == "B")
            decisions[result["recommendation"]] += 1
        output[scenario] = dict(
            truth=truth[scenario],
            bias=float(np.mean(estimates)) - truth[scenario],
            bias_mc_se=float(np.std(estimates, ddof=1) / np.sqrt(repeats)),
            decisions=decisions,
            **{k: proportion(v, repeats) for k, v in counters.items()},
        )

    def agrees(row, nominal, bounds):
        return bool(
            bounds[0] <= row["rate"] <= bounds[1]
            and row["wilson95"][0] <= nominal <= row["wilson95"][1]
        )

    checks = {
        "type_i": agrees(output["A"]["rejection"], 0.05, cfg["type_i_range"]),
        "coverage": all(agrees(output[s]["coverage"], 0.95, cfg["coverage_range"]) for s in "ABC"),
        "power": all(output[s]["rejection"]["rate"] >= cfg["minimum_power"] for s in "BC"),
        "bias": all(abs(row["bias"]) <= cfg["maximum_bias"] for row in output.values()),
        "unsafe_go": all(
            output[s]["incorrect"]["rate"] <= cfg["maximum_unsafe_go"] for s in "ACDEF"
        ),
        "positive_go": output["B"]["decisions"]["GO"] / repeats >= cfg["minimum_positive_go"],
    }
    return {"scenarios": output, "checks": checks, "power_plan": design(delta=0.025, n=users // 2)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=["experiment", "drift"])
    parser.add_argument("--config", type=Path, default=Path("configs/validation.json"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    raw = args.config.read_bytes()
    cfg = json.loads(raw)[args.suite]
    start = perf_counter()
    if args.suite == "experiment":
        result = experiments(cfg)
    else:
        from sqm.drift_validation import evaluate_drift

        result = evaluate_drift(cfg)
    write_json(
        args.out,
        {
            "source": "synthetic",
            "config": cfg,
            "config_sha256": hashlib.sha256(raw).hexdigest(),
            "elapsed_seconds": perf_counter() - start,
            **result,
        },
    )


if __name__ == "__main__":
    main()
