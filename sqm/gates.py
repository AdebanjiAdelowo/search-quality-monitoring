"""Advisory release policy. Missing or inconclusive evidence fails closed."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Policy:
    max_ndcg_loss: float = 0.01
    min_recall: float = 0.30
    min_conversion_gain: float = 0.005
    max_latency_increase_ms: float = 10.0
    max_error_increase: float = 0.01
    max_segment_loss: float = 0.02
    srm_alpha: float = 0.001
    segment_alpha: float = 0.05
    min_relevance_queries: int = 30
    min_users_per_arm: int = 1000


DEFAULT_POLICY = Policy()


def decide(relevance, experiment, integrity, policy=DEFAULT_POLICY):
    rows = {
        r["variant"]: r
        for r in (relevance or {}).get("rankings", [])
        if r["dimension"] == "overall"
    }
    baseline, candidate = rows.get("overlap", {}), rows.get("weighted", {})
    m = experiment["metrics"]
    conversion = m["conversion"]["lower"]
    latency = m["latency_ms"]["upper"]
    errors = m["error_rate"]["upper"]
    segment_ok = all(
        row["adjusted_p"] is not None
        and not (
            row["effect"] < -policy.max_segment_loss and row["adjusted_p"] < policy.segment_alpha
        )
        for row in experiment["segment_conversion"].values()
    )
    checks = dict(
        integrity=bool(integrity),
        catalogue_evidence=(relevance or {}).get("profile") == "catalogue_text",
        sample_ratio=experiment["srm_p"] >= policy.srm_alpha,
        experiment_size=min(experiment["control_users"], experiment["treatment_users"])
        >= policy.min_users_per_arm,
        offline_ndcg=(
            baseline.get("ndcg") is not None
            and candidate.get("ndcg") is not None
            and candidate["ndcg_queries"] >= policy.min_relevance_queries
            and candidate["ndcg"] >= baseline["ndcg"] - policy.max_ndcg_loss
        ),
        offline_recall=(
            candidate.get("recall") is not None
            and candidate["recall_queries"] >= policy.min_relevance_queries
            and candidate["recall"] >= policy.min_recall
        ),
        conversion=conversion is not None and conversion > policy.min_conversion_gain,
        latency=latency is not None and latency <= policy.max_latency_increase_ms,
        errors=errors is not None and errors <= policy.max_error_increase,
        segments=segment_ok,
    )
    blockers = [name for name in ("integrity", "sample_ratio") if not checks[name]]
    if checks["catalogue_evidence"]:
        for name, denominator in (
            ("offline_ndcg", "ndcg_queries"),
            ("offline_recall", "recall_queries"),
        ):
            if candidate.get(denominator, 0) >= policy.min_relevance_queries and not checks[name]:
                blockers.append(name)
    if checks["experiment_size"] and checks["sample_ratio"]:
        for name, metric, edge, threshold, sign in (
            ("conversion", "conversion", "upper", policy.min_conversion_gain, -1),
            ("latency", "latency_ms", "lower", policy.max_latency_increase_ms, 1),
            ("errors", "error_rate", "lower", policy.max_error_increase, 1),
        ):
            bound = m[metric][edge]
            if bound is not None and sign * (bound - threshold) > 0:
                blockers.append(name)
        if any(
            row["adjusted_p"] is not None
            and row["adjusted_p"] < policy.segment_alpha
            and row["effect"] < -policy.max_segment_loss
            for row in experiment["segment_conversion"].values()
        ):
            blockers.append("segments")
    return dict(
        recommendation="NO-GO" if blockers else "GO" if all(checks.values()) else "INCONCLUSIVE",
        advisory=True,
        simulation_only=True,
        checks=checks,
        blockers=blockers,
        failed=[name for name, passed in checks.items() if not passed],
    )
