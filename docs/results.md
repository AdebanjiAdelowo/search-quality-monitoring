# Results

All experiment, drift, event and scaling data are synthetic. Relevance results use public Amazon ESCI judgments.

| Area | Result | Evidence |
| --- | --- | --- |
| A/A false positives | 5.9% over 1,000 runs, 95% interval 4.6% to 7.5% | [experiment.json](../evidence/experiment.json) |
| Power at 12,000 users | 98.5% for a 2.5-point lift, 99.9% for an equal loss | same |
| Interval coverage | 94.1%, 94.4% and 94.4% in scenarios A, B and C | same |
| Effect bias | Below 0.03 points in every scenario | same |
| Unsafe GO | 0% to 0.6% by scenario, worst-case interval 0.3% to 1.3% | same |
| GO for a true lift | 91.8%, with 8.0% INCONCLUSIVE and 0.2% NO-GO | same |
| Stationary false alerts | 0% PSI and Jensen-Shannon, 1.1% corrected tests, 3.8% control limits, 5.1% CUSUM | [drift.json](../evidence/drift.json) |
| Full-strength drift recall | Corrected tests 86.7% to 100% on all seven signals | same |
| Weakest drift result | PSI and Jensen-Shannon found no half-strength zero-result shift | same |
| One million events | DuckDB 0.79 s and Spark 7.05 s median ingestion, matching metrics | [scalability.json](../evidence/scalability.json) |
| Scheduler recovery | Good outputs preserved, automatic retry, identical report | [reliability.json](../evidence/reliability.json) |
| Token overlap relevance | Recall@10 0.5373 and NDCG@10 0.7076 on 180 queries | [relevance.json](../evidence/relevance.json) |
| Weighted ranker against overlap | NDCG@10 lower by 0.0139, 95% interval 0.0010 to 0.0263 lower | same |

## Negative results

- The weighted ranker reduced NDCG, so every scenario in the catalogue-backed report is NO-GO.
- Spark was slower than DuckDB at every tested size.
- PSI and Jensen-Shannon missed moderate shifts in zero-result rate, category, locale and missing attributes.
- The first scaling dataset repeated attribute values. It was corrected and rerun.

Details are in [statistical validation](statistical_validation.md), [scalability](scalability.md), [reliability](reliability.md) and [limitations](limitations.md).
