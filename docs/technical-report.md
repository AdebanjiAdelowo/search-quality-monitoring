# Technical report

## Measurement design

The reporting unit is a UTC date. The synthetic event grain is one search impression, with attributed click, cart and purchase indicators on the same row. The schema requires explicit provenance, valid dimensions, finite nonnegative latency, coherent funnel ordering, and unique event IDs. Duplicate identical rows collapse across incoming files. Divergent rows sharing an ID cause the date partition to fail validation. A rerun reconstructs the complete requested date from its raw inputs and atomically publishes the replacement. Other dates are independent of that write.

Zero-result, CTR, cart, conversion, error and missing-attribute exposure rates use impressions as the denominator, including failed searches. Latency uses continuous empirical percentiles across impressions. The synthetic missing-attribute field represents the share of impressions exposed to incomplete catalogue data. The offline catalogue metrics instead count unique candidate products with a blank title, brand or color.

The ESCI evaluation uses the small-version test split and fixed query-ID selection per locale. Every available judged product for a selected query competes in the candidate ranking. The two variants use title overlap, and IDF-weighted title overlap with a brand bonus, respectively. Product ID breaks ties. Recall@K is retrieved Exact judgments divided by the query's Exact judgments. NDCG@K uses gains 3, 2, 1, 0 for E, S, C, I, exponential gain and logarithmic rank discount. Queries with a zero denominator are omitted from that metric and denominators are reported. This estimates quality on the judged candidate set. The query sample is deterministic and may reflect query-ID ordering effects. Neither variant is trained on test judgments. In the judgments-only profile, the text for each candidate is the concatenation of distinct queries associated with its product and locale in the training split. Products unseen in training have empty representations and tie-break by product ID. This is a separate profile with catalogue completeness explicitly unavailable.

## Drift methodology

PSI and Jensen-Shannon divergence use fixed categorical support or numeric bins with a half-count pseudocount. Tracked features are language, category, missing attributes, zero-result rate, latency and query length, plus NDCG when the input provides it. A chi-square test is reported for categorical distributions with sufficient expected cells. Two-sample KS tests compare latency and discrete query length, with tied query lengths making the asymptotic calibration approximate. The daily significance trigger uses a Bonferroni threshold of .01 divided by the number of tracked features. Daily control limits use the previous seven or fewer available windows and a three-sigma rule on mean latency. The positive CUSUM uses a 0.5-standard-deviation allowance and threshold of 5. It is reconstructed over available trailing history for reproducible backfill.

Controlled benchmarks freeze seven reference windows and score six stationary and six shifted windows per seed. They exercise compound, query, catalogue and latency shifts and record confusion counts, false alert rates, accuracy, sensitivity, the mean delay conditional on eventual detection, and the number of missed runs. They use independent simulated windows with a fairly strong abrupt change. Reference contamination, seasonality and correlated users can change real-world operating characteristics.

## Experiment methodology

SHA-256 maps the experiment namespace and user ID to a stable 50/50 assignment. Each simulated user contributes one observation per endpoint. Sample-ratio mismatch uses a two-sided exact binomial test before interpreting outcomes. The primary metric is an absolute conversion-rate difference using a Welch interval and test at the user level. The same estimator handles mean latency and error rates. Its large-sample approximation requires sufficient positive and negative outcomes. Guardrails compare the upper confidence limit against allowable regression. Holm correction covers the three language subgroup tests. The subgroup veto triggers on a material and significant observed loss. This permits uncertainty about smaller subgroup effects. Fixed-horizon design assumes independent user units, no interference and a predetermined analysis time.

Planning uses a normal approximation for two independent proportions, with separate pooled null and alternative variances. Repeated A/A and lift simulations estimate rejection and coverage with Wilson intervals around the Monte Carlo proportions. The demo difference in conversion probability is +2.5 points for scenario B. Scenario F reduces Japanese conversion while increasing the other groups. CUPED was omitted because the generator has no pre-assignment covariate history. Synthetic scenarios illustrate statistical behavior and establish no actual business effect.

## Decision policy

Each review returns one of three outcomes. NO-GO means a blocking check failed: integrity, sample ratio, a measured relevance loss, a confidence interval lying entirely beyond a conversion, latency or error threshold, or a significant material segment loss. GO requires every check to pass. INCONCLUSIVE covers the remaining cases, where nothing blocks the release but evidence is missing or too uncertain. Reports list failed checks and blockers separately. Only GO supports a release.

## Operating assumptions

The local Spark engine processes one bounded day on a single machine. Active Airflow runs are serialized and the CLI assumes exclusive writes for the same date and root. Downstream drift reports must be refreshed after historical corrections to their reference windows. The local Compose stack provides development orchestration and serving. It has no production authentication, high availability, online experiment assignment service or infrastructure deployment path.

## Validation evidence

Held-out results are reported separately for [experiments and drift](statistical_validation.md), [engine scaling](scalability.md) and [failure recovery](reliability.md). The [results summary](results.md) links each claim to its evidence file.

## Observed local results

The official examples file passed its pinned SHA-256 check. The judgments-only benchmark processed 180 held-out queries, 60 each for English, Spanish and Japanese. Of 5,636 unique judged locale-product pairs, 2,376 had training-query text.

| Judgments-only ranker | Recall@10 | NDCG@10 |
| --- | ---: | ---: |
| Token overlap | 0.37777 | 0.56366 |
| Weighted overlap | 0.37967 | 0.56331 |

Across 200 A/A simulations with 3,000 users each, the primary test rejected 6.0% of the time (Wilson 95% interval 3.5%–10.2%). The nominal 95% effect interval covered zero in 94.0% of runs (Wilson interval 89.8%–96.5%). The positive scenario rejected 60.5% of the time at this sample size and covered its true 2.5-point lift in 94.5% of runs. The decision policy requires separate evidence from the catalogue profile.

The table reports per-window sensitivity and false-alert rates on 20 simulated trajectories per shift. The benchmark stores conditional first-detection delay and missed-trajectory counts separately.

| Method | Compound sensitivity | Query sensitivity | Catalogue sensitivity | Latency sensitivity | Stationary false-alert rate |
| --- | ---: | ---: | ---: | ---: | ---: |
| PSI | 100% | 100% | 99.2% | 100% | 0% |
| Jensen-Shannon | 100% | 100% | 97.5% | 100% | 0% |
| Corrected statistical tests | 100% | 100% | 100% | 100% | 0.8% |
| Latency control limits | 100% | 2.5% | 0.8% | 100% | 4.2% |
| Latency CUSUM | 100% | 6.7% | 8.3% | 100% | 2.5% |

All five detectors had mean delay of zero windows under the latency-only and compound shifts at the tested amplitudes. Both sequential methods target mean latency. Their alerts under isolated query and catalogue shifts are incidental. Each false-alert rate uses 120 stationary windows per shift, with the same stationary seeds reused across shifts.

Reproduce the daily and calibration reports from the repository root. Start the judgments-only run in a data root containing the judgments file and no catalogue Parquet.

```bash
uv run --no-sync python scripts/fetch_esci.py --judgments-only
uv run --no-sync python -m sqm.pipeline run 2025-01-01 --days 8 --degrade-final
uv run --no-sync python -m sqm.pipeline benchmark
```

The dated decision report is written under `data/reports/`. The simulation calibration report is written to `data/benchmarks/calibration.json`. The judgments-only scenario B passed the evaluated numerical checks and is INCONCLUSIVE because the catalogue evidence was unavailable.

### Catalogue-backed benchmark and decision

The official Parquet catalogue projection retained all 1,814,924 source rows and the five columns used by the benchmark. The projection fetch checks byte ranges against the pinned server ETag. The whole-file SHA-256 is available through the full downloader. The local run reused an earlier prefix from the same pinned catalogue transfer. Of 5,636 judged locale-product pairs, all had catalogue rows. Among them, 264 had a missing brand, 2,124 had a missing color, and zero had a missing title.

| Catalogue-backed ranker | Recall@10 | NDCG@10 |
| --- | ---: | ---: |
| Token overlap | 0.53727 | 0.70758 |
| Weighted overlap | 0.52931 | 0.69365 |

Scenario B received NO-GO because the candidate lost 0.01394 NDCG, exceeding the permitted 0.01000 loss. The paired bootstrap 95% interval for the NDCG difference is -0.02634 to -0.00099 over 180 queries. The candidate is therefore worse on this sample, but the data do not establish that the loss exceeds 0.01. The policy blocks on the point estimate. The other scenarios also failed at least one experiment check. The positive simulated conversion outcome did not change the relevance finding. These decisions are advisory outcomes for the simulated scenarios.

Generate the catalogue-backed report with `uv run --no-sync python scripts/project_esci.py`, followed by `uv run --no-sync python -m sqm.pipeline run 2025-01-08 --degrade-final`.

The Airflow extra pins its execution API and SQL dependencies to the upstream Airflow 3.2.2 Python 3.11 constraints where needed. Native validation runs both the DAG import check and a complete Spark interval. The Compose smoke test exercises the actual scheduler and its execution API as well as FastAPI report serving and Streamlit health. [Airflow 3.2.2 constraints](https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.11.txt)
