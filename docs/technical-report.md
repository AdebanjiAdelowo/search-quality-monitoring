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

## Held-out validation

The [validation protocol](validation-plan.md) fixed the seeds, repeat counts and acceptance thresholds before these runs. Every preregistered check in the experiment, drift and scalability suites passed. All inputs are synthetic. Full results are in [`evidence/`](../evidence).

### Experiment decisions

Each scenario ran 1,000 times with 12,000 users. The policy required a conversion gain above 0.5 points, and the offline relevance inputs were fixed at passing values, so these rates are conditional on passing relevance checks.

| Scenario | Rejection rate | Interval coverage | GO | NO-GO | INCONCLUSIVE |
| --- | ---: | ---: | ---: | ---: | ---: |
| A: A/A | 5.9% | 94.1% | 3 | 153 | 844 |
| B: Positive | 98.5% | 94.4% | 918 | 2 | 80 |
| C: Negative | 99.9% | 94.4% | 0 | 1000 | 0 |
| D: Sample-ratio mismatch | 5.2% | 94.8% | 0 | 1000 | 0 |
| E: Latency regression | 98.7% | 96.3% | 0 | 1000 | 0 |
| F: Segment degradation | 47.9% | 94.8% | 6 | 979 | 15 |

The A/A rejection rate has a Wilson 95% interval of 4.6% to 7.5%. The largest absolute bias across scenarios was below 0.0003. Unsafe GO decisions peaked at 0.6% in scenario F, with a Wilson interval of 0.3% to 1.3%. The point estimate meets the 1% criterion, but the interval does not exclude a rate slightly above it. The 153 A/A runs marked NO-GO are cases whose upper conversion bound fell below the required gain, or that failed another blocking check.

### Drift detection

Each signal and amplitude used 60 seeded trajectories with seven reference windows, six stationary windows and six shifted windows of 350 events. Cells show the share of shifted windows flagged.

| Signal | Amplitude | PSI | Jensen-Shannon | Corrected tests | Control limits | CUSUM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Abrupt | 0.5 | 90.6% | 87.5% | 100.0% | 100.0% | 99.2% |
| Abrupt | 1.0 | 100.0% | 100.0% | 100.0% | 100.0% | 100.0% |
| Catalogue | 0.5 | 9.7% | 5.0% | 100.0% | 4.2% | 8.6% |
| Catalogue | 1.0 | 99.7% | 99.7% | 100.0% | 4.2% | 8.6% |
| Category | 0.5 | 5.8% | 5.6% | 99.4% | 4.2% | 8.6% |
| Category | 1.0 | 100.0% | 100.0% | 100.0% | 4.2% | 8.6% |
| Gradual | 0.5 | 23.1% | 21.1% | 67.2% | 75.0% | 73.6% |
| Gradual | 1.0 | 66.4% | 66.1% | 86.7% | 92.8% | 86.7% |
| Locale | 0.5 | 11.9% | 10.3% | 100.0% | 4.2% | 8.6% |
| Locale | 1.0 | 100.0% | 100.0% | 100.0% | 4.2% | 8.6% |
| Relevance | 0.5 | 100.0% | 100.0% | 100.0% | 4.2% | 8.6% |
| Relevance | 1.0 | 100.0% | 100.0% | 100.0% | 4.2% | 8.6% |
| Zero-result | 0.5 | 0.0% | 0.0% | 94.2% | 4.2% | 8.6% |
| Zero-result | 1.0 | 66.4% | 56.7% | 100.0% | 4.2% | 8.6% |
| Stationary false alerts | 0 | 0.0% | 0.0% | 1.1% | 3.8% | 5.1% |

Control limits and CUSUM track mean latency only, so their alerts on other signals are incidental. PSI and Jensen-Shannon missed every half-strength zero-result shift and caught 66.4% and 56.7% of windows at full strength. The corrected tests were the most sensitive method overall, with the lowest recall on gradual latency changes. The shifts are simulated and independent across windows, so these rates do not transfer directly to seasonal or correlated traffic.

### Engine scaling

One cold run per engine and size used two workers. Spark had a 768 MiB driver heap. Both engines produced matching aggregates at every size.

| Events | Engine | Wall time (s) | Ingest time (s) | Peak process-tree RSS (MiB) | Parquet (MB) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10,000 | DuckDB | 1.7 | 0.4 | 198 | 0.7 |
| 10,000 | Spark | 16.3 | 2.3 | 667 | 0.7 |
| 100,000 | DuckDB | 1.2 | 0.3 | 276 | 6.9 |
| 100,000 | Spark | 9.3 | 3.4 | 768 | 6.8 |
| 1,000,000 | DuckDB | 1.8 | 0.9 | 631 | 66.5 |
| 1,000,000 | Spark | 15.9 | 9.5 | 941 | 66.0 |

Single runs on a shared machine give indicative timings without variance estimates. DuckDB was faster at every tested size, and Spark's wall time includes session startup.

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

The dated decision report is written under `data/reports/`. The simulation calibration report is written to `data/benchmarks/calibration.json`. The judgments-only scenario B passed the evaluated numerical checks and is INCONCLUSIVE under the current policy because the catalogue evidence was unavailable.

### Catalogue-backed benchmark and decision

The official Parquet catalogue projection retained all 1,814,924 source rows and the five columns used by the benchmark. The projection fetch checks byte ranges against the pinned server ETag. The whole-file SHA-256 is available through the full downloader. The local run reused an earlier prefix from the same pinned catalogue transfer. Of 5,636 judged locale-product pairs, all had catalogue rows. Among them, 264 had a missing brand, 2,124 had a missing color, and zero had a missing title.

| Catalogue-backed ranker | Recall@10 | NDCG@10 |
| --- | ---: | ---: |
| Token overlap | 0.53727 | 0.70758 |
| Weighted overlap | 0.52931 | 0.69365 |

Scenario B received NO-GO because the candidate lost 0.01394 NDCG, exceeding the permitted 0.01000 loss. The other scenarios also failed at least one experiment check. The positive simulated conversion outcome did not change the relevance finding. These decisions are advisory outcomes for the simulated scenarios.

Generate the catalogue-backed report with `uv run --no-sync python scripts/project_esci.py`, followed by `uv run --no-sync python -m sqm.pipeline run 2025-01-08 --degrade-final`.

The Airflow extra pins its execution API and SQL dependencies to the upstream Airflow 3.2.2 Python 3.11 constraints where needed. Native validation runs both the DAG import check and a complete Spark interval. The Compose smoke test exercises the actual scheduler and its execution API as well as FastAPI report serving and Streamlit health. [Airflow 3.2.2 constraints](https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.11.txt)
