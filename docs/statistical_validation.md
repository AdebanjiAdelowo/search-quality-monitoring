# Statistical validation

The [protocol](validation-plan.md) fixed seeds, repeat counts and thresholds before the runs. All data are synthetic. Evidence is in [`experiment.json`](../evidence/experiment.json) and [`drift.json`](../evidence/drift.json).

```bash
uv run --no-sync python -m sqm.validation experiment --out evidence/experiment.json
uv run --no-sync python -m sqm.validation drift --out evidence/drift.json
```

## Audit of the experiment method

| Topic | Implementation | Check |
| --- | --- | --- |
| Assignment | SHA-256 of experiment name and user ID | Stable under replay and order, and independent across experiment names |
| Experimental unit | User, with one row per user and endpoint | The simulation draws users independently. Real impression logs would need aggregation to users first. |
| Effect and interval | Absolute difference with a Welch interval | Matches SciPy's Welch test and interval |
| Sample ratio | Two-sided exact binomial test at 0.001 | Blocks every mismatch run and overrides a favorable result |
| Planning | Two-proportion normal approximation | Within 1.5 points of power from 20,000 simulated trials |
| Multiple testing | Holm correction over three language segments | The three guardrail metrics are separate requirements, so passing GO needs all of them |
| Stopping | Fixed horizon | No interim analysis is implemented or supported |
| Practical significance | Whole conversion interval must exceed 0.5 points | A significant gain below the threshold does not receive GO |

CUPED is not implemented because the generator has no pre-treatment covariate.

## Experiment decisions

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

## Drift detection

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

The next table covers full-strength shifts. Each cell gives precision and mean first-detection delay in windows, conditional on detection. Parentheses count seeds with no detection.

| Signal | PSI | Jensen-Shannon | Corrected tests | Control limits | CUSUM |
| --- | ---: | ---: | ---: | ---: | ---: |
| Abrupt | 1.000 / 0.00 | 1.000 / 0.00 | 0.994 / 0.00 | 0.968 / 0.00 | 0.984 / 0.00 |
| Catalogue | 1.000 / 0.00 | 1.000 / 0.00 | 0.994 / 0.00 | 0.556 / 2.46 (47 missed) | 0.838 / 1.29 (53 missed) |
| Category | 1.000 / 0.00 | 1.000 / 0.00 | 0.994 / 0.00 | 0.556 / 2.46 (47 missed) | 0.838 / 1.29 (53 missed) |
| Gradual | 1.000 / 2.02 | 1.000 / 2.03 | 0.994 / 0.80 | 0.965 / 0.43 | 0.981 / 0.80 |
| Locale | 1.000 / 0.00 | 1.000 / 0.00 | 0.994 / 0.00 | 0.556 / 2.46 (47 missed) | 0.838 / 1.29 (53 missed) |
| Relevance | 1.000 / 0.00 | 1.000 / 0.00 | 0.994 / 0.00 | 0.556 / 2.46 (47 missed) | 0.838 / 1.29 (53 missed) |
| Zero-result | 1.000 / 0.60 | 1.000 / 1.08 | 0.994 / 0.00 | 0.556 / 2.46 (47 missed) | 0.838 / 1.29 (53 missed) |

### Which method suits which signal

| Signal | Suitable | Reason |
| --- | --- | --- |
| Abrupt latency | Control limits, corrected tests | All half-strength windows detected with no delay |
| Gradual latency | Control limits, CUSUM, corrected tests | PSI and Jensen-Shannon react about two windows later |
| Category, locale, missing attributes | Corrected tests | PSI and Jensen-Shannon detect the full-strength shift but few half-strength windows |
| Zero-result rate | Corrected tests | PSI and Jensen-Shannon missed all half-strength shifts |
| Relevance | PSI, Jensen-Shannon, corrected tests | Applies only where per-query NDCG is available. The daily monitor has no such field. |

Corrected tests gain sensitivity with sample size, so at high traffic they will flag shifts too small to matter. PSI and Jensen-Shannon measure magnitude and are useful as a second condition. These results cover the tested shifts and window size only.
