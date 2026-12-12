# Scalability

The benchmark measures one-day ingestion: read Parquet, remove duplicates, sort by event ID, write one file, and validate it. It ran on an Apple M3 Pro with 18 GB of memory. Spark used two local workers and a 768 MiB driver heap. DuckDB used two threads and a 512 MB limit. Each engine ran three times per size in a fresh process, with alternating order. Evidence is in [`scalability.json`](../evidence/scalability.json).

```bash
uv run --no-sync python -m sqm.scalability --root data/scale --repeats 3 --out evidence/scalability.json
```

Timings are medians, with the observed range in parentheses. Peak RSS is the highest sampled process-tree value across runs.

| Events | Engine | Wall (s) | JVM and source setup (s) | Ingest (s) | Events per second | Peak RSS (MiB) | Output (MB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | DuckDB | 0.96 (0.95 to 1.05) | 0.00 | 0.26 (0.26 to 0.34) | 38,029 | 205 | 0.7 |
| 10,000 | Spark | 7.58 (7.22 to 7.80) | 4.43 | 1.94 (1.91 to 1.96) | 5,154 | 789 | 0.7 |
| 100,000 | DuckDB | 1.06 (1.06 to 1.11) | 0.00 | 0.34 (0.33 to 0.34) | 295,917 | 278 | 6.9 |
| 100,000 | Spark | 8.06 (7.75 to 8.50) | 4.31 | 2.68 (2.55 to 2.82) | 37,360 | 841 | 7.0 |
| 1,000,000 | DuckDB | 1.60 (1.58 to 1.65) | 0.00 | 0.79 (0.77 to 0.82) | 1,265,994 | 747 | 68.5 |
| 1,000,000 | Spark | 12.66 (12.37 to 13.34) | 4.49 | 7.05 (6.84 to 7.15) | 141,772 | 1,354 | 69.2 |

| Events | Input files | Spark source partitions | Shuffle partitions | Output files |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 1 | 1 | 4 | 1 |
| 100,000 | 4 | 2 | 4 | 1 |
| 1,000,000 | 40 | 2 | 4 | 1 |

## Reading the results

- Every run stayed within the 180 second and 2,600 MiB limits, and the two engines' outputs produced matching metrics at every size.
- DuckDB was faster at every tested size. Spark ingestion took about nine times as long at one million events, and several more seconds went to starting the JVM and opening the source.
- Spark's throughput rose with size, from about 5,000 to 142,000 events per second, as fixed overhead was spread over more rows. No crossover was observed, and these runs do not show where one would occur.
- Both engines share the same DuckDB validation step, so the ingestion gap comes from Spark's deduplication, global sort and single-file write. The single output file forces the final stage through one task and would be the first thing to change on a cluster.

## Scope

Spark performs ingestion only. DuckDB computes the report metrics for both engines, so metric agreement verifies that the ingested data match. It does not test a Spark implementation of the aggregations. The runs used local mode on a shared laptop and say nothing about cluster scaling. Five million events were not tested. Peak memory is sampled every 0.15 seconds and can miss short spikes.

An earlier single-run benchmark reused the same attribute values in every 25,000-row chunk. The generator was corrected and the benchmark repeated. The conclusion did not change.
