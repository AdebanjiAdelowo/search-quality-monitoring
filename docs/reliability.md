# Reliability

## Scheduler failure and recovery

The Compose smoke test publishes 2025-01-08 through the Airflow scheduler with Spark, then adds a truncated Parquet file and reprocesses the same interval. The test uses its own Compose project, metadata volume and data directory. Evidence is in [`reliability.json`](../evidence/reliability.json).

```bash
sh scripts/container-smoke.sh
```

| Check | Result |
| --- | --- |
| Clean partition and report keep their SHA-256 digests while ingestion fails | Pass |
| No downstream task runs after the failure | Pass |
| Scheduler retries ingestion without a manual restart | Pass, succeeding on attempt 3 |
| Final report is byte-identical to the first | Pass |
| Event count and experiment assignments are unchanged | Pass |

Recovery took 88 seconds after the failure was observed, including a shortened base retry delay of 30 seconds. The default is 120 seconds, set with `SQM_RETRY_SECONDS`.

## Offline recovery tests

`tests/test_recovery.py` runs without Airflow, Java or network access.

| Condition | Verified behavior |
| --- | --- |
| Conflicting duplicate, invalid value, null, wrong day, wrong schema, truncated file | Ingestion fails, the last good partition is unchanged, and no temporary files remain |
| Missing or empty input | The last good partition is unchanged |
| Retry after replacing the bad file | Output equals a run that never failed |
| Interrupted publication | The old partition survives and the next run succeeds |
| Late and repeated events | Duplicates collapse and the result does not depend on arrival order |
| Failed daily run | The previous report is unchanged |

These tests use DuckDB. Spark shares the schema check, validation and publication code, and the scheduler test covers one Spark failure. Process kills, full disks, concurrent writers and metadata database loss were not tested.
