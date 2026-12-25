# Partitioned equijoins

`repark_dotnet.shuffle.run_partitioned_join` joins two ordered lists of immutable IPC streams or Parquet files. The coordinator hashes the full rows of both sides using the same key types, key order and bucket count. A native C# reducer joins each pair of bucket streams. Downstream consumers can read the committed Arrow IPC files independently or use `iter_batches()` to stream them in bucket order.

```python
from repark_dotnet.jobs import Partition
from repark_dotnet.shuffle import run_partitioned_join

events = [
    Partition("2026-04", "/data/events-apr.parquet", "parquet"),
    Partition("2026-05", "/data/events-may.parquet", "parquet"),
]
offers = [Partition("current", "/data/offers.arrows", "ipc")]

job = run_partitioned_join(
    events, offers, "/checkpoints/events-offers",
    keys=["account_id", "currency"], how="left",
    reducers=2, max_workers=2, max_attempts=3,
    batch_size=8192, max_state_rows=1_000_000,
    max_memory_bytes=256 << 20, spill=True,
    max_spill_bytes=1 << 30, max_output_bytes=1 << 30,
)
for r in job.reducers:
    print(r.bucket, r.worker, r.left_rows, r.right_rows, r.rows, r.path)
```

To execute on two worker hosts, construct a `RemoteReducerPool` with two authenticated endpoints and add `backend=pool` to this call. The coordinator maps and assembles input locally and sends each reducer both of its own bucket streams. The worker checks each stream's length, SHA-256 and row count, executes the join, then streams back its result. Each host uses private scratch storage. [Remote worker setup and limits](remote-reducers.md)

## SQL behavior and placement

- Choose `how="inner"` or `how="left"` and supply one key name or an ordered sequence of distinct key names. The names must exist on both sides with the same Arrow type, including decimal precision and scale or timestamp unit and timezone. Key field nullability may differ.
- Input schemas within each side must agree on field order, names, types and nullability. A side with zero rows uses at least one schema-bearing file. Partition IDs must be unique within a side. The same ID may occur on opposite sides.
- A row with any null join key has no match. For a nonnull key with L left rows and R right rows, a match contributes L × R rows. Each unmatched left row contributes one null-extended row to a left join. The output lists every left field followed by the right non-key fields in their original order. Right non-key fields become nullable in a left join. Duplicate output names are errors.
- The native hash assigns a key to one of 1–256 logical buckets. All duplicates for that key reach the same worker on each side. Within each side, bucket fragments follow the original partition order. Row order in the final join is unspecified. [Hash encoding](shuffle-hash.md)
- `max_workers` bounds concurrent tasks within a stage. With a pool, the first attempt for bucket `i` uses endpoint `i % len(endpoints)`. An in-process retry advances by one endpoint. Restarting the coordinator starts the retry index at zero for a bucket without a winner. The default backend starts a fresh local native process for every reducer.
- Skewed keys can concentrate output on one reducer. With `spill=True`, the native join can spill its build side and replay bounded chunks for a large duplicate key. Output remains proportional to the join's full multiplicity. `max_output_bytes` caps total bucket bytes per map, each assembled side/bucket stream and each reducer result. Concurrent tasks, retained checkpoints, worker scratch and transfer quotas require additional capacity.

## Receipts and recovery

| Checkpoint path | Persisted state |
| --- | --- |
| `join.json` | Ordered fingerprints for both sides, join kind, ordered keys, hash version, fanout, native binary/runtime and execution limits |
| `{left,right}/maps/part-00000000/winner/` | One committed source attempt, all its bucket streams, row counts, sizes and hashes |
| `{left,right}/exchanges/part-00000000/winner/` | A source-ordered, checksummed Arrow IPC stream per side and reducer bucket |
| `reducers/part-00000000/winner/` | Joined Arrow IPC stream and per-bucket `commit.json` |
| `complete.json` | The winning map and exchange attempt IDs for each side plus all reducer attempt IDs and hashes |

Reducer receipts include `bucket`, `attempt`, `worker`, `elapsedSeconds`, `leftRows`, `leftBytes`, `leftSha256`, `rightRows`, `rightBytes`, `rightSha256`, and output `rows`, `bytes`, `sha256`. On the Python result, inspect `left_maps`, `right_maps`, `left_exchanges`, `right_exchanges`, and `reducers`. Each reducer exposes `path`, `attempt`, `worker`, `left_rows`, `left_bytes`, `left_sha256`, `right_rows`, `right_bytes`, `right_sha256`, `rows`, `bytes`, and `sha256`.

Rerun the same call against the same checkpoint to resume. Per-task atomic publication selects one winning attempt. The coordinator verifies committed files and reuses winners from either side and every completed reducer. A changed input, join definition, native build or execution limit rejects the old checkpoint. A transport interruption or abrupt worker exit can retry that task. A deterministic query error, quota error or corrupt winner stops the job. Scheduling controls such as `max_workers` and `max_attempts` can change on resume. Supply a `threading.Event` in `cancel` for cooperative cancellation and optionally set `timeout_seconds` per native task. [Partition job checkpoint requirements](jobs.md)
