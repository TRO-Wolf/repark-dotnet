# Local partition jobs

For grouped aggregations and equijoins across multiple reducers, use the [grouped shuffle](grouped-shuffle.md), [partitioned join](partitioned-join.md) and [remote execution backend](remote-reducers.md).

RePark .NET can run the same SQL query in several native C# processes on one machine. Each worker receives one immutable Arrow IPC stream or Parquet file as table `input`. Its Arrow IPC result becomes visible when the checkpoint records a winning attempt. A second API runs a global SQL stage over the completed map results.

## Run a partition-local query

```python
from repark_dotnet.jobs import Partition, run_partitions
import pyarrow as pa

parts = [
    Partition("2026-12-01", "/data/2026-12-01.parquet", "parquet"),
    Partition("2026-12-02", "/data/2026-12-02.arrows", "ipc"),
]
job = run_partitions(
    "SELECT region, SUM(sales) AS subtotal FROM input GROUP BY region",
    parts,
    "/checkpoints/daily-region-totals",
    max_workers=2,
    max_attempts=3,
    max_memory_bytes=128 * 1024**2,
    spill=True,
)
for part in job.partitions:
    with pa.ipc.open_stream(part.path) as reader:
        for batch in reader:
            process(batch)  # Your batch consumer
```

Use a unique string ID for each partition. The returned tuple preserves the declared input order. A group or limit in this query applies separately to each file. If several partitions contain the same region, each worker can produce a subtotal for that region.

The coordinator accepts native engine limits through `batch_size`, `max_state_rows`, `max_memory_bytes`, `max_spill_bytes` and `timeout_seconds`. Each attempt has its own limits. For example, four workers each allowed 128 MiB of retained state can reserve up to 512 MiB in total, in addition to codec, runtime and coordinator overhead. `max_workers` bounds active attempts per coordinator. Each attempt uses a native host and a small POSIX guardian. `spill=True` gives each attempt its own private spill directory.

## Run a global aggregate

```python
from repark_dotnet.jobs import run_query_job

query = run_query_job(
    "SELECT region, SUM(sales) AS subtotal, COUNT(sales) AS present "
    "FROM input GROUP BY region",
    parts,
    "/checkpoints/global-region-top10",
    reduce_sql=(
        "SELECT region, SUM(subtotal) AS revenue, SUM(present) AS orders "
        "FROM input GROUP BY region ORDER BY revenue DESC, region ASC LIMIT 10"
    ),
    max_workers=2,
    spill=True,
)
with pa.ipc.open_stream(query.result.path) as reader:
    print(reader.read_all())
```

`run_query_job` runs the map query, writes all committed map batches to one Arrow IPC exchange in partition order, then starts one native reducer. Table `input` in the reducer contains the map output columns. Every map partition must produce the same Arrow field names, types and nullability. The coordinator writes each batch once during exchange assembly and can process an exchange larger than its RAM. The reducer reads the exchange as a file and uses the ordinary native operators. Provision disk for map outputs, the combined exchange, the reduce output, concurrent private attempts and operator spill. Fingerprinting and integrity verification add sequential reads of persisted files.

Write the two queries explicitly. A global average can combine per-partition sums and non-null counts before dividing in a supported expression or downstream. Per-partition averages generally need weighting. A deterministic global Top-K requires a total sort order when the identity of a tied row matters.

## Checkpoint and recovery

Use a dedicated directory on a trusted POSIX filesystem that supports advisory `flock`, atomic same-filesystem directory rename and file and directory `fsync`. All coordinators must see the same input and checkpoint paths. Workers run locally. Inputs and committed files must remain immutable.

| Record | Purpose |
| --- | --- |
| `job.json` | Freezes SQL text, protocol, engine build fingerprint, execution options, ordered input IDs, formats, absolute paths, sizes and SHA-256 hashes |
| `part-00000000/winner/result.arrows` | Native result stream for one partition |
| `part-00000000/winner/commit.json` | Winning attempt UUID, job fingerprint, row count, byte count and output SHA-256 |
| `complete.json` | Identifies every winner after all partitions have completed |

For a standard RePark .NET host, the fingerprint includes its binary or managed assemblies, runtime configuration, platform-native Parquet libraries when present, and the CLR build and architecture returned by the host. For a custom launcher with another filename, the fingerprint covers that launcher. Pin any downstream binaries and configuration used by the launcher for the lifetime of its checkpoints.

A global job creates separate `map`, `exchange` and `reduce` checkpoints under the chosen directory and writes its own `complete.json` after the reducer succeeds. Its `pipeline.json` binds the map and reduce SQL. Resume the same function with the original inputs and queries. A completed map stage and exchange survive an interrupted reduce. Changed fingerprints and corrupted results raise a `JobError`. A changed query requires another checkpoint directory.

An attempt writes to a unique private directory. Before publication the coordinator verifies the IPC end marker, reads all batches, calculates the checksum and synchronizes the result, metadata and directory. Atomic directory rename selects one winner. Concurrent coordinators can both compute a partition. Only the winning output is referenced by the job. On restart, the coordinator verifies committed checksums and row counts, reuses winners and removes abandoned attempts whose leases have been released. CPU time spent before a failed attempt committed can be repeated.

Pass a `threading.Event` as `cancel` and set it to stop a job. Active subprocesses receive a termination signal and are reaped, with forced termination after a grace period. A guardian monitors a pipe owned by the coordinator, so abrupt coordinator death also stops the native worker. Uncommitted data from a hard-killed coordinator is reclaimed when that checkpoint resumes. Successfully committed partitions remain available.

Retries use a fresh UUID and native process. Signal loss, temporary worker-start failures and explicit temporary process exit status 75 can be retried up to `max_attempts` per partition per invocation. Invalid SQL, resource limits, deadline expiration, classified filesystem errors, invalid Arrow output and input changes surface immediately. `JobError.code`, `.partition` and `.attempt` identify partition failures. Set `max_output_bytes` to cap each durable Arrow IPC result, including the exchange and reducer result. A worker or exchange exceeding the cap fails with `resource_limit` before publishing its output. The attempt cleans its private bytes. The cap is per file. Disk capacity must also account for simultaneous attempts, retained committed checkpoints, immutable input copies and operator spill. Remove a checkpoint after its consumers finish and its inputs can be rebuilt or are durably retained.
