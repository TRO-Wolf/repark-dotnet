# First-action diagnostic

Run this opt-in Linux diagnostic from the repository root with an installed Release wheel and the [TPC-H dependencies](tpch.md#setup). It reuses the driver's deterministic generator, query text, DuckDB oracle, ordered value checks and Arrow schema checks. It generates disposable synthetic files. No runtime defaults change.

```bash
scripts/iceberg/offline.sh env -u QENGINE_CLI taskset -c "$CPUS" "$PYTHON" \
  -m tools.benchmarks.tpch_cold_actions --query 21 --scale-factor 0.25 \
  --runs 3 --warm-repeats 3 --execution-parallelism 4 --parquet-parallelism 4 \
  --timeout-seconds 60 --output /tmp/q21-cold.json
```

Set `CPUS` to dedicated allowed cores and `PYTHON` to the installed-wheel interpreter. Retain the revision and wheel SHA-256 alongside each local report. Repeat in the reverse wheel order, including a separate installation of the unchanged wheel. To retain the pressure control, repeat with `--max-state-rows 65536`. Then repeat at `--scale-factor 1`. Resource-supervise substantial runs as in the [TPC-H guide](tpch.md#setup). Keep generated data and raw machine reports out of commits.

Each pair alternates two independent sessions. `fresh` leaves the worker untouched until the first query. `prestarted` first sends two bounded `parseSql` requests to the **same worker**, using `SELECT id FROM probe` with no sources. Those requests initialize the runtime and parser without binding tables, reading Parquet or executing the query. Their individual times and counters appear in `startup_first_parse_and_repeat`. This measures startup plus first parsing. The protocol has no separate worker-ready handshake. Imports, setup, generation and the oracle run are outside action timing. Operating-system caches are shared. First query, first pull, Arrow completion and Python conversion are recorded separately. Empty results measure EOF at the first pull. No profile execution supplies counters for an earlier action.

`first_pull_counters` and `action_counters` use enclosing `/proc/<pid>/stat` snapshots for whole-process CPU, including exited threads. CPU resolution is one scheduler clock tick. A fresh action uses zero as the new process's baseline. Process identity includes its start tick. Each counter interval preserves its before/after monotonic snapshot-read boundaries. Compare them with the action's `start_ns`, `first_pull_ns` and `end_ns`. Reads are sequential and not atomic. The first-pull snapshot adds the reported `included_observation_seconds` to total and Arrow time. These are instrumented diagnostics. Compare ordinary driver timing separately.

Runnable wait is a **lower bound**, available only when `sched_schedstats` is enabled and readable. Fresh intervals sum the lifetime wait of threads still observable at the boundary. Other intervals include only threads with the same ID and start tick at both boundaries. New, exited, reused or unread threads are excluded and counted. Threads that start and exit entirely between snapshots remain invisible. A zero lower bound does not establish no contention, and waits from different threads overlap. Disabled, unreadable or empty observations report `null`. The diagnostic does not enable kernel accounting or infer wait from elapsed time minus CPU.

For the exact-count control add `--no-filter-distinct-count` on a wheel supporting that Session option. Also retain `--no-typed-distinct-count` and the fully unfused `--no-fuse-distinct-count` control. Flags are omitted from Session construction unless selected, so the default diagnostic can run on an older baseline wheel. Use identical limits, reader counts, compilation overrides and session lengths for both wheels. The JSON records explicit .NET tiering overrides and inherited CPU affinity. Repeat long or concurrent runs separately. This tool has no timing pass criteria.

The isolated tests use fake workers and procfs fixtures and require no generated data or native queries.

```bash
scripts/iceberg/offline.sh "$PYTHON" -m pytest -q tests/benchmarks/test_tpch_cold_actions.py
```
