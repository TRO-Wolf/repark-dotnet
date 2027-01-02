# First-action diagnostic

Run this opt-in Linux diagnostic from the repository root with an installed Release wheel and the [TPC-H dependencies](tpch.md#setup). It reuses the driver's deterministic generator, query text, DuckDB oracle, ordered value checks and Arrow schema checks. It generates disposable synthetic files. No runtime defaults change.

```bash
scripts/iceberg/offline.sh env -u REPARK_CLI -u QENGINE_CLI taskset -c "$CPUS" "$PYTHON" \
  -m tools.benchmarks.tpch_cold_actions --query 21 --scale-factor 0.25 \
  --runs 3 --warm-repeats 3 --execution-parallelism 4 --parquet-parallelism 4 \
  --timeout-seconds 60 --output /tmp/q21-cold.json
```

Set `CPUS` to dedicated allowed cores and `PYTHON` to the installed-wheel interpreter. Retain the revision and wheel SHA-256 alongside each local report. Repeat in the reverse wheel order, including a separate installation of the unchanged wheel. To retain the pressure control, repeat with `--max-state-rows 65536`. Then repeat at `--scale-factor 1`. Resource-supervise substantial runs as in the [TPC-H guide](tpch.md#setup). Keep generated data and raw machine reports out of commits.

Each pair alternates two independent sessions. `fresh` leaves the worker untouched until the first query. `prestarted` first sends two bounded `parseSql` requests to the **same worker**, using `SELECT id FROM probe` with no sources. Those requests initialize the runtime and parser without binding tables, reading Parquet or executing the query. Their individual times and counters appear in `startup_first_parse_and_repeat`. This measures startup plus first parsing. The protocol has no separate worker-ready handshake. Imports, setup, generation and the oracle run are outside action timing. Operating-system caches are shared. First query, first pull, Arrow completion and Python conversion are recorded separately. Empty results measure EOF at the first pull. No profile execution supplies counters for an earlier action.

Add `--schema-timings` to split the first pull without sending another worker request. Both `sql_seconds` (when `session.sql` returns) and `schema_seconds` (when the Arrow stream opens) start at the beginning of the action. The interval `schema_to_first_pull_seconds` starts when the stream opens and ends with the first batch or EOF. Add this interval to `schema_seconds` to recover `first_pull_seconds`. These are client observations and can include scheduling, transport, startup and JIT. No additional process counters are read between those boundaries.

`first_pull_counters` and `action_counters` use enclosing `/proc/<pid>/stat` snapshots for whole-process CPU, including exited threads. CPU resolution is one scheduler clock tick. A fresh action uses zero as the new process's baseline. Process identity includes its start tick. Each counter interval preserves its before/after monotonic snapshot-read boundaries. Compare them with the action's `start_ns`, `first_pull_ns` and `end_ns`. Reads are sequential and not atomic. The first-pull snapshot adds the reported `included_observation_seconds` to total and Arrow time. These are instrumented diagnostics. Compare ordinary driver timing separately.

Runnable wait is a **lower bound**, available only when `sched_schedstats` is enabled and readable. Fresh intervals sum the lifetime wait of threads still observable at the boundary. Other intervals include only threads with the same ID and start tick at both boundaries. New, exited, reused or unread threads are excluded and counted. Threads that start and exit entirely between snapshots remain invisible. A zero lower bound does not establish no contention, and waits from different threads overlap. Disabled, unreadable or empty observations report `null`. The diagnostic does not enable kernel accounting or infer wait from elapsed time minus CPU.

For the exact-count control add `--no-filter-distinct-count` on a wheel supporting that Session option. Also retain `--no-typed-distinct-count` and the fully unfused `--no-fuse-distinct-count` control. Flags are omitted from Session construction unless selected, so the default diagnostic can run on an older baseline wheel. Use identical limits, reader counts, compilation overrides and session lengths for both wheels. The JSON records explicit .NET tiering overrides and inherited CPU affinity. Repeat long or concurrent runs separately. This tool has no timing pass criteria.

Use `--pair-filter-distinct-count` to compare the default and disabled settings in adjacent independent sessions. This doubles the number of sessions for each mode and shares the generated input, DuckDB result and checked Arrow schema. Read the effective setting from each sample's `filter_distinct_count` field. Match samples by `pair` and `mode`. Each block of four runs puts the default first, second, second and first. This balances the order independently of reversing the session modes. Use a multiple of four runs for measurements. Pairing requires the default distinct-count controls. Verify the plan separately before attributing an effect to the reducer.

The isolated tests use fake workers and procfs fixtures and require no generated data or native queries.

```bash
scripts/iceberg/offline.sh "$PYTHON" -m pytest -q tests/benchmarks/test_tpch_cold_actions.py
```

## Worker memory after each action

Add `--worker-residency` to collect Linux `VmRSS` and `VmHWM` immediately after each query action. The `residency` object records bytes, observation start and end times, PID and process start ticks. The diagnostic rechecks identity against the final CPU observation. Missing, malformed or inconsistent counters fail the requested measurement. Without the flag there is no extra read.

The RSS reading estimates the worker's current resident pages. Peak RSS covers the worker's lifetime through that reading. It can include earlier queries, parsing and concurrent activity. Do not sum high-water marks across actions. The status read is outside the action timer and precedes any runtime observer request. Compare the same settings and action counts across builds. Use the [mapping diagnostic](tpch.md#worker-residency) to investigate where resident pages are mapped.

## Worker runtime totals

Add `--worker-totals` with `--warm-repeats 0` to observe a fresh worker through its first query. Each session makes one [read-only request](../../docs/architecture.md#inspect-a-worker-after-execution) after the final timed action and result validation. The diagnostic checks the original process ID, process scope and nonnegative finite counters. Older wheels can use the default command without this option.

`worker_runtime_totals` covers process startup, the two parse probes in prestarted sessions, all query actions and the observer dispatch up to sampling. The totals include concurrent work. JIT compilation milliseconds can overlap execution, and worker GC pauses cannot be assigned to specific operators. The observer does not run another query. With warm repeats enabled these totals also include all repeats. Use the individual CPU and first-pull observations for the corresponding action intervals. Do not subtract the cumulative totals from wall time.

## Per-action runtime changes

Add `--worker-runtime-deltas` to keep both original controls and run a third session, `prestarted_runtime`. Alternate the order of all three sessions and reverse it on the next run. The third worker receives the same two parse probes, then completes one `workerRuntime` request to initialize the observer. The second reading establishes the first baseline. The report retains both readings and the change between them under `worker_runtime_diagnostic`. A completed request does not establish that compilation or collection has stopped.

Each `actions[].worker_runtime_delta` includes raw cumulative readings, differences in JIT and GC counters, the PID and Linux process start tick. Each warm action takes its own new baseline. The diagnostic checks process identity, monotonic counters and timer boundaries. Observer calls sit outside the query timers. Counter intervals include the tail of one response, the dispatch of the next observation and background activity. Compare the extra session with the ordinary prestarted control to see how observation changes the workload. Keep `--worker-totals` for separate process totals including those calls. See the [SF 1 comparison](reader-queue-and-retention.md#first-query-compilation).

## Thread scheduling evidence

On Linux, add `--thread-scheduler` to the diagnostic to collect thread CPU from `stat` and context switches from `status`. The report adds a `thread_scheduler` object to parse, first-pull and whole-action counters. It includes per-thread deltas, observed counts, missing or reused thread IDs and unread entries. Whole-process CPU still comes from the process stat file.

- For a fresh process, counts start at zero for each thread still present at the observation. For an existing worker, compare only threads with the same ID and start tick at both endpoints. Short-lived threads can escape both observations.
- `threads[].cpu_seconds` uses user and system ticks from the read that verifies the thread identity. `cpu_threads` counts valid deltas and `observed_cpu_seconds` sums them. Missing counters yield `null` and a measured zero stays zero. At 100 ticks per second each thread has 10 ms resolution. Compare averages across actions. Independent rounding, thread churn and sequential reads can move the sum above or below process CPU. Never add the two.
- `voluntary_context_switches_lower_bound` and `involuntary_context_switches_lower_bound` are event counts. Neither measures time spent runnable. A zero means at least one measured thread and no events observed. Missing coverage yields `null` when there are no usable samples.
- Runnable-wait seconds require kernel scheduler accounting and readable `schedstat` files. The diagnostic leaves host settings alone. If accounting is disabled, wait time stays `null`.
- Snapshots read thread files sequentially. Check `included_observation_seconds` for the first-pull observation included in Arrow and total time. Keep the option the same across comparisons. Use `--worker-totals --warm-repeats 0` to relate a single query to cumulative compilation and GC work.

### Threads created during a query

The [coverage study](worker-mappings-and-threads.md#new-threads-in-q21) measures threads that start after an existing worker's first observation. The optional `thread_scheduler.born_during_interval` section records their surviving lifetime counters separately. The original matching-thread aggregates and unmatched ID lists stay intact.

Linux start ticks are coarse. We compare them to `CLOCK_BOOTTIME` in the same observer time namespace. A new thread must have been absent from the initial task listing and its tick must be strictly between the tick containing the end of the first snapshot and the tick containing the start of the second. A second stat read checks that the thread identity stayed stable while reading its counters. Check `excluded_thread_ids` for ambiguous ticks, reused IDs, pre-existing threads and missing boundaries. Fresh workers already have a lifetime baseline and skip this classification.

Each measured thread contributes only available signals. The CPU sum is tick-granular and overlaps the process CPU total. The snapshot interval can extend beyond the query timer. Work on threads that exit before the final snapshot remains invisible to the thread measurements. Null wait fields still mean unavailable. An involuntary switch counts a scheduling event and gives no duration.

## Q21 on December 23

**Worker startup alone does not explain the earlier delay.** None of the 16 first queries at SF 1 took longer than 2.84 seconds. The [earlier 13-second observation](pinned-decode-and-counts.md#rechecking-the-slower-cases) remains unexplained. Filtering inside the typed reducer cost more time on several first actions at SF 1. The smaller pressure test changed direction. Keep this option available as a diagnostic and repeat with scheduler, JIT and GC events on a quiet host before changing policy.

### Protocol

The [driver](tpch_cold_actions.py) at `f795c1f` used one installed QEngine 0.90.0 Linux x64 Release wheel for both settings. Engine `c4deb9c` has wheel SHA-256 `b659990ef3df1322a7047e97e211b22c7141316daabeb5bec2fbc6d1f9b1aa3b`. This isolates the predicate switch exposed in `445fe0f` while leaving typed and fused reduction eligible. The shared host used a Threadripper 3970X, SDK 11.0.100, .NET 11.0.0 with no tiering overrides, CPython 3.12.3, PyArrow 26.0.1 and DuckDB/dbgen 2.0.0. Four pinned CPUs, four readers and four execution lanes were constant. The DuckDB oracle used one thread with a 512 MB limit.

Repeat the command above in on, off, off, on order at each scale. Use a fresh report per invocation. Set `DOTNET_PROCESSOR_COUNT=4`, `OMP_NUM_THREADS=1` and `ARROW_IO_THREADS=1`. Each invocation ran `--runs 2`, alternating fresh then prestarted and prestarted then fresh. Add `--no-filter-distinct-count` only for off. Keep the 8,192-row batch size, 256 MiB tracked memory and 1 GiB spill limits. The resource supervisor sampled at a requested 100 ms with 18 GiB available RAM and 20 GiB free disk reserves.

| Control | Options | Lineitem rows | Snappy row groups |
| --- | --- | ---: | ---: |
| SF 1 | `--scale-factor 1 --max-state-rows 1000000 --warm-repeats 1` | 6,001,215 | 184 |
| Pressure | `--scale-factor 0.25 --max-state-rows 65536 --warm-repeats 2` | 1,499,579 | 46 |

Within each scale the generated file hashes, SQL, oracle results, 100 ordered rows, column names, Arrow schema and controls matched across invocations. All 32 workers were fresh per session. Each worker completed its own warm actions and each session left its spill directory empty. Earlier exploratory sessions are excluded.

### Action times

All figures are in milliseconds. The first-query and warm columns are medians of individual actions, with four first queries per row, four warm actions at SF 1 and eight under pressure. The first pull and CPU columns cover the first query only. Prestarted times exclude the two separate parses.

| Control | Worker | Filter | First query | First range | First pull | Worker CPU | Warm | Warm range |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SF 1 | Fresh | On | 2,341.8 | 1,842–2,832 | 2,340.9 | 2,760 | 2,306.4 | 1,977–3,297 |
| SF 1 | Fresh | Off | 2,030.0 | 1,898–2,329 | 2,028.4 | 2,630 | 2,063.8 | 1,832–2,324 |
| SF 1 | Prestarted | On | 2,090.3 | 1,763–2,227 | 2,088.9 | 2,690 | 2,384.0 | 2,048–2,670 |
| SF 1 | Prestarted | Off | 1,929.0 | 1,840–2,344 | 1,927.3 | 2,610 | 2,395.1 | 1,860–2,519 |
| Pressure | Fresh | On | 645.1 | 607–684 | 643.6 | 765 | 560.8 | 474–1,036 |
| Pressure | Fresh | Off | 672.4 | 646–858 | 670.7 | 795 | 588.8 | 482–767 |
| Pressure | Prestarted | On | 611.2 | 598–801 | 610.1 | 735 | 587.8 | 434–785 |
| Pressure | Prestarted | Off | 590.4 | 553–642 | 589.6 | 745 | 550.8 | 459–696 |

At SF 1 the two fresh first-query medians were 2,622.6 and 2,056.6 ms with filtering versus 2,160.4 and 1,983.2 ms without it. Under pressure they were 645.1 and 645.8 ms versus 672.4 and 751.8 ms. The SF 1 startup and first parse medians were 50.1 ms on and 55.3 ms off. The second parse took 1.3 and 1.1 ms. The first parse exercises only a small part of the engine. It cannot warm the full query plan.

Across all 80 actions conversion took under 0.18 ms and the included first-pull snapshot under 0.48 ms. At SF 1 the median complete Arrow time was 2,207.0 ms and the median first pull took 2,205.9 ms. Under pressure these were 602.5 and 601.2 ms. The host had scheduler statistics disabled. Runnable waits are unknown. Process CPU has 10 ms resolution and includes concurrent threads. No compilation or GC events were collected over these intervals.

Maximum sampled tree RSS, including generation, was 935.9 MiB on and 934.9 MiB off at SF 1. Under pressure it was 748.9 and 748.3 MiB. Cleanup alone cannot establish the amount spilled.

### Separate profiles of the typed reducer

To confirm the switch changes the intended operator, regenerate the same inputs with `tpch.generate` and use the two sets of limits above. In fresh `Session` instances set `filter_distinct_count` in true, false, false, true order with `reuse_worker=True` and the same four lanes and readers. Register each table as in `session_sample`. Build `frame = session.sql(tpch.QUERIES[21].sql)`, verify `frame.toArrow()` against the DuckDB rows and previous schema, then call `frame.profile()` once. Use a 90-second timeout and an empty spill directory per session.

The eight profiled actions ran separately from the timings above, alongside local validation on other CPUs. Both settings kept typed reduction. SF 1 retained 9,792,800 distinct tuples from 9,794,511 input rows. Under pressure the corresponding counts were 2,446,366 and 2,448,042.

| Control | Filter | Groups tested inside reducer | Rejected | Mean worker allocation MiB | Peak tracked bytes | Spill bytes written |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| SF 1 | On | 2,875,365 | 1,251,908 | 379.48 | 38,466,424 | 22,905,336 |
| SF 1 | Off | 0 | 0 | 436.13 | 38,466,424 | 22,911,096 |
| Pressure | On | 719,005 | 313,343 | 111.73 | 8,943,036 | 24,485,488 |
| Pressure | Off | 0 | 0 | 125.67 | 8,943,036 | 24,500,464 |

All profiles emitted 100 rows and ended with zero current tracked memory and spill. Mean allocation fell by 56.65 MiB at SF 1 and 13.94 MiB under pressure. Disabling the predicate switch moves filtering downstream. It preserves exact counts and the final answer. Retain the allocation saving while investigating first-action time.
