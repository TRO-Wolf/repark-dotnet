# Q18 memory mappings and Q21 worker threads

## Workload and controls

The [prior study](reader-queue-and-retention.md) found that the Q18 scan queue peaked at 3 MiB per worker while process RSS grew substantially. Q21 had five or six unmatched threads after a prestarted action. We added opt-in observations to the Python benchmark tools to investigate both. Engine defaults are unchanged.

The Q18 runs used benchmark code at `7a99e61` with the existing `0.90.0` Release wheel from `be5b8e7`, SHA-256 `b02c5bf24a5133822d808f18f6aa5b2c06df322da0cd24ed9f7b0c52090c21d4`. The December 23 runs used a shared Linux x64 Threadripper 3970X, .NET 11.0.0, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its packaged TPC-H extension. The synthetic SF 1 lineitem file had 6,001,215 rows in 184 groups, SHA-256 `43371cb98a443f06c3dc9eabd5e8167f7421ae2422795440d92f9b218e175017`.

Each query worker had four CPUs, four execution lanes, four Parquet readers, 8,192-row batches, a one-million-row state limit, 256 MiB of tracked state and 1 GiB of spill. We left tiering and host scheduler settings alone. Use the [existing setup](reader-queue-and-retention.md#reproduce) with `B` set to this installation, `left=10,13,7,12` and `right=25,2,22,28` or your own disjoint CPU groups. Use a fresh output directory and apply the same resource guard and loopback isolation to each command.

## New threads in Q21

The first Q21 series used the same installed wheel as Q18 with an earlier copy of the diagnostic driver (SHA-256 `44865d29feaaf311e0e0456bc8227f26e649b3c5d8283d2d34222c2642fde7fe`). All 24 independent sessions returned the expected 100 ordered rows with identical QEngine schemas and no leftover spill files. The first group in each invocation used fresh, prestarted and instrumented prestarted workers. The next group reversed that order. Predicate filtering ran on, off, off and on across invocations.

Across the 16 prestarted queries, every previously unmatched final thread had a start tick strictly between the two inner observation boundaries. The 82 identified thread lifetimes contributed 9.19 CPU seconds. The process counters reported 42.98 CPU seconds in total. That puts the newly identified threads at roughly **21% of observed CPU**. These CPU figures overlap, and sequential procfs readings have slightly different boundaries. Threads that exited before the final observation could escape the thread sample. The eight fresh sessions already counted surviving threads from process start.

| Worker setup | Filter | New threads across four actions | New thread CPU ms | Process CPU ms | First pull ms | Full action ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Parse probes | On | 21 | 555 | 2,688 | 2,069 | 2,073 |
| Parse probes | Off | 20 | 540 | 2,568 | 1,943 | 1,947 |
| Parse and runtime probes | On | 20 | 613 | 2,740 | 2,032 | 2,036 |
| Parse and runtime probes | Off | 21 | 590 | 2,750 | 2,062 | 2,066 |

Times are means per action. The new thread CPU sum ranged from 310 to 770 ms per action. The first-pull observation itself averaged 3.0 ms. The new thread group accounted for 12,459 observed involuntary context switches, separate from 26,268 on matched threads. Runnable-wait accounting was disabled. Switch counts give no duration and cannot establish a scheduling bottleneck.

With runtime probes, filtering saved 56.51 MiB of allocation per first query on average, consistent with the earlier result. Compilation averaged 261 ms with filtering and 267 ms without it. Fresh first actions averaged 2,023 and 2,003 ms respectively. Latency changed direction across the controls. Keep the predicate filter for the allocation benefit. Repeat with scheduler accounting available and correlate the new threads with query phases before changing worker or thread-pool policy.

### Repeat on the updated wheel

The committed driver at `7a99e61` and [wheel B](iceberg-remote-cache.md#interrupted-publication-and-concurrent-eviction) reproduced the row, schema and spill checks in 24 more sessions. The 16 prestarted sessions accounted for all 85 previously unmatched threads. They contributed 12.25 of 58.55 process CPU seconds (20.9%). Filtering saved 56.66 MiB per instrumented action. Mean GC pauses were 80 ms with filtering and 74 ms without. Across the original and repeat runs the largest sampled process-tree RSS was 945.1 MiB, including the driver and input generation.

| Setup | Filtered full action ms | Unfiltered full action ms | Filtered CPU ms | Unfiltered CPU ms |
| --- | ---: | ---: | ---: | ---: |
| Fresh | 2,941 | 2,685 | 3,948 | 3,443 |
| Parse probes | 2,817 | 2,506 | 3,955 | 3,385 |
| Parse and runtime probes | 2,863 | 2,524 | 3,963 | 3,335 |

Filtering was slower on average for all three setups in this repeat. The fresh-worker penalty was 492 ms in the first pair of legs and 21 ms in the second. With parse probes alone, the second pair favored filtering by 246 ms. Both on and off times moved substantially between series. The repeat confirms the allocation benefit and raises a latency concern. These runs cannot isolate a wheel effect because the two installations ran at different times on a shared host.

Use the [original Q21 command](reader-queue-and-retention.md#reproduce) with `--thread-scheduler --worker-totals --worker-runtime-deltas`. Check the [separate thread fields](tpch-cold-actions.md#threads-created-during-a-query) under `actions[0].action_counters.thread_scheduler`. Keep the original unmatched thread IDs and disabled wait fields in the report.

## Q18 after an idle interval

We ran the [paired Q18 experiment](reader-queue-and-retention.md#worker-residency) with 12 warm calls on each of eight fresh workers, this time with an additional two-second pause **before** the event and a two-second pause **after** it. The event was either a read-only observation or one best-effort release of unused pages in the default Arrow memory pool. The observed backend was `mimalloc`. All 56 paired actions overlapped by at least 693 ms. Every result contained the same 57 ordered rows and Arrow schema. Final profiles showed zero live queue, pool, parent, state and spill counters.

[Mapping snapshots](proc_memory.py) follow each memory request and have their own time boundaries. The driver verifies process identity on both sides, classifies each mapping once and discards raw paths and addresses. Each anonymous or dirty byte is already included in RSS. A file mapping can contain anonymous copy-on-write pages. For a mapping with resident bytes R, anonymous bytes A and private dirty bytes D, the overlap is between `max(0, A + D − R)` and `min(A, D)`. The table sums those bounds per worker, then averages all eight workers before treatment.

| Completed queries | RSS MiB | Anonymous MiB | Other RSS MiB | Private dirty MiB | Private dirty and anonymous MiB | Managed estimate MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 210.31 | 131.42 | 78.90 | 139.87 | 129.15–131.42 | 0.69 |
| 4 | 301.97 | 218.80 | 83.17 | 230.34 | 216.53–218.80 | 0.91 |
| 7 | 329.34 | 244.70 | 84.64 | 257.47 | 242.43–244.70 | 0.97 |
| 10 | 351.62 | 266.20 | 85.41 | 279.66 | 263.93–266.20 | 1.04 |
| 13 | 361.55 | 275.55 | 85.99 | 289.52 | 273.28–275.55 | 1.05 |

Anonymous memory accounted for **144.14 MiB of the 151.23 MiB increase**. After 13 queries, RSS ranged from 332.1 to 403.1 MiB. File mappings averaged 89.56 MiB including 3.57 MiB marked anonymous. At every observation the default pool reported zero live bytes. The map categories do not identify allocator ownership. The separate query profiles again showed a 3 MiB queue peak, 51.2 MiB peak tracked state and 34.4 MiB peak live spill.

| Four workers per group | Initial idle change MiB | Change 2 s after event MiB | Change after next query MiB | Next query ms | Next CPU ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Observe | +0.03 | +0.07 | −11.54 | 974 | 1,158 |
| Release | +0.05 | −34.12 | −17.22 | 1,067 | 1,163 |

The last two RSS changes use the reading immediately before the event, after the first idle period. The release itself averaged 2.60 ms. At two seconds the release group's RSS had fallen 34.12 MiB, including a 34.20 MiB drop in anonymous memory. The mean reduction relative to controls narrowed to 5.68 MiB after the next query. Each pair's release worker had a slower next action. The CPU means were close. Keep automatic release disabled on this evidence.

All 136 snapshots passed validation. Two required one retry. An earlier smoke run had a single rejected observation. The final collector retries a malformed snapshot once within the original identity checks. It records `read_attempts` and leaves unavailable totals null if the retry also fails. The median mapping read took 26.7 ms, with a range of 20.7–66.7 ms. These reads are outside query timers and can affect subsequent behavior. Treat the timings as instrumented observations.

## Arrow memory pools in Q18

**The system allocator reduced the worker's resident memory in all eight pairs.** We repeated the mapping experiment twice, this time setting `ARROW_DEFAULT_MEMORY_POOL` to `system` for one client and `mimalloc` for the other. We swapped their CPU groups on the second run. This affects the child environment, including the Python driver. We verified the default backend inside each .NET worker. Each worker processed 13 queries before any release request. All 112 action pairs overlapped by at least 660 ms. Both runs matched the reference rows, types and ordering.

| Run | Arrow pool | RSS at query 1 (MiB) | RSS at query 13 (MiB) | Peak RSS MiB | First ms | Warm ms | Warm CPU ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1, left | system | 144.29 | 215.66 | 259.12 | 1,603 | 810 | 1,258 |
| 1, right | mimalloc | 169.82 | 333.54 | 385.71 | 2,563 | 936 | 1,450 |
| 2, right | system | 136.21 | 200.96 | 244.01 | 1,505 | 876 | 1,291 |
| 2, left | mimalloc | 174.93 | 334.81 | 368.74 | 2,095 | 844 | 1,365 |

Each row averages four workers. Warm wall and CPU time use each worker's median across 12 calls. The RSS columns use the end of queries 1 and 13. Peak RSS is the lifetime process high-water mark reported after query 13. These timings include the effects of running two clients together. They exclude the separate profile query and explicit memory observations.

- Across placements, mean RSS at query 13 fell from 334.18 to 208.31 MiB (37.7%). The individual reductions ranged from 68.54 to 174.55 MiB. The anonymous component fell from 248.24 to 122.34 MiB. Mean peak RSS fell from 377.23 to 251.56 MiB. RSS still grew by 68.06 MiB from the first query with the system allocator.
- Both default pools reported 7,458.73 MiB of cumulative allocations per worker on average and zero live bytes at each observation. Last GC committed memory averaged 2.54 MiB with mimalloc and 2.23 MiB with system. The managed estimates were 1.02 and 1.05 MiB. We did not measure per-query GC pauses in this experiment. The separate profiles had identical 3 MiB queue, 51.19 MiB state and 34.37 MiB spill peaks. All final tracked balances were zero.
- The system allocator had a faster first query in eight pairs and lower median warm CPU time in seven. Warm wall time improved in only five. Its mean warm advantage of 126 ms in the first placement became a 31 ms disadvantage in the second. Worker warm medians ranged from 724 to 937 ms with system and 812 to 1,023 ms with mimalloc. Shared-host latency needs a separate check without the mapping probes.

| Pool and event | Event ms | RSS change after 2 s (MiB) | RSS change after next query (MiB) | Next query ms | Next CPU ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| system, observe | 0 | +0.09 | +1.03 | 799 | 1,098 |
| system, release | 16.99 | −109.98 | −60.14 | 818 | 1,150 |
| mimalloc, observe | 0 | +0.08 | +4.89 | 776 | 1,143 |
| mimalloc, release | 4.56 | −28.81 | −15.42 | 828 | 1,100 |

Event time is the worker's release time. Each row averages four workers and uses the same pre-event baseline as the idle study. A release can affect other users of the allocator. The memory gap between pools was already present before release. Keep automatic release disabled.

Of 272 mapping observations, 271 had complete counters. The second run's third mimalloc worker had an unreadable snapshot after query 9 even after retry. That reading stayed null. All query 1, query 13, idle, event and subsequent readings passed identity, timing and consistency checks. The observed process-tree RSS peaks at 100 ms sampling intervals were 1,868.7 MiB for the original pair of clients, 1,863.9 MiB in run 1 and 1,835.5 MiB in run 2. These include both drivers and data generation.

**Next decision.** Run the allocator comparison without mapping probes on the 22-query suite, retaining unchanged-build controls and reporting per-query regressions. Repeat longer Q18 sessions on dedicated cores. Check other workloads and supported platforms before changing the default pool.

## Reproduce the mapping runs

Use the [setup and `observe` function](reader-queue-and-retention.md#reproduce) with the interpreter and CPU assignments above. Set the memory pool independently for each child inside the isolated environment. The first comparison uses the default for both clients.

```bash
mapping_pair() {
  local tag=$1
  mkdir "$out/$tag"
  observe "$tag" bash -eu -c '
    run_client() {
      local cpus=$1 python=$2 dir=$3 index=$4 backend=$5
      if [[ -n "$backend" ]]; then export ARROW_DEFAULT_MEMORY_POOL="$backend"; fi
      taskset -c "$cpus" "$python" -m tools.benchmarks.tpch_worker_memory \
        --scale-factor 1 --warm-repeats 12 --track-warm-memory --memory-mappings \
        --pre-release-idle-seconds 2 --idle-seconds 2 \
        --synchronize-directory "$dir" --client "$index" --output "$dir-$index.json"
    }
    run_client "$1" "$3" "$4" 0 "$5" & first=$!
    run_client "$2" "$3" "$4" 1 "$6" & second=$!
    status=0
    wait "$first" || status=1
    wait "$second" || status=1
    exit "$status"
  ' _ "$left" "$right" "$B" "$out/$tag" "$2" "$3"
}
mapping_pair defaults "" ""
mapping_pair first system mimalloc
mapping_pair second mimalloc system
```

Use only snapshots with `memory_mappings.status` equal to `ok`. Keep missing data visible. Require `defaultPool.backendName` to match the treatment and both clients to agree on inputs, output schema, ordered rows and resource limits. Compare process identities within each sample. The fresh workers of each client alternate control and release. Compare workers by their verified backend and event, since the backend changes CPU placement in the second run.

## Verification

The two Release test projects passed 2,715 engine and 1,320 Iceberg tests. The updated installed wheel passed 545 selected Python tests covering the benchmarks, Spark and Iceberg parity, cache, migration, predicate counts, worker and Parquet paths. Ruff and both mypy checks passed. All data tests used generated fixtures and loopback isolation. Across the supervised checks, effective available memory stayed at or above 88.06 GiB and free disk stayed above 320.94 GiB. The reserves were 18 GiB of memory and 20 GiB of disk.
