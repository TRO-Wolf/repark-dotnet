# Q18 scan queues, worker residency and Q21 startup

Keep allocator release diagnostic-only. Q18's parallel queues held at most 3 MiB per worker, and the initial RSS reduction from releasing unused allocator pages mostly vanished after a single follow-up query. Keep Q21 predicate filtering enabled. It saved 56.65 MiB of allocation around the query even after startup. Shared-host latency varied too much to support a speed claim.

## Setup

On December 23, 2026 we ran synthetic SF 1 inputs under [loopback isolation](../../scripts/iceberg/offline.sh) on a shared Linux x64 Threadripper 3970X. The lineitem file contained 6,001,215 rows in 184 groups, SHA-256 `43371cb98a443f06c3dc9eabd5e8167f7421ae2422795440d92f9b218e175017`. Each run checked ordered answers against DuckDB, with exact Arrow schema checks across the QEngine actions. Each client had four distinct logical CPUs, four execution lanes, four Parquet readers and a .NET processor count of four. We used the standard 8,192-row batches, one million state rows, 256 MiB of operator state, 1 GiB of spill, default tiering and no input buffering.

Install the [Release wheels](tpch.md#setup) separately with SDK 11.0.100, .NET 11.0.0, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with its packaged TPC-H extension. Both wheels reported `0.90.0`. Use the benchmark code at `d57c982` for both wheels. The shell variables below hold the installed Python executable paths.

| Interpreter | Engine sources | Wheel SHA-256 |
| --- | --- | --- |
| A and C, independent installs | `957a66b` | `b9c896b8977bc1ea541b0896c6c12599b3c530647d81f29e39562496868f6283` |
| B | `be5b8e7` | `b02c5bf24a5133822d808f18f6aa5b2c06df322da0cd24ed9f7b0c52090c21d4` |

## Parallel scan occupancy

The [profile counters](../../docs/operations.md#attribute-parquet-memory-in-a-profile) track successful channel handoffs and exposed Arrow buffer lengths. Across four B profiles in the first paired comparison, Q18 moved 330.50 MiB through its channels but at most 3 MiB waited there at once. Q17 queued more small batches. Both reached 5.85 MiB through the native reader pool and 0.75 MiB in a single sliced parent at peak. Final queue, native reader pool, sliced parent, tracked state and spill counters were zero in every B profile. A cached buffer may appear in more than one measure. Their sum cannot explain RSS.

| Query | Published batches | Published MiB | Peak simultaneous batches | Peak simultaneous MiB | Peak state MiB | Peak spill MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | 942 | 372.31 | 9–14 | 3.00–3.45 | 35.4 | 0 |
| Q18 | 1,120 | 330.50 | 4 | 3.00 | 51.2 | 34.4 |

Each comparison used two simultaneous clients per installation in A, alternate, alternate, A order. Both clients synchronized at the start of every action. First and warm columns average the four session measurements per installation, each warm observation being the median of three repeats. CPU, GC pauses and allocated bytes are means from separate profiles. Worker peaks are process-lifetime maxima. Tree peaks are the maximum sampled RSS sums during the query phases across the supervised processes, including both clients. The largest sampling gaps for A/C and A/B were 2.72 s and 0.52 s. Short peaks can be missed.

| Query and installs | First ms | Warm ms | Profile CPU ms | GC ms | Allocated MiB | Worker MiB | Tree MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 A/C | 1,718 / 1,173 | 2,497 / 1,158 | 1,328 / 1,677 | 45.8 / 54.3 | 73.75 / 73.73 | 306 / 322 | 1,053 / 1,079 |
| Q18 A/C | 1,975 / 1,593 | 5,891 / 1,236 | 1,600 / 1,642 | 77.2 / 80.0 | 61.49 / 61.46 | 358 / 405 | 1,142 / 1,215 |
| Q17 A/B | 1,485 / 1,284 | 1,011 / 1,203 | 1,484 / 1,722 | 51.4 / 56.1 | 73.76 / 73.75 | 335 / 299 | 1,086 / 1,039 |
| Q18 A/B | 1,723 / 1,693 | 1,198 / 1,182 | 1,485 / 1,782 | 73.7 / 76.9 | 61.50 / 61.55 | 373 / 390 | 1,167 / 1,187 |

The last unchanged A run had Q18 warm medians of 9.45 and 11.94 seconds. The first A run had 1.19 and 0.99 seconds. We kept the outliers. The first A/B comparison showed a 19% increase in Q17 warm time and a 20% increase in Q18 profiled CPU. We checked both observations by running A and B at the same time.

### Concurrent crossover

We repeated with A on the first four CPUs and B on the other four, then swapped the installations. Both clients overlapped on every action. Each installation supplied two warm medians and eight profiles per query. The table shows warm medians in run order, profile means and maximum worker peaks.

| Query and build | Warm ms, run 1 / 2 | CPU ms | GC ms | Allocated MiB | Worker peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q17 A | 1,135 / 910 | 1,494 | 37.42 | 73.77 | 357.3 |
| Q17 B | 951 / 1,130 | 1,400 | 41.10 | 73.72 | 332.8 |
| Q18 A | 1,094 / 1,068 | 1,598 | 79.05 | 61.44 | 399.0 |
| Q18 B | 1,056 / 1,040 | 1,516 | 76.24 | 61.46 | 439.8 |

Q17 warm time changed direction with placement. The Q18 profiled CPU increase did not recur. Its largest B worker was 40.9 MiB above the A maximum, even though B peaked at just 396.0 MiB in the other placement. Q18 queue occupancy again peaked at four batches and 3 MiB. Q17 reached 16 batches and 3.95 MiB. Keep the new measurements confined to profiles. Repeat on dedicated cores before drawing latency or peak-memory conclusions.

## Worker residency

The [worker diagnostic](tpch_worker_memory.py) runs two B clients against separate copies of the same input. Each trial gives each client a new disposable process. The first client uses the control, release, release, control sequence. Its peer takes the opposite role in each trial. Each worker runs Q18 once to start, receives a read-only memory request, executes three warm calls, then reports the pre-event reading. Only the release worker calls the default pool's best-effort `ReleaseUnused()` in the next request. Both take another reading after a 200 ms pause and synchronize for one more timed query. The timed actions include a first-pull observation and Python conversion. A final separate profile verifies cleanup. No explicit GC runs.

All 20 action pairs overlapped, for at least 740 ms each. Each returned the same 57 ordered rows. The table shows means for four workers per group. Changes in resident bytes use the same worker's pre-event reading. The worker reports the process's current working set at each observation.

| Group | After first MiB | Before event MiB | Immediate change MiB | Change at 200 ms MiB | Change after next query MiB | Next query ms | Next CPU ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Observe | 205.16 | 322.00 | +0.09 | +0.20 | +19.31 | 921 | 1,610 |
| Release | 210.33 | 312.24 | −35.86 | −35.60 | +2.76 | 1,008 | 1,585 |

The default pool identified itself as `mimalloc`. It reported zero outstanding bytes at all 40 readings and an 11.32 MiB high-water mark before each event. The managed estimate before the event was 0.80–0.95 MiB and the most recent GC reported 1.70–9.22 MiB committed. Neither the outstanding-byte count nor the last GC describes allocator pages still resident in the process. The effect of releasing memory can extend beyond allocations counted by this pool.

Release calls took 0.92–1.34 ms. RSS fell by 24.69–43.18 MiB at 200 ms. Three of four release workers took longer on the next action than their peers. The average release worker was back above its own pre-event RSS by the end of that action. Preserve the opt-in diagnostic and keep it off the engine's query path.

### Longer sessions

We repeated with 12 warm actions and `--track-warm-memory` on both clients. The extra observations run between the actions and can affect subsequent behavior. The 56 corresponding pairs overlapped by at least 664 ms each. All eight final profiles again showed a 3 MiB queue peak, zero live counters and identical state and spill peaks. The following readings precede any release and average all eight workers.

| Completed actions | Current RSS MiB | Range MiB | Process peak MiB | Managed estimate MiB | Last GC committed MiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 207.19 | 199.66–223.03 | 221.54 | 0.69 | 1.38 |
| 4 | 303.07 | 268.75–341.27 | 334.50 | 0.91 | 3.89 |
| 7 | 317.46 | 267.17–436.24 | 376.71 | 0.96 | 2.36 |
| 10 | 356.26 | 332.55–399.51 | 397.13 | 1.02 | 2.02 |
| 13 | 355.37 | 305.89–423.33 | 411.44 | 1.01 | 3.11 |

Mean current RSS leveled off over the last three warm calls. Individual changes ranged from −34.9 to +43.8 MiB and the mean lifetime peak kept rising. All 104 pre-event readings showed zero outstanding default pool bytes. This short window cannot establish a stable ceiling or diagnose a leak.

The four release workers averaged −30.69 MiB at 200 ms and −9.46 MiB after the next query, relative to their own pre-event samples. The corresponding controls averaged +0.03 and +11.08 MiB. The next query took 816 ms on average after release and 753 ms on controls, with two pairs favoring each setting. The release call itself averaged 0.88 ms. The evidence supports measuring the cost of returning to work after longer idle intervals. Collect mapping-level resident counts and separate private anonymous memory from file-backed pages before changing the allocator policy.

The [follow-up](worker-mappings-and-threads.md#q18-after-an-idle-interval) separates idle changes from release effects, tracks anonymous and private dirty pages and compares Arrow memory pools.

## First query compilation

The [per-action runtime mode](tpch-cold-actions.md#per-action-runtime-changes) measures JIT and GC between two cumulative readings around an unprofiled query. We ran B with the distinct-count predicate filter on, off, off and on. Each invocation ran two sets of three workers in opposite orders. All 24 sessions produced the same 100 ordered rows and Arrow schema, with no spill files left. Each cell is the mean of four observations per setting. The range is for the full action, including first-pull instrumentation and Python conversion. Total allocation spans worker startup through the final totals request.

| Session | Predicate filter | First pull ms | Full action ms | Range ms | CPU ms | Total allocation MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fresh | On | 2,262 | 2,265 | 2,115–2,508 | 2,880 | 380.82 |
| Fresh | Off | 2,307 | 2,311 | 2,209–2,426 | 3,018 | 437.40 |
| Parse probes | On | 2,133 | 2,137 | 2,021–2,396 | 2,893 | 380.82 |
| Parse probes | Off | 2,317 | 2,321 | 2,130–2,578 | 3,043 | 437.47 |
| Parse probes and runtime readings | On | 2,092 | 2,095 | 1,911–2,206 | 2,698 | 381.00 |
| Parse probes and runtime readings | Off | 2,141 | 2,145 | 2,011–2,348 | 2,708 | 437.65 |

In the third session type only, the allocation change around the query averaged **380.63 MiB with filtering and 437.28 MiB without**. The 56.65 MiB saving persisted after separating startup. Both settings had stable allocation across all four workers. GC pauses averaged 69.0 and 75.0 ms. JIT compilation averaged 174 and 190 ms, ranging from 112 to 238 and 136 to 328 ms respectively. The first runtime request took 27–40 ms and the baseline request 0.7–1.1 ms. Neither was inside the action timer. The intervals include background activity, and compilation can overlap execution.

Kernel runnable-wait accounting was disabled. Five or six threads seen after each prestarted action lacked a matching start observation. Context switches cannot recover those waits. Keep predicate filtering enabled for its allocation saving. We have no basis here for changing worker startup, compilation or scheduling policy. Repeat with wait accounting already enabled on quiet hardware.

## Verification

Both complete Release suites passed, with 2,715 engine tests and 1,311 Iceberg tests. All 474 selected installed-wheel Python tests passed, including the benchmark, worker, aggregate, Parquet and [Iceberg cache recovery](iceberg-remote-cache.md#persistent-cache-and-worker-restarts) checks. Ruff and both mypy checks passed. Local guards reserved 18 GiB of available RAM and 20 GiB of free disk. The minimum observed headroom was 85.46 GiB and 173.21 GiB respectively. Only synthetic files, disposable catalogs and loopback services were used.

## Reproduce

From the repository root choose two groups of four distinct physical cores. Use fresh output paths. These are local diagnostics with no timing pass criterion. Keep raw machine reports and generated data outside version control.

```bash
set -euo pipefail
out=$(mktemp -d)
export TMPDIR="$out/scratch"
mkdir "$TMPDIR"
left=9,7,21,27
right=28,25,13,12
observe() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --interval 0.1 \
    --disk-path . --disk-path "$TMPDIR" --disk-path "$out" \
    --min-free-ram-bytes 19327352832 --min-free-disk-bytes 21474836480 \
    --report "$out/$name.resources.json" -- scripts/iceberg/offline.sh \
    env DOTNET_PROCESSOR_COUNT=4 OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 "$@" > "$out/$name.log"
}
matrix() {
  local name=$1 alternate=$2
  observe "$name" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode parallel-spill --baseline "$A" --candidate "$alternate" --output-dir "$out/$name" \
    --cpus $(echo "$left,$right" | tr , ' ') --execution-parallelism 4 --parquet-parallelism 4 \
    --clients 2 --synchronize-clients --queries 17,18 --scale-factor 1 --runs 1 \
    --warm-repeats 3 --profile-repeats 1
  python3 -m tools.benchmarks.tpch_memory --matrix "$out/$name" \
    "$out/$name.resources.json" > "$out/$name.memory.json"
}
matrix unchanged "$C"
matrix paired "$B"
for tag in on1 off1 off2 on2; do
  extra=()
  if [[ "$tag" == off* ]]; then extra=(--no-filter-distinct-count); fi
  observe "$tag" taskset -c "$left" "$B" -m tools.benchmarks.tpch_cold_actions \
    --query 21 --scale-factor 1 --execution-parallelism 4 --parquet-parallelism 4 \
    --runs 2 --warm-repeats 0 --thread-scheduler --worker-totals --worker-runtime-deltas \
    "${extra[@]}" --output "$out/$tag.json"
done
```

Run both clients inside the same supervisor so their process group and time base match. Use a new synchronization directory for every invocation. The crossover uses the ordinary TPC-H driver with extra profile repeats. The residency runs use the same installation on both sides and alternate which worker receives the release request. Omit both `--client` and `--synchronize-directory` for a standalone smoke run.

```bash
pair() {
  local tag=$1
  shift
  mkdir "$out/$tag"
  observe "$tag" bash -eu -c '
    run_client() {
      local cpus=$1 python=$2 dir=$3 i=$4 mode=$5
      shift 5
      if [[ "$mode" == residency ]]; then
        taskset -c "$cpus" "$python" -m tools.benchmarks.tpch_worker_memory \
          --scale-factor 1 --client "$i" --synchronize-directory "$dir" \
          --output "$dir-$i.json" "$@"
      else
        taskset -c "$cpus" "$python" -I tools/benchmarks/tpch.py --queries 17,18 \
          --scale-factor 1 --runs 1 --warm-repeats 3 --profile-repeats 4 --phase-timings \
          --execution-parallelism 4 --parquet-parallelism 4 --duckdb-threads 4 --memory-phases \
          --synchronize-directory "$dir" --synchronize-client "$i" --synchronize-clients 2 \
          --output "$dir-$i.json"
      fi
    }
    run_client "$1" "$4" "$3" 0 "${@:6}" & first=$!
    run_client "$2" "$5" "$3" 1 "${@:6}" & second=$!
    rc=0
    wait "$first" || rc=1
    wait "$second" || rc=1
    exit "$rc"
  ' _ "$left" "$right" "$out/$tag" "$@"
}
pair residency "$B" "$B" residency --warm-repeats 3
pair crossAB "$A" "$B" crossover
pair crossBA "$B" "$A" crossover
pair longer "$B" "$B" residency --warm-repeats 12 --track-warm-memory
```

For the crossover check both reports with [`synchronized_evidence`](run_tpch_matrix.py) and [`compare_artifacts`](compare_tpch.py). For residency require identical inputs, ordered rows, columns, output schema and limits. Check that each corresponding pair of `actions` overlaps using the monotonic `start_ns` and `end_ns` fields on the same host. Confirm opposite treatments, unchanged PIDs within workers and zero final live counters. The supervisor samples process trees separately from the worker readings.
