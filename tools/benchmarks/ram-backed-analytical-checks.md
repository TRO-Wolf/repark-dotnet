# Analytical checks with RAM-backed scratch

## Plan and decision criteria

1. Verify the installed Linux Release wheels and keep the published build as a control. Compare typed results, ordered rows, input hashes, limits and tracked state after execution before interpreting latency.
2. Run the 22 queries once per leg with spill disabled, then with a small state budget. Use the same four CPU cores and alternate A, B, B, A. Treat a change that reverses between orders as inconclusive. Repeat individual regressions or suspect changes on a smaller query set.
3. Check the biggest operator costs on identical million-row Parquet inputs in RePark .NET, Polars and DuckDB. Isolate one change against the original candidate. Keep it only if it improves time or resource use across both orders without losing correctness or materially regressing the control.
4. Exercise interrupted Iceberg writes, replay and pinned reads on temporary local catalogs. Use the stock Spark Connect client against a disposable endpoint. Separate process recovery from storage durability.
5. Keep only the plan and aggregated measurements in Git. Run the existing correctness jobs once per PR. Keep benchmarks, repeated packaging, host recovery and endurance out of the routine CI matrix.

## Reproduce safely on Linux

Use a private executable tmpfs with space for two installed environments, temporary Arrow and Parquet files, .NET bundle extraction, logs and spills. Set the temporary paths **before** the offline wrapper creates a temporary home. Build into scratch from a source archive or reuse a verified wheel. On systems where tmpfs is mounted noexec, keep an existing installed runtime on executable storage and use RAM for the datasets. Monitor swap as well as free RAM. Tmpfs can be paged out.

A local wheel install can also write an unpacked copy to the package cache. With locked dependencies already installed, use `uv --no-cache pip install --no-deps --python "$interpreter" "$wheel"` after setting `TMPDIR` to scratch, then run `uv pip check --python "$interpreter"`. This keeps the local wheel out of the persistent cache.

The commands below assume two absolute Python interpreter paths in `A` and `B`, with the matching wheels installed, and a Bash shell in the checkout root. Install DuckDB and its packaged TPC-H extension at 2.0.0, Polars 2.2.0 and PyArrow 26.0.1 before isolation. Choose four available physical cores and adjust the reserves for the host. Use the flag for the extra capability only when comparing the two revisions below.

```bash
set -euo pipefail
umask 077
test "$(findmnt -n -o FSTYPE --target /dev/shm)" = tmpfs
scratch=$(mktemp -d /dev/shm/repark-check-XXXXXXXX)
trap 'rm -rf -- "$scratch"' EXIT
export TMPDIR="$scratch" PYTHONDONTWRITEBYTECODE=1
cpus=(4 13 14 23)
run_checked() {
    local name=$1
    shift
    python3 scripts/ci/watch_resources.py --disk-path . --disk-path "$scratch" \
        --min-free-ram-bytes $((40<<30)) --min-free-disk-bytes $((18<<30)) \
        --interval .25 --report "$scratch/res-$name.json" -- \
        scripts/iceberg/offline.sh env DOTNET_BUNDLE_EXTRACT_BASE_DIR="$scratch/bundles" \
        OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 POLARS_MAX_THREADS=4 DOTNET_PROCESSOR_COUNT=4 "$@"
}
run_matrix() {
    local name=$1 scale=$2 repeats=$3
    shift 3
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$A" --candidate "$B" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs 1 --warm-repeats "$repeats" --profile-repeats 1 \
        --expect-added-capability streamingStateStep --output-dir "$scratch/$name" "$@"
}
run_matrix memory 0.1 3 --mode parallel
run_matrix tight 0.1 3 --mode parallel-spill --spill bounded
run_matrix larger 0.25 5 --mode parallel --queries 1,9,16,17,18,21
run_matrix pressure 0.1 7 --mode parallel-spill --spill bounded --queries 1,4,12,17,18,19,20,21
run_checked peers taskset -c "$(IFS=,; echo "${cpus[*]}")" "$B" -I tools/benchmarks/competitive.py \
    --rows 1000000 --warmups 2 --samples 5 --work-dir "$scratch" --output "$scratch/peers.json"
# Inspect the reports and copy only a small summary before leaving the shell.
```

## Paired results

The shared Linux x64 host ran .NET 11, Python 3.12.3 and four execution lanes with four readers, one client and 8,192-row batches. Both wheels report `0.100.0`. We used the same packaging entry point with `--no-isolation`, build 1.6.1 and setuptools 84.2.1. For A, only the build script came from B. The comparator at `7032188` required the addition of `streamingStateStep` and kept the rest of the worker identity checks.

| Build | Engine and client revision | Linux wheel SHA-256 |
| --- | --- | --- |
| A, public main at measurement | `4f7a019` | `a4b46f3796548442655f2964ad563658e3f63cfff2b65256c78c66da93034912` |
| B, combined candidate | `095eee1` | `0acf58f12bd9d629d5af82031cacea4f6a7b916b64d23f315712229c82a12491` |

Each leg sums the per-query warm medians. The table averages two legs per build. First actions use the same aggregation separately. The untimed profiles report worker-wide GC allocation and CPU totals across queries. Peak RSS is the largest process-lifetime worker peak per leg. The bounded case uses 64 MiB of tracked state, 32,768 rows and 1 GiB of live spill per query. The no-spill case allows 256 MiB and one million rows.

| SF 0.1, 22 queries | No spill A → B | Bounded A → B |
| --- | ---: | ---: |
| Warm sum, ms | 1,318.6 → 1,023.8 | 1,907.9 → 1,864.8 |
| Warm change by pair | −24.3%, −20.3% | +3.3%, −7.3% |
| Same-build repeats A, B | −4.9%, +0.2% | +8.9%, −2.3% |
| First actions, ms | 5,210 → 5,524 | 5,835 → 5,772 |
| DuckDB warm sum, ms | 380.4 → 367.1 | 364.6 → 368.6 |
| CPU, ms | 2,030 → 1,563 | 2,912 → 3,089 |
| Worker allocation, MiB | 301.3 → 187.9 | 282.3 → 273.9 |
| GC pause, ms | 194.9 → 89.0 | 230.1 → 204.6 |
| Worker peak RSS, MiB | 257.8 → 243.5 | 246.4 → 249.9 |
| Peak tracked state, MiB | 58.39 → 58.46 | 10.18 → 9.96 |
| Spill written to tmpfs, MiB | 0 → 0 | 28.82 → 28.82 |

The in-memory gains were largest on Q9 (−53.4%), Q21 (−43.0%), Q16 (−42.1%) and Q18 (−29.3%). First actions rose 6.0%. The bounded runs reversed direction and used 6.1% more CPU on average. Treat the bounded comparison as inconclusive. These are TPC-H-derived engineering queries on generated data. They do not establish SSD throughput or a release-wide speedup.

### Larger inputs and individual regressions

All 200 comparisons against DuckDB passed across the two full suites and the six-query SF 0.25 run. The paired reports agreed on ordered rows, column types and Arrow nullability. The larger run reduced the warm sum from 1,473 to 882 ms (−43.2% and −36.9% by order, repeats −2.9% and +8.0%). Worker allocation fell from 284 to 159 MiB and profiled CPU fell from 2,399 to 1,572 ms. The largest lifetime worker peak averaged 329 and 318 MiB, with direction changing by order.

| Query | SF 0.1 warm change, no spill | SF 0.1 warm change, bounded | SF 0.25 warm change, no spill |
| --- | ---: | ---: | ---: |
| Q1 | +21.6% | +5.5% | −4.5% |
| Q2 | −15.1% | −3.9% | — |
| Q3 | −22.0% | −12.7% | — |
| Q4 | −13.3% | +15.7% | — |
| Q5 | −25.6% | −4.0% | — |
| Q6 | +3.2% | −13.9% | — |
| Q7 | −4.6% | −5.9% | — |
| Q8 | −25.5% | −15.0% | — |
| Q9 | −53.4% | −13.2% | −49.5% |
| Q10 | −28.1% | −10.5% | — |
| Q11 | +13.3% | +1.8% | — |
| Q12 | −32.9% | +12.0% | — |
| Q13 | −17.4% | +4.2% | — |
| Q14 | −12.0% | −10.5% | — |
| Q15 | −5.0% | −25.0% | — |
| Q16 | −42.1% | −7.5% | −70.3% |
| Q17 | +4.1% | −17.0% | −17.5% |
| Q18 | −29.3% | +9.7% | −33.0% |
| Q19 | −1.9% | +12.6% | — |
| Q20 | −24.8% | +23.8% | — |
| Q21 | −43.0% | +11.6% | −49.6% |
| Q22 | +1.0% | −6.6% | — |

At SF 0.1, Q1 slowed in both orders (+26.8%, +16.1%). At SF 0.25 it improved in both (−5.9%, −3.0%). Q17 also varied, with SF 0.25 improvements of 30.0% and 3.5% against a 23.0% swing on B alone. Neither result justifies changing defaults. The largest bounded slowdown was Q20 (+23.8%).

We repeated eight bounded queries with seven warm actions per leg. All 32 reports matched. The warm sum changed +22.9% and −13.6% by order. Repeats of A and B changed +15.8% and −18.6%. Q4 (−3.8%, +8.6%) and Q20 (+9.0%, −7.3%) reversed. Q17 varied the most (+127.7%, −45.0%). Q1 and Q18 improved in both orders. Q12 changed +17.4% and −8.4%, and Q21 rose 1.9% and 4.1%. **Recheck Q19 first**. It rose 9.7% and 10.4%, against repeat swings of 9.0% and 8.5%. Across these eight queries, profiled CPU rose 11.4% while worker allocation fell 2.6%. Keep the workload on the watch list until a quieter repeat separates decoding, filtering and GC.

## Million-row comparison

Each workload uses the same generated Parquet files across engines, with independent expected rows and an ordered digest check. The harness rotates execution order, collects five fresh-process first actions, warms each persistent process twice and measures five more actions. Times include query construction through materialized Python tuples. Input hashing warms the filesystem. The 8 GiB setting governs RePark retained state and the DuckDB buffer limit. Polars uses its defaults. RePark spilling and page reuse are disabled here. Profiles run after timing.

| Workload | RePark first / warm, ms | Polars first / warm, ms | DuckDB first / warm, ms |
| --- | ---: | ---: | ---: |
| Skewed grouping | 172.75 / 42.71 | 17.73 / 14.52 | 13.82 / 14.40 |
| 250,000 groups, first 256 returned | 262.05 / 136.18 | 44.19 / 34.00 | 47.73 / 37.08 |
| Filtered join and grouping | 199.89 / 30.18 | 21.62 / 15.75 | 16.43 / 14.08 |
| Top 100 | 171.44 / 60.93 | 23.96 / 17.00 | 18.40 / 15.28 |

The largest warm gap was grouping 250,000 keys. RePark ranged from 102.66 to 155.05 ms there. The separate profile attributed 133.87 ms and 61.81 MiB of driving-thread allocation to `scanPipeline`, with a further 11.02 ms in `scanSource`. The grouping stage emitted all 250,000 groups before the final limit. Worker-wide allocation was 62.12 MiB. This is the first optimization target.

### Isolate typed integer output

Build C (`81eaa65`, wheel SHA-256 `cbd3d006643395b10eb4618edec7617a6ebbdf623858e572236b74af32afb2e6`) changes only the integer grouping output path in the engine compared with B. The old path boxed each field through a generic row callback. The new path writes directly to pre-sized Int32 and Int64 Arrow builders in first-seen order. It keeps input key width, checked sums, null-only sums, COUNT(*) and COUNT(column) semantics and checks cancellation while filling columns.

Repeat the peer command with the interpreters in B, C, C, B order, setting a distinct report name and output path for each leg. Add `--scenarios skewed high_cardinality`. The input and ordered output digests matched across all four legs. Each value below averages the two leg medians or profiles for one build.

| One million rows, 250,000 groups | B | C | Change by order |
| --- | ---: | ---: | ---: |
| First action, ms | 256.65 | 229.60 | −11.0%, −10.1% |
| Warm action, ms | 166.61 | 89.83 | −51.7%, −38.6% |
| Worker GC allocation, MiB | 62.14 | 38.92 | −37.4%, −37.4% |
| Grouping stage allocation on driving thread, MiB | 61.81 | 38.62 | −37.5%, −37.5% |
| Peak tracked state, MiB | 74.43 | 74.43 | unchanged |
| Worker peak RSS, MiB | 245.47 | 238.85 | −3.3%, −2.1% |
| Profiled CPU, ms | 155.23 | 159.79 | −5.3%, +9.7% |
| GC pause, ms | 2.46 | 1.11 | −22.6%, −78.0% |

**Keep the typed output for the repeatable allocation saving.** Warm medians fell in both orders, but B varied by 24.2% across repeats and C by 3.7%. Polars and DuckDB also ran faster in the C legs (43.13 → 32.81 ms and 38.43 → 31.53 ms). The entire observed latency gain cannot be attributed to this change. The skewed control moved from 31.40 to 33.17 ms (−4.5%, +15.3%), within C's 27.5% repeat variation. It needs a quieter repeat. The largest sampled process tree for the two scenarios averaged 831 → 824 MiB across builds and includes the peer engines.

## Recovery and limits of this evidence

Run these commands from the same isolated setup with generated inputs. Both drills can terminate a child process they start.

```bash
run_checked merge "$B" scripts/iceberg/qualify_merge_recovery.py --phase all
run_checked epoch "$B" scripts/iceberg/qualify_epoch_recovery.py
```

- **SQL MERGE.** B recovered after interruption during spill, during Parquet staging and after publication with the acknowledgement lost. All three replays verified 80,000 rows, retained the prior snapshot and left no scratch files. The two prepublication attempts were fenced. The postpublication attempt recovered its receipt.
- **Append epochs.** With a 400,000-row generated source, reopening the sink preserved the original rows, intent and staged bytes. One file and one epoch remained pending by design. This checks that an uncertain write stays unresolved and reader release leaves it untouched.
- **Compatibility.** The stock PySpark 4.3.0 client check against B passed the TLS and token policy checks and all 11 protocol checks, including reattachment, interrupt by tag and session isolation. Local Python streaming and the Connect server have different support boundaries. See [Connect](../../docs/spark-connect.md).
- **Scope.** These are single-host process interruptions in temporary catalogs. They do not prove power-loss durability, physical failover, live cloud behavior or SSD latency. Keep mixed-version writes disabled and require [workload qualification](../../docs/iceberg-production-qualification.md) before unattended writes.

## Final checks and next work

On build C we repeated all 22 queries at SF 0.1 in both configurations with one first action, one warm repeat and a separate profile. All 44 checks against DuckDB passed. Inputs, ordered rows and Arrow schemas matched B. Profiles ended with zero tracked memory and live spill. The constrained suite wrote 28.82 MiB to tmpfs. These single-leg runs check correctness only.

The resource supervisor sampled at 250 ms. The largest sampled process trees for the two 22-query matrices were 609 MiB without spill and 626 MiB with spill. The six-query SF 0.25 run reached 770 MiB. During these local runs the host retained over 100 GiB of available RAM and 60 GiB of free tmpfs space. Swap was unused at the checks. Local Git activity and existing package caches can still touch the SSD.

Prioritize a quieter Q19 repeat with CPU profiles and matched first actions. Then isolate lookup and growth in the integer group table and repeat the skew control. Keep test inputs in memory for these questions. Reserve real storage for a separately budgeted durability or throughput study.
