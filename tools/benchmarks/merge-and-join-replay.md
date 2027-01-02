# Bounded decimal merges, join replay and first actions

This comparison follows the [first decimal spill optimization](decimal-spill-sort-startup.md). The selected C# changes reduce CPU time for bounded Q17 and shorten the first action on a small IPC query. We dropped the changes to parallel join replay after Q9 and Q21 slowed down in both orders. We kept the regression tests. The Python API, memory limits, worker settings and package version (0.100.0) stay the same.

| Linux x64 Release wheel | Commit | SHA-256 |
| --- | --- | --- |
| A | `174efa6` | `8a00cfb5c5eaa9836e16d836a42c97e3f917c7d536d20acdbb7fa6ea0cabedca` |
| B, experiment | `56f23a0` | `5e5f8cb88ad009333b1ed1777f40c2b84b4fa1e9c634cbee2952a7ce775d8767` |
| C, narrower trial | `ee28861` | `fdaba5c2f1088e6a84b45fb1de08e50c74945d810ef387c588174828fc295ce9` |
| D, selected | `ccec11d` | `76c7be59c7f4b05c4a9bfd9332103a925828218562ddf0b6e903de69609207c7` |

Rebuilding the baseline reproduced the previous candidate's checksum. All four wheels used .NET SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching TPC-H extension. Each matrix used a baseline and a candidate on a fixed set of physical cores on a shared Linux machine. The default order was baseline, candidate, candidate, baseline. Serial runs used the first core. Values are the means of the two leg medians for each build. Paired changes compare the first observation of each build, then the second observation of each build. Same-build variation compares the second leg with the first for each wheel. We look for a difference larger than the repeat variation in both orders.

## Selected build D

The focused run used generated SF 0.25 Parquet tables on four cores, 64 MiB of tracked state, 32,768 state rows, 8,192-row batches and a 1 GiB live spill limit. Each query ran once in a fresh session, then ten times on the same worker. Three extra executions collected profiles outside the timers. Allocation covers the worker, including its other threads.

| Query | First action A → D, ms | Warm A → D, ms | Paired warm changes | Profiled CPU A → D, ms | Worker allocation A → D, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q17 | 1,509 → 960 | 740 → 711 | −9.1%, +1.6% | 1,019 → 840 | 113.85 → 113.84 |
| Q9 | 483 → 462 | 470 → 438 | +1.7%, −13.8% | 614 → 566 | 101.29 → 101.27 |
| Q21 | 505 → 503 | 510 → 539 | +19.9%, −7.5% | 880 → 781 | 95.79 → 95.81 |
| Q20 | 405 → 395 | 322 → 333 | +18.8%, −10.6% | 561 → 550 | 40.74 → 40.74 |

| Query | GC pause, ms | Tracked peak, MiB | Worker peak RSS, MiB | Spill written, MiB | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q17 | 59.9 → 61.2 | 12.60 → 12.60 | 287.7 → 291.8 | 35.62 → 35.62 | 70 → 70 |
| Q9 | 44.6 → 43.4 | 5.18 → 5.20 | 297.9 → 315.5 | 25.16 → 25.16 | 48 → 48 |
| Q21 | 62.9 → 59.0 | 4.87 → 4.87 | 238.4 → 241.3 | 24.61 → 24.61 | 56 → 56 |
| Q20 | 31.9 → 31.9 | 4.78 → 4.78 | 258.2 → 260.5 | 8.99 → 8.99 | 24 → 24 |

**Q17 used 17.5% less profiled CPU.** Both changes (−16.4%, −18.7%) exceeded same-build variation (0.8%, 2.0%). The pipeline producing 50,000 groups took 479 → 323 ms of self time. The sum of the first action and all ten repeats fell from 9.83 to 8.54 seconds per session (−16.2%, −10.2%), against 1.4% and 5.6% same-build variation. This sum includes the slower early repeats that the warm median downplays.

First-action time fell in both orders (−51.2%, −17.0%), with up to 30.3% same-build variation. Time through the first pull fell from 1,508 to 959 ms, even though the worker's first parse rose from 40.4 to 43.6 ms. Python conversion took less than 0.1 ms. The warm medians moved in opposite directions for all four queries. Treat the CPU reduction and eleven-action total as the Q17 results. The measurements do not establish a steady-state speedup.

Q9 used 17.6 MiB more peak worker RSS on average (+3.9%, +7.9%). Q20's eleven actions took 7.9% longer (+13.7%, +2.4%). The smaller changes fell inside same-build variation in each case. Q21's warm median rose 5.8% while the eleven-action total fell 1.4%.

In a separate Q9 and Q20 run with D first and the same settings, Q9 peak worker RSS moved from 312.6 to 309.0 MiB. Q20's eleven actions took 3.95 → 3.79 seconds. Neither increase persisted. Q20's profiled CPU rose 15.6% on the repeat, inside 32.0% baseline variation. Keep watching both queries.

### All 22 queries at SF 0.1

Each leg used one first action, two warm actions and one profile per query. Values below sum the per-query medians, except the peaks, which use each leg's maximum. The first warm change for bounded execution is inside the baseline variation of 3.1%. Serial timing changed direction between orders. These checks do not establish a suite-wide improvement.

| Metric | Four cores, bounded A → D | One core, no spill A → D |
| --- | ---: | ---: |
| First actions, ms | 4,793 → 4,679 | 4,606 → 4,554 |
| Warm actions, ms | 1,445 → 1,395 | 958 → 957 |
| Paired warm changes | −2.4%, −4.4% | +0.9%, −1.1% |
| Profiled CPU, ms | 2,748 → 2,540 | 949 → 947 |
| Worker allocation, MiB | 274.61 → 274.49 | 195.30 → 195.23 |
| GC pauses, ms | 172.4 → 164.3 | 61.2 → 60.5 |
| Peak tracked state, MiB | 9.96 → 9.96 | 58.46 → 58.46 |
| Peak worker RSS, MiB | 234.2 → 235.7 | 163.4 → 160.5 |
| Spill written, MiB | 28.82 → 28.82 | 0 → 0 |

In bounded mode Q17's warm median fell from 121.2 to 94.7 ms. Q21 rose 4.2% (+11.9%, −3.2%). The largest consistent increase was Q7. We repeated seven queries in D, A, A, D order with two sessions per leg, six warm calls per session and two profiles per leg.

| Query | Warm A → D, ms | Paired changes | Longer warm A → D, ms | Paired changes |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 55.7 → 61.8 | +38.8%, −6.5% | 50.4 → 65.4 | +26.4%, +33.8% |
| Q2 | 56.8 → 64.0 | +2.8%, +22.4% | 65.1 → 62.9 | −10.6%, +4.7% |
| Q5 | 49.1 → 51.3 | +7.7%, +1.3% | 52.5 → 56.8 | −3.3%, +20.1% |
| Q7 | 44.0 → 56.3 | +36.0%, +19.9% | 47.2 → 50.2 | +11.9%, +0.7% |
| Q8 | 42.1 → 46.0 | +5.7%, +12.2% | 48.2 → 56.5 | +21.1%, +13.2% |
| Q15 | 19.4 → 23.5 | −1.6%, +47.1% | 22.4 → 23.3 | −5.0%, +13.2% |
| Q22 | 36.1 → 39.8 | +5.7%, +14.8% | 43.2 → 36.9 | +11.4%, −32.4% |

Q1 and Q8 exceeded same-build variation in the longer run. We checked Q1, Q7 and Q8 again with A first, three sessions per leg, twelve warm actions per session and three profiles. None spilled. Q1 moved −2.0% (+27.9%, −24.4%). Q7 rose 6.2% (+8.9%, +3.5%) and Q8 rose 6.1% (+8.4%, +3.8%). Their smaller changes were inside same-build variation of 6.9% and 7.3%. Warm Q7 and Q8 rose in every pairing across all three comparisons. The size is uncertain. Recheck both on an idle host before release. Profiled CPU in this last run rose 27.3% on Q1 with 35.1% same-build variation, stayed within 0.1% on Q7 and fell 19.8% on Q8.

For the serial checks the initial warm increases on Q5 (+2.5%), Q6 (+6.6%), Q11 (+3.0%) and Q18 (+5.7%) each shrank to less than 1% in magnitude with three sessions, six repeats and two profiles per leg, D first. Their combined warm time with Q20 was 175.2 ms for both builds. First actions on Q18 rose from 237.0 to 245.2 ms (+2.3%, +4.7%). On Q20 the initial 1.6% first-action increase grew to 2.5% (+3.3%, +1.7%). Recheck the early phases of both queries before making broader startup claims.

### Verification and resource use

For A versus D, all 2,072 timed query results across 260 query comparisons matched DuckDB. Each matrix used identical input hashes and matching output Arrow schemas across builds. All 380 profiles ended with zero tracked state and zero live spill. The selected code also passed 2,821 native Release tests and 350 installed-wheel Python tests, including a pinned Spark 4.3.0 join comparison on JDK 21.

Data tests used generated inputs, loopback isolation and private tmpfs for the builds, installed environments, data, spill and logs. With 250 ms sampling, the focused run peaked at 771 MiB of process-tree RSS. The bounded and serial suites peaked at 644 and 624 MiB. Across 68 supervised commands, available RAM stayed above 73 GiB, free tmpfs above 58 GiB and free checkout space above 510 GiB. These are space measurements. They do not measure SSD writes or establish storage durability.

## Where Q17 spent its time

At SF 0.25 the baseline processed 1,499,579 line items. Resident aggregation kept 4,096 groups and sent 1,373,564 rows to the ordered reducer. Each initial run combined equal keys before writing. This left 1,022,372 partial results. Six consolidations reduced them to 273,508 rows, which then merged into 45,904 groups.

To distinguish run generation from the merge, we added temporary counters to a separate Release CLI build. We counted calls to the key ordering comparer during merge, successful page loads and groups emitted. We also measured elapsed time around compaction, writing initial runs, consolidation and final enumeration. The last interval includes work performed by the consumer between batches. These counters were removed before building the measured wheels.

| Operation | Baseline | After changing only the merge |
| --- | ---: | ---: |
| Ordering comparisons across all consolidations | 6,645,513 | 1,914,497 |
| Initial pages read during consolidation | 527 | 527 |
| Final ordering comparisons | 1,458,736 | 229,520 |
| Input pages read during the final merge | 138 | 138 |
| Final ordering comparisons per output group | 31.78 | 5.00 |

The counts exclude equality checks. In the last two baseline diagnostics initial compaction took 153–157 ms, initial writes 70–74 ms, consolidation 165–194 ms and final enumeration 99–104 ms. The counters show why both sorting and merging deserve attention. Use installed-wheel timings below for performance comparisons.

For the single-key case, the [new merge](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) checks the current keys of at most eight runs. Each run already has at most one row per key. A single pass can combine all ties and select the next key. For a single integer key with matching decimal sum and count, the [range sorter](../../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) can also combine dense keys in place before the write. Sparse ranges or tight memory retain the comparison sort. The [decimal tests](../../tests/RePark.Tests/DecimalSumCountSpillTests.cs) check signed endpoints, nulls, duplicate keys, partial pages, quota failures, cancellation and exact totals. Q20 exercises the two-key case.

## Worker startup

On a miss the [worker plan cache](../../src/RePark.Cli/WorkerPlanCache.cs) now writes the expanded JSON tree directly into the buffer used to compare the key. The result owns its bytes. Cache hits still bind fresh sources. The [tests](../../tests/RePark.Tests/WorkerPlanCacheTests.cs) cover numeric spelling, escaped names, request limits, plan expansion beyond 128 KiB and continued use of the prior entry.

In the first A and B comparison, the small IPC scan used 24 fresh sessions per leg. Each session ran one first action and five repeats. Time starts at the Python SQL call after registering the table and ends after converting the rows. The first action fell from 71.88 to 68.83 ms (−4.7%, −3.8%), beyond 0.1% and 0.8% same-build variation. Time through opening the stream fell from 59.02 to 55.80 ms. Repeat time rose from 0.680 to 0.713 ms (+3.1%, +6.5%). We therefore extended the test to 25 warm actions per session with the opposite starting build.

With 30 sessions per leg and 25 repeats, first actions fell from 77.28 to 72.31 ms (−7.7%, −5.1%). Warm actions moved from 0.558 to 0.563 ms (+1.9%, −0.2%). The early repeat increase did not persist in both orders.

The C comparison used 18 new sessions per leg on the first CPU of the second set, 25 repeats per session and C first. First actions fell from 77.81 to 71.26 ms (−6.8%, −10.0%) against same-build variation of 1.3% and 4.7%. Stream open time fell from 63.53 to 57.65 ms. Warm actions rose from 0.547 to 0.556 ms (+0.9%, +2.3%).

For D we used 24 new sessions per leg and 25 repeats per session. First actions fell from 70.89 to 67.70 ms (−4.2%, −4.8%), exceeding same-build variation of 0.4% and 1.0%. Time through opening the stream fell from 58.15 to 54.78 ms. Warm calls moved from 0.547 to 0.530 ms (−6.5%, +0.7%). Only the first-action improvement held in both orders. The timer excludes Python imports, session creation and table registration. The three-row IPC result does not predict Parquet latency.

## Why we dropped the join changes

At SF 0.25 the baseline indexed 575,000 build rows for Q9 and counted 182,261 build rows for Q21. After the [earlier trials of dictionary reuse](join-index-buffers.md#paired-q9-and-q21-measurements), we tried retaining value, validity and duplicate-link arrays while building a fresh payload dictionary. For key-only counted joins we tried clearing and refilling the count table. B also tried scanning all merge heads for two-key decimal groups.

### Trial B

At SF 0.25 we used the same limits as D with four warm actions and two profiles. A second comparison started with B on separate cores, with nine warm actions and three profiles. This second run overlapped the SF 0.1 checks.

| Query | Warm A → B, ms | Paired changes | Longer warm A → B, ms | Paired changes | Longer CPU change | Longer allocation change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | 859 → 931 | +8.5%, +8.2% | 883 → 846 | +5.1%, −12.1% | −20.1% | −0.1% |
| Q9 | 458 → 562 | +18.8%, +26.9% | 554 → 480 | −6.9%, −19.1% | −3.0% | −5.9% |
| Q21 | 506 → 420 | −3.7%, −28.1% | 582 → 553 | −4.1%, −5.8% | −5.3% | −4.9% |
| Q20 | 347 → 351 | −12.5%, +16.3% | 284 → 363 | +23.5%, +34.4% | +21.1% | −5.6% |

The first Q17 warm slowdown exceeded the 4.8% and 4.6% same-build changes even as the pipeline fell from 525 to 444 ms of self time. In the longer comparison that pipeline fell from 538 to 359 ms. The Q9 trials disagree on latency. Q20 has fewer matches between runs than Q17. Its longer warm and CPU results prompted us to restore the priority queue for pairs.

At SF 0.1 the experimental build's summed warm medians moved +0.2% in serial and +4.6% with bounded parallel execution. The latter included a Q9 slowdown of 18.7% (+11.8%, +25.7%). We restricted parallel reuse to joins where every duplicate-link array would contain at least 85,000 bytes. C used that threshold and restored the queue for two-key merges.

A separate one-core bounded run with six warm actions and three profiles per leg compared A and B. Q17 fell from 1,711 to 1,177 ms warm (−44.6%, −15.4%). Same-build variation reached 29.8%, limiting the precision of that estimate. Q20 changed by −2.0% and Q21 by −2.4%. Q21's worker allocation fell 4.9% in both orders. This control overlapped other validation work. The D comparisons ran sequentially after the test suites finished.

**No-spill control.** With 256 MiB and a million state rows, the four queries ran in the original order with three warm actions and two profiles each. Neither spill change runs here. Warm totals rose from 593 to 639 ms (+12.8%, +2.9%). Q17 rose 7%, Q9 12% and Q21 18%. Q20 fell 13%. Same-build differences reached 32% on warm Q9 and 28% on Q21. Profiled CPU rose from 903 to 1,037 ms in aggregate. These controls limit the conclusions we can draw from short runs on this host.

### Trial C

At SF 0.25 we ran eight warm actions and three separate profiles per session. Each Q9 and Q21 slowdown exceeded the same-build variation in both orders. The allocation savings did not justify that cost.

| Query | Warm A → C, ms | Paired warm changes | Same-build variation A, C | Worker allocation A → C, MiB |
| --- | ---: | ---: | ---: | ---: |
| Q9 | 422 → 535 | +19.8%, +33.6% | 0.1%, 11.6% | 101.17 → 95.21 |
| Q21 | 427 → 513 | +22.4%, +18.1% | 6.2%, 2.5% | 95.79 → 91.13 |

Q17 first actions fell from 1,423 to 987 ms (−29.5%, −31.7%). The warm change from 785 to 746 ms was inside same-build variation. Warm Q20 moved in opposite directions (−25.7%, +2.4%). At SF 0.1 the sum of warm medians moved −4.2% in bounded parallel execution and −0.8% in serial. Bounded warm Q22 rose 23.8% and serial warm Q17 rose 2.7%. D restores the original [join replay implementation](../../src/RePark/Operators/Joins/JoinSpill.cs). The [index tests](../../tests/RePark.Tests/ArrowJoinSpillTests.cs) and [counted replay tests](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) check serial and parallel reuse, duplicate multiplicity, cancellation and cleanup.

## Reproduce on Linux

Use the [RAM-backed setup and resource guard](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Build the four wheels in private executable tmpfs as in the [previous comparison](decimal-spill-sort-startup.md#reproduction). Install them in separate environments and set `A`, `B`, `C` and `D` to the four absolute Python paths. Verify the same input hashes, limits and query order across the four legs. We used logical CPUs 15, 4, 14 and 11 on separate physical cores.

```bash
cpus=(15 4 14 11)
matrix() {
    local name=$1 scale=$2 runs=$3 warm=$4 profiles=$5
    shift 5
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$A" --candidate "$B" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$runs" --warm-repeats "$warm" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
matrix bounded 0.25 1 4 2 --mode parallel-spill --spill bounded --queries 17,9,21,20
matrix control 0.25 1 3 2 --mode parallel --queries 17,9,21,20
matrix serial 0.1 1 2 1 --mode serial
matrix tight 0.1 1 2 1 --mode parallel-spill --spill bounded
matrix single 0.25 1 6 3 --mode serial --spill bounded --queries 17,20,21
(
    cpus=(1 3 2 5)
    original=$A
    A=$B
    B=$original
    matrix reverse 0.25 1 9 3 --mode parallel-spill --spill bounded --queries 9,17,20,21
)
(
    cpus=(1 3 2 5)
    B=$C
    matrix final 0.25 1 8 3 --mode parallel-spill --spill bounded --queries 9,17,20,21
    matrix finaltight 0.1 1 2 1 --mode parallel-spill --spill bounded
    matrix finalserial 0.1 1 2 1 --mode serial
)
(
    cpus=(1 3 2 5)
    B=$D
    matrix ship 0.25 1 10 3 --mode parallel-spill --spill bounded --queries 9,17,20,21
    matrix shiptight 0.1 1 2 1 --mode parallel-spill --spill bounded
    matrix shipserial 0.1 1 2 1 --mode serial
    matrix shortqueries 0.1 3 12 3 --mode parallel-spill --spill bounded --queries 1,7,8
)
(
    cpus=(1 3 2 5)
    B=$A
    A=$D
    matrix revisit 0.25 1 10 3 --mode parallel-spill --spill bounded --queries 9,20
    matrix boundedagain 0.1 2 6 2 --mode parallel-spill --spill bounded --queries 1,2,5,7,8,15,22
    matrix serialagain 0.1 3 6 2 --mode serial --queries 5,6,11,18,20
)
```

The [small SQL check](decimal-spill-sort-startup.md#reproduction) uses the same first CPU. Change the outer iteration count to 24, keeping six calls per session. For the longer check use 30 sessions, 26 calls per session and the reverse build order (B, A, A, B). For the A and C check use CPU 1, 18 sessions and 26 actions in C, A, A, C order. For D use CPU 1, 24 sessions and 26 actions in A, D, D, A order. The first call uses a fresh worker. Compute the median of per-session medians for the remaining calls and keep the cache-hit profile outside the timer.
