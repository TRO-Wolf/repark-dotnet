# Refilling decimal runs, indexing pairs and measuring Q7 memory

**Keep both changes for their resource savings.** At SF 0.25 the selected C build wrote 60 files on Q17, down from 70, and allocated 24.2% less worker memory per serial Q20 action. The Q7 memory difference was smaller than the variation on identical wheels. Latency varied by query and run order.

The [previous study](decimal-widths-and-semi-joins.md) identified three questions. Could Q17 spill fewer runs at the same limits? Why did Q7 workers reach higher peak RSS? Could Q20 deliver rows sooner after sending the Arrow schema?

| Build | Revision | Linux x64 Release wheel SHA-256 |
| --- | --- | --- |
| P, PR #100 | `174efa6` | `8a00cfb5c5eaa9836e16d836a42c97e3f917c7d536d20acdbb7fa6ea0cabedca` |
| A, prior PR #101 | `3861b71` | `9bdd5fe1a8b33ce830b58bc23c071426658ae25210a670742f15f361807c1a5f` |
| B, Q17 refill | `6ae7b5c` | `c960faa2e04b17525d57064d4cdc6ad48585a60e3a673d7d5ffdbef6deebe70a` |
| C, refill and Q20 pair index | `ad2d15c` | `912b166b68a8960e5c1d980a30dc45b9a6568f7ebc6a5af198f287f210211cc3` |

Rebuilding P and A matched the previous checksums. We used package 0.100.0, SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching TPC-H extension. Generated lineitem inputs contained 600,572 rows at SF 0.1 and 1,499,579 at SF 0.25. Measurements come from a shared Linux host. No public types, limits or execution defaults changed.

Each matrix runs one build, the other twice, then the first again. We report means of two leg medians per build. Session totals use mean elapsed time per session within a leg. Paired changes compare the first observations of each build, then the second. Compare each change with both builds' variation between legs. First actions include worker launch after table registration and end after Python row conversion. Separate profiles measure CPU, managed allocation and GC pauses in the worker. Peak worker RSS covers the process lifetime. The serial mode uses one core with spill disabled. Bounded mode uses four cores, four readers, 32,768 state rows, 64 MiB of tracked memory and a 1 GiB live spill limit. Both use 8,192-row batches.

## Q17 spill runs at SF 0.25

A first [profile](tpch.md) on A spent 730 ms of operator self time in the scan pipeline producing 50,000 groups. The [ordered reducer](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) combined equal keys and immediately wrote the partials even when it had reclaimed thousands of slots. B can refill the same buffer before sorting and writing it. It requires the [dense range check](../../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) to succeed and at least 20% of the slots to become free. Every refill therefore accepts at least one new row per five slots before the next full pass. The reducer releases the temporary position array before reading more input. The last pass always orders the subtotals.

| Spill category | Runs A → C | Bytes A → C |
| --- | ---: | ---: |
| Initial decimal files | 48 → 39 | 16,499,536 → 15,376,720 |
| Intermediate decimal merges | 6 → 5 | 4,411,168 → 3,689,264 |
| Other operators | 16 → 16 | 1,680,168 → 1,680,168 |
| **Total per action** | **70 → 60** | **22,590,872 → 20,746,152** |

We repeated the [earlier attribution](decimal-widths-and-semi-joins.md#q17-spill-writes-at-sf-025) with a temporary Release CLI built from C. We recorded the input count, distinct keys and refill limit on successful range compaction and `FileBytes` after the two run writes. One first action, one warm call and one profile produced identical records. On the first pass for each of 38 runs the buffer shrank from 28,672 rows to between 21,184 and 21,480 groups. After refilling, each had 24,854 to 25,107 groups, above the 22,937 limit. The final short run brought the total to 39 files. Timings use the uninstrumented installed wheels.

Against A, B wrote 8.2% fewer bytes, reduced peak live spill from 6.81 to 5.89 MiB and reduced peak tracked state from 12.60 to 12.41 MiB. Worker allocation fell from 99.46 to 96.92 MiB. In the seven-action check, total time fell from 6.64 to 6.08 s (−8.5%, −8.3%), beyond repeat variation of 5.6% and 5.3%. First actions moved from 997 to 872 ms (−5.1%, −20.4%). Warm medians moved from 927 to 891 ms (+1.7%, −9.4%). CPU moved from 970 to 1,000 ms (+7.2%, −1.0%), GC pauses from 72.1 to 77.9 ms and peak worker RSS from 269.5 to 265.6 MiB. We repeated Q17 with C first and a longer session.

| Q17, C first | A → C | Paired changes | Same-build changes, A and C |
| --- | ---: | ---: | ---: |
| First action, ms | 972 → 920 | −6.6%, −3.6% | −26.9%, −24.5% |
| Warm median, ms | 715 → 697 | −5.1%, +0.0% | +0.7%, +6.2% |
| All 13 actions, ms | 9,937 → 9,913 | −4.1%, +3.6% | −0.3%, +7.7% |
| Worker CPU, ms | 920 → 671 | −35.7%, −16.9% | −15.1%, +9.7% |
| Allocation, MiB | 99.36 → 96.74 | −2.7%, −2.6% | −0.1%, +0.1% |
| GC pauses, ms | 77.8 → 62.0 | −18.5%, −22.2% | −6.0%, −10.3% |
| Peak worker RSS, MiB | 302.6 → 297.9 | +4.8%, −7.5% | +6.7%, −5.9% |

Both comparisons recorded the same reduction in files, bytes written, peak tracked state and peak live spill. In the longer repeat, time through the schema moved from 110.45 to 111.65 ms, time through the first batch from 971 to 919 ms and Python conversion stayed below 0.2 ms. C used less CPU in the longer repeat, while the short comparison had mixed CPU results. The thirteen-action total moved less than 0.3%. Keep the refill for its lower write volume and allocation. These results do not establish faster sustained execution.

## Q20 first batch and allocation

The serial baseline at SF 0.1 scanned 600,572 rows and reduced 92,040 filtered rows to 54,539 groups. The source scan and grouping pipelines accounted for 13.9 and 9.8 ms of self time in an initial warm profile. The [two-key reducer](../../src/RePark/Operators/Aggregates/IntegerPairDecimalGroups.cs) kept each key in both a dictionary and a pooled group page. C replaces the dictionary with an integer array pointing into the existing pages. Each occupied group links to the next group in its bucket. Resizing rebuilds links without moving subtotals or changing output order. The [tests](../../tests/RePark.Tests/PairDecimalGroupTests.cs) check group growth, duplicate updates at the row limit, null masks, overflow and cancellation.

The first comparison ran Q20 then Q18 on CPU 12. The repeat reversed query and wheel order on CPU 1. Each leg ran eight sessions with four repeats each and three separate profiles per query. Times are milliseconds. The schema interval starts at the SQL call. We subtract schema arrival from the first pull within each action to measure the next interval. Independent medians need not add up to the total.

| Q20 at SF 0.1 | A first, A → C | Paired changes | C first, A → C | Paired changes |
| --- | ---: | ---: | ---: | ---: |
| Through schema | 116.09 → 112.01 | +0.1%, −7.0% | 113.70 → 109.21 | −5.2%, −2.8% |
| Schema to first batch | 107.67 → 103.33 | −2.0%, −6.1% | 103.04 → 101.16 | −8.7%, +5.3% |
| Through first batch | 224.82 → 213.91 | −0.5%, −9.0% | 215.89 → 218.43 | −7.2%, +9.7% |
| Complete first action | 225.72 → 214.72 | −0.4%, −9.1% | 216.55 → 219.15 | −7.0%, +9.5% |
| Warm median | 46.71 → 43.48 | −5.4%, −8.5% | 44.87 → 42.89 | −10.2%, +1.5% |
| Worker CPU | 44.28 → 41.93 | −3.4%, −7.2% | 44.79 → 42.88 | −6.1%, −2.4% |
| Scan pipeline self time, summed | 16.43 → 12.62 | −15.8%, −29.9% | 15.83 → 12.75 | −24.1%, −14.5% |

**Worker allocation fell 31.5%** from 17.78 to 12.18 MiB in both comparisons. Summed self allocation in scan pipelines on the driving thread fell from 9.51 to 3.90 MiB in the first run and 9.50 to 3.90 MiB in the second. Python row conversion took less than 0.06 ms. The sum of self times across scan pipelines fell beyond repeat variation in all four pairs. Peak tracked state stayed at 26.64 MiB because both builds use the same per-group reservation. Peak worker RSS moved from 139.3 to 134.9 MiB and 135.8 to 130.9 MiB. GC pauses moved from 2.82 to 2.50 ms and 2.94 to 2.55 ms. Warm time improved beyond same-build variation in the first experiment. First-batch time varied with run order, including up to 16.5% variation between C legs in the second experiment.

Q18 is a control with zero rows through the pair reducer. Its initial 7.1% increase in peak worker RSS (157.4 → 168.6 MiB) reversed in the second experiment (167.1 → 161.6 MiB). Time through schema rose by 5.5% and 9.9%, but complete first actions changed by +0.8% and +0.6% with mixed signs within each comparison. Warm changes were −1.0% and +3.1%. Worker allocation stayed near 22.95 MiB.

### Larger serial and bounded checks

At SF 0.25 with spill disabled, the pair index processed 228,362 rows per action. Four sessions with seven warm calls and three profiles per leg gave the following results.

| Serial Q20 | A → C | Paired changes | Same-build changes, A and C |
| --- | ---: | ---: | ---: |
| Schema to first batch, ms | 175.03 → 165.73 | −6.6%, −4.0% | −3.5%, −0.7% |
| Through first batch, ms | 284.30 → 274.24 | −5.7%, −1.2% | −7.5%, −3.1% |
| Complete first action, ms | 284.80 → 274.97 | −5.6%, −1.2% | −7.2%, −2.9% |
| Warm median, ms | 107.90 → 104.69 | −4.3%, −1.6% | −1.2%, +1.5% |
| Worker CPU, ms | 107.68 → 110.96 | −0.1%, +6.1% | +4.1%, +10.5% |
| Worker allocation, MiB | 43.98 → 33.32 | −24.3%, −24.2% | +0.0%, +0.0% |
| Peak worker RSS, MiB | 193.53 → 177.01 | −12.6%, −4.4% | −1.5%, +7.7% |

The shorter delay after the schema exceeded same-build variation in both orders here. The improvement in total first-action time was smaller than the 7.2% variation on A. Peak tracked state remained 66.42 MiB. GC pauses moved from 5.95 to 5.90 ms.

With bounded state, Q20 took the ordered spill path. Its profiles showed zero rows through the new pair index, 223,984 through the ordered pair reducer, 24 spill files, 8.99 MiB written and 4.78 MiB of peak tracked state. In the thirteen-action comparison alongside Q17, first actions moved from 444 to 444 ms. Warm medians rose from 267 to 304 ms (−4.2%, +38.8%). CPU rose from 356 to 576 ms (+0.7%, +147.6%) with up to 76.3% same-build variation. Worker RSS rose from 258.6 to 273.7 MiB. We repeated this workload on its own with A first.

With two sessions of eleven actions and three profiles per leg, warm time moved from 324 to 309 ms (+27.7%, −27.9%) and worker peak RSS fell from 263.6 to 250.4 MiB. **Profiled CPU rose again**, from 382 to 497 ms (+18.6%, +42.0%), exceeding repeat variation of 7.4% and 10.9%. Summed scan pipeline self time rose from 171 to 257 ms. Allocation held near 40.75 MiB. These profiles follow the last timed action. We checked CPU around the timed actions themselves with the [cold-action diagnostic](tpch-cold-actions.md).

### CPU across twenty bounded Q20 actions

We compared A, B, C, C, B, A with two sessions per leg. One session began with a fresh worker. The other started its worker with two parse requests before the first timed SQL call. Each session ran a first action and nineteen repeats. We summed process CPU from the Linux snapshots enclosing each action and averaged the two session totals per leg. This covers execution and concurrent work during those intervals, including compilation. The counter has 10 ms resolution. The elapsed time includes the first-pull observation. Both diagnostics differ from separate post-session profiles. All 240 actions matched DuckDB and all six invocations agreed on schema and inputs.

| Mean per session | A | B | C |
| --- | ---: | ---: | ---: |
| CPU summed across actions, s | 9.15 | 9.87 | 8.58 |
| Elapsed time summed across actions, s | 6.19 | 6.62 | 5.85 |
| Mean of warm medians, ms | 287.5 | 299.6 | 287.8 |
| Process lifetime allocation, MiB | 820.91 | 820.93 | 820.94 |
| Process lifetime JIT compilation, ms | 1,883 | 2,114 | 1,704 |
| Process lifetime GC pauses, ms | 465 | 493 | 464 |

The separate CPU increase did not persist across the timed actions. Against A, CPU moved +0.7% and +15.6% on B and −11.2% and −0.8% on C. Same-build changes were −8.0%, +5.6% and +2.8% respectively. C's elapsed changes were −13.6% and +3.4%. The measurements cannot isolate a cause. The worker lifetime counters include initialization and the final observer request through sampling. Compilation can overlap execution. Keep the serial allocation saving and keep the bounded CPU discrepancy open for longer runs.

## Q7 worker memory at SF 0.1

The [residency driver](tpch.md#worker-residency) now selects the requested query, configures state and memory limits and includes the query number in synchronization filenames. We ran A twice as an unchanged-wheel control, then P, A, A, P. Each invocation used four independent bounded workers, giving 24 workers in all. Each ran a first action, twelve warm calls, a pool observation or release, a 200 ms pause, a revisit and a separate cleanup profile. All returned the same four rows and schema. We compare medians across four workers per invocation, then average each build's two medians.

| MiB per worker | A controls, first and second | P → A |
| --- | ---: | ---: |
| RSS after first action | 154.61, 152.40 | 153.64 → 155.49 |
| Peak RSS through twelve repeats | 217.75, 211.73 | 210.25 → 210.64 |
| Anonymous pages at that point | 134.84, 129.70 | 127.95 → 129.04 |
| Non-anonymous resident pages | 82.45, 82.04 | 81.95 → 81.87 |
| Last GC committed bytes | 8.83, 8.66 | 8.79 → 8.77 |
| Peak RSS through revisit | 223.88, 213.75 | 213.54 → 213.65 |

The earlier peak RSS increase did not recur consistently. After twelve repeats the paired differences were −1.17 and +1.95 MiB. The unchanged-wheel runs differed by 6.02 MiB. All mapping reads succeeded. The extra observations and separate release event make these diagnostic sessions different from the unobserved timing runs. RSS from the memory request and the subsequent Linux mapping counts are separate snapshots. The Arrow pool reported zero live bytes at each observation, a 6.44 MiB high-water mark and 748.78 MiB in cumulative allocations per worker before the event. Separate profiles showed 2.19 MiB peak tracked state and 1.625 MiB peak queued Arrow buffers. No worker held tracked resources after its profile.

In the P and A comparison, releasing unused allocator pages reduced RSS after the pause by a median of 20.93 MiB across eight release workers. After one more query, the median reduction was 10.39 MiB. The eight controls grew by 2.85 and 5.42 MiB at those points. These observations do not identify which allocator owns each page or measure concurrent throughput. Keep release diagnostic-only and reader defaults unchanged.

## Full suites and verification

At SF 0.1 we ran all 22 queries in A, C, C, A order. Each leg included one first action, two repeats and one separate profile per query. Time, allocation and written bytes are summed across queries. Peak metrics use the maximum across queries within each leg, then the mean across the two legs per build.

| Measure | Serial A → C | Bounded A → C |
| --- | ---: | ---: |
| First actions, ms | 4,725 → 4,823 | 4,961 → 5,116 |
| Warm medians, ms | 987 → 1,006 | 1,426 → 1,626 |
| Warm paired changes | +4.4%, −0.5% | −2.6%, +31.5% |
| Worker CPU, ms | 979 → 996 | 2,202 → 2,185 |
| Worker allocation, MiB | 195.32 → 189.60 | 274.13 → 274.24 |
| GC pauses, ms | 63.5 → 69.6 | 171.9 → 169.2 |
| Peak tracked state, MiB | 58.46 → 58.46 | 9.96 → 9.96 |
| Peak worker RSS, MiB | 160.6 → 151.4 | 218.2 → 212.3 |
| Spill written, MiB | 0 → 0 | 28.82 → 28.82 |
| Peak live spill, MiB | 0 → 0 | 7.16 → 7.15 |

**The short suites showed no overall speedup.** Serial warm time rose 2.0% on average. Q2 rose 19.7%, Q3 9.5%, Q4 8.6%, Q5 9.7% and Q6 12.4%. No warm increase exceeded same-build variation in both pairs. Q11 and Q13 first actions rose 4.9% and 4.8% with both pairs exceeding repeat variation.

Bounded warm time rose 14.1%. The two C legs differed by 28.8%. The largest warm increases were Q17 (+60.5%), Q12 (+51.7%), Q6 (+46.9%) and Q15 (+44.3%). Each had over 99% same-build variation. Q11 (+18.0%) and Q21 (+12.4%) increased beyond variation in both pairs. Both bounded suites wrote 120 runs. At this scale the bounded state did not reproduce the SF 0.25 reduction in writes.

For follow-up profiling, the largest warm time gaps to in-process DuckDB in the C legs were Q19 (45 ms), Q1 (44 ms) and Q17 (33 ms) in serial, and Q17 (156 ms), Q9 (140 ms) and Q21 (138 ms) in bounded mode. The largest first-action gaps were Q10 and Q17 in serial and Q21 and Q9 in bounded mode. These gaps include different process and result conversion costs. DuckDB uses its own memory limits.

### Repeats of individual queries

Each repeat used C, A, A, C order at SF 0.1 and two separate profiles per leg. The first set had three sessions with eight warm calls, the second set three sessions with seven. The table shows warm medians. Variation is the larger of the two same-build changes in absolute terms.

| Bounded query | A → C, ms | Paired changes | Variation | CPU, ms | Worker peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q7 | 45.7 → 45.6 | −1.8%, +1.5% | 9.5% | 73.2 → 87.8 (+20.0%) | 207.7 → 204.5 (−1.5%) |
| Q8 | 51.7 → 46.9 | −12.3%, −5.9% | 6.2% | 85.6 → 90.1 (+5.2%) | 213.8 → 220.5 (+3.1%) |
| Q17 | 134.3 → 133.8 | +4.0%, −3.6% | 36.3% | 259.9 → 257.7 (−0.9%) | 194.5 → 210.8 (+8.4%) |
| Q20 | 137.1 → 133.4 | +0.6%, −5.6% | 9.9% | 176.5 → 208.3 (+18.0%) | 201.2 → 200.6 (−0.3%) |
| Q21 | 154.3 → 152.6 | +2.4%, −4.7% | 4.6% | 214.6 → 259.3 (+20.8%) | 195.8 → 195.1 (−0.4%) |
| Q11 | 38.2 → 38.4 | −12.1%, +15.2% | 13.5% | 47.0 → 38.4 (−18.3%) | 160.2 → 164.0 (+2.3%) |
| Q9 | 187.9 → 184.8 | −10.2%, +8.8% | 17.9% | 330.1 → 298.2 (−9.7%) | 235.6 → 259.8 (+10.2%) |

Q7, Q8, Q17, Q11 and Q21 did not repeat the large warm increases. At this scale Q17 stayed in memory. Its worker peak rose 8.4% on the repeat. Q7 used 20.0% more profiled CPU (+4.9%, +36.0%), with 21.2% same-build variation. Q20 used 18.0% more (+44.0%, −3.6%). Separate CPU profiles and elapsed time can move in different directions.

Two resource increases deserve follow-up even though warm times changed little. Q21 CPU rose 20.8% (+20.7%, +20.9%) with at most 13.7% variation. Q9 peak worker RSS rose 10.2% (+12.4%, +8.2%) with at most 4.1% variation. Repeat with unchanged wheels and collect CPU and residency during the same actions before attributing these changes.

The serial startup check used five fresh sessions with four warm repeats per query per leg. Q11 first actions moved from 200.2 to 201.4 ms (−2.5%, +3.8%) and Q13 from 158.1 to 161.7 ms (−1.2%, +6.0%). Q6 and Q2 also changed direction between pairs. Q2 warm calls moved from 18.7 to 18.8 ms, though peak worker RSS rose from 119.8 to 133.3 MiB. The earlier first-action increases did not repeat in both orders.

### Correctness and resources

All 2,636 timed actions across eleven matrices matched the DuckDB reference under the driver's ordering and normalization checks. All 256 query comparisons agreed on inputs and RePark Arrow schemas across legs. All 368 profiles ended with zero tracked memory, live spill, queued batches, queued bytes, reader pool bytes and sliced parent bytes.

The Release engine passed 2,830 .NET tests. The installed wheel passed 683 Python tests, including Spark 4.3.0 comparisons on JDK 21. All 481 benchmark tests, Ruff and both mypy checks passed. We also ran the memory driver with each `--query` from 1 to 22 using `--scale-factor .01 --warm-repeats 1 --idle-seconds 0` and a fresh output path for each query. All 88 disposable workers passed result and schema checks.

All data tests used generated inputs and loopback-only networking. No production tables were accessed. We kept builds, installations, bundle extraction, inputs, spills and logs on private tmpfs. Some early measurements overlapped other guarded builds, diagnostics and tests. The SF 0.25 serial run, both 22-query suites and the subsequent repeats ran sequentially after those tasks completed. The matrix totals exclude the separate worker residency and CPU diagnostics. Other processes on the host could still contend for resources. Sampling every 250 ms recorded at least 87 GiB available RAM, 57 GiB free on tmpfs and 496 GiB free on the checkout filesystem. The highest sampled process-tree RSS was 3,597 MiB across guarded commands and 772 MiB within a matrix. Logical spill bytes measure files written by the engine. We did not measure physical SSD writes.

## Reproduction

Use the [RAM-backed Linux setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Build a [Release wheel](decimal-spill-sort-startup.md#reproduction) for each revision and set P, A, B and C to the four installed interpreter paths. Use the drivers at `ad2d15c`. Choose distinct physical cores available to the test process. Each matrix call specifies the run name, first and second wheels, scale, sessions per leg, warm repeats per session and profiles per leg. Serial runs use the first CPU in the list.

```bash
matrix() {
    local name=$1 first=$2 second=$3 scale=$4 sessions=$5 warm=$6 profiles=$7
    shift 7
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$first" --candidate "$second" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$sessions" --warm-repeats "$warm" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
bounded=(--mode parallel-spill --spill bounded)
cpus=(1 3 2 5)
matrix refill17 "$A" "$B" .25 1 6 2 "${bounded[@]}" --queries 17 --schema-timings
cpus=(12 4 11 5)
matrix first20 "$A" "$C" .1 8 4 3 --mode serial --queries 20,18 --schema-timings
cpus=(1 3 2 5)
matrix back20 "$C" "$A" .1 8 4 3 --mode serial --queries 18,20 --schema-timings
matrix final17 "$C" "$A" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix scale20 "$A" "$C" .25 4 7 3 --mode serial --queries 20 --schema-timings
matrix serial "$A" "$C" .1 1 2 1 --mode serial
matrix bounded "$A" "$C" .1 1 2 1 "${bounded[@]}"
matrix recheck "$C" "$A" .1 3 8 2 "${bounded[@]}" --queries 7,8,17,20
matrix spill20 "$A" "$C" .25 2 10 3 "${bounded[@]}" --queries 20 --schema-timings
matrix fresh "$C" "$A" .1 5 4 2 --mode serial --queries 13,11,6,2 --schema-timings
matrix replay "$C" "$A" .1 3 7 2 "${bounded[@]}" --queries 21,11,9
```

Use independent invocations for memory diagnostics. The optional memory readings are outside the matrix timers.

```bash
residency() {
    run_checked "$1" taskset -c 1,3,2,5 "$2" -m tools.benchmarks.tpch_worker_memory \
        --query 7 --max-memory-bytes 67108864 --max-state-rows 32768 --scale-factor 0.1 \
        --warm-repeats 12 --track-warm-memory --memory-mappings --output "$scratch/$1.json"
}
residency q7ctrl1 "$A"
residency q7ctrl2 "$A"
residency q7p1 "$P"
residency q7a1 "$A"
residency q7a2 "$A"
residency q7p2 "$P"
```

For the bounded Q20 CPU check each invocation runs one fresh worker and one worker with two prior SQL parse requests. Call the function in A, B, C, C, B, A order with separate output names.

```bash
cpu_check() {
    run_checked "$1" taskset -c 1,3,2,5 "$2" -m tools.benchmarks.tpch_cold_actions \
        --query 20 --scale-factor .25 --runs 1 --warm-repeats 19 \
        --max-memory-bytes 67108864 --max-state-rows 32768 \
        --execution-parallelism 4 --parquet-parallelism 4 --worker-totals --output "$scratch/$1.json"
}
cpu_check cpu-a1 "$A"
cpu_check cpu-b1 "$B"
cpu_check cpu-c1 "$C"
cpu_check cpu-c2 "$C"
cpu_check cpu-b2 "$B"
cpu_check cpu-a2 "$A"
```
