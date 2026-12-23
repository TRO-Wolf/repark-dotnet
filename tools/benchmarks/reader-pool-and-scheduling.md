# Reader allocations and worker scheduling

**Keep the current execution defaults.** The [SF 1 reader check](#q18-native-memory-and-retained-slices) found higher native allocation with the optional buffer. The [Q21 comparison](#q21-scheduling-evidence) repeated the allocation saving from predicate filtering. The [22-query runs](#the-22-query-check) and [longer repeats](#longer-repeats) showed enough host variation to leave latency changes uncertain.

## Reproduce the comparison

These measurements used synthetic TPC-H inputs on December 23, 2026, on a shared Linux x64 Threadripper 3970X. Each benchmark process was pinned to the same four physical cores. Runtime settings were .NET 11.0.0, SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with its packaged TPC-H extension. Tiered compilation overrides were unset.

Build and install the Release wheels as in [TPC-H setup](tpch.md#setup). B and C were separate installations of the same `e3e3e18` wheel, SHA-256 `dcd6fbd5df0499b1d179b01296203c2e9ef302e1224d1b37e1ae60cab5fc3903`. U was built from the runtime sources at `957a66b`, SHA-256 `b9c896b8977bc1ea541b0896c6c12599b3c530647d81f29e39562496868f6283`. All installations reported package `0.90.0`. Use the same benchmark checkout for each run. Set `B`, `C` and `U` to the respective installed Python executables. Choose four CPUs on separate physical cores.

```bash
out=$(mktemp -d)
export TMPDIR="$out/scratch"
mkdir "$TMPDIR"
cores=1,4,25,19
observe() {
  local run=$1
  shift
  python3 scripts/ci/watch_resources.py --interval 0.1 \
    --disk-path . --disk-path "$TMPDIR" \
    --min-free-ram-bytes 19327352832 --min-free-disk-bytes 21474836480 \
    --report "$out/$run.resources.json" -- scripts/iceberg/offline.sh \
    taskset -c "$cores" env DOTNET_PROCESSOR_COUNT=4 OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 \
    "$@" --output "$out/$run.json" > "$out/$run.log"
}
suite() {
  local id=$1 py=$2 sf=$3 warm=$4 profiles=$5
  shift 5
  observe "$id" "$py" -I tools/benchmarks/tpch.py --scale-factor "$sf" \
    --runs 1 --warm-repeats "$warm" --profile-repeats "$profiles" \
    --phase-timings --schema-timings --memory-phases \
    --execution-parallelism 4 --parquet-parallelism 4 --duckdb-threads 4 "$@" &&
  python3 -m tools.benchmarks.tpch_memory "$out/$id.json" "$out/$id.resources.json" \
    > "$out/$id.memory.json"
}
set -e
suite b1 "$B" 0.25 3 1
suite c1 "$C" 0.25 3 1
suite u1 "$U" 0.25 3 1
suite u2 "$U" 0.25 3 1
suite c2 "$C" 0.25 3 1
suite b2 "$B" 0.25 3 1
```

All runs used 8,192-row logical batches, 256 MiB of tracked state, one million state rows and 1 GiB of allowed spill. Check each report against B1 with [compare_tpch](compare-tpch.md). Keep the option `--allow-control buffer_parquet_input` only for comparisons that deliberately toggle buffering. The generated file hashes, SQL, ordered results, Arrow schemas and limits matched for each paired dataset. Samples were requested every 100 ms. All data tests used loopback isolation.

## The 22-query check

At SF 0.25, the lineitem file had 1,499,579 rows in 46 groups. Its SHA-256 was `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda`. All 132 query/session combinations passed their comparisons with DuckDB. Each had one first action, three warm actions and a separate profile. Both U passes finished with zero outstanding reader pool bytes, Arrow parent bytes, tracked state and spill across all 22 queries.

The sum of warm medians fell 7.8% between B and U. Profiled worker CPU rose 0.8%. The unchanged C1 run had isolated slow queries, including Q12 at 1,116.8 ms versus 161.1 ms for B1. C1 also took substantially longer on first actions. We retained the run. These measurements cannot establish a speedup.

| Metric | B1 | C1 | U1 | U2 | C2 | B2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sum of warm medians, ms | 4,512.1 | 5,866.7 | 4,155.2 | 4,379.0 | 4,509.2 | 4,740.8 |
| First actions, ms | 8,221.0 | 15,924.0 | 7,555.5 | 7,817.1 | 7,741.8 | 8,140.6 |
| DuckDB warm medians, ms | 706.1 | 674.6 | 672.8 | 718.6 | 717.0 | 752.7 |
| Profiled worker CPU, ms | 6,379.9 | 7,146.8 | 6,257.0 | 6,553.8 | 6,359.1 | 6,326.2 |
| Managed allocation, MiB | 698.9 | 698.7 | 698.9 | 698.8 | 698.5 | 698.7 |
| GC pause, ms | 438.0 | 416.8 | 431.6 | 448.4 | 447.2 | 441.7 |
| Largest worker lifetime peak, MiB | 297.1 | 292.9 | 304.7 | 290.8 | 295.5 | 296.7 |
| Largest sampled tree during QEngine, MiB | 562.1 | 557.2 | 570.4 | 565.1 | 556.7 | 561.3 |
| Whole run including generation, MiB | 744.3 | 743.6 | 749.7 | 746.8 | 743.0 | 742.3 |

Every QEngine phase had at least one sample. Maximum gaps were 172–532 ms. Peak tracked state stayed at 83.51 MiB with no spill. Profiled CPU and allocation refer to independent profile executions. The new counters run only during profiling.

### Individual queries

Use the [paired rule](pinned-decode-and-counts.md#how-to-read-the-measurements). Compare U1 with B1 and U2 with B2. The control is the larger absolute C/B change in either pair. Neither improvement nor regression cleared the control in both pairs for any query. Warm values below average two session medians. First action and CPU show paired means, B then U, in milliseconds.

| Query | B warm ms | C warm ms | U warm ms | Mean change | Pair changes | Control | Signal | First ms | CPU ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| Q1 | 158.8 | 155.2 | 142.5 | -10.3% | -1.7% / -17.8% | 20.5% | mixed | 330.3 / 321.6 | 272.0 / 288.3 |
| Q2 | 202.3 | 147.7 | 200.9 | -0.7% | -22.2% / +17.8% | 30.3% | mixed | 329.8 / 346.9 | 185.1 / 242.0 |
| Q3 | 146.0 | 132.8 | 141.6 | -3.0% | +7.9% / -10.8% | 29.3% | mixed | 329.0 / 330.8 | 225.2 / 257.9 |
| Q4 | 99.7 | 112.3 | 93.9 | -5.8% | -4.4% / -7.2% | 26.7% | mixed | 271.2 / 262.7 | 202.8 / 189.4 |
| Q5 | 275.0 | 266.0 | 297.1 | +8.0% | +24.0% / -2.9% | 8.8% | mixed | 416.5 / 403.7 | 377.6 / 472.8 |
| Q6 | 86.2 | 77.5 | 75.2 | -12.8% | -22.8% / -0.8% | 19.1% | mixed | 255.3 / 232.6 | 120.3 / 125.6 |
| Q7 | 145.1 | 134.7 | 159.3 | +9.8% | +26.9% / -2.4% | 20.8% | mixed | 366.7 / 327.6 | 231.0 / 250.2 |
| Q8 | 232.4 | 218.1 | 214.4 | -7.8% | -12.8% / -1.9% | 9.0% | mixed | 433.9 / 400.0 | 327.6 / 279.7 |
| Q9 | 525.9 | 493.7 | 445.3 | -15.3% | -22.7% / -7.8% | 10.9% | mixed | 545.2 / 512.9 | 699.1 / 747.4 |
| Q10 | 454.1 | 317.1 | 336.7 | -25.9% | -4.5% / -44.9% | 35.2% | mixed | 593.4 / 438.1 | 655.7 / 603.9 |
| Q11 | 58.9 | 67.4 | 60.7 | +3.0% | +11.6% / -5.7% | 34.2% | mixed | 249.7 / 243.5 | 66.6 / 68.8 |
| Q12 | 155.6 | 609.4 | 147.4 | -5.3% | -9.0% / -1.3% | 593.1% | mixed | 315.9 / 296.0 | 223.6 / 238.3 |
| Q13 | 354.3 | 474.3 | 298.0 | -15.9% | -35.1% / +9.9% | 40.9% | mixed | 481.3 / 349.5 | 333.6 / 314.3 |
| Q14 | 117.1 | 143.9 | 118.0 | +0.8% | -1.2% / +2.8% | 45.7% | mixed | 303.7 / 297.1 | 134.9 / 128.7 |
| Q15 | 95.9 | 89.1 | 78.0 | -18.6% | -29.8% / -5.7% | 19.0% | mixed | 278.5 / 254.6 | 113.8 / 117.4 |
| Q16 | 207.9 | 279.1 | 148.6 | -28.5% | +2.2% / -44.9% | 75.4% | mixed | 321.6 / 320.5 | 253.9 / 262.6 |
| Q17 | 230.8 | 194.8 | 235.6 | +2.1% | +19.3% / -11.3% | 28.5% | mixed | 388.8 / 435.3 | 322.3 / 354.4 |
| Q18 | 245.1 | 430.4 | 284.3 | +16.0% | +32.1% / +2.1% | 122.9% | mixed | 489.8 / 441.4 | 349.5 / 423.6 |
| Q19 | 156.6 | 137.0 | 129.9 | -17.0% | -26.9% / -5.3% | 17.0% | mixed | 325.2 / 320.4 | 322.3 / 262.8 |
| Q20 | 269.9 | 245.6 | 209.8 | -22.3% | -33.3% / -7.5% | 26.4% | mixed | 398.7 / 407.2 | 371.6 / 276.6 |
| Q21 | 323.8 | 367.1 | 362.2 | +11.9% | -0.2% / +24.5% | 18.6% | mixed | 461.6 / 474.8 | 452.0 / 407.6 |
| Q22 | 85.0 | 94.7 | 87.9 | +3.4% | +7.4% / +0.0% | 12.3% | mixed | 294.6 / 269.1 | 112.6 / 93.2 |

### Longer repeats

The short sessions showed a 16.0% increase in mean warm time for Q18 and 11.9% for Q21. Q5 CPU rose about 25% in its separate profiles. Repeat these three queries in that order with nine warm actions and two profiles per session.

```bash
suite repeat-b1 "$B" 0.25 9 2 --queries 18,21,5
suite repeat-c1 "$C" 0.25 9 2 --queries 18,21,5
suite repeat-u1 "$U" 0.25 9 2 --queries 18,21,5
suite repeat-u2 "$U" 0.25 9 2 --queries 18,21,5
suite repeat-c2 "$C" 0.25 9 2 --queries 18,21,5
suite repeat-b2 "$B" 0.25 9 2 --queries 18,21,5
```

| Query | B1 ms | C1 ms | U1 ms | U2 ms | C2 ms | B2 ms | Mean change | Pair changes | Control |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q18 | 382.7 | 320.7 | 312.6 | 316.2 | 295.6 | 317.0 | -10.1% | -18.3% / -0.3% | 16.2% |
| Q21 | 383.1 | 401.4 | 386.7 | 465.2 | 340.2 | 418.0 | +6.3% | +0.9% / +11.3% | 18.6% |
| Q5 | 310.2 | 346.8 | 274.4 | 264.8 | 304.6 | 289.7 | -10.1% | -11.5% / -8.6% | 11.8% |

The short-session warm increases for Q18 and Q5 reversed. Q21 increased in both longer pairs, though neither increase cleared the 18.6% unchanged-wheel variation. Q5 mean CPU moved from 386.0 to 387.9 ms, with opposite changes across pairs. Q21 mean CPU fell from 595.0 to 582.8 ms.

Q18 deserves a separate profile check. The four U profiles averaged 506.4 ms CPU versus 389.0 ms on B. GC pauses averaged 14.1 versus 11.3 ms, while managed allocation stayed near 39.5 MiB. Two U2 profiles recorded 138 and 153 ms of worker compilation during the observations. Compilation overlaps other work. Subtracting it from elapsed time would give an invalid correction.

### Q18 profile cost

Repeat the preceding six commands with only `--queries 18`, new run names and eight profiles instead of two. Keep the nine warm actions. This checks how CPU, GC and compilation change across repeated profiling of the same query. Retain all observations. The final four give a separate comparison later in the session.

All values are milliseconds. CPU, compilation, GC pauses and decoder time use arithmetic means over the named profile executions. Decoder time is summed across readers and may overlap. B and U in the last column are the means of the two sessions for each installation.

| Q18 | B1 | C1 | U1 | U2 | C2 | B2 | B / U |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Warm median | 360.5 | 339.2 | 326.4 | 369.0 | 327.7 | 404.3 | 382.4 / 347.7 |
| First action | 578.9 | 447.0 | 506.7 | 479.8 | 462.6 | 477.9 | 528.4 / 493.2 |
| CPU all | 401.0 | 476.7 | 400.5 | 388.8 | 441.3 | 366.0 | 383.5 / 394.7 |
| JIT all | 96.9 | 97.0 | 47.8 | 83.0 | 64.6 | 61.3 | 79.1 / 65.4 |
| GC all | 13.5 | 15.8 | 13.6 | 13.5 | 13.5 | 13.4 | 13.5 / 13.5 |
| Decoder all | 70.8 | 85.7 | 82.5 | 74.5 | 81.7 | 82.4 | 76.6 / 78.5 |
| CPU final four | 408.0 | 296.1 | 364.6 | 363.1 | 422.8 | 343.2 | 375.6 / 363.8 |
| JIT final four | 112.0 | 21.5 | 57.0 | 90.6 | 73.7 | 62.4 | 87.2 / 73.8 |
| GC final four | 13.0 | 14.8 | 10.8 | 12.9 | 12.8 | 13.3 | 13.2 / 11.8 |
| Decoder final four | 75.9 | 81.9 | 78.9 | 68.4 | 82.5 | 87.9 | 81.9 / 73.7 |

The 30.2% CPU increase in the shorter profile sample did not repeat consistently. Across 48 profiles the B/U mean difference narrowed to +2.9%. The two pair differences were −0.1% and +6.2%, within the 20.6% control variation. The final four profiles per session averaged 3.1% lower CPU on U and still included substantial compilation. Managed allocation averaged 39.47–39.50 MiB per session profile. A dedicated run should keep the full distributions and separate observation cost from execution before attributing an effect to the profiler.

## Q18 native memory and retained slices

At SF 0.25 both U runs used four profiled readers for Q18. They completed 100 reads and returned 4,080,431 compressed-file bytes. The reader pool recorded 943 allocations totaling 55,232,000 bytes, with 6,130,176 bytes live at peak. The driver sliced 46 physical batches. Only one parent was live at once, at most 786,432 bytes. Q17 used ordinary pulls at this scale. Its zero input counters indicate that the instrumented path did not run.

For SF 1, generate Q17 and Q18 together. The lineitem file contains 6,001,215 rows in 184 groups with SHA-256 `43371cb98a443f06c3dc9eabd5e8167f7421ae2422795440d92f9b218e175017`. Each session runs one first action, one warm action and two profiles. Use the [same settings as above](#reproduce-the-comparison).

```bash
suite off1 "$U" 1 1 2 --queries 17,18
suite on1  "$U" 1 1 2 --queries 17,18 --buffer-parquet-input
suite on2  "$U" 1 1 2 --queries 17,18 --buffer-parquet-input
suite off2 "$U" 1 1 2 --queries 17,18
```

Each row summarizes four profiles. Byte counts and calls include metadata read through [eligible streams](../../docs/operations.md#attribute-parquet-memory-in-a-profile). The proxy pool counts native allocations through the reader properties, including repeated allocations. Peak values are maxima across observations. Arrow counters cover only parents split into logical slices by the driver.

| Query | Buffer | Readers | Calls | Bytes read | Largest read | Allocations | Cumulative native bytes | Native peak MiB | Sliced parents | Live parents at peak | Parent peak MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | Off | 4 | 376 | 34,354,309 | 335,335 | 3,772 | 220,803,008 | 5.85 | 183 | 1 | 0.75 |
| Q17 | On | 4 | 559 | 34,354,309 | 335,335 | 5,244 | 270,196,352 | 6.19 | 183 | 1 | 0.75 |
| Q18 | Off | 4 | 376 | 15,534,376 | 335,335 | 3,772 | 220,803,008 | 5.85 | 183 | 1 | 0.75 |
| Q18 | On | 4 | 376 | 15,534,376 | 335,335 | 5,244 | 248,721,472 | 6.14 | 183 | 1 | 0.75 |

**Leave the 64 KiB option off for these inputs.** Q18 read exactly the same number of bytes in the same number of calls. Buffering added 27,918,464 bytes of cumulative pool allocation per profile, an increase of 12.6%, and raised the observed native peak by about 0.29 MiB. Q17 issued 183 extra calls for the same file bytes and added 49,393,344 bytes of cumulative allocations. The largest request in both settings was larger than the buffer size. The [4 KiB page fixture](../../tests/QEngine.Tests/ParquetInputBufferTests.cs) still shows a case where buffering shrinks individual requests.

Both workloads had only one sliced Arrow parent live at a time. Every profile finished with zero live parent and reader pool bytes. Q17 decoded 12,202,430 rows in 942 batches and never spilled. Q18 decoded 13,652,430 rows in 1,120 batches and wrote 36,042,248 spill bytes. These measurements cover the instrumented part of each plan. They exclude queued parents, ordinary scans, other native pools, allocator retention after release and resident managed pages.

| Query | Buffer | First ms | Warm ms | Profile CPU ms | Allocated MiB | GC pause ms | Sampled query tree peak MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | Off | 1,335 / 1,320 | 1,058 / 924 | 1,777 | 73.8 | 51.6 | 544.8 / 509.1 |
| Q17 | On | 1,286 / 1,151 | 1,364 / 1,409 | 1,664 | 73.8 | 53.0 | 529.8 / 499.7 |
| Q18 | Off | 1,263 / 1,521 | 1,338 / 1,137 | 1,753 | 61.5 | 86.3 | 529.7 / 522.4 |
| Q18 | On | 1,421 / 1,623 | 1,202 / 1,120 | 1,690 | 61.5 | 79.4 | 585.8 / 497.7 |

First and warm values show one observation per session in order. CPU, managed allocation and GC pauses are means over profiles. The whole run including generation peaked at 930.1–931.6 MiB with sampling gaps up to 251 ms. The Q18 process-tree change reversed direction. The [earlier two-client measurements](reader-memory-and-startup.md#isolating-input-buffering) saw smaller peaks with buffering. These single-client profiles do not explain that result. Compare queue occupancy and allocation lifetimes in both clients before attributing the earlier difference to reader memory.

## Q21 scheduling evidence

The [diagnostic](tpch-cold-actions.md#thread-scheduling-evidence) observes process CPU, thread switches, optional runnable delay and process-lifetime JIT and GC counters. Use U throughout. Compare the typed count reducer with predicate filtering enabled and disabled. Alternate the sessions within each invocation and reverse the predicate order across invocations.

```bash
cold() {
  local id=$1
  shift
  observe "$id" "$U" -m tools.benchmarks.tpch_cold_actions \
    --query 21 --scale-factor 1 --runs 2 --warm-repeats 0 \
    --execution-parallelism 4 --parquet-parallelism 4 \
    --thread-scheduler --worker-totals "$@"
}
cold filter1
cold nofilter1 --no-filter-distinct-count
cold nofilter2 --no-filter-distinct-count
cold filter2
```

Each row reports medians over four sessions that execute exactly one query. Prestarted workers first parsed two small SQL requests. CPU is for the enclosing query interval. Compilation, GC pause and allocation include worker startup, any probes and the start of the final diagnostic request. Compilation can overlap execution. Observation time is the first-pull snapshot inside the end-to-end timer.

| Worker | Filter | Query ms | CPU ms | JIT ms | GC ms | Allocated MiB | Voluntary switches | Involuntary switches | Threads counted | Observation ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh | On | 1,919.1 | 2,530.0 | 107.8 | 66.4 | 380.8 | 5,125.0 | 1,998.0 | 17.0 | 2.1 |
| Fresh | Off | 1,983.2 | 2,500.0 | 124.5 | 64.0 | 437.4 | 5,134.5 | 2,440.0 | 17.0 | 2.8 |
| Prestarted | On | 2,001.7 | 2,775.0 | 315.9 | 64.1 | 380.9 | 2,575.5 | 1,646.0 | 12.0 | 2.4 |
| Prestarted | Off | 2,238.3 | 2,915.0 | 422.5 | 66.4 | 437.5 | 2,537.5 | 1,579.5 | 12.0 | 2.0 |

All 16 sessions returned the same ordered 100 rows. Worker identities matched the diagnostic responses and spill directories were empty. The SF 1 lineitem digest matched the Q18 study. Peak sampled tree RSS including generation ranged from 928.0 to 940.1 MiB. The first parse including startup took a median 51.4 ms with filtering enabled and 59.9 ms with filtering disabled.

The fresh query median fell 64.1 ms with filtering. In the second pair the difference in medians was just 17.3 ms. Prestarted query medians differed by 236.6 ms. The clearest repeated benefit was 56.6 MiB less managed allocation in both modes. Fresh CPU increased by 30 ms. Keep predicate filtering and leave worker startup policy unchanged.

In fresh sessions, 17 surviving threads contributed switch counts. All prestarted queries matched 12 thread identities at both endpoints. Five or six additional threads appeared only at the final boundary. Their activity is excluded from the prestarted deltas. The host had scheduler wait accounting disabled, so all runnable delay fields were null. Voluntary and involuntary switch counts cannot tell us how long a runnable thread waited. These measurements leave the [earlier outlier](tpch-cold-actions.md#q21-on-december-23) unexplained. Repeat on dedicated cores with scheduler accounting available before changing compilation or worker settings.
