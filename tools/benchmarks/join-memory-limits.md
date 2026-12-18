# When Q9 and Q10 spill

**Q9 first spilled the orders table at 192 MiB in this sweep.** At 128 MiB the partsupp table also spilled. Q10 kept the 37,500-row customer input in memory through 128 MiB and spilled it at 64 MiB even with a million-row allowance. Raising the row cap alone would leave that spill in place.

These are observations at the tested limits. Other operators can already hold memory when a build starts. Input shape, batch boundaries, projected columns and retained parent buffers all affect admission.

## Memory and disk

We used the installed engine from `4342653` with the same engine sources at `d594ef0`. The generated scale factor (SF) 0.25 inputs included 1,499,579 line items. We set one worker, one Parquet reader and one DuckDB thread. Each run allowed 1 GiB of spill. The first four limits used 1,000,000 state rows. The last row per query held memory at 64 MiB and reduced the cap to 32,768. The [session-length comparison](q10-session-length.md) examines Q10 without spilling at the default 256 MiB limit.

Each cell with two values reports the first and second pass separately. The second pass reversed the order of the four memory budgets. Each pass used two baseline invocations with three sessions per invocation. Times include Python collection. These tables use only unmodified engine results. Buffered rows count completed in-memory builds, including small dimensions. Tracked peak is the engine's high-water mark across operators. Disk peak can be lower than cumulative writes as the engine releases completed partitions.

| Query | Limit MiB | Warm ms | First pull ms | Cold ms | Buffered rows | Indexed replay rows | Tracked MiB | Written MiB | Peak disk MiB | Spill runs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | 256 | 457.44 / 453.22 | 456.72 / 452.49 | 617.73 / 619.57 | 580,178 | 0 | 83.51 / 83.51 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q9 | 192 | 529.87 / 535.43 | 529.19 / 534.74 | 703.33 / 716.01 | 205,178 | 375,000 | 32.57 / 32.57 | 12.28 / 12.28 | 12.28 / 12.28 | 16 |
| Q9 | 128 | 614.05 / 609.58 | 613.36 / 608.94 | 790.44 / 776.13 | 5,178 | 575,000 | 7.45 / 7.46 | 25.12 / 25.12 | 17.99 / 17.96 | 32 |
| Q9 | 64 | 605.94 / 608.58 | 605.25 / 607.92 | 775.53 / 782.15 | 5,178 | 575,000 | 7.01 / 7.01 | 25.12 / 25.12 | 17.99 / 17.99 | 32 |
| Q9 | 64, row cap | 615.26 / 641.75 | 614.61 / 641.14 | 782.21 / 794.86 | 5,178 | 575,000 | 5.14 / 5.16 | 25.29 / 25.29 | 18.08 / 18.05 | 48 |
| Q10 | 256 | 425.36 / 426.62 | 424.85 / 426.09 | 611.09 / 612.53 | 51,742 | 0 | 33.96 / 33.96 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q10 | 192 | 418.04 / 430.04 | 417.47 / 429.47 | 611.31 / 615.20 | 51,742 | 0 | 33.96 / 33.96 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q10 | 128 | 423.67 / 430.27 | 423.10 / 429.72 | 611.47 / 607.98 | 51,742 | 0 | 33.96 / 33.96 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q10 | 64 | 599.38 / 624.91 | 598.76 / 624.24 | 794.84 / 814.96 | 14,242 | 0 | 17.92 / 17.92 | 7.63 / 7.63 | 7.63 / 7.63 | 16 |
| Q10 | 64, row cap | 631.45 / 635.26 | 630.89 / 634.69 | 834.18 / 837.40 | 14,242 | 0 | 20.57 / 20.57 | 7.63 / 7.63 | 7.63 / 7.63 | 16 |

## Doubling the input to SF 0.5

**Both passes kept Q9 resident at 512 MiB.** Orders spilled at 384 MiB and partsupp also spilled at 256 MiB. These are double the first spill limits in the smaller sweep. Q10 first spilled customer at 128 MiB. The limits here are sampled points. The exact thresholds between them remain open.

We tested whether the same joins spill when doubling both the input and the query memory allowance. We kept the row cap at one million so neither the 750,000 orders nor the 400,000 partsupp rows exceeded that cap. The generated inputs included 2,999,671 line items and 75,000 customers. Every invocation matched the same typed DuckDB results (175 rows for Q9 and 20 for Q10). All 24 profiles ended with zero tracked memory and spill.

Each pair lists the descending and ascending passes. The spilled builds column gives partition counts from the join decisions. Buffered and indexed rows count the resident inner builds and the [indexed replay](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) path respectively. These counters sum work across builds. The one-million-row limit applies to each build separately. We show one count when the passes agree. Written bytes accumulate across files. Peak disk measures live spill.

| Query | Limit MiB | Spilled builds | Buffered rows | Indexed rows | Runs | Tracked MiB | Written MiB | Peak disk MiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 512 | none | 1,160,389 | 0 | 0 | 152.69 / 152.69 | 0.00 / 0.00 | 0.00 / 0.00 |
| Q9 | 384 | orders (8) | 410,389 | 750,000 | 16 | 63.13 / 63.13 | 24.68 / 24.68 | 24.68 / 24.68 |
| Q9 | 256 | orders (8), partsupp (8) | 10,389 | 1,150,000 | 32 | 14.49 / 14.50 | 50.48 / 50.48 | 36.45 / 36.46 |
| Q9 | 192 | orders (8), partsupp (8) | 10,389 | 1,150,000 | 32 | 12.76 / 12.78 | 50.48 / 50.48 | 36.48 / 36.44 |
| Q9 | 128 | orders (8), partsupp (8) | 10,389 | 1,150,000 | 32 | 12.75 / 12.75 | 50.48 / 50.48 | 36.47 / 36.44 |
| Q9 | 64 | orders (8), partsupp (8) | 10,389 | 0 | 32 | 13.57 / 13.57 | 50.48 / 50.48 | 36.07 / 36.40 |
| Q10 | 512 | none | 103,554 | 0 | 0 | 72.82 / 72.82 | 0.00 / 0.00 | 0.00 / 0.00 |
| Q10 | 384 | none | 103,554 | 0 | 0 | 72.82 / 72.82 | 0.00 / 0.00 | 0.00 / 0.00 |
| Q10 | 256 | none | 103,554 | 0 | 0 | 72.82 / 72.82 | 0.00 / 0.00 | 0.00 / 0.00 |
| Q10 | 192 | none | 103,554 | 0 | 0 | 72.82 / 72.82 | 0.00 / 0.00 | 0.00 / 0.00 |
| Q10 | 128 | customer (8) | 28,554 | 0 | 16 | 40.19 / 40.19 | 15.24 / 15.24 | 15.24 / 15.24 |
| Q10 | 64 | customer (8) | 28,554 | 0 | 18 | 29.63 / 29.63 | 23.73 / 23.73 | 15.24 / 15.24 |

The [payload index](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) reserves 2,048 bytes plus 128 bytes per row. For orders that is 96,002,048 bytes before counting the Arrow prefix. The [buffered build](../../src/QEngine/Operators/Joins/BufferedJoin.cs) checks both against one fifth of the available memory. At 384 MiB even the index alone exceeds that allowance. The partsupp index alone needs 51,202,048 bytes. At 256 MiB this leaves at most 2.37 MiB for its prefix.

**The same spill run count hid a change in replay.** Q9 produced 32 runs at both 128 and 64 MiB. At 128 MiB the engine indexed all 1,150,000 spilled build rows. At 64 MiB it indexed none. Worker allocation rose from 187.88 and 187.79 MiB to 448.33 and 447.45 MiB. Exclusive join chain time in the separate profiles rose from 848.16 and 835.66 ms to 3,690.34 and 4,736.12 ms.

[Replay admission](../../src/QEngine/Operators/Joins/JoinSpill.cs) first checks the ordinary hash estimate against one third of the available bytes after reserving frame space. Only admitted partitions can use a payload index. The [16-partition option](../../src/QEngine/Operators/Joins/JoinPartitionLayout.cs) targets builds larger than eight times the state row cap. Neither build reaches that condition here. We used the [existing row cap](#testing-the-row-cap-at-sf-05) to test a larger partition count at the same memory limit.

| Query | Limit MiB | Worker allocated MiB | Gen 2 collections | GC pause ms | Worker peak MiB | Query tree peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 512 | 125.80 / 125.79 | 11 / 10 | 17.10 / 16.21 | 246.88 / 247.36 | 536.21 / 520.70 |
| Q9 | 384 | 158.61 / 158.61 | 28 / 29 | 29.30 / 34.51 | 179.38 / 179.50 | 463.15 / 463.71 |
| Q9 | 256 | 189.62 / 190.08 | 53 / 39 | 47.76 / 36.50 | 154.83 / 156.33 | 438.96 / 432.24 |
| Q9 | 192 | 190.05 / 190.09 | 40 / 39 | 37.27 / 36.37 | 147.96 / 155.76 | 431.48 / 439.64 |
| Q9 | 128 | 187.88 / 187.79 | 76 | 74.94 / 74.39 | 147.10 / 155.56 | 432.08 / 440.40 |
| Q9 | 64 | 448.33 / 447.45 | 73 / 74 | 422.27 / 398.35 | 175.56 / 150.54 | 458.81 / 435.61 |
| Q10 | 512 | 200.33 / 200.29 | 11 / 10 | 89.15 / 90.49 | 228.55 / 207.38 | 515.25 / 481.59 |
| Q10 | 384 | 200.28 / 200.29 | 9 / 11 | 83.15 / 82.55 | 214.19 / 211.46 | 499.80 / 496.63 |
| Q10 | 256 | 200.28 / 200.28 | 11 | 83.30 / 90.64 | 204.31 / 217.07 | 488.73 / 494.86 |
| Q10 | 192 | 200.27 / 200.28 | 10 / 11 | 76.58 / 97.36 | 207.58 / 207.09 | 492.69 / 491.76 |
| Q10 | 128 | 302.73 / 302.71 | 35 | 195.72 / 213.59 | 211.99 / 216.13 | 495.99 / 501.91 |
| Q10 | 64 | 333.16 / 333.18 | 46 / 47 | 191.54 / 190.66 | 203.32 / 212.33 | 483.24 / 497.24 |

The worker counters come from one separate profile per query and process. Allocation covers the .NET process during profiling. The worker peak spans its lifetime. The [sampled process tree](tpch.md#memory-by-phase) covers the entire QEngine call including profiling. Across all processes, complete tree peaks were 822.96–841.08 MiB and generation alone peaked at 822.96–841.08 MiB. The largest sampling gap was 261.47 ms. Short peaks can fall between samples.

| Query | Limit MiB | Cold ms | Warm ms | First pull ms | Python ms | DuckDB warm ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 512 | 1,071.94 / 1,088.28 | 895.36 / 918.83 | 894.69 / 918.08 | 0.32 / 0.36 | 221.80 / 220.17 |
| Q9 | 384 | 1,268.74 / 1,322.25 | 1,105.81 / 1,128.10 | 1,105.15 / 1,127.40 | 0.36 / 0.37 | 217.19 / 230.02 |
| Q9 | 256 | 1,413.70 / 1,391.19 | 2,201.17 / 1,259.70 | 2,200.50 / 1,258.99 | 0.35 / 0.35 | 220.98 / 236.15 |
| Q9 | 192 | 1,502.59 / 1,429.08 | 1,220.58 / 1,213.32 | 1,219.93 / 1,212.68 | 0.33 / 0.34 | 211.65 / 228.74 |
| Q9 | 128 | 1,365.89 / 1,358.06 | 1,284.23 / 1,189.85 | 1,283.62 / 1,189.18 | 0.33 / 0.34 | 219.23 / 223.19 |
| Q9 | 64 | 2,557.42 / 2,623.41 | 3,615.93 / 3,985.76 | 3,615.21 / 3,985.06 | 0.35 / 0.32 | 211.53 / 216.85 |
| Q10 | 512 | 1,123.72 / 1,138.19 | 943.76 / 970.74 | 943.16 / 970.16 | 0.16 / 0.17 | 129.07 / 134.84 |
| Q10 | 384 | 1,113.29 / 1,176.54 | 954.93 / 969.29 | 954.38 / 968.72 | 0.16 / 0.18 | 128.41 / 132.72 |
| Q10 | 256 | 1,100.93 / 1,126.81 | 947.34 / 980.68 | 946.74 / 980.08 | 0.18 / 0.19 | 126.26 / 128.59 |
| Q10 | 192 | 1,114.10 / 1,107.70 | 934.33 / 946.36 | 933.80 / 945.79 | 0.15 / 0.17 | 124.62 / 129.87 |
| Q10 | 128 | 1,508.39 / 1,498.09 | 1,376.41 / 1,381.40 | 1,375.86 / 1,380.83 | 0.16 / 0.16 | 127.72 / 129.65 |
| Q10 | 64 | 1,529.72 / 1,525.67 | 1,398.25 / 1,403.47 | 1,397.70 / 1,402.94 | 0.16 / 0.15 | 126.56 / 126.15 |

The cold time is a single action. Warm, first pull and conversion are medians of two warm actions per process. CPU 8 and its sibling peaked at 6.2% activity during four five-second checks before the run. The sibling exceeded 10% in 2 of 12 invocations, reaching 18.0%. This is a capacity study. The timings give context for the spill decisions and do not establish a latency improvement.

### Reproduce the larger sweep

On December 15 we used driver `fe37aff` and the installed Linux 0.88.0 wheel from `cb1c1e9`, SHA-256 `155c670e2f97ec385bda7bd311d689b5dfbf98a8aad786a8766d9d06a7d742f7`. Use the [single-worker command](q9-runtime.md#reproduce) with default runtime settings and logical CPU 8. Sample every 0.1 seconds and reserve 18 GiB RAM and 20 GiB disk. During this sweep the smallest sampled free amounts were 76.79 GiB RAM and 241.22 GiB disk.

Run each limit once in descending order from 512 to 64 MiB, then once in reverse order. Use a fresh process and output path each time. Replace the benchmark arguments with the following, setting `mb` to 512, 384, 256, 192, 128 or 64.

```bash
--scale-factor 0.5 --queries 9,10 --runs 1 --warm-repeats 2 \
  --execution-parallelism 1 --parquet-parallelism 1 --duckdb-threads 1 \
  --max-state-rows 1000000 --max-memory-bytes "$((mb * 1048576))" \
  --max-spill-bytes 1073741824 --phase-timings --memory-phases \
  --output "$out/$label.json"
```

Use [the comparator](compare-tpch.md) with no overrides between passes at each limit. Compare every smaller limit with the first 512 MiB report using only `--allow-control qengine_limits.max_memory_bytes`.

### Testing the row cap at SF 0.5

**A lower row cap restored indexed replay for all 750,000 orders at 64 MiB.** We used the existing planner to test whether smaller partitions could fit the replay budget. With 65,536 rows per build, eight partitions could hold only 524,288 rows. Sixteen could hold 1,048,576. The [partition selector](../../src/QEngine/Operators/Joins/JoinPartitionLayout.cs) also checks available memory, payload width and sample skew. The [caller](../../src/QEngine/Operators/Joins/BufferedJoin.cs) limits this option to a single key and payload. The two-key partsupp build retained eight partitions and did not regain indexed replay.

Use the [larger sweep command](#reproduce-the-larger-sweep) at 64 MiB on the same CPU and wheel. A allows 1,000,000 state rows and B allows 65,536. A1 is the ascending pass above. After the rest of the sweep and independent Java verification we ran B1, B2 and A2. The driver and engine sources were unchanged. Compare A1 to both B reports with `--allow-control qengine_limits.max_state_rows` and each same-limit pair with no overrides. All inputs and typed results matched. All eight profiles ended with zero tracked state and spill.

The partitions column shows orders / partsupp for Q9 and customer for Q10. The run count and bytes cover the whole query.

| Query | Run | Partitions | Indexed rows | Spill runs | Tracked MiB | Peak disk MiB | Written MiB | Allocated MiB | Worker peak MiB | Query tree MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | A1 | 8 / 8 | 0 | 32 | 13.57 | 36.40 | 50.48 | 447.45 | 150.54 | 435.61 |
| Q10 | A1 | 8 | 0 | 18 | 29.63 | 15.24 | 23.73 | 333.18 | 212.33 | 497.24 |
| Q9 | B1 | 16 / 8 | 750,000 | 48 | 13.37 | 36.25 | 50.80 | 329.72 | 148.34 | 436.48 |
| Q10 | B1 | 8 | 0 | 18 | 29.63 | 15.24 | 23.73 | 333.15 | 216.43 | 502.04 |
| Q9 | B2 | 16 / 8 | 750,000 | 48 | 13.11 | 36.61 | 50.80 | 330.16 | 143.92 | 425.46 |
| Q10 | B2 | 8 | 0 | 18 | 29.63 | 15.24 | 23.73 | 333.16 | 224.97 | 510.92 |
| Q9 | A2 | 8 / 8 | 0 | 32 | 13.57 | 36.47 | 50.48 | 448.15 | 158.50 | 438.24 |
| Q10 | A2 | 8 | 0 | 18 | 29.63 | 15.24 | 23.73 | 333.17 | 215.66 | 499.96 |

Worker allocation fell by 117.74 and 117.99 MiB on Q9 for 16 extra spill runs and less than 0.34 MiB of extra writes per profile. Q10 kept the same customer partition count, indexed row count and total runs. The last three columns below come from separate profiles. All times are in milliseconds.

| Query | Run | Cold | Warm | First pull | Python | Gen 2 collections | GC pause | Exclusive join chain |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | A1 | 2,623.41 | 3,985.76 | 3,985.06 | 0.32 | 74 | 398.35 | 4,736.12 |
| Q10 | A1 | 1,525.67 | 1,403.47 | 1,402.94 | 0.15 | 47 | 190.66 | 815.93 |
| Q9 | B1 | 2,065.75 | 2,245.34 | 2,244.68 | 0.34 | 74 | 258.68 | 2,597.15 |
| Q10 | B1 | 1,560.81 | 1,674.85 | 1,674.09 | 0.18 | 47 | 225.81 | 1,151.76 |
| Q9 | B2 | 2,094.05 | 2,539.85 | 2,539.20 | 0.34 | 75 | 272.62 | 2,669.44 |
| Q10 | B2 | 2,353.99 | 1,676.34 | 1,675.66 | 0.15 | 45 | 204.29 | 751.56 |
| Q9 | A2 | 2,721.83 | 4,117.22 | 4,116.58 | 0.34 | 73 | 394.04 | 3,123.10 |
| Q10 | A2 | 1,719.26 | 2,090.61 | 2,089.85 | 0.18 | 47 | 207.03 | 1,203.81 |

Q9 warm medians fell by 43.7% and 38.3% in the two pairs. Q10 rose by 19.3% in the first pair and fell by 19.8% in the second. Its B2 cold time also rose to 2,353.99 ms. Sibling activity was 2.1% / 3.2% / 11.4% / 2.4% in execution order. B2 exceeded the 10% sibling activity limit. The gap after A1 and the lack of an independent reversed sequence limit timing comparisons. Keep the current defaults. The next comparison returns to the million-row cap and measures both builds independently.

### Choosing partitions by replay memory

With a million state rows and 64 MiB, the engine estimated that each Q9 orders partition would need 37.50 MB for ordinary replay. The allowance was only 22.02–22.06 MB. The [replay loop](../../src/QEngine/Operators/Joins/JoinSpill.cs) checks the full hash estimate before attempting an index. Looking only at the smaller index would bypass that protection.

We logged the estimate, frame sizes and decision for each partition in a diagnostic build of `8b12b34`. These ranges cover a cold action, one repeat and a profile on the same generated SF 0.5 inputs. The allowance is a third of replay headroom after deducting the largest page on each side. MB here means 1,000,000 bytes.

| Limit | Q9 input | Rows per partition | Estimate MB | Allowance MB | Indexed partitions per action |
| --- | --- | ---: | ---: | ---: | ---: |
| 64 MiB | orders | 93,750 | 37.50 | 22.02–22.06 | 0 of 8 |
| 64 MiB | partsupp | 49,585–50,242 | 24.59–24.92 | 21.50–21.78 | 0 of 8 |
| 128 MiB | orders | 93,750 | 37.50 | 44.39–44.42 | 8 of 8 |
| 128 MiB | partsupp | 49,541–50,425 | 24.57–25.01 | 43.70–43.99 | 8 of 8 |

The [selector](../../docs/join-planning.md#choosing-the-spill-partition-count) can now split a qualifying build into sixteen partitions when eight would exceed the memory allowance. It uses the same integer hash and row charge as the writer. Eight remains the fallback when sixteen would still be too large or the sample is concentrated. Actual row counts, bytes and frame sizes still govern replay. A skewed suffix can still require bounded blocks.

#### Matched wheels

We used the [larger sweep command](#reproduce-the-larger-sweep) with `mb=64`, driver `8b12b34`, generated Parquet with 2,999,671 line items, Python 3.12, Arrow 26.0.1, DuckDB 2.0.0 and .NET 11.0.0. Both Linux x64 wheels were installed from locked Release builds. A used `cb1c1e9` with identical runtime sources to `8b12b34`. B used the C# selector from `b8339e9`. Neither timed build contained the diagnostic trace.

| Build | Wheel SHA-256 |
| --- | --- |
| A | `155c670e2f97ec385bda7bd311d689b5dfbf98a8aad786a8766d9d06a7d742f7` |
| B | `ffd912c2e0b41341aa3914aee00b742d344f0493a82fa26c585631144070020b` |

We pinned each process to CPU 25. This shared host failed the initial quiet-core screen with 12.9% peak activity across CPUs 25 and 57. Sibling activity averaged under 10% during each individual process. The [order comparison](tpch-evidence.md#compare-both-execution-orders) verified identical inputs and typed outputs in 16 fresh processes. We ran ABBA, BAAB and then both sequences again using A in every position. Each side of each group pools two cold and four warm actions. First pull and Python conversion are warm medians. Pair changes compare the two adjacent pairs separately.

| Query | Group | Cold ms A / B | Warm ms A / B | Warm change | Warm pair changes | First pull ms A / B | Python ms A / B | Peak sibling load |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | ABBA | 2,761.2 / 1,519.5 | 3,544.0 / 1,500.8 | -57.7% | -66.8% / -26.3% | 3,543.20 / 1,500.13 | 0.36 / 0.37 | 5.4% |
| Q9 | BAAB | 2,676.7 / 1,484.1 | 3,625.2 / 1,494.3 | -58.8% | -65.8% / -42.4% | 3,624.39 / 1,493.49 | 0.46 / 0.34 | 3.8% |
| Q9 | Control ABBA | 2,715.0 / 2,654.3 | 3,850.1 / 3,624.3 | -5.9% | +0.8% / -15.9% | 3,849.37 / 3,623.69 | 0.34 / 0.37 | 6.1% |
| Q9 | Control BAAB | 2,679.8 / 2,700.5 | 4,083.6 / 4,018.7 | -1.6% | -6.2% / +2.6% | 4,082.83 / 4,018.01 | 0.34 / 0.36 | 8.4% |
| Q10 | ABBA | 1,559.6 / 1,707.3 | 1,439.8 / 1,701.4 | +18.2% | +9.7% / +52.4% | 1,439.17 / 1,700.77 | 0.16 / 0.16 | 5.4% |
| Q10 | BAAB | 1,614.7 / 1,759.9 | 1,650.4 / 1,798.8 | +9.0% | -4.5% / +46.4% | 1,649.73 / 1,798.21 | 0.16 / 0.16 | 3.8% |
| Q10 | Control ABBA | 1,603.3 / 1,697.0 | 1,529.8 / 1,695.4 | +10.8% | +43.7% / -12.5% | 1,529.15 / 1,694.68 | 0.18 / 0.16 | 6.1% |
| Q10 | Control BAAB | 1,585.7 / 1,648.9 | 1,523.5 / 1,611.6 | +5.8% | +11.6% / +5.0% | 1,522.81 / 1,611.05 | 0.18 / 0.15 | 8.4% |

Each row below summarizes four separate profiles. Values are medians except the process tree columns, which give the largest sampled RSS. Tracked memory and worker peak refer to the high-water marks reported by the engine. Allocation covers managed bytes in the worker during profiling. The tree includes the Python driver and its children. Sizes are in MiB.

| Query | Wheel | Indexed rows | Runs | Written | Peak disk | Tracked | Allocated | Worker peak | Query tree | Full tree | Gen 2 | GC pause ms | Join self ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | A | 0 | 32 | 50.48 | 36.26 | 13.57 | 448.31 | 152.82 | 456.77 | 840.99 | 73.50 | 437.31 | 3,184.99 |
| Q9 | B | 1,150,000 | 64 | 51.05 | 35.71 | 6.46 | 196.68 | 142.77 | 441.37 | 838.96 | 77.00 | 83.44 | 2,163.07 |
| Q10 | A | 0 | 18 | 23.73 | 15.24 | 29.63 | 333.15 | 212.96 | 499.55 | 840.99 | 45.00 | 209.34 | 845.36 |
| Q10 | B | 0 | 18 | 23.73 | 15.24 | 29.63 | 333.17 | 215.91 | 506.80 | 838.96 | 46.50 | 208.05 | 1,026.60 |

All four Q9 pairs improved. Both warm improvements exceeded the 5.9% maximum movement between pooled control medians. Every candidate profile used sixteen partitions for each of the orders and partsupp builds. Indexing 1,150,000 rows saved 251.63 MiB of managed allocation per profile (56.1%) at the cost of 32 extra spill runs and 0.57 MiB more written. Peak tracked state fell by 7.11 MiB. This result applies to this input and memory limit on one worker.

The largest tree sample in all 16 processes occurred during data generation. Sampling targeted 100 ms with a maximum gap of 485 ms. Short peaks may be missing. Minimum sampled available RAM was 81.35 GiB and free disk was 239.83 GiB. Tracked memory and spill returned to zero after every profile.

#### Checking Q10 separately

Q10 used eight customer partitions throughout. Its warm time increased 18.2% and 9.0% in the mixed runs, compared with 10.8% and 5.8% in the controls. Median peak worker memory rose by 2.95 MiB. The unchanged layout and nearly identical allocation do not explain the slowdown.

We repeated ABBA and BAAB with `--queries 10 --warm-repeats 5` and the same limits, CPU and builds. All eight processes matched. We also checked the four input hashes, SQL, columns and 20 result rows against the mixed run. Each side now has ten warm observations. Session time sums the cold and five warm actions for each process before taking the median.

| Order | Cold ms A / B | Warm ms A / B | Warm change | Warm pair changes | Session seconds A / B | Session change | Peak sibling load |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ABBA | 1,544 / 1,603 | 2,051 / 1,942 | -5.3% | -2.6% / -8.0% | 11.85 / 12.41 | +4.8% | 3.5% |
| BAAB | 1,567 / 1,706 | 2,218 / 1,873 | -15.6% | -5.1% / -26.8% | 12.35 / 11.44 | -7.4% | 13.1% |

All four isolated warm pairs moved in the opposite direction from the mixed group medians. Cold starts still took 3.8% and 8.8% longer. BAAB exceeded the 10% sibling activity target. Both the query list and repeat count changed, so these measurements cannot isolate a cause. Repeat Q10 with the original two repeats and measure worker startup and first execution separately on a quiet host. Keep the selector limited to the measured build shapes.

#### Boundary checks

The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) exercise the lower and upper memory boundaries, cancellation, early disposal and quota failures. The [installed-wheel tests](../../tests/joins/test_adaptive_join_partitions.py) cover duplicate matches, null keys and payloads, skew before and after the sample, and two-key routing where only the second component varies. A disposable Iceberg table without an exact build estimate kept eight partitions. A join pinned before an append excluded the new match and a fresh join included it.

Two checks kept the million-row limit and verified both queries against A. At SF 0.5 with 128 MiB the candidate retained eight partitions per Q9 build and indexed 1,150,000 rows. At SF 0.25 with 64 MiB it retained eight partitions per build and indexed 575,000 rows. Both cases kept 32 Q9 spill runs. In the smaller single pair, Q9 warm time went from 587 to 594 ms and Q10 from 594 to 599 ms. Q10 worker peak went from 176.91 to 201.68 MiB. Repeat that memory check across fresh processes.

At SF 0.1 we ran [all 22 queries](tpch.md) with one cold and one warm action, default limits, and again with `--no-spill`. Both comparisons matched all 5,684 rows, spill partition counts, indexed row counts and run counts. No query spilled at that scale. These are correctness checks. A suite-wide performance comparison needs paired runs in both orders.

### Q10 before and after schema arrival

**The earlier cold slowdown did not recur at the original two repeats.** The two warm comparisons moved less than their unchanged controls. A stronger pattern appeared within sessions. The second warm action took longer than the first in all 16 processes, including the eight controls.

We reran the [same installed wheels](#matched-wheels) on December 15 at SF 0.5 with benchmark driver `fb325d0`. Use the [larger sweep](#reproduce-the-larger-sweep) with `mb=64`, `--queries 10`, `--warm-repeats 2` and the additional [`--schema-timings` measurement](tpch.md#separating-startup-scanning-and-materialization). Keep one execution worker, one reader, one DuckDB thread, a million state rows and 1 GiB of spill. CPU 25 and its sibling peaked at 4.6% during the last four five-second checks before measurement. This was a shared host.

We ran [four groups](tpch-evidence.md#compare-both-execution-orders) in the order below. Each cell shows A / B. Both control groups used wheel A in every position. Each side has two cold and four warm observations. Pair changes use adjacent processes. The comparator matched all four input hashes, SQL, columns and the 20 result rows. We also checked them against the earlier mixed run.

The worker flushes the schema before pulling output. Schema time includes request and planning work and, on a cold action, worker launch. We subtract schema time from first pull within each action. Phase medians need not sum to the total median. The fresh parse probe uses a different worker. Session time sums the three timed actions before taking the median.

| Order | Cold ms | Cold change | Pair changes | Schema ms | Schema to first batch ms | Fresh parse ms | Peak sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control ABBA | 1,596.00 / 1,651.56 | +3.5% | +5.9% / +1.2% | 111.10 / 128.73 | 1,483.96 / 1,521.80 | 51.11 / 48.65 | 7.0% |
| ABBA | 1,768.52 / 1,701.29 | -3.8% | -13.4% / +6.9% | 135.13 / 118.07 | 1,632.32 / 1,582.22 | 51.43 / 52.04 | 3.1% |
| BAAB | 1,619.81 / 1,602.84 | -1.0% | -0.2% / -1.9% | 127.28 / 124.20 | 1,491.59 / 1,477.67 | 51.67 / 50.06 | 9.8% |
| Control BAAB | 1,604.17 / 1,628.58 | +1.5% | +10.6% / -6.8% | 110.73 / 121.67 | 1,492.53 / 1,505.97 | 53.04 / 50.69 | 9.0% |

| Order | Warm ms | Warm change | Pair changes | Schema ms | Schema to first batch ms | Conversion ms | Session s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control ABBA | 1,709.57 / 1,914.48 | +12.0% | +8.0% / +1.6% | 4.14 / 4.30 | 1,704.26 / 1,909.79 | 0.19 / 0.16 | 5.28 / 5.50 |
| ABBA | 2,128.71 / 2,246.53 | +5.5% | -4.6% / +14.4% | 4.27 / 4.43 | 2,123.84 / 2,241.09 | 0.17 / 0.20 | 6.07 / 6.22 |
| BAAB | 1,644.24 / 1,649.92 | +0.3% | +6.6% / -2.7% | 4.23 / 4.20 | 1,639.67 / 1,645.06 | 0.16 / 0.17 | 5.22 / 5.29 |
| Control BAAB | 1,529.56 / 1,778.50 | +16.3% | +39.5% / -25.6% | 4.06 / 4.08 | 1,524.76 / 1,773.79 | 0.16 / 0.16 | 5.35 / 5.37 |

The wait from schema arrival to the first batch accounted for a median 93.0% of cold Arrow time and 99.7% of warm Arrow time. Across all 16 processes the first warm median was 1,510 ms and the second was 2,498 ms. Both wheels showed this pattern. The independent parse probe does not measure the cause. Leave worker startup and runtime settings unchanged.

The following values use four untimed profiles per wheel from the two comparison groups. Memory columns are MiB. Worker allocation measures managed bytes during the profile. Worker peak is the median lifetime maximum. Query and full tree peaks are the largest RSS samples in their respective windows. All 16 full peaks occurred during generation. The sampling target was 100 ms and the largest gap was 593 ms. Minimum available RAM and disk were 79.53 and 238.77 GiB.

| Wheel | Allocated | Worker peak | Query tree | Full tree | Tracked | Written | Peak disk | Gen 2 | GC pause ms | Aggregate self ms | Join chain self ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 333.16 | 219.40 | 519.32 | 841.86 | 29.63 | 23.73 | 15.24 | 46.0 | 232.89 | 1,132.12 | 1,168.30 |
| B | 333.16 | 218.57 | 514.95 | 842.58 | 29.63 | 23.73 | 15.24 | 46.5 | 220.73 | 1,202.88 | 1,057.21 |

Both wheels kept eight customer partitions and wrote 18 runs. On the driving thread, the aggregate and join chain accounted for 155.99 and 134.57 MiB of exclusive allocation, respectively. Every profile kept 4,096 groups in memory, updated those groups with 12,727 rows and sent another 44,767 rows to ordered aggregation. Profile executions followed all timed actions, so their operator costs cannot explain which action slowed down.

#### Bypassing resident groups

We kept the candidate wheel and the previous command. Within this check A means the default and B adds `--ordered-aggregation` to bypass the [resident group table](../../docs/adaptive-aggregation.md#serial-bounds-and-shared-semantics). The eight processes matched the previous candidate on inputs and typed outputs, with only `--allow-control ordered_aggregation` for B. Each row pools two cold and four warm actions. First pull and conversion are warm medians. Query tree is the largest sampled RSS during Q10.

| Order | Mode | Cold ms | Warm ms | First pull ms | Python ms | Tracked MiB | Worker allocation MiB | Worker peak MiB | Query tree MiB | GC pause ms | Peak sibling |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ABBA | Default | 1,786.92 | 2,235.19 | 2,234.63 | 0.16 | 29.63 | 333.15 | 230.45 | 517.20 | 201.08 | 11.7% |
| ABBA | Ordered | 1,602.52 | 1,835.42 | 1,834.89 | 0.15 | 27.60 | 334.18 | 237.44 | 526.38 | 230.98 | 1.9% |
| BAAB | Default | 1,607.04 | 1,635.49 | 1,634.92 | 0.15 | 29.63 | 333.17 | 228.79 | 503.14 | 197.65 | 2.8% |
| BAAB | Ordered | 1,648.74 | 1,602.87 | 1,602.11 | 0.16 | 27.60 | 334.19 | 218.65 | 505.08 | 210.50 | 3.6% |

Bypassing resident groups saved 2.03 MiB of tracked state but added about 1 MiB of worker allocation per profile. Writes rose from 23.73 to 26.15 MiB. Both modes used 18 runs and at most 15.24 MiB of live spill. The warm median fell 17.9% in ABBA (pairs −21.9% and −1.9%) and 2.0% in BAAB (pairs +39.8% and −26.4%). One ABBA process exceeded the 10% sibling activity target. The BAAB change was much smaller than the variation between unchanged wheels above.

Keep the default. Next, measure sorting and replay of the seven grouping columns during each warm action. Compare the measurement overhead on the unchanged build before attributing the second-action slowdown to an operator.

## Where the budget goes

In a separate diagnostic build we recorded the Arrow prefix reservation including owner and list overhead, then the index reservation for the corresponding full build or largest partition. A prefix ending before the input finishes will be replayed into staging. Its reservation and the later partition index need not coexist. For the customer table the ordinary scalar partition figure includes copied rows. These are budget charges, independent of measured process RSS.

| Input | MiB | Prefix rows | Prefix MiB | Final build | Partitions | Index or state MiB |
| --- | --- | --- | --- | --- | --- | --- |
| orders | 256 | 375,000 | 4.35 | Resident payload | — | 45.78 |
| orders | 192 | 286,720 | 3.32 | Indexed replay | 8 | 5.72 |
| orders | 128 | 188,416 | 2.18 | Indexed replay | 8 | 5.72 |
| orders | 64 | 90,112 | 1.04 | Indexed replay | 8 | 5.72 |
| orders | 64, row cap | 32,768 | 0.38 | Indexed replay | 16 | 2.86 |
| partsupp | 256 | 200,000 | 6.14 | Resident payload | — | 24.42 |
| partsupp | 192 | 200,000 | 6.14 | Resident payload | — | 24.42 |
| partsupp | 128 | 163,840 | 5.03 | Indexed replay | 8 | 3.09 |
| partsupp | 64 | 81,920 | 2.52 | Indexed replay | 8 | 3.09 |
| partsupp | 64, row cap | 32,768 | 1.01 | Indexed replay | 8 | 3.08 |
| customer | 256 | 37,500 | 6.27 | Resident hash | — | 10.30 |
| customer | 192 | 37,500 | 6.27 | Resident hash | — | 10.30 |
| customer | 128 | 37,500 | 6.27 | Resident hash | — | 10.30 |
| customer | 64 | 24,576 | 4.11 | Scalar replay | 8 | 3.77 |
| customer | 64, row cap | 24,576 | 4.11 | Scalar replay | 8 | 3.77 |

The [buffered build](../../src/QEngine/Operators/Joins/BufferedJoin.cs) checks the index and retained Arrow owners against one fifth of the memory available to that build. At 256 MiB the orders index cost 48,002,048 bytes and its prefix another 4,557,408. At 192 MiB those two reservations alone exceed one fifth of the entire query limit. With a 32,768-row cap, changing from eight to sixteen [orders partitions](adaptive-join-partitions.md) let each partition fit ordinary replay while cutting the largest order index from 5.72 MiB to 2.86 MiB.

## Q9 probe accounting

At SF 0.1 the diagnostic build spent 24.4 ms building the two large hash indexes and allocated about 29 MB on the driving thread for that work. Key lookup took 10.8 ms. Calculating the estimated probe row size at 160,800 output positions took 56.5 ms. Empty timing scopes alone took 7.8 ms across the same number of calls. At SF 0.25 the row-size calculation took 141.6 ms over 398,160 positions, with 20.0 ms in the separate empty-scope control. Timing individual rows distorts this workload. These durations cannot be subtracted from uninstrumented execution time to predict savings.

We tested two local variations using [the existing fixed-row check](../../src/QEngine/Arrow/RetainedSize.cs) and continuing to reserve each emitted match. The first calculated the charge once per eligible hash input batch. At SF 0.25 it covered three of the five joins. The second calculated it on the first match of an empty output selection in [the shared writer](../../src/QEngine/Operators/Joins/JoinProbe.cs), covering both hash and indexed replay.

The acceptance rule required each warm reduction to exceed its matched same-wheel movement in both execution orders, at both scales, on two physical cores. We held both variants out of the engine.

| Variant | SF | Warm reductions | Exceeded control | Largest same-wheel movement |
| --- | --- | --- | --- | --- |
| Hash input | 0.1 | 2.05–8.27% | 2 of 4 | 2.82% |
| Hash input | 0.25 | 2.14–8.25% | 3 of 4 | 2.64% |
| Output selection | 0.1 | 3.50–10.19% | 3 of 4 | 5.00% |
| Output selection | 0.25 | 7.20–10.86% | 4 of 4 | 1.62% |

The second variant reduced warm time in all eight comparisons. Its smallest improvement at SF 0.1 was 3.50% against 3.86% movement on the same wheel, with one invocation pair 0.95% slower. Sixty generated checks matched the baseline on output and accounting. The timing evidence still missed the predeclared criterion.

### Mixed probe rows on December 14, 2026

**The prototype skipped about 92% of top-level size calculations on Q9.** We tested whether the [join output buffer](../../src/QEngine/Operators/Joins/JoinProbe.cs) could reuse the constant part of a row's charge when other columns still varied. For each new selection it computed the fixed portion once, then used a 64-bit mask to visit the remaining columns on every match. Each plan held two 64-bit integers and no Arrow references. Columns with nulls, nested values and variable-width arrays kept their per-row charges. Batches wider than 64 columns used the general calculation. The reservation still happened on every match.

The baseline used `67c46c0`. We built two isolated variants from the same engine source, one for timing and a separate build that recalculated the [general row charge](../../src/QEngine/Arrow/RetainedSize.cs) at every output position and failed on any byte difference. The latter also counted calls to `RetainedSize.Value` made directly by the row calculation. Counts exclude recursion inside a nested value, build-side payloads and the diagnostic comparison itself. Candidate counts include the one-time charge calculation for each fixed column.

| Linux 0.88.0 wheel | SHA-256 |
| --- | --- |
| Baseline | `6cb217bf09fffd17268ae1447bd1c1e435aa468305c560163bcbcb3a635128f0` |
| Candidate | `d60fc14acb0b1bcfafcda7deadad02da3be1a3453104cc07952b3189401d8de8` |
| Diagnostic | `35eb3c3cec3cd30285c9d197a2713fe7c0f652854eef3c1cadb0b2f7336d5371` |

Use the [single-worker Q9 procedure](q9-runtime.md#reproduce) with one cold action, one warm action and one separate profile. Use 64 MiB and 32,768 state rows for Q9 and Q13 and the default limits for Q5 and Q1. Each row below sums the diagnostic counts across those three executions on the same generated input. Mixed rows have both fixed and varying columns.

| Query | Scale | Probe output positions | Mixed rows | General calls | Candidate calls | Reduction |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 0.1 | 482,400 | 289,440 | 3,666,240 | 296,928 | 91.90% |
| Q9 | 0.25 | 1,194,480 | 716,688 | 9,078,048 | 739,320 | 91.86% |
| Q13 | 0.1 | 459,954 | 0 | 459,954 | 48 | 99.99% |
| Q5 | 0.1 | 229,971 | 59,439 | 1,328,172 | 65,877 | 95.04% |

All 2,366,805 charges matched. Q1 at SF 0.1 verified the path with no join output. The baseline, candidate and diagnostic wheels agreed on typed results, query controls and spill run counts for all five workloads. The isolated Release build passed 291 tests including wide and sliced inputs, nulls, decimals, nested structures, cancellation and spill. Peak memory and spill bytes varied across Q9 processes, including runs of the unchanged wheel. The comparison within each diagnostic worker checks the same row on both paths.

We also compared all 22 queries at SF 0.1 with the default limits, a single worker and one warm repeat. All three wheels returned the same 5,684 rows across the suite, peaked at 72,205,917 tracked bytes and wrote no spill files. The diagnostic wheel verified another 1,904,982 charges across 20 workers that used the probe buffer. This pass checked correctness only.

For timing, restore the [30 warm actions](q9-runtime.md#reproduce) at SF 0.1 on one logical CPU. Keep the runtime defaults and omit diagnostic hooks. Run the unchanged wheel on both sides of the first and last sequences. In the middle two, A is the baseline and B is the candidate. The warm median pools 60 actions per side. The [session total](tpch.md#timing-and-evidence) is the median of two sums per side, each including one cold and 30 warm actions.

| Builds | Order | Warm A / B ms | Change ms | Ratio | Session A / B s | Paired warm changes | Peak sibling activity |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | ABBA | 290.21 / 347.38 | +57.17 | 1.197 | 11.22 / 12.32 | -6.85%, +30.06% | 40.05% |
| Candidate | ABBA | 421.53 / 380.91 | -40.62 | 0.904 | 13.59 / 12.87 | -17.32%, +24.41% | 73.35% |
| Candidate | BAAB | 380.01 / 302.08 | -77.94 | 0.795 | 13.85 / 9.77 | -22.53%, -23.80% | 51.38% |
| Control | BAAB | 280.37 / 314.07 | +33.70 | 1.120 | 11.20 / 12.66 | -11.46%, +14.78% | 6.14% |

All 16 Q9 timing invocations passed result verification. ABBA reduced warm time by 9.64%, below the control movement of 19.70%, and one pair regressed by 24.41%. BAAB reduced warm time by 20.51% against 12.02% control movement. Neither candidate order passed the [sibling activity screen](q9-runtime.md#uninstrumented-session-comparisons). Across all 16 runs the separate Q9 profiles reported 3.54–3.62 MiB peak tracked state, about 10.12 MiB written in 32 spill runs and 38.27–38.51 MiB worker allocations. Peak live spill was 6.92–7.32 MiB. The supervisor sampled process-tree RSS peaks of 463.54–562.11 MiB including the driver and reference engine.

Keep the original calculation. This experiment establishes fewer calls and equal charges on the tested inputs. Reconsider the prototype only if warm and session gains exceed control movement in both orders on quiet cores at both scales. Check the remaining queries for regressions before adoption.

## Reproduce the budget sweep

Use the [installed-wheel procedure and resource limits](resident-dimension-joins.md#reproduce) with the wheel labeled B there. Its SHA-256 is `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd`. Set `--scale-factor 0.25 --queries 9,10 --runs 3 --phase-timings`. Keep the processor count, execution parallelism, Parquet parallelism and DuckDB threads at one. Multiply each MiB limit by 1,048,576 for `--max-memory-bytes` and set `--max-state-rows` to the cap above. Use the same pinned physical core for both passes and check the generated input hashes and DuckDB results.

For the diagnostic breakdown, sample the prefix account after the build reader stops and before replay. Capture the existing [payload estimate](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) on successful admission, and the reservation just after each partition index is built in the [replay loop](../../src/QEngine/Operators/Joins/JoinSpill.cs). Keep these measurements separate from timed runs. The two discarded probe experiments used default limits, with five sessions per invocation at SF 0.1 and four at SF 0.25. Their estimates and timing probes are absent from release builds.
