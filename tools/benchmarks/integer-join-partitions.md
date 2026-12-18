# Integer keys in spilled joins

**Q9 fell from 357.95 to 324.48 ms warm and Q21 from 326.44 to 299.51 ms.** Both improved in each run order on generated scale factor 0.1 inputs with one worker, 64 MiB of tracked state and a 32,768-row state cap. DuckDB remained faster on both queries. The [0.99 study](bounded-sort-comparisons.md#next-target) identified Q9 as the longest bounded query.

## Choosing the change

On Q9, [85.5% of the 230,000 build rows](decimal-pair-spill.md#next-target) had no matching probe. We tried two ways to avoid indexing these rows. Each prototype used the same baseline and had its own paired installed-wheel trial. Neither is in the candidate.

| Experiment | Q9 warm ms | Change | Pair 1 | Pair 2 | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| Read the spilled probes first and seed the dictionary with their keys | 357.32 → 379.01 | +6.1% | +4.8% | +6.5% | Rejected. Avoided 196,681 index entries, but required a second pass over probe pages. |
| Populate a 128 KiB bitmap while staging the probes | 353.14 → 349.85 | -0.9% | -0.8% | -0.9% | Rejected. Skipped 196,302 entries. Peak tracked state grew from 10.64 to 10.77 MiB. The fully matched pair case slowed by 5.4%. |

The candidate keeps every index entry. Before writing each partition, the old path boxed a value for a single integer key and allocated two boxes and an array for a pair of present values. The [C# reader](../../src/QEngine/Operators/Joins/JoinPartitionKeys.cs) now obtains hashes, null flags and replay estimates directly from Arrow. The partitioner and runtime filter share a hash. It also computes the row estimate once per batch for non-null fixed-width payloads and records profile counts once per batch. The measurements cover these changes together.

A negative Int32 and its widened Int64 can have different hashes. The new reader preserves both widths and uses the same composite hash as the scalar buffer, including when a spill begins in the middle of a batch. Equality, null preservation, duplicate replay order and memory admission use the existing rules. See [integer spill keys](../../docs/join-planning.md#integer-spill-keys) for fallback and counter definitions.

## Focused queries

A is 0.99 and B is the new wheel. On CPU 25 the order was A1, B1, B2, A2 with four cold and warm pairs per invocation. Values are medians in milliseconds over eight samples per wheel. Each pair column compares the warm medians within that order. Warm queries reuse the worker. Cold queries start a new one. The timers include consuming the result and converting it to Python rows. Input generation, setup, verification and profiling are separate. Maximum sibling CPU activity was 3.3%.

| Q | Warm A → B | Change | Pair 1 | Pair 2 | First warm pull A → B | Cold A → B | DuckDB warm alongside A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 9 | 357.95 → 324.48 | -9.4% | -7.1% | -10.3% | 357.30 → 323.82 | 533.44 → 488.58 | 46.59 → 46.85 |
| 21 | 326.44 → 299.51 | -8.3% | -8.4% | -9.2% | 326.02 → 299.11 | 497.41 → 459.30 | 51.12 → 50.36 |

DuckDB used one thread. QEngine's row and state limits cover selected operators and differ from DuckDB's memory controls. These are local comparisons on generated data.

### Where work changed

Each cell below uses the median of two separate profile actions per wheel. Join time sums exclusive time in the join chain. Worker allocation counts managed bytes over the whole action. The working set includes the rest of the host process.

| Q | Integer rows staged on B | Rows indexed on both | Join ms A → B | Worker MB allocated A → B | Tracked peak MiB A → B | Worker peak MiB A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 9 | 228,784 | 230,000 | 283.21 → 234.87 | 78.05 → 68.12 | 10.64 → 10.64 | 148.77 → 139.36 |
| 21 | 220,144 | 0 | 168.28 → 143.12 | 106.45 → 100.77 | 6.78 → 6.78 | 132.14 → 135.54 |

Q9 still tested 64,320 probes and wrote 32 runs totaling about 10.61 MB. Q21 rejected 16,923 of 34,637 filtered rows and replayed 17,714 probes. Its 52 runs totaled 10.57 MB. Both used the new reader for every Arrow partition row. Q21 did so without using the payload index, and its worker peak rose by 3.40 MiB despite lower allocation. The candidate adds no extra probe pass. The profile records spill writes and replay row visits. It does not measure physical disk bytes reread.

## From sparse to dense probes

The [generated join benchmark](join_partition_keys.py) builds 150,000 single keys or 80,000 mixed-width pairs. Each case name gives the probe count and the number of distinct probes. All probes match. One in 17 build payloads is null. The driver compares the count and two exact sums with DuckDB and checks the output schema after every action. It requires a spill, a complete build index and clean resource accounts.

After one untimed action each invocation measures five calls to `toArrow()`. The table uses ten warm samples and two profiles per wheel. CPU 18 used A1, B1, B2, A2 order. Maximum sibling activity was 11.9%.

| Case | Warm ms A → B | Change | Pair 1 | Pair 2 | Worker MB allocated A → B | Tracked peak MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| single-32000-29000 | 91.04 → 75.84 | -16.7% | -14.4% | -18.0% | 23.10 → 19.52 | 7.52 → 7.52 |
| pairs-32000-4300 | 103.48 → 81.88 | -20.9% | -22.5% | -18.1% | 25.47 → 19.14 | 10.27 → 10.27 |
| pairs-32000-32000 | 106.64 → 83.56 | -21.6% | -24.9% | -21.2% | 25.51 → 19.14 | 10.27 → 10.27 |
| pairs-80000-80000 | 141.18 → 102.05 | -27.7% | -30.2% | -24.5% | 32.49 → 22.46 | 10.27 → 10.27 |
| single-6000-6000 | 80.44 → 68.33 | -15.1% | -11.6% | -19.5% | 21.16 → 18.20 | 7.52 → 7.52 |

An earlier run of these five shapes on CPU 23 used the reverse order with a local driver. Warm time decreased by 17.3% to 26.2% across the cases. Both orders improved in every case. The repeat above uses the published script. We checked input hashes and exact answers across both runs.

## All 22 queries

One bounded worker on CPU 17 used the same limits as the focused queries. The parallel mode used four workers on CPUs 17, 25, 16 and 27 with spill disabled, 256 MiB and a 1,000,000-row state cap. Each invocation made two cold and warm measurements per query in A1, B1, B2, A2 order. The totals sum per-query medians in milliseconds. Each median pools four samples per wheel. The last column lists every query with a higher warm median in both pairs.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 3,059.64 → 2,896.64 | -5.3% | 6,658.84 → 6,490.82 | -2.5% | 1, 15, 18 |
| parallel | 1,444.56 → 1,379.62 | -4.5% | 5,098.43 → 5,075.24 | -0.5% | 13 |

Only Q4, Q9, Q13, Q20, Q21 and Q22 reached integer partition staging in the bounded matrix. All six sped up in both orders. Q4 saved 45.76 ms and Q9 saved 45.73 ms. The four-worker matrix never spilled, so its changes cannot be attributed to the new reader.

### Repeating the slowdowns

The bounded matrix showed increases in both orders on Q1, Q15 and Q18. The parallel matrix showed one on Q13. We repeated those queries with controls in reverse order (B1, A1, A2, B2). One worker ran four pairs of cold and warm actions per invocation. Four workers ran five. The 64 MiB mode has the original 32,768-row cap. The 256 MiB mode allows spill with a 1,000,000-row cap. That first parallel repeat used the default setting, so we repeated it with spill explicitly disabled to match the parallel matrix. The last column measures the busiest logical sibling across all four invocations.

| Mode | CPUs | Q | Warm ms A → B | Change | Pair 1 | Pair 2 | Cold ms A → B | Sibling |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 MiB | 27 | 1 | 258.75 → 277.79 | +7.4% | +6.9% | +7.3% | 416.39 → 436.82 | 1.8% |
| 64 MiB | 27 | 4 | 161.97 → 114.80 | -29.1% | -29.5% | -28.8% | 317.81 → 275.23 | 1.8% |
| 64 MiB | 27 | 9 | 354.20 → 316.57 | -10.6% | -10.2% | -11.5% | 523.53 → 482.86 | 1.8% |
| 64 MiB | 27 | 15 | 49.72 → 50.27 | +1.1% | +2.1% | -1.3% | 211.93 → 211.86 | 1.8% |
| 64 MiB | 27 | 18 | 198.19 → 199.23 | +0.5% | +0.7% | +0.5% | 366.65 → 369.48 | 1.8% |
| 256 MiB | 17,19,25,7 | 13 | 278.66 → 277.14 | -0.5% | +5.6% | -4.9% | 373.74 → 379.85 | 8.5% |
| 256 MiB | 17,19,25,7 | 15 | 48.23 → 45.37 | -5.9% | -7.0% | -1.9% | 220.94 → 217.90 | 8.5% |
| 256 MiB | 17,19,25,7 | 20 | 194.31 → 196.48 | +1.1% | +0.4% | +4.8% | 364.92 → 373.19 | 8.5% |
| No spill | 17,19,25,7 | 13 | 70.56 → 67.58 | -4.2% | -1.7% | -7.0% | 198.52 → 191.10 | 9.4% |
| No spill | 17,19,25,7 | 15 | 42.56 → 44.64 | +4.9% | +23.8% | -15.0% | 218.95 → 211.33 | 9.4% |
| No spill | 17,19,25,7 | 20 | 81.68 → 74.15 | -9.2% | +1.4% | -16.2% | 270.92 → 256.95 | 9.4% |
| No spill | 27 | 1 | 99.38 → 102.15 | +2.8% | +5.7% | -0.1% | 246.01 → 250.50 | 11.8% |

**Q1 regressed in bounded mode.** The increase repeated on CPU 27 with low sibling activity. Neither wheel spilled or staged any join keys for this query. Each profile on CPU 27 processed 591,856 rows in four resident groups, with a peak of 23,088 tracked bytes and about 63.64 MB of managed allocation. Exclusive time in aggregate argument projection went from 53.08 to 65.23 ms across the two profiles per wheel. The profiles are separate actions and do not establish the cause. This regression remains open. Q18 rose by another 0.5% on the repeat. Q15 split by order on one core.

With spill disabled, Q1 rose 2.8% overall. The two orders disagreed and sibling activity reached 11.8%. That configuration uses the [dense selection reducer](q1-filtered-groups.md).

The four-worker Q13 increase disappeared on the repeat with spill disabled. Q15 was 4.9% slower overall with orders that disagreed by a wide margin. Its earlier parallel variability remains unresolved. Q20 rose 1.1% with the defaults. With spill disabled its orders disagreed.

**Enabling spill can cost time even when no data reaches disk.** Neither four-worker repeat wrote a spill run on Q13 or Q20. In the candidate, allowing spill at the same memory and row limits raised Q13 from 67.58 to 277.14 ms and Q20 from 74.15 to 196.48 ms. In separate profiles Q13's join went from 29.00 to 216.43 ms of exclusive time and from 12.08 to 39.41 MB allocated on the driving thread. Q20's join chain went from 11.16 to 118.16 ms and 7.73 to 27.51 MB. Each mode compared both wheels in both orders. We ran the modes sequentially, so this difference identifies an investigation target. Changing spill settings also changes which operators are available.

For costs, sum per-query median worker allocation, GC pause and spill writes. The three peaks are maxima across all 22 queries and both profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 672.5 → 640.6 | 306.9 → 298.5 | 19.0 → 19.0 | 35.5 → 35.5 | 7.4 → 7.2 | 181.9 → 178.2 |
| parallel | 345.2 → 345.4 | 199.5 → 189.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 233.2 → 226.1 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256.53 → 274.14 | +17.62 | 1.069 | +9.1% | +7.5% | 256.02 → 273.64 | 412.03 → 436.43 | +24.40 | 1.059 |
| 2 | 67.04 → 64.65 | -2.38 | 0.964 | -3.5% | -2.4% | 66.46 → 64.07 | 232.18 → 235.02 | +2.83 | 1.012 |
| 3 | 93.65 → 92.01 | -1.63 | 0.983 | -3.7% | +3.6% | 93.19 → 91.53 | 262.97 → 262.94 | -0.03 | 1.000 |
| 4 | 160.18 → 114.42 | -45.76 | 0.714 | -28.7% | -28.5% | 159.82 → 114.01 | 318.75 → 273.93 | -44.82 | 0.859 |
| 5 | 104.86 → 103.64 | -1.22 | 0.988 | -0.4% | -2.5% | 104.46 → 103.24 | 274.36 → 273.13 | -1.23 | 0.996 |
| 6 | 35.17 → 34.53 | -0.65 | 0.982 | -0.9% | -2.7% | 34.81 → 34.17 | 177.19 → 176.34 | -0.85 | 0.995 |
| 7 | 85.53 → 83.60 | -1.93 | 0.977 | -2.9% | -1.0% | 85.11 → 83.18 | 261.70 → 266.05 | +4.35 | 1.017 |
| 8 | 92.82 → 89.80 | -3.03 | 0.967 | -1.0% | -4.5% | 92.41 → 89.39 | 266.36 → 271.54 | +5.18 | 1.019 |
| 9 | 354.46 → 308.73 | -45.73 | 0.871 | -12.8% | -11.7% | 353.79 → 308.11 | 530.30 → 481.00 | -49.31 | 0.907 |
| 10 | 214.86 → 209.19 | -5.67 | 0.974 | -2.2% | -2.2% | 214.34 → 208.68 | 387.44 → 383.86 | -3.58 | 0.991 |
| 11 | 40.55 → 40.49 | -0.06 | 0.999 | -0.8% | +1.0% | 37.43 → 37.38 | 202.33 → 197.53 | -4.80 | 0.976 |
| 12 | 60.35 → 59.19 | -1.16 | 0.981 | -1.5% | -0.8% | 60.01 → 58.87 | 211.46 → 211.24 | -0.22 | 0.999 |
| 13 | 231.73 → 205.08 | -26.65 | 0.885 | -11.5% | -15.6% | 231.30 → 204.67 | 365.84 → 335.63 | -30.21 | 0.917 |
| 14 | 79.39 → 79.45 | +0.06 | 1.001 | +0.0% | -0.9% | 79.00 → 79.04 | 231.34 → 230.24 | -1.10 | 0.995 |
| 15 | 49.76 → 50.39 | +0.63 | 1.013 | +2.2% | +1.1% | 49.34 → 49.98 | 213.28 → 211.09 | -2.19 | 0.990 |
| 16 | 72.33 → 71.60 | -0.73 | 0.990 | +9.0% | -1.3% | 70.39 → 69.79 | 225.98 → 217.55 | -8.42 | 0.963 |
| 17 | 155.38 → 157.97 | +2.59 | 1.017 | -5.4% | +2.1% | 154.98 → 157.56 | 316.37 → 319.31 | +2.94 | 1.009 |
| 18 | 196.60 → 200.77 | +4.17 | 1.021 | +1.2% | +3.0% | 196.11 → 200.31 | 370.22 → 372.33 | +2.11 | 1.006 |
| 19 | 82.63 → 82.31 | -0.32 | 0.996 | -0.6% | -0.5% | 82.24 → 81.93 | 242.33 → 240.23 | -2.10 | 0.991 |
| 20 | 169.56 → 158.41 | -11.14 | 0.934 | -6.0% | -6.7% | 169.20 → 158.07 | 359.45 → 348.56 | -10.89 | 0.970 |
| 21 | 320.37 → 290.99 | -29.39 | 0.908 | -9.5% | -9.0% | 319.98 → 290.58 | 489.40 → 455.48 | -33.92 | 0.931 |
| 22 | 135.89 → 125.26 | -10.62 | 0.922 | -9.2% | -6.0% | 135.51 → 124.84 | 307.55 → 291.38 | -16.17 | 0.947 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 78.67 → 70.32 | -8.35 | 0.894 | -14.3% | +4.0% | 78.30 → 69.97 | 222.25 → 228.28 | +6.03 | 1.027 |
| 2 | 28.33 → 25.64 | -2.69 | 0.905 | -9.0% | -24.1% | 27.88 → 25.16 | 192.47 → 189.42 | -3.05 | 0.984 |
| 3 | 57.23 → 59.03 | +1.80 | 1.031 | -1.8% | +1.8% | 56.99 → 58.72 | 231.82 → 232.59 | +0.77 | 1.003 |
| 4 | 33.08 → 29.61 | -3.47 | 0.895 | -7.7% | -4.8% | 32.91 → 29.45 | 186.16 → 191.51 | +5.35 | 1.029 |
| 5 | 57.15 → 55.82 | -1.33 | 0.977 | -3.0% | -12.5% | 56.93 → 55.59 | 237.68 → 242.35 | +4.67 | 1.020 |
| 6 | 36.07 → 32.64 | -3.43 | 0.905 | -8.2% | -16.2% | 35.77 → 32.34 | 182.27 → 194.03 | +11.76 | 1.065 |
| 7 | 55.68 → 56.99 | +1.32 | 1.024 | -0.4% | -3.1% | 55.36 → 56.64 | 228.58 → 238.88 | +10.30 | 1.045 |
| 8 | 67.54 → 61.96 | -5.58 | 0.917 | -8.6% | -9.0% | 67.33 → 61.76 | 242.66 → 247.18 | +4.52 | 1.019 |
| 9 | 115.10 → 110.87 | -4.23 | 0.963 | -0.1% | -9.7% | 114.55 → 110.16 | 287.25 → 283.71 | -3.54 | 0.988 |
| 10 | 99.66 → 91.74 | -7.92 | 0.921 | -4.0% | -18.2% | 99.31 → 91.40 | 277.70 → 271.67 | -6.03 | 0.978 |
| 11 | 35.90 → 30.89 | -5.01 | 0.860 | -11.1% | -1.3% | 32.92 → 27.86 | 209.95 → 198.78 | -11.17 | 0.947 |
| 12 | 60.18 → 56.89 | -3.29 | 0.945 | -7.0% | -3.9% | 60.01 → 56.68 | 223.87 → 224.58 | +0.71 | 1.003 |
| 13 | 62.69 → 64.37 | +1.68 | 1.027 | +0.2% | +4.3% | 62.52 → 64.20 | 196.92 → 194.93 | -1.98 | 0.990 |
| 14 | 48.53 → 46.68 | -1.85 | 0.962 | -7.8% | +4.8% | 48.30 → 46.40 | 211.30 → 205.18 | -6.12 | 0.971 |
| 15 | 39.90 → 36.97 | -2.93 | 0.926 | -10.4% | -3.4% | 39.61 → 36.78 | 221.93 → 210.05 | -11.88 | 0.946 |
| 16 | 36.01 → 33.37 | -2.64 | 0.927 | -8.7% | -18.3% | 33.73 → 31.94 | 206.00 → 194.89 | -11.10 | 0.946 |
| 17 | 120.08 → 112.69 | -7.39 | 0.938 | -6.7% | -6.3% | 119.80 → 112.51 | 281.24 → 272.96 | -8.28 | 0.971 |
| 18 | 73.45 → 75.22 | +1.76 | 1.024 | +2.4% | -1.2% | 73.18 → 74.87 | 256.61 → 255.67 | -0.94 | 0.996 |
| 19 | 73.32 → 70.46 | -2.86 | 0.961 | -7.1% | +1.7% | 73.10 → 70.29 | 238.85 → 235.56 | -3.28 | 0.986 |
| 20 | 68.23 → 71.08 | +2.85 | 1.042 | -2.6% | +10.3% | 68.02 → 70.79 | 254.02 → 254.50 | +0.48 | 1.002 |
| 21 | 157.56 → 149.17 | -8.39 | 0.947 | -7.1% | -3.1% | 157.35 → 148.96 | 308.83 → 298.93 | -9.90 | 0.968 |
| 22 | 40.18 → 37.21 | -2.97 | 0.926 | -2.6% | -1.6% | 39.90 → 36.98 | 200.10 → 209.58 | +9.49 | 1.047 |

## Verification and limits

All benchmarks used generated Parquet files. DuckDB checks passed on each report. Comparisons checked both execution orders, repeated wheels, identical inputs and released state. Tests and timing runs used loopback-only isolation with floors of 16 GiB available RAM and 20 GiB free disk.

- 2,941 .NET tests passed, including 916 Iceberg tests. The join filter selected 206 tests. The [native spill tests](../../tests/QEngine.Tests/ArrowJoinSpillTests.cs) cover Arrow slice offsets, fixed charges, cancellation, output lifetime and disk refusal.
- The installed wheel passed 2,028 Python cases, including scalar comparisons for [signed keys, nulls, collisions and fallback](../../tests/joins/test_join_partition_keys.py). Ruff and mypy passed.
- Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. CPython 3.10.20 with PyArrow 18.0.0 passed A → B → A, then correctly rejected B's host identity after rollback.

The supervisor sampled the following resource extremes across each set of runs. Tracked operator state, the worker process and the supervised process tree measure different things.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Focused | 562.6 | 101.7 | 445.0 |
| Five cases, first pass | 293.3 | 102.7 | 445.1 |
| Five cases, public script | 296.2 | 102.3 | 445.1 |
| Bounded repeats | 562.7 | 102.6 | 445.0 |
| Parallel default | 566.5 | 102.7 | 445.0 |
| Parallel no spill | 566.5 | 101.9 | 444.9 |
| Serial no spill | 562.6 | 102.4 | 444.9 |
| Bounded | 581.0 | 102.5 | 445.0 |
| Parallel | 612.1 | 102.2 | 445.0 |

## Next target

Measure the decimal pair merge with up to eight concurrent readers on Q20 at scale factor 0.25. Its [earlier tracked peak](decimal-pair-spill.md) rose from 14.70 to 18.60 MiB. Compare smaller internal spill pages while preserving output batch size, exact sums, quotas and cancellation. Watch for additional I/O, allocation and time. Revisit Q1's bounded grouping and decimal argument costs with the 0.99 baseline as a control.

## Reproduce

Use the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB 2.0.0, duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. These hashes identify the tested archives and may change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `371afdb2828e7f81ef8edbaba1eab8cdec1df984` | `06ed6be20d050dd9dde71adca19920c8c5adca2d7cf8b62a57eee585bced581c` |
| B | `879d1b129ec75a7a4dbe44795d0dc87555f89cfc` | `73be0fc743d20925a0dcf20ad3d3bb4dcfb32681736daac1a7962e5b02329367` |

Set `A` and `B` to the absolute Python executable paths in the two environments. Keep the interpreter symlinks intact. Run from the candidate checkout. Choose logical CPUs on separate physical cores and set `DOTNET_ROOT` to the installed runtime. Keep raw reports private. The [CPU sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe measuring sibling activity.

```bash
set -eu
out=$(mktemp -d)
cpus=(17 25 16 27)
focus=25
shapes=18

supervise_join_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

for id in a1 b1 b2 a2; do
  py=$A
  if [[ $id == b* ]]; then py=$B; fi
  supervise_join_run "focus-$id" env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$focus" "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 \
    --queries 9,21 --runs 4 --phase-timings --duckdb-threads 1 \
    --execution-parallelism 1 --parquet-parallelism 1 --max-memory-bytes 67108864 \
    --max-state-rows 32768 --output "$out/$id.json" >"$out/$id.log"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
  set -- $pair
  python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" --output "$out/$1-$2.json"
done
for mode in bounded parallel; do
  supervise_join_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
for id in a1 b1 b2 a2; do
  py=$A
  if [[ $id == b* ]]; then py=$B; fi
  supervise_join_run "shapes-$id" env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$shapes" bash -c 'exec "$2" -I tools/benchmarks/join_partition_keys.py --runs 5 >"$1"' \
    sh "$out/shapes-$id.json" "$py"
done

repeat_query_set() {
  local label=$1 affinity=$2 width=$3 queries=$4 runs=$5 id py pair
  shift 5
  for id in b1 a1 a2 b2; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_join_run "$label-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 \
      --queries "$queries" --runs "$runs" --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" "$@" \
      --output "$out/$label-$id.json" >"$out/$label-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$label-$1.json" "$out/$label-$2.json" \
      --output "$out/$label-$1-$2.json"
  done
}

repeat_query_set bounded-repeat 27 1 1,4,9,15,18 4 --max-memory-bytes 67108864 --max-state-rows 32768
repeat_query_set default-parallel 17,19,25,7 4 13,15,20 5
repeat_query_set no-spill-parallel 17,19,25,7 4 13,15,20 5 --no-spill
repeat_query_set no-spill-serial 27 1 1 4 --no-spill
```
