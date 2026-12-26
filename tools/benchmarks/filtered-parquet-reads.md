# Read ahead on filtered Parquet scans

**Warm Q19 fell 28.0% with spill enabled and 38.3% without spill** in two four-worker comparisons covering all 22 queries. Q15 fell 5.2% and 9.7% respectively, with more variation in the focused tests. Peak worker memory rose in both full comparisons.

## Why Q19 and Q15

The [comparison with 0.98](analytical-stack.md#four-worker-controls-for-q15-and-q19) found four-worker slowdowns that varied by core and query mix. We used the [decimal grouping build](decimal-group-runs.md#reproduce) as A. Build B changes the C# reader queue. Both wheels use the same Python and Spark SQL interfaces.

Q19 filters line items by shipping mode and instructions, then joins to parts and evaluates a disjunction. Q15 groups discounted revenue by supplier and joins the result with its maximum. Q15 can reuse the same selection and projected pages for its second aggregate. Both queries scan 600,572 line items in 19 Parquet row groups at scale factor 0.1.

### Baseline reader sweep

We held execution parallelism at four and changed only the number of Parquet readers in A. Each row pools two invocations. Times are in milliseconds. Scan time sums exclusive wall time of profile stages starting with `scan`, which can include fused filtering and aggregation. CPU time is for the worker process. Profiles run separately from timed actions.

| Readers | Q | Warm | Cold | Scan | CPU | Worker peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 19 | 84.07 | 261.44 | 72.14 | 84.50 | 114.55 |
| 1 | 15 | 51.35 | 221.18 | 36.39 | 66.29 | 109.44 |
| 2 | 19 | 91.78 | 265.74 | 77.88 | 113.41 | 158.34 |
| 2 | 15 | 57.10 | 236.39 | 45.21 | 76.89 | 164.42 |
| 4 | 19 | 93.04 | 259.75 | 81.19 | 108.35 | 168.73 |
| 4 | 15 | 50.20 | 228.34 | 33.31 | 83.25 | 157.70 |

Q19 took 93.04 ms warm at four readers, against 84.07 ms with one. Q15 changed little, from 51.35 to 50.20 ms. In A each reader queued one batch. With 32,768 rows in a full group and 8,192 rows in a batch, later readers could prepare only the first quarter of a group while the driver drained an earlier group.

### Bounded queues

In an exploratory build we raised the queue capacity from one to four for all parallel reads. Warm Q19 fell 27.5% and Q15 fell 9.9% in a paired test. We discarded that policy because it could queue several batches of large strings per reader.

B applies [limits on extra buffers](../../docs/history/performance-0.12.md#filtered-parquet-reads) to filtered scans. The three extra slots share at most 2 MiB per reader. Together across a scan, they can use up to one thirty-second of available state memory at setup. The reader measures actual Arrow buffer lengths. It waits for the driver to take any oversized batch before continuing. This keeps at most one such batch per reader in the queue. The driver retains file order. Cancellation wakes both full queues and readers waiting for a wide batch.

The change leaves the default single reader, batch sizes, predicate evaluation and operator reservations intact. The allowance bounds additional scan payload. It excludes allocator overhead, native decoder memory, the original reader slots and batches already owned by consumers.

## Installed wheels with four readers

Warm and cold columns give pooled medians in milliseconds. Each order column compares one pair of invocations, using unrounded warm samples. A vs A uses the baseline wheel in both positions. DuckDB times are warm medians from the B-labeled invocations. DuckDB runs in process with a 512 MB limit. QEngine runs in a separate process with 256 MiB for tracked state. Both timings include conversion to Python rows. The SQL, process boundaries and memory accounting differ.

All rows use scale factor 0.1 except those marked SF 0.25. Spill is enabled except where indicated. No Q15 or Q19 execution wrote spill data.

| Comparison | Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 19 | 98.70 → 62.74 | -36.4% | -42.4% | -32.9% | 284.32 → 240.54 | 17.34 |
| First | 15 | 56.80 → 53.46 | -5.9% | +3.5% | -13.9% | 241.40 → 229.79 | 10.45 |
| Second | 19 | 92.62 → 61.04 | -34.1% | -38.8% | -28.1% | 258.82 → 241.77 | 15.48 |
| Second | 15 | 52.98 → 45.78 | -13.6% | -6.4% | -19.4% | 234.00 → 215.04 | 9.90 |
| A vs A | 19 | 93.33 → 84.78 | -9.2% | -4.9% | -12.0% | 275.28 → 255.55 | 15.23 |
| A vs A | 15 | 48.73 → 53.08 | +8.9% | +12.3% | -6.1% | 234.70 → 246.73 | 9.95 |
| All with spill | 15 | 47.11 → 44.65 | -5.2% | -12.7% | -8.7% | 229.09 → 218.54 | 9.68 |
| All with spill | 19 | 82.87 → 59.68 | -28.0% | -32.1% | -18.3% | 263.29 → 225.14 | 17.02 |
| All without spill | 15 | 44.41 → 40.10 | -9.7% | -1.5% | -16.1% | 213.86 → 218.63 | 10.06 |
| All without spill | 19 | 90.94 → 56.06 | -38.3% | -34.7% | -38.9% | 243.61 → 222.34 | 15.37 |
| SF 0.25 | 19 | 202.24 → 141.75 | -29.9% | -35.4% | -28.6% | 366.43 → 310.84 | 29.59 |
| SF 0.25 | 15 | 93.19 → 88.49 | -5.0% | -14.5% | -6.4% | 292.70 → 267.90 | 16.91 |
| Only Q15 A vs A | 15 | 46.53 → 48.88 | +5.0% | +1.0% | +10.3% | 216.92 → 226.00 | 9.33 |
| Only Q15 A vs B | 15 | 47.26 → 45.88 | -2.9% | -4.9% | -0.3% | 223.53 → 215.34 | 8.88 |
| Only Q19 A vs A | 19 | 90.79 → 82.82 | -8.8% | -7.9% | -12.0% | 294.86 → 276.69 | 15.79 |
| Only Q19 A vs B | 19 | 76.93 → 55.10 | -28.4% | -27.5% | -34.7% | 248.09 → 221.43 | 15.78 |

Q19 fell 36.4% in the first comparison and 34.1% on different cores with the order reversed. Q15 fell 5.9% and 13.6%, though the first order in the first comparison was 3.5% slower. Sibling activity reached 100% in the first comparison. Even running A twice on the second set of cores gave changes of −9.2% for Q19 and +8.9% for Q15. We repeated each query alone with its own unchanged-wheel control.

At SF 0.25 (1,499,579 line items) both orders improved for both queries. Q19 fell 29.9% and Q15 fell 5.0%. Q19's median worker peak rose from 181.04 to 209.15 MiB while its tracked peak held at 0.06 MiB.

Q19 alone improved by 28.4% and the direction held in both orders. The unchanged control was 8.8% faster in its second wheel position. Q15 alone improved by 2.9%, smaller than the 5.0% change with A in both positions. Its separate scan profile even rose from 31.94 to 32.73 ms. Q19 shows the clearer improvement. The Q15 measurements are consistent with a modest benefit, but do not establish its size.

### Where the time went

The following medians use one untimed profile per invocation, two per wheel position. Allocation and GC pauses are for the .NET worker. Tracked peak covers operator reservations. Worker peak includes memory outside that accounting.

| Comparison | Q | Scan ms | CPU ms | Allocated MB | GC pause ms | Tracked peak MiB | Worker peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 19 | 74.66 → 58.55 | 137.73 → 125.93 | 2.83 → 2.78 | 8.95 → 10.29 | 0.02 → 0.02 | 183.36 → 178.06 |
| First | 15 | 33.84 → 31.78 | 78.56 → 80.10 | 5.13 → 5.17 | 6.82 → 6.88 | 18.08 → 18.08 | 158.57 → 169.17 |
| Second | 19 | 73.52 → 49.04 | 126.33 → 114.20 | 2.80 → 2.78 | 8.94 → 8.48 | 0.02 → 0.02 | 175.21 → 181.20 |
| Second | 15 | 33.16 → 25.73 | 71.28 → 70.02 | 5.17 → 5.14 | 6.78 → 5.97 | 18.08 → 18.08 | 166.90 → 166.52 |
| A vs A | 19 | 65.36 → 66.35 | 128.40 → 121.00 | 2.83 → 2.80 | 9.77 → 9.32 | 0.02 → 0.02 | 185.59 → 179.97 |
| A vs A | 15 | 30.99 → 38.04 | 71.59 → 83.97 | 5.15 → 5.13 | 6.82 → 8.36 | 18.08 → 18.08 | 155.30 → 171.58 |
| All with spill | 15 | 33.57 → 24.88 | 73.42 → 62.89 | 5.14 → 5.14 | 6.85 → 5.75 | 18.08 → 18.08 | 168.79 → 177.28 |
| All with spill | 19 | 71.15 → 44.42 | 120.21 → 116.93 | 2.80 → 2.78 | 9.20 → 7.95 | 0.02 → 0.02 | 179.48 → 183.10 |
| All without spill | 15 | 28.22 → 29.42 | 58.34 → 52.22 | 4.07 → 4.07 | 5.79 → 5.23 | 1.59 → 1.59 | 158.38 → 173.05 |
| All without spill | 19 | 62.19 → 49.75 | 116.20 → 114.85 | 2.80 → 2.77 | 8.29 → 9.97 | 0.02 → 0.02 | 189.72 → 184.33 |
| SF 0.25 | 19 | 164.09 → 108.35 | 314.06 → 250.40 | 6.85 → 6.79 | 24.00 → 20.17 | 0.06 → 0.06 | 181.04 → 209.15 |
| SF 0.25 | 15 | 77.99 → 59.99 | 175.95 → 146.73 | 12.77 → 12.71 | 15.81 → 12.63 | 20.37 → 20.37 | 175.95 → 171.41 |
| Only Q15 A vs A | 15 | 27.94 → 35.71 | 70.99 → 79.49 | 5.15 → 5.18 | 6.25 → 7.06 | 18.08 → 18.08 | 174.21 → 161.32 |
| Only Q15 A vs B | 15 | 31.94 → 32.73 | 87.58 → 75.08 | 5.16 → 5.15 | 7.53 → 7.89 | 18.08 → 18.08 | 164.80 → 160.25 |
| Only Q19 A vs A | 19 | 96.50 → 76.45 | 158.54 → 124.09 | 2.83 → 2.80 | 10.01 → 9.84 | 0.02 → 0.02 | 182.07 → 164.78 |
| Only Q19 A vs B | 19 | 61.30 → 41.48 | 121.93 → 113.23 | 2.83 → 2.75 | 8.88 → 8.47 | 0.02 → 0.02 | 180.20 → 174.14 |

In the second comparison, scan time fell from 73.52 to 49.04 ms on Q19 and from 33.16 to 25.73 ms on Q15. At SF 0.1 with spill enabled, both wheels read 20 row groups per query, with 118 projected chunks for Q19 and 80 for Q15. Both rejected 28,459 rows before the Q19 join and reused 22,830 rows for Q15. The savings come from overlapping work on the same data.

The [timing phases](tpch.md#timing-and-evidence) below use warm samples in milliseconds. Time through Arrow collection includes the first pull. Python conversion follows collection. Medians of the phases need not sum to the median total.

| Comparison | Q | First Arrow pull | Through Arrow collection | Python conversion |
| --- | ---: | ---: | ---: | ---: |
| First | 19 | 98.26 → 62.35 | 98.65 → 62.68 | 0.05 → 0.06 |
| First | 15 | 56.33 → 52.98 | 56.73 → 53.37 | 0.07 → 0.08 |
| Second | 19 | 92.24 → 60.64 | 92.55 → 60.98 | 0.06 → 0.06 |
| Second | 15 | 52.49 → 45.33 | 52.90 → 45.70 | 0.08 → 0.08 |
| A vs A | 19 | 92.93 → 84.39 | 93.27 → 84.72 | 0.06 → 0.06 |
| A vs A | 15 | 48.29 → 52.50 | 48.65 → 53.00 | 0.08 → 0.08 |
| All with spill | 15 | 46.77 → 44.17 | 47.03 → 44.57 | 0.08 → 0.08 |
| All with spill | 19 | 82.48 → 59.22 | 82.81 → 59.62 | 0.06 → 0.06 |
| All without spill | 15 | 44.18 → 39.67 | 44.31 → 40.02 | 0.08 → 0.08 |
| All without spill | 19 | 90.76 → 55.70 | 90.87 → 56.00 | 0.06 → 0.06 |
| SF 0.25 | 19 | 201.84 → 141.33 | 202.18 → 141.69 | 0.06 → 0.06 |
| SF 0.25 | 15 | 92.74 → 87.80 | 93.10 → 88.41 | 0.07 → 0.08 |
| Only Q15 A vs A | 15 | 46.04 → 48.55 | 46.45 → 48.81 | 0.08 → 0.08 |
| Only Q15 A vs B | 15 | 46.75 → 45.48 | 47.18 → 45.81 | 0.08 → 0.08 |
| Only Q19 A vs A | 19 | 90.33 → 82.35 | 90.72 → 82.75 | 0.07 → 0.06 |
| Only Q19 A vs B | 19 | 76.44 → 54.69 | 76.87 → 55.04 | 0.06 → 0.06 |

## All 22 queries

Totals sum per-query medians in milliseconds. The last column includes every warm slowdown seen in both orders, regardless of size.

| Configuration | Warm A → B | Change | Cold A → B | Change | Slower in both warm orders |
| --- | ---: | ---: | ---: | ---: | --- |
| All with spill | 2,197.42 → 2,127.32 | -3.2% | 5,912.41 → 5,781.83 | -2.2% | 1, 14, 21, 22 |
| All without spill | 1,522.27 → 1,388.87 | -8.8% | 5,156.32 → 5,102.10 | -1.1% | 5, 14, 18, 21 |

Allocations, GC pauses and writes sum per-query profile medians. Peaks use the maximum across all profiles.

| Configuration | Allocated MB | GC pause ms | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: |
| All with spill | 498.13 → 498.09 | 279.94 → 261.15 | 68.91 → 68.91 | 225.77 → 254.66 | 0.00 → 0.00 |
| All without spill | 345.09 → 345.07 | 206.46 → 203.19 | 84.39 → 84.39 | 234.35 → 243.92 | 0.00 → 0.00 |

The warm sum fell 3.2% with spill enabled and 8.8% without spill. Cold sums fell 2.2% and 1.1%. Q15 took 4.77 ms longer cold with spill disabled. These are two full comparisons on the same cores with only two samples per phase in each invocation. The smaller differences warrant caution.

Peak tracked state was unchanged in each mode. Maximum worker memory rose 28.89 MiB with spill enabled and 9.57 MiB without spill. Q9 set the highest peak in the spill-enabled runs. Decoder buffers, allocator behavior and other work affect process peaks. The buffer allowance by itself cannot explain that difference. Neither configuration actually wrote to disk for spill.

| Q | With spill, warm ms | Warm change | Cold change | Without spill, warm ms | Warm change | Cold change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 141.65 → 165.16 | +16.6% | +4.2% | 94.49 → 70.29 | -25.6% | -6.0% |
| 2 | 69.22 → 68.25 | -1.4% | +1.5% | 29.11 → 26.96 | -7.4% | +2.3% |
| 3 | 84.45 → 86.38 | +2.3% | +2.5% | 59.61 → 55.08 | -7.6% | +0.9% |
| 4 | 50.44 → 38.58 | -23.5% | -4.9% | 30.73 → 26.52 | -13.7% | -4.3% |
| 5 | 97.11 → 92.92 | -4.3% | -7.3% | 57.97 → 66.31 | +14.4% | -4.4% |
| 6 | 46.39 → 32.68 | -29.6% | -7.2% | 36.45 → 33.51 | -8.1% | +1.4% |
| 7 | 91.36 → 73.93 | -19.1% | -6.5% | 68.43 → 56.48 | -17.5% | +0.1% |
| 8 | 89.82 → 89.66 | -0.2% | +0.4% | 79.21 → 66.00 | -16.7% | +0.8% |
| 9 | 231.77 → 264.31 | +14.0% | +1.4% | 142.03 → 145.50 | +2.4% | +5.3% |
| 10 | 176.59 → 162.60 | -7.9% | -0.5% | 100.34 → 87.76 | -12.5% | -4.8% |
| 11 | 41.22 → 40.23 | -2.4% | -0.1% | 31.54 → 31.43 | -0.4% | -2.9% |
| 12 | 65.75 → 48.86 | -25.7% | -6.6% | 63.30 → 54.89 | -13.3% | -0.0% |
| 13 | 78.12 → 70.37 | -9.9% | -3.4% | 70.41 → 64.24 | -8.8% | -2.3% |
| 14 | 79.37 → 82.80 | +4.3% | -2.0% | 47.13 → 47.21 | +0.2% | +2.1% |
| 15 | 47.11 → 44.65 | -5.2% | -4.6% | 44.41 → 40.10 | -9.7% | +2.2% |
| 16 | 75.11 → 75.16 | +0.1% | -3.5% | 35.11 → 34.06 | -3.0% | -5.7% |
| 17 | 178.58 → 168.52 | -5.6% | +0.6% | 103.43 → 100.73 | -2.6% | +0.6% |
| 18 | 152.43 → 150.18 | -1.5% | +1.5% | 72.28 → 74.56 | +3.2% | +1.8% |
| 19 | 82.87 → 59.68 | -28.0% | -14.5% | 90.94 → 56.06 | -38.3% | -8.7% |
| 20 | 103.36 → 93.45 | -9.6% | -3.4% | 79.24 → 60.61 | -23.5% | -3.2% |
| 21 | 168.04 → 170.43 | +1.4% | -0.5% | 146.66 → 153.23 | +4.5% | -0.1% |
| 22 | 46.66 → 48.55 | +4.0% | -2.0% | 39.45 → 37.34 | -5.4% | +1.7% |

### Rechecking slower queries

We repeated up to four queries per configuration on different cores, reversing the two run orders. We took the largest increases in warm milliseconds among queries slower in both orders by at least 3 ms or 4% overall, plus queries slower by at least 12 ms or 15% overall regardless of order. Each repeat used four samples per phase. After Q9 and Q21 slowed in both orders of these repeats, we also ran those two queries separately with eight samples per phase. For Q9 we enabled spill and for Q21 we disabled it. The unchanged wheel ran first in each test.

| Configuration | Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| With spill | 1 | 148.18 → 145.72 | -1.7% | -2.5% | +7.4% | 315.85 → 308.88 | 12.77 |
| With spill | 9 | 215.43 → 247.48 | +14.9% | +1.5% | +36.1% | 356.07 → 378.13 | 26.71 |
| With spill | 14 | 79.54 → 80.19 | +0.8% | +5.5% | -0.8% | 235.47 → 240.71 | 11.12 |
| With spill | 22 | 49.07 → 46.31 | -5.6% | -6.8% | -5.6% | 208.80 → 207.58 | 11.98 |
| Without spill | 5 | 70.63 → 72.72 | +3.0% | -4.7% | +4.3% | 256.79 → 247.50 | 25.53 |
| Without spill | 21 | 160.32 → 169.94 | +6.0% | +5.5% | +8.1% | 333.28 → 316.48 | 32.79 |
| Only Q9 A vs A | 9 | 231.49 → 243.01 | +5.0% | -1.2% | +4.9% | 360.29 → 361.38 | 26.55 |
| Only Q9 A vs B | 9 | 201.84 → 209.40 | +3.7% | -2.1% | +12.9% | 348.56 → 354.87 | 26.33 |
| Only Q21 A vs A | 21 | 139.15 → 145.23 | +4.4% | -3.0% | +11.6% | 307.85 → 304.49 | 27.00 |
| Only Q21 A vs B | 21 | 145.52 → 144.16 | -0.9% | -1.1% | -4.7% | 305.76 → 304.47 | 27.83 |

The spill-enabled Q1 and Q22 slowdowns reversed. Warm Q14 changed by less than 1% in the repeat. The no-spill Q5 increase narrowed from 14.4% to 3.0% with opposite signs across orders.

Q9 took 14.0% longer warm in the full spill-enabled run and 14.9% longer in the repeat. The latter increase varied from 1.5% to 36.1% by order. Q9's only explicit filter is on the single-group part file at SF 0.1. It cannot use the deeper queue, but the implementation of the ordinary channel handoff also changed. With spill disabled, Q21 rose 4.5% and then 6.0%. It includes filtered line item scans and repeated joins.

Q9 alone was 3.7% slower with opposite signs across orders. The same wheel in both positions gave a 5.0% increase. The large increase from the full comparison did not recur in isolation.

Q21 alone was 0.9% faster, compared with a 4.4% increase with the unchanged wheel. The mixed-workload slowdowns on Q9 and Q21 remain open. A dedicated host would help separate scheduling effects, ordinary channel overhead and join execution.

## Verification

We checked 74 benchmark invocations with 1,920 timed actions per engine, including four exploratory invocations with 80 actions per engine. The harness compared every answer with DuckDB. Repeated input tables at a given scale had identical hashes. Each comparison matched inputs, settings, queries and output. Tracked state and spill stayed within the configured limits and both returned to zero after each profile.

The Release build passed 3,006 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,182 Python tests. The local Spark compatibility suites passed 42 tests with Spark 3.5.8 and Java 17 (nine deprecation warnings) and 46 with Spark 4.3.0 and Java 21. Ruff and mypy passed. A minimal Python 3.10.20 environment with PyArrow 18.0.0 passed installation, upgrade and rollback. The host check rejected a deliberately mismatched archive.

The [native tests](../../tests/RePark.Tests/FilteredParquetQueueTests.cs) cover byte boundaries, validity and UTF-8 offsets, cancellation, early disposal, rereading and pruning. The [Python tests](../../tests/engine/test_parquet_readers.py) mix narrow and oversized batches in a single row group and check order after abandoning a stream.

We also checked 25 generated cases on each wheel against the same PyArrow filter. A 147,769-row file contained nullable strings, decimals and flags, with dates and integer IDs. Each case closed two streams after one batch and then read all 79,445 matching rows. Reader and memory settings were (1, 32), (2, 256), (4, 64), (4, 256) and (8, 256) in readers and MiB. Batch sizes were 4,095, 4,096, 8,192, 16,384 and 16,385. Every result matched in order, including nulls and types, with zero final tracked memory and spill bytes.

All data tests used generated data or local fixtures with loopback-only network access. Supervisors required at least 16 GiB of available RAM and 20 GiB of free disk. Sibling activity shows the highest busy percentage for a logical CPU sharing a physical core with a benchmark CPU over any invocation. It was not sampled for the initial reader sweep. The process-tree peak includes the benchmark driver and reference engine.

| Comparison | Logical CPUs | Sibling activity | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | --- | ---: | ---: | ---: | ---: |
| Reader sweep | 17, 15, 26, 22 | — | 565.1 | 102.3 | 413.4 |
| Prototype | 19, 6, 15, 13 | 28.8% | 565.9 | 102.7 | 413.1 |
| First | 22, 17, 12, 28 | 100.0% | 563.4 | 103.1 | 413.0 |
| Second | 18, 16, 9, 14 | 32.3% | 564.7 | 102.8 | 412.9 |
| A vs A | 18, 16, 9, 14 | 32.7% | 563.4 | 102.8 | 412.9 |
| All with spill | 10, 1, 4, 0 | 11.9% | 565.8 | 102.6 | 412.9 |
| All without spill | 10, 1, 4, 0 | 10.3% | 566.1 | 102.8 | 412.9 |
| SF 0.25 | 7, 2, 11, 3 | 11.5% | 641.5 | 103.0 | 412.8 |
| Only Q15 A vs A | 20, 30, 27, 24 | 14.8% | 565.6 | 103.1 | 412.0 |
| Only Q15 A vs B | 20, 30, 27, 24 | 13.2% | 566.6 | 103.2 | 412.0 |
| Only Q19 A vs A | 20, 30, 27, 24 | 50.9% | 562.9 | 94.3 | 412.7 |
| Only Q19 A vs B | 20, 30, 27, 24 | 11.2% | 566.1 | 95.4 | 413.3 |
| With spill | 26, 18, 31, 7 | 8.0% | 565.8 | 95.6 | 413.3 |
| Without spill | 26, 18, 31, 7 | 12.1% | 566.3 | 95.6 | 413.3 |
| Only Q9 A vs A | 21, 29, 20, 30 | 12.3% | 565.3 | 95.8 | 413.2 |
| Only Q9 A vs B | 21, 29, 20, 30 | 6.2% | 566.5 | 96.2 | 413.2 |
| Only Q21 A vs A | 21, 29, 20, 30 | 8.2% | 566.5 | 96.2 | 413.2 |
| Only Q21 A vs B | 21, 29, 20, 30 | 8.3% | 565.9 | 96.5 | 413.2 |

## Reproduce

Use the [wheel build and verification steps](analytical-stack.md#reproduce) on Linux x86-64 with .NET 11, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. The host was an AMD Ryzen Threadripper 3970X. Both development wheels report version 0.88.0. Rebuilding may change their archive hashes.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `b8bc59828c0590d4305ce05b442c19f1a5404f62` | `47c84f743baf82a3791ab4bdb4451a3937b697e7d2b78c4140be5a81dc7f53ef` |
| B | `7036953af94534d4ab3db72cea012b6162da3d63` | `3683a4c56062f42d78aa965c51c52f3a96075787c7c0ab770a0dbdf9b00c60a0` |

Use absolute Python executable paths for `A` and `B` and set `DOTNET_ROOT` to the runtime directory. Select physical cores after [sampling activity](bounded-sort-comparisons.md#reproduce-the-comparisons). Adjust the CPU lists to the host. Run from the B checkout and keep raw reports private.

The harness regenerates Parquet inputs for each invocation. Each sample is a cold and warm pair in the same fresh session. For the exploratory test only, change the single channel capacity in A from 1 to 4 and supply the resulting wheel as the candidate for the first comparison on CPUs 19,6,15,13. The commands below reproduce the baseline sweep and the comparisons with the final candidate.

```bash
set -eu
unset REPARK_CLI QENGINE_CLI
out=$(mktemp -d)
export DOTNET_PROCESSOR_COUNT=4

run_scan() {
  local id=$1 py=$2 cpus=$3 readers=$4 queries=$5 runs=$6 sf=$7
  shift 7
  python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
    --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
    --report "$out/$id-guard.json" -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$cpus" "$py" -I tools/benchmarks/tpch.py --scale-factor "$sf" \
    --queries "$queries" --runs "$runs" --phase-timings --duckdb-threads 4 \
    --execution-parallelism 4 --parquet-parallelism "$readers" "$@" \
    --output "$out/$id.json" > "$out/$id.log"
}

compare_scans() {
  local name=$1 order=$2 cpus=$3 queries=$4 runs=$5 sf=$6 id py pair
  shift 6
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    run_scan "$name-$id" "$py" "$cpus" 4 "$queries" "$runs" "$sf" "$@"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

for id in 4-a 1-a 2-a 2-b 1-b 4-b; do
  run_scan "sizing-$id" "$A" 17,15,26,22 "${id%-*}" 19,15 4 0.1
done
ab='a1 b1 b2 a2'
ba='b1 a1 a2 b2'
all=$(seq -s, 1 22)
compare_scans first "$ab" 22,17,12,28 19,15 5 0.1
compare_scans second "$ba" 18,16,9,14 19,15 6 0.1
B=$A compare_scans unchanged "$ba" 18,16,9,14 19,15 6 0.1
compare_scans parallel-spill "$ab" 10,1,4,0 "$all" 2 0.1
compare_scans parallel "$ba" 10,1,4,0 "$all" 2 0.1 --no-spill
compare_scans larger "$ab" 7,2,11,3 19,15 4 0.25
for q in 15 19; do
  B=$A compare_scans "solo-$q-base" "$ab" 20,30,27,24 "$q" 8 0.1
  compare_scans "solo-$q-bounded" "$ab" 20,30,27,24 "$q" 8 0.1
done
compare_scans repeat-parallel-spill "$ba" 26,18,31,7 1,9,14,22 4 0.1
compare_scans repeat-parallel "$ab" 26,18,31,7 5,21 4 0.1 --no-spill
B=$A compare_scans nine-base "$ab" 21,29,20,30 9 8 0.1
compare_scans nine-bounded "$ab" 21,29,20,30 9 8 0.1
B=$A compare_scans late-base "$ab" 21,29,20,30 21 8 0.1 --no-spill
compare_scans late-bounded "$ab" 21,29,20,30 21 8 0.1 --no-spill
```
