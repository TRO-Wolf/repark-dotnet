# Decimal grouping with scattered integer keys

**With four workers and spill disabled, warm Q17 fell from 120.35 to 92.59 ms (−23.1%).** On different cores it fell from 106.01 to 85.22 ms (−19.6%). Q18 was slower in both of those comparisons. The full workload and the isolated controls below show where this result applies.

## When a partial sum helps

In the [comparison with 0.98](analytical-stack.md#q17-and-q21-in-isolation), Q17 had the largest warm time increase with four workers and spill disabled. The query computes a sum and a count per part from 600,572 line items at SF 0.1. It joins the grouped results to a filtered set of parts and their line items. Q18 groups the same input by order. Lines for an order tend to be adjacent, while lines for a part are scattered.

In the [resident decimal reducer](../../src/RePark/Operators/Aggregates/DecimalGroups.cs), workers collapse adjacent equal keys in each slice. The driver then looks up each partial sum and merges it into the group table. With scattered keys, workers write nearly as many partials as there are input rows. The driver still has to look up almost every key.

Build A is the final engine from that comparison, which we used as the baseline here. Build B counts adjacent equal keys before reserving the partial buffer. If an otherwise eligible batch reaches one match per eight rows, rounded down, B stops checking and runs the original parallel reducer. Otherwise it reduces directly on the driver. A match at a worker boundary can overstate the savings by one partial. The threshold only controls scheduling. Both reducers compare actual keys. We tested scattered and clustered keys and left tuning for intermediate distributions open.

The [eligibility limits](../../docs/adaptive-aggregation.md#resident-decimal-groups), exact 192-bit accumulator, group admission and output order stay the same. Eligibility is local to each batch. A query can use both reducers. The spill-enabled adaptive and ordered aggregates use separate code.

## Q17 and Q18 with four workers and spill disabled

Each row gives warm and cold medians in milliseconds for two installed Release wheels. Each order column compares only the warm samples from that order. The DuckDB column uses warm results from the B-labeled runs. Rows labeled A vs A run the baseline in both positions. All rows use SF 0.1 unless labeled SF 0.25. DuckDB runs in process with a 512 MB limit. QEngine uses Spark SQL in a separate .NET process with a 256 MiB limit on tracked state. Both timings include conversion to Python rows. The process boundaries, queries and memory budgets differ.

| Comparison | Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 17 | 120.35 → 92.59 | -23.1% | -21.7% | -23.7% | 288.00 → 257.18 | 16.42 |
| First | 18 | 73.97 → 75.86 | +2.6% | +1.6% | +4.0% | 247.90 → 250.00 | 22.49 |
| Second | 17 | 106.01 → 85.22 | -19.6% | -25.7% | -4.2% | 261.40 → 247.38 | 14.52 |
| Second | 18 | 66.87 → 69.82 | +4.4% | +10.2% | -2.9% | 243.30 → 241.74 | 21.41 |
| parallel | 17 | 118.40 → 99.33 | -16.1% | -8.4% | -22.1% | 269.39 → 261.34 | 15.58 |
| parallel | 18 | 74.85 → 78.00 | +4.2% | +15.7% | +1.1% | 248.18 → 270.95 | 20.92 |
| Single 18 A vs B | 18 | 75.32 → 76.36 | +1.4% | +2.8% | -0.4% | 254.27 → 249.48 | 21.74 |
| Single 18 A vs A | 18 | 75.27 → 75.29 | +0.0% | -0.9% | +2.6% | 255.08 → 249.90 | 22.35 |
| Single 17 A vs B | 17 | 125.64 → 104.71 | -16.7% | -12.8% | -19.6% | 298.17 → 272.50 | 18.12 |
| Single 17 A vs A | 17 | 118.30 → 122.47 | +3.5% | +3.6% | +5.2% | 281.63 → 289.35 | 16.79 |
| parallel repeat | 17 | 112.82 → 87.87 | -22.1% | -22.1% | -21.3% | 271.31 → 246.64 | 15.84 |
| parallel repeat | 18 | 74.16 → 72.09 | -2.8% | -3.7% | -2.5% | 248.54 → 250.76 | 21.64 |
| SF 0.25 | 17 | 429.23 → 291.93 | -32.0% | -31.7% | -23.2% | 482.93 → 441.22 | 31.75 |
| SF 0.25 | 18 | 243.43 → 232.81 | -4.4% | -10.9% | +0.3% | 419.29 → 425.78 | 39.59 |
| Repeat 17 A vs A | 17 | 118.40 → 125.60 | +6.1% | +13.1% | +1.2% | 291.26 → 287.86 | 17.64 |
| Repeat 17 A vs B | 17 | 125.32 → 95.28 | -24.0% | -24.8% | -22.9% | 291.54 → 263.98 | 17.02 |
| Repeat 18 A vs A | 18 | 75.51 → 74.80 | -0.9% | +6.5% | +0.8% | 255.01 → 253.31 | 22.00 |
| Repeat 18 A vs B | 18 | 75.59 → 75.21 | -0.5% | +0.3% | -2.6% | 257.01 → 253.81 | 21.83 |

Q17 improved in each order in both single-query comparisons. The first had a busy sibling (79.1%). We repeated both single-query comparisons on different cores with the order reversed and the unchanged control first. Q17 fell 24.0% in that repeat, while running A twice gave a 6.1% increase. The benefit is more consistent than its magnitude.

For Q18, warm time rose 2.6% and 4.4% when paired with Q17. On its own it rose 1.4% and then fell 0.5%. Both single-query comparisons changed direction with run order. The unchanged Q18 controls had sibling activity as high as 67.3% and 100.0%. They provide a poor estimate of timing noise. A small cost for clustered keys remains possible.

At SF 0.25 (1,499,579 line items), warm Q17 fell 32.0% overall. Sibling activity reached 58.8% for A1 and 69.0% for B1. With less contention in the second order (21.1% for A2 and 24.6% for B2), Q17 still fell from 346.64 to 266.27 ms. Q18 was 4.4% faster overall and 0.3% slower in the second order. The size of the gain is uncertain on a shared host.

### Operator profiles

These medians use two separate profiles per build and comparison. Parallel rows count rows sent to parallel aggregation. Scan time sums exclusive time for every `scanPipeline` stage, including grouped reduction when fused into a scan. It does not isolate Parquet decoding. Tracked memory measures operator reservations. The worker peak includes process overhead.

| Comparison | Q | Parallel rows | Scan ms | Allocated MB | GC pause ms | Peak tracked MiB | Worker peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 17 | 598,016 → 0 | 72.28 → 36.93 | 9.14 → 8.39 | 9.95 → 10.11 | 10.69 → 10.69 | 166.41 → 163.63 |
| First | 18 | 598,016 → 598,016 | 44.78 → 46.48 | 30.60 → 30.59 | 6.52 → 7.03 | 53.33 → 53.33 | 207.79 → 223.20 |
| Second | 17 | 598,016 → 0 | 70.47 → 37.15 | 8.85 → 8.42 | 10.90 → 10.60 | 10.69 → 10.69 | 179.99 → 164.60 |
| Second | 18 | 598,016 → 598,016 | 35.08 → 37.24 | 30.32 → 30.60 | 4.39 → 5.55 | 53.33 → 53.33 | 209.02 → 220.40 |
| parallel | 17 | 598,016 → 0 | 73.17 → 49.17 | 8.57 → 8.41 | 11.17 → 12.03 | 10.69 → 10.69 | 168.03 → 175.84 |
| parallel | 18 | 598,016 → 598,016 | 47.66 → 45.65 | 30.59 → 30.31 | 6.44 → 5.86 | 53.33 → 53.33 | 216.78 → 218.05 |
| Single 18 A vs B | 18 | 598,016 → 598,016 | 41.01 → 44.13 | 30.61 → 30.29 | 5.23 → 6.18 | 53.33 → 53.33 | 214.98 → 211.84 |
| Single 18 A vs A | 18 | 598,016 → 598,016 | 43.99 → 49.04 | 30.88 → 30.89 | 4.83 → 7.00 | 53.33 → 53.33 | 213.80 → 218.30 |
| Single 17 A vs B | 17 | 598,016 → 0 | 71.28 → 44.73 | 8.56 → 8.42 | 9.87 → 10.28 | 10.69 → 10.69 | 166.39 → 165.61 |
| Single 17 A vs A | 17 | 598,016 → 598,016 | 83.87 → 75.98 | 8.84 → 9.13 | 12.67 → 11.62 | 10.69 → 10.69 | 180.30 → 174.21 |
| parallel repeat | 17 | 598,016 → 0 | 75.66 → 32.69 | 9.14 → 8.39 | 12.41 → 11.14 | 10.69 → 10.69 | 171.48 → 162.34 |
| parallel repeat | 18 | 598,016 → 598,016 | 43.60 → 38.56 | 30.59 → 30.31 | 4.18 → 6.36 | 53.33 → 53.33 | 209.96 → 202.07 |
| SF 0.25 | 17 | 1,499,136 → 0 | 273.26 → 139.18 | 19.29 → 18.61 | 23.44 → 19.38 | 26.71 → 26.71 | 195.21 → 188.98 |
| SF 0.25 | 18 | 1,499,136 → 1,499,136 | 162.17 → 127.72 | 60.04 → 60.04 | 20.27 → 18.86 | 115.31 → 115.31 | 263.80 → 253.80 |
| Repeat 17 A vs A | 17 | 598,016 → 598,016 | 71.50 → 71.94 | 8.85 → 8.85 | 10.46 → 11.78 | 10.69 → 10.69 | 174.02 → 169.04 |
| Repeat 17 A vs B | 17 | 598,016 → 0 | 76.04 → 42.27 | 8.87 → 8.43 | 11.57 → 11.25 | 10.69 → 10.69 | 167.15 → 169.18 |
| Repeat 18 A vs A | 18 | 598,016 → 598,016 | 41.92 → 46.40 | 30.59 → 30.88 | 4.98 → 4.40 | 53.33 → 53.33 | 217.37 → 218.93 |
| Repeat 18 A vs B | 18 | 598,016 → 598,016 | 45.07 → 43.67 | 30.88 → 30.88 | 5.41 → 4.46 | 53.33 → 53.33 | 223.49 → 222.40 |

At SF 0.1, Q17 switched all 598,016 rows previously sent to parallel aggregation to direct reduction. The remaining 2,556 rows already ran directly. In the first two comparisons, scan time fell from 72.28 to 36.93 ms and from 70.47 to 37.15 ms. The tracked peak stayed at 10.69 MiB. Eliminating a temporary reservation during reduction need not lower the peak over the whole query.

At SF 0.1, Q18 continued to send 598,016 rows to parallel aggregation. The first two comparisons showed increases in scan time and worker peak. The key check adds work even when it selects the same reducer.

## All 22 queries

We ran [all four configurations](analytical-stack.md#all-22-queries-at-sf-01). The `parallel` mode disables spill, while `parallel-spill` enables it with four workers. The other two modes use one worker with spill enabled. The bounded mode limits state to 64 MiB and 32,768 rows. Other modes use 256 MiB and one million rows. The totals sum per-query medians in milliseconds.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm orders |
| --- | ---: | ---: | ---: | ---: | --- |
| parallel | 1,510.43 → 1,536.32 | +1.7% | 5,031.28 → 5,200.36 | +3.4% | 2, 7, 8, 9, 10, 13, 18, 22 |
| parallel-spill | 2,169.81 → 2,172.00 | +0.1% | 5,760.06 → 5,806.16 | +0.8% | 1, 11, 14, 19, 20, 21 |
| bounded | 2,670.06 → 2,672.56 | +0.1% | 6,255.02 → 6,330.75 | +1.2% | 6, 7, 8, 12 |
| spill | 2,225.41 → 2,222.79 | -0.1% | 5,803.93 → 5,848.19 | +0.8% | 3, 4, 5, 6, 8, 18, 20, 21 |
| parallel repeat | 1,386.07 → 1,374.55 | -0.8% | 5,044.81 → 5,007.41 | -0.7% | 1, 2, 10, 14, 20 |

The warm total without spill rose 1.7% on the first set of cores and fell 0.8% on the second. Q17 improved in both orders in both runs, by 16.1% and 22.1% overall. Q18 went from 4.2% slower to 2.8% faster. The measurements support a Q17 improvement. They do not establish a faster 22-query workload.

All three spill-enabled warm totals were within 0.1% of A after rounding. Only the bounded mode wrote spill data. Within each mode both builds had the same spill run counts, rows retained in the aggregate and overflow rows. The per-query differences include Q19 taking 7.5% longer in the four-worker spill-enabled run even though that configuration bypasses the changed reducer.

The table below shows the percentage change in each warm median. Positive numbers mean more time. A small difference can change direction across runs, especially with four workers.

| Q | Parallel | Parallel with spill | Bounded | One worker with spill | Parallel repeat |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | +3.0% | +7.9% | -0.1% | -5.7% | +9.7% |
| 2 | +5.0% | +2.3% | -0.6% | +2.5% | +7.9% |
| 3 | -11.0% | -5.4% | +0.6% | +7.9% | +0.5% |
| 4 | -7.8% | -5.0% | +0.5% | +1.3% | -8.3% |
| 5 | -0.5% | -4.5% | -3.0% | +1.0% | +2.1% |
| 6 | +0.4% | -7.2% | +2.1% | +0.6% | -3.7% |
| 7 | +11.3% | -3.7% | +8.2% | +1.4% | +1.6% |
| 8 | +19.4% | -9.1% | +4.5% | +11.5% | +6.9% |
| 9 | +8.4% | +6.6% | +2.4% | -4.9% | -8.4% |
| 10 | +13.5% | -1.5% | -3.7% | -2.6% | +7.1% |
| 11 | -4.1% | +5.5% | +2.6% | -0.8% | -0.3% |
| 12 | -17.0% | -8.3% | +3.5% | -3.7% | +0.0% |
| 13 | +24.1% | -4.9% | +0.1% | -0.9% | +2.1% |
| 14 | +6.3% | +5.3% | -0.8% | -1.0% | +7.7% |
| 15 | -6.9% | -6.4% | +1.3% | -0.7% | +15.3% |
| 16 | +1.2% | -7.6% | -0.8% | -1.3% | +0.1% |
| 17 | -16.1% | +1.5% | -2.0% | -0.9% | -22.1% |
| 18 | +4.2% | -9.2% | +0.2% | +2.7% | -2.8% |
| 19 | +1.5% | +7.5% | +1.0% | +0.4% | -6.3% |
| 20 | +3.6% | +6.4% | -3.3% | +2.9% | -0.4% |
| 21 | -1.9% | +9.8% | -0.4% | +0.4% | -2.7% |
| 22 | +9.6% | -0.1% | -1.5% | +1.8% | +12.7% |

Totals for allocations, GC pauses and writes sum the per-query profile medians. Peaks are the highest observed across all profiles for that mode and build.

| Mode | Allocated MB | GC pause ms | Peak tracked MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: |
| parallel | 345.1 → 344.7 | 206.7 → 203.8 | 84.4 → 84.4 | 244.7 → 225.5 | 0.00 → 0.00 |
| parallel-spill | 498.1 → 498.1 | 245.8 → 273.5 | 68.9 → 68.9 | 234.2 → 252.6 | 0.00 → 0.00 |
| bounded | 554.2 → 554.2 | 265.1 → 263.1 | 19.0 → 19.0 | 182.6 → 187.2 | 33.69 → 33.69 |
| spill | 497.4 → 497.3 | 215.7 → 215.9 | 68.9 → 68.9 | 167.7 → 187.9 | 0.00 → 0.00 |
| parallel repeat | 345.6 → 344.7 | 209.8 → 213.3 | 84.4 → 84.4 | 244.8 → 224.0 | 0.00 → 0.00 |

### Checking Q2 and Q10

Q2 and Q10 took longer in both orders of both four-worker runs with spill disabled. Neither uses the new scheduling check. Q2 computes a minimum and Q10 groups by seven columns. We ran them together on fresh cores with the same settings. Times are in milliseconds.

| Comparison | Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| parallel | 2 | 26.13 → 27.44 | +5.0% | +4.6% | +35.3% | 189.54 → 189.07 | 13.51 |
| parallel | 10 | 92.35 → 104.84 | +13.5% | +11.0% | +2.4% | 276.48 → 281.14 | 24.14 |
| parallel repeat | 2 | 26.76 → 28.88 | +7.9% | +8.4% | +8.8% | 183.89 → 190.41 | 13.51 |
| parallel repeat | 10 | 92.28 → 98.84 | +7.1% | +6.8% | +4.6% | 278.53 → 261.52 | 22.52 |
| Follow-up A vs B | 2 | 27.16 → 27.68 | +1.9% | -0.2% | +4.2% | 187.65 → 190.91 | 13.89 |
| Follow-up A vs B | 10 | 98.07 → 106.27 | +8.4% | +15.9% | +4.1% | 299.04 → 284.84 | 24.82 |
| Follow-up A vs A | 2 | 29.15 → 27.83 | -4.5% | +3.7% | -8.6% | 200.04 → 187.23 | 13.84 |
| Follow-up A vs A | 10 | 106.72 → 101.49 | -4.9% | -11.6% | +1.6% | 297.69 → 273.47 | 24.53 |
| Single 10 A vs A | 10 | 91.29 → 89.38 | -2.1% | -7.2% | +0.1% | 257.50 → 259.13 | 22.60 |
| Single 10 A vs B | 10 | 91.09 → 92.28 | +1.3% | +0.2% | +3.4% | 261.53 → 264.18 | 21.92 |

The Q2 increase narrowed to 1.9% and changed direction with order. Q10 was 8.4% slower in this follow-up, with both orders slower. A logical sibling was fully occupied during every invocation, including the unchanged control. Q10 varied by −4.9% overall and −11.6% in the first order with the same wheel. We therefore ran Q10 alone after resampling CPU load.

In isolation Q10 took 1.19 ms longer (+1.3%), compared with −2.1% for the unchanged control. Sibling activity peaked at 4.9% during the A vs B comparison. The smaller difference still points in the same direction in both orders. Keep Q10 in the regression checks and compare its scan and join costs on a dedicated host before attributing the slowdown to a particular operator.

## Verification

The 80 benchmark invocations included 3,008 timed actions per engine. All answers passed the [DuckDB checks](tpch.md#timing-and-evidence). We verified matching input hashes within each comparison. Every QEngine profile ended with zero tracked memory and spill bytes and stayed within its configured limits.

The Release build passed all 3,000 .NET tests, including 916 Iceberg tests. The installed candidate passed 2,179 Python tests and the local Spark compatibility suites on Spark 3.5.8 with Java 17 (42 passed with nine warnings) and Spark 4.3.0 with Java 21 (46 passed). Ruff and mypy passed. The minimal Python 3.10.20 and PyArrow 18.0.0 install passed the upgrade and rollback checks and rejected a mismatched host.

The [native tests](../../tests/RePark.Tests/DecimalGroupRunTests.cs) cover nonzero Arrow offsets, 511 and 512 adjacent matches in a 4,096-row batch, cancellation and a refused group. The [Python tests](../../tests/aggregates/test_decimal_groups.py) switch reducers between batches in one query, widen sums beyond Int128, cancel them to zero and check nulls, counts and group order.

We also compared each installed wheel to DuckDB on 48 generated `SUM(v), COUNT(v)` cases. Each used one batch at 4,095, 4,096, 4,097, 8,192, 65,536 or 65,537 rows and an Int32 or Int64 key. For zero-based row i, the Decimal128(18, 0) value was `i % 301 - 150`. Keys cycled through the type minimum, type maximum, 0, −2, 1, 6 and 100. For a batch of n rows we stopped cycling and repeated the last key for the final `0`, `n // 8 - 1`, `n // 8` or `n // 4` rows. The last variant set the key at index 119 and the amount at index 290 to null. Both builds matched the reference totals, preserved first occurrence order, returned the expected Arrow types and released all reservations.

In the 65,536-row cycling case, peak tracked memory dropped from 4,228,752 to 1,680 bytes for seven groups. At the one-eighth threshold both builds reserved the same amount. This small-group test isolates the temporary buffer. The Q17 peak above includes other operators.

Every data run used generated inputs or local fixtures under loopback-only isolation with a resource supervisor. The benchmark runs below required at least 16 GiB available RAM and 20 GiB free disk. Sibling activity is the maximum busy percentage of any logical CPU sharing a physical core with a benchmark CPU, measured over each invocation. The matrix runner did not collect it.

| Comparison | Logical CPUs | Sibling activity | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | --- | ---: | ---: | ---: | ---: |
| First | 22, 15, 23, 24 | 4.1% | 565.5 | 103.2 | 413.9 |
| Second | 10, 0, 3, 1 | 7.3% | 566.7 | 103.1 | 413.9 |
| parallel | 25, 17, 29, 26 | — | 622.1 | 103.0 | 413.9 |
| parallel-spill | 25, 17, 29, 26 | — | 633.3 | 103.2 | 413.9 |
| bounded | 25 | — | 593.1 | 103.4 | 413.9 |
| spill | 25 | — | 621.0 | 103.6 | 413.9 |
| Single 18 A vs B | 6, 28, 8, 5 | 5.6% | 566.6 | 102.7 | 413.6 |
| Single 18 A vs A | 6, 28, 8, 5 | 67.3% | 566.3 | 102.8 | 413.6 |
| Single 17 A vs B | 6, 28, 8, 5 | 79.1% | 566.4 | 102.2 | 413.6 |
| Single 17 A vs A | 6, 28, 8, 5 | 17.4% | 566.5 | 102.7 | 413.6 |
| parallel repeat | 9, 12, 11, 14 | 6.4% | 566.2 | 102.6 | 413.6 |
| SF 0.25 | 13, 19, 21, 16 | 69.0% | 719.8 | 101.4 | 413.5 |
| Repeat 17 A vs A | 4, 2, 7, 18 | 16.7% | 566.2 | 102.6 | 413.6 |
| Repeat 17 A vs B | 4, 2, 7, 18 | 32.0% | 565.9 | 102.4 | 413.6 |
| Repeat 18 A vs A | 4, 2, 7, 18 | 100.0% | 565.1 | 102.6 | 413.6 |
| Repeat 18 A vs B | 4, 2, 7, 18 | 8.6% | 566.7 | 102.8 | 413.6 |
| Follow-up A vs B | 30, 31, 20, 27 | 100.0% | 566.4 | 103.0 | 413.6 |
| Follow-up A vs A | 30, 31, 20, 27 | 100.0% | 565.6 | 102.5 | 413.6 |
| Single 10 A vs A | 26, 25, 24, 23 | 11.8% | 566.4 | 102.6 | 413.6 |
| Single 10 A vs B | 26, 25, 24, 23 | 4.9% | 566.0 | 103.0 | 413.6 |

## Reproduce

Use the [wheel build and host verification steps](analytical-stack.md#reproduce) on Linux x86-64 with .NET 11, CPython 3.12.3, PyArrow 26.0.1, DuckDB and duckdb-extension-tpch 2.0.0. The measurements used an AMD Ryzen Threadripper 3970X. Both development wheels report version 0.88.0. Rebuilding may change the archive hash.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `3a1ab0082642521227876462909e78390b58130b` | `00eb62d0a54a280826ddbb7f9892b5f582523b9abbcd008bdfbaa4d6e873b225` |
| B | `b8bc59828c0590d4305ce05b442c19f1a5404f62` | `47c84f743baf82a3791ab4bdb4451a3937b697e7d2b78c4140be5a81dc7f53ef` |

We used the [generated TPC-H-derived workload](tpch.md#timing-and-evidence) at scale factors 0.1 and 0.25. Every invocation regenerated the inputs and checked the answers against DuckDB. For each query the runner measured cold execution in a fresh session and a warm repeat in that session. Both times include Python materialization. The main medians pool both execution orders and use unrounded samples. An order column compares the medians for one pair of invocations. Pooling can produce a different direction from either pair, as in the repeated Q18 control.

The first two comparisons ran Q17 and Q18 together, with six samples per phase and query in each invocation. The matrix and its no-spill repeat used two. Single-query checks used ten. The matrix and first comparison ran A1, B1, B2, A2. The second comparison and no-spill matrix repeat ran B1, A1, A2, B2. The first single-query checks ran A1, B1, B2, A2, then repeated that sequence with A in both positions. The larger input ran Q17 and Q18 together with four samples per phase in order A1, B1, B2, A2. We repeated both single-query checks on fresh cores using B1, A1, A2, B2, with the unchanged wheel control first. We ran Q2 and Q10 together with six samples per phase, A1, B1, B2, A2, then repeated with A in both positions. Q10 alone used ten samples per phase, B1, A1, A2, B2, with the unchanged control first.

Set `A` and `B` to the absolute Python executables in the two environments and set `DOTNET_ROOT` to the runtime directory. Leave `REPARK_CLI` and `QENGINE_CLI` unset. Adapt the CPU lists to the host. We used one logical CPU per physical core, selected by [sampling sibling activity](bounded-sort-comparisons.md#reproduce-the-comparisons). The first eight CPU sets were disjoint. For Q10 alone we resampled the cores outside the Q2 and Q10 follow-up set. Run from the B checkout and keep raw reports private.

```bash
set -eu
unset REPARK_CLI QENGINE_CLI
out=$(mktemp -d)
export DOTNET_PROCESSOR_COUNT=4

supervise() {
  local id=$1
  shift
  python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
    --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
    --report "$out/$id-resource.json" -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@" > "$out/$id.log"
}

compare_builds() {
  local name=$1 order=$2 cpus=$3 queries=$4 samples=$5 scale=${6:-0.1} id py pair
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise "$name-$id" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$cpus" "$py" -I tools/benchmarks/tpch.py --scale-factor "$scale" \
      --queries "$queries" --runs "$samples" --phase-timings --duckdb-threads 4 \
      --execution-parallelism 4 --parquet-parallelism 4 --no-spill \
      --output "$out/$name-$id.json"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

compare_builds first 'a1 b1 b2 a2' 22,15,23,24 17,18 6
compare_builds second 'b1 a1 a2 b2' 10,0,3,1 17,18 6
for mode in parallel parallel-spill bounded spill; do
  supervise "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --runs 2 --cpus 25 17 29 26 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
for q in 18 17; do
  compare_builds "single-$q" 'a1 b1 b2 a2' 6,28,8,5 "$q" 10
  B=$A compare_builds "control-$q" 'a1 b1 b2 a2' 6,28,8,5 "$q" 10
done
compare_builds repeat 'b1 a1 a2 b2' 9,12,11,14 "$(seq -s, 1 22)" 2
compare_builds larger 'a1 b1 b2 a2' 13,19,21,16 17,18 4 0.25
for q in 17 18; do
  B=$A compare_builds "recheck-control-$q" 'b1 a1 a2 b2' 4,2,7,18 "$q" 10
  compare_builds "recheck-$q" 'b1 a1 a2 b2' 4,2,7,18 "$q" 10
done
compare_builds follow 'a1 b1 b2 a2' 30,31,20,27 2,10 6
B=$A compare_builds follow-control 'a1 b1 b2 a2' 30,31,20,27 2,10 6
B=$A compare_builds ten-control 'b1 a1 a2 b2' 26,25,24,23 10 10
compare_builds ten 'b1 a1 a2 b2' 26,25,24,23 10 10
```
