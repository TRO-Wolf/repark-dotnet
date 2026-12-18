# Keeping narrow left joins in Arrow

**With spill enabled and the build in memory, warm Q13 fell from 277.70 to 81.40 ms on one worker (−70.7%).** Peak tracked state fell from 37.68 to 13.57 MiB and worker allocations from 46.06 to 18.77 MB. At the smaller state limit both versions wrote exactly 2,524,832 bytes.

## Why spill settings mattered

The [earlier measurements](integer-join-partitions.md#repeating-the-slowdowns) showed a gap between two ways to run the same join. Disabling spill let the typed hash join retain entire Arrow batches. Enabling spill staged individual rows for possible partitioning, even when the join never wrote a file.

The new [C# reader](../../src/QEngine/Operators/Joins/BufferedJoin.cs) tries the typed path for a left join with one signed 32-bit or 64-bit integer key and one such payload. It checks the observed row count and retains a prefix with explicit memory reservations. It allows for a distinct key per row and limits the build estimate to one fifth of available memory. Even a small projection can keep large source buffers alive. The reader declines a batch if retaining its owners exceeds the minimum charge for staging the corresponding non-null keys and payloads.

A complete build goes to the hash join. The probe reserves memory for selected rows, Arrow references, payloads and output frames. This matters even if the build is small. A single text column on the probe side can exceed the entire budget. On a decline, the existing partitioner takes the prefix, the batch that exceeded the limit and the remainder of the same iterator. No second scan is required. This is deliberately conservative. Sharing a buffer between batches can cause an overestimate and an early decline. The [join guide](../../docs/join-planning.md#keeping-a-left-join-in-arrow) describes eligibility and counters.

## Focused comparisons

A is the [decimal merge page build](decimal-merge-pages.md). B adds the Arrow prefix. Both installed Release wheels used generated SF 0.1 data and a single worker on CPU 8. Each invocation recorded four cold and four warm samples per query. Times in milliseconds include consuming and converting the result in Python. Setup, profiling and DuckDB verification ran separately. All answers matched. Pooled medians use eight samples per wheel. Pair columns compare warm medians within each order. Sibling activity peaked at 2.7%.

The default limits were 256 MiB and 1,000,000 rows in A1, B1, B2, A2 order. The bounded run used 64 MiB and 32,768 rows in B1, A1, A2, B2 order. Both allowed up to 1 GiB of spill.

| Limits | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 277.70 → 81.40 | -70.7% | -70.6% | -70.7% | 363.15 → 199.48 |
| Default | 20 | 195.57 → 193.18 | -1.2% | -0.6% | -1.3% | 370.87 → 365.59 |
| Bounded | 13 | 208.47 → 200.63 | -3.8% | -2.5% | -5.1% | 340.64 → 343.90 |
| Bounded | 20 | 164.29 → 163.91 | -0.2% | -1.7% | -2.0% | 351.84 → 344.22 |

The following costs are medians of two separate profiles per wheel. Worker peak includes runtime and library memory. Allocations are cumulative. Join time sums exclusive time in join operators.

| Limits | Q | Join ms A → B | Peak tracked MiB | Allocated MB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 194.34 → 37.58 | 37.68 → 13.57 | 46.06 → 18.77 | 174.15 → 126.47 | 0.00 → 0.00 |
| Default | 20 | 112.09 → 108.98 | 26.27 → 26.27 | 65.23 → 65.23 | 160.09 → 156.64 | 0.00 → 0.00 |
| Bounded | 13 | 148.62 → 155.11 | 9.71 → 9.71 | 61.21 → 61.21 | 131.23 → 119.41 | 2.52 → 2.52 |
| Bounded | 20 | 49.75 → 57.35 | 13.15 → 13.15 | 40.97 → 40.96 | 130.50 → 133.83 | 3.54 → 3.54 |

In Q13, the new counter recorded 148,318 build rows with the default limits. The join returned 153,318 rows. Neither wheel spilled. Under the tighter limits B reported zero buffered rows. Both wheels gathered 130,550 rows for Arrow partitioning, created 16 spill runs and reached 9.71 MiB of tracked state. The shorter bounded warm time came with a higher profiled join time. Q20 never entered the buffered path and moved by less than 2% at either limit.

## All 22 queries

Two [matrix modes](run_tpch_matrix.py) cover the default spill settings. The one-worker runs used CPU 23. Four workers used CPUs 23, 5, 13 and 15. The bounded run used the tighter limits above. The four-worker control disabled spill. Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query in each invocation. Totals sum per-query medians in milliseconds across four samples per wheel.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 3,736.73 → 3,551.35 | -5.0% | 7,325.48 → 7,099.96 | -3.1% | 1, 2, 6, 9, 10, 16 |
| bounded | 2,947.23 → 2,928.20 | -0.6% | 6,580.40 → 6,577.67 | -0.0% | 2, 3, 6, 8, 11, 17 |
| parallel-spill | 4,110.54 → 3,633.42 | -11.6% | 7,385.54 → 7,214.54 | -2.3% | 1, 2, 5 |
| parallel | 1,523.21 → 1,541.37 | +1.2% | 5,164.60 → 5,271.18 | +2.1% | 1, 2, 7, 8, 9, 12, 13, 16, 21 |

Only Q13 recorded buffered left join rows. With the default limits and spill enabled, all four candidate profiles reported 148,318. Its warm median fell from 276.19 to 80.77 ms on one worker and from 291.89 to 75.70 ms on four. In the one-worker run Q13 saved more than the overall improvement. Q9 added 13.08 ms and was slower in both orders.

The four-worker spill run showed a much larger overall gain. Q13 explains 216.19 ms of the 477.12 ms reduction. Q4 and Q9 together saved another 269.92 ms even though neither used the new path. Q1 and Q5 added about 12 ms each. The gap between orders was particularly wide on Q9, where the measured improvement ranged from 10.2% to 36.9%. The repeat runs below test these changes on other cores. The sample counts and variability limit conclusions about unrelated queries.

The parallel no-spill control ran without this optimization. Its overall warm time rose 1.2%. Q9 added 16.33 ms and Q21 added 12.67 ms. Q15 varied by execution order on four workers with and without spill. The one-worker bounded run spent an extra 3.73 ms in Q2. It did not use the buffered left join.

For costs, sum per-query medians of allocation, GC pause and spill writes. Peaks are maxima over the 22 queries and both profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 833.2 → 805.7 | 692.9 → 640.5 | 101.8 → 101.8 | 3.2 → 3.2 | 3.2 → 3.2 | 285.4 → 300.3 |
| bounded | 640.8 → 640.5 | 287.5 → 298.4 | 19.0 → 19.0 | 35.5 → 35.5 | 7.7 → 7.2 | 186.3 → 175.3 |
| parallel-spill | 834.0 → 806.4 | 748.3 → 717.8 | 101.8 → 101.8 | 3.2 → 3.2 | 3.2 → 3.2 | 360.2 → 363.4 |
| parallel | 345.5 → 345.2 | 197.5 → 202.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 239.0 → 239.7 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 268.31 → 267.68 | -0.63 | 0.998 | +0.4% | +0.3% | 267.78 → 266.98 | 426.09 → 431.77 | +5.68 | 1.013 |
| 2 | 68.54 → 69.56 | +1.01 | 1.015 | +4.3% | +1.1% | 67.98 → 68.94 | 230.53 → 232.16 | +1.63 | 1.007 |
| 3 | 93.17 → 95.01 | +1.84 | 1.020 | +5.0% | -0.2% | 92.69 → 94.55 | 265.79 → 266.78 | +0.99 | 1.004 |
| 4 | 599.72 → 598.95 | -0.76 | 0.999 | +2.0% | -4.5% | 599.33 → 598.56 | 812.92 → 809.08 | -3.83 | 0.995 |
| 5 | 104.30 → 104.66 | +0.37 | 1.004 | -0.4% | +1.0% | 103.89 → 104.25 | 275.70 → 276.87 | +1.17 | 1.004 |
| 6 | 34.51 → 35.20 | +0.69 | 1.020 | +0.7% | +5.8% | 34.17 → 34.85 | 178.04 → 176.44 | -1.60 | 0.991 |
| 7 | 87.07 → 85.36 | -1.71 | 0.980 | +1.1% | -3.0% | 86.63 → 84.94 | 259.98 → 257.19 | -2.79 | 0.989 |
| 8 | 88.43 → 88.80 | +0.36 | 1.004 | +3.5% | -2.3% | 88.03 → 88.39 | 270.87 → 271.69 | +0.82 | 1.003 |
| 9 | 579.06 → 592.13 | +13.08 | 1.023 | +2.0% | +4.6% | 578.35 → 591.44 | 772.34 → 779.88 | +7.54 | 1.010 |
| 10 | 191.29 → 192.45 | +1.16 | 1.006 | +0.8% | +0.3% | 190.75 → 191.97 | 361.38 → 361.33 | -0.05 | 1.000 |
| 11 | 39.15 → 39.47 | +0.32 | 1.008 | +2.1% | -1.9% | 36.00 → 36.27 | 201.12 → 196.15 | -4.97 | 0.975 |
| 12 | 59.62 → 59.66 | +0.03 | 1.001 | -0.7% | +1.1% | 59.29 → 59.29 | 210.05 → 208.40 | -1.65 | 0.992 |
| 13 | 276.19 → 80.77 | -195.42 | 0.292 | -70.4% | -71.0% | 275.75 → 80.33 | 364.15 → 196.29 | -167.86 | 0.539 |
| 14 | 81.01 → 79.85 | -1.16 | 0.986 | -0.6% | -3.3% | 80.59 → 79.45 | 228.90 → 228.32 | -0.58 | 0.997 |
| 15 | 49.41 → 50.08 | +0.67 | 1.014 | +3.3% | -1.2% | 48.99 → 49.65 | 212.09 → 208.51 | -3.57 | 0.983 |
| 16 | 71.24 → 73.02 | +1.78 | 1.025 | +3.0% | +1.1% | 69.26 → 71.04 | 222.87 → 218.97 | -3.90 | 0.982 |
| 17 | 158.71 → 156.50 | -2.21 | 0.986 | -0.0% | -3.4% | 158.29 → 156.08 | 315.42 → 311.51 | -3.91 | 0.988 |
| 18 | 185.11 → 185.49 | +0.38 | 1.002 | +0.7% | -0.7% | 184.63 → 185.00 | 360.46 → 353.29 | -7.18 | 0.980 |
| 19 | 83.41 → 82.02 | -1.39 | 0.983 | -0.9% | -6.8% | 82.99 → 81.64 | 255.59 → 240.25 | -15.34 | 0.940 |
| 20 | 194.12 → 189.93 | -4.19 | 0.978 | +3.2% | -6.2% | 193.70 → 189.52 | 372.09 → 360.94 | -11.15 | 0.970 |
| 21 | 240.67 → 239.99 | -0.68 | 0.997 | +2.0% | -2.7% | 240.22 → 239.56 | 404.50 → 392.56 | -11.94 | 0.970 |
| 22 | 183.70 → 184.76 | +1.06 | 1.006 | -0.8% | +1.5% | 182.07 → 183.48 | 324.62 → 321.59 | -3.03 | 0.991 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 266.40 → 263.44 | -2.96 | 0.989 | -2.1% | -0.4% | 265.83 → 262.74 | 424.31 → 431.07 | +6.76 | 1.016 |
| 2 | 65.29 → 69.02 | +3.73 | 1.057 | +10.8% | +0.3% | 64.73 → 68.44 | 238.76 → 249.29 | +10.53 | 1.044 |
| 3 | 92.48 → 95.33 | +2.84 | 1.031 | +5.9% | +1.2% | 91.18 → 94.90 | 264.69 → 265.80 | +1.11 | 1.004 |
| 4 | 113.33 → 113.11 | -0.22 | 0.998 | +0.9% | -1.5% | 112.97 → 112.76 | 275.78 → 278.44 | +2.66 | 1.010 |
| 5 | 106.84 → 109.15 | +2.32 | 1.022 | +3.7% | -2.7% | 106.44 → 108.76 | 280.21 → 285.60 | +5.38 | 1.019 |
| 6 | 34.33 → 34.83 | +0.50 | 1.015 | +0.1% | +2.6% | 34.10 → 34.42 | 177.72 → 178.84 | +1.12 | 1.006 |
| 7 | 87.44 → 87.08 | -0.36 | 0.996 | +1.0% | -1.6% | 87.02 → 86.65 | 258.26 → 263.65 | +5.39 | 1.021 |
| 8 | 91.14 → 94.11 | +2.97 | 1.033 | +3.8% | +0.1% | 90.79 → 93.69 | 269.80 → 270.70 | +0.91 | 1.003 |
| 9 | 322.21 → 320.74 | -1.47 | 0.995 | -3.1% | +5.7% | 321.58 → 320.07 | 500.60 → 488.62 | -11.99 | 0.976 |
| 10 | 215.01 → 211.49 | -3.52 | 0.984 | +0.4% | -2.8% | 214.50 → 210.98 | 394.94 → 389.81 | -5.13 | 0.987 |
| 11 | 40.42 → 41.02 | +0.60 | 1.015 | +2.4% | +0.8% | 37.21 → 37.89 | 203.96 → 203.41 | -0.55 | 0.997 |
| 12 | 61.18 → 61.03 | -0.16 | 0.997 | -6.1% | +3.4% | 60.81 → 60.63 | 220.24 → 218.71 | -1.53 | 0.993 |
| 13 | 207.72 → 200.00 | -7.72 | 0.963 | -4.4% | -3.7% | 207.31 → 199.61 | 351.21 → 339.81 | -11.40 | 0.968 |
| 14 | 81.89 → 80.00 | -1.88 | 0.977 | -3.7% | -1.0% | 81.49 → 79.60 | 233.75 → 238.57 | +4.82 | 1.021 |
| 15 | 50.70 → 49.81 | -0.89 | 0.983 | -1.6% | -1.9% | 50.24 → 49.40 | 214.03 → 215.90 | +1.87 | 1.009 |
| 16 | 71.99 → 73.17 | +1.18 | 1.016 | -5.3% | +2.9% | 69.99 → 71.15 | 226.59 → 226.75 | +0.15 | 1.001 |
| 17 | 156.17 → 159.65 | +3.48 | 1.022 | +1.6% | +1.6% | 155.75 → 159.18 | 314.64 → 314.86 | +0.22 | 1.001 |
| 18 | 207.55 → 199.30 | -8.25 | 0.960 | -4.3% | -3.2% | 207.01 → 198.82 | 381.18 → 370.72 | -10.45 | 0.973 |
| 19 | 82.74 → 82.82 | +0.08 | 1.001 | -2.7% | +0.6% | 82.35 → 82.42 | 244.61 → 244.97 | +0.36 | 1.001 |
| 20 | 168.85 → 162.98 | -5.87 | 0.965 | -8.4% | -2.2% | 168.51 → 162.62 | 350.63 → 352.49 | +1.86 | 1.005 |
| 21 | 293.46 → 291.90 | -1.56 | 0.995 | +0.4% | -1.1% | 293.05 → 291.51 | 458.75 → 456.69 | -2.06 | 0.996 |
| 22 | 130.09 → 128.21 | -1.88 | 0.986 | -0.7% | -2.6% | 129.72 → 127.84 | 295.74 → 292.98 | -2.76 | 0.991 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 322.02 → 334.14 | +12.12 | 1.038 | +5.6% | +7.0% | 321.54 → 333.52 | 400.40 → 462.40 | +62.00 | 1.155 |
| 2 | 68.23 → 70.02 | +1.80 | 1.026 | +0.8% | +3.5% | 67.60 → 69.39 | 239.61 → 240.10 | +0.49 | 1.002 |
| 3 | 87.01 → 89.14 | +2.13 | 1.024 | +2.4% | -5.8% | 86.51 → 88.66 | 265.18 → 277.45 | +12.27 | 1.046 |
| 4 | 697.61 → 596.17 | -101.44 | 0.855 | -22.2% | -4.3% | 697.24 → 595.81 | 842.73 → 839.72 | -3.02 | 0.996 |
| 5 | 93.56 → 105.75 | +12.19 | 1.130 | +1.0% | +20.8% | 93.19 → 105.28 | 274.20 → 278.09 | +3.90 | 1.014 |
| 6 | 42.20 → 43.60 | +1.40 | 1.033 | +9.1% | -1.5% | 41.47 → 43.27 | 193.70 → 188.18 | -5.52 | 0.972 |
| 7 | 90.79 → 84.87 | -5.92 | 0.935 | -10.3% | -6.5% | 90.40 → 84.52 | 266.36 → 266.69 | +0.33 | 1.001 |
| 8 | 86.15 → 76.44 | -9.71 | 0.887 | -10.9% | -11.3% | 85.71 → 75.99 | 270.74 → 271.58 | +0.84 | 1.003 |
| 9 | 756.20 → 587.71 | -168.48 | 0.777 | -36.9% | -10.2% | 755.39 → 587.06 | 720.77 → 708.30 | -12.47 | 0.983 |
| 10 | 179.51 → 196.88 | +17.37 | 1.097 | -7.8% | +9.7% | 178.86 → 196.10 | 360.74 → 352.43 | -8.31 | 0.977 |
| 11 | 41.41 → 39.15 | -2.26 | 0.946 | -6.9% | +7.8% | 37.98 → 35.98 | 210.50 → 203.89 | -6.61 | 0.969 |
| 12 | 67.64 → 62.71 | -4.93 | 0.927 | -1.0% | -3.5% | 67.19 → 62.30 | 228.53 → 215.89 | -12.64 | 0.945 |
| 13 | 291.89 → 75.70 | -216.19 | 0.259 | -74.1% | -71.0% | 291.37 → 75.24 | 379.92 → 205.54 | -174.38 | 0.541 |
| 14 | 77.71 → 77.47 | -0.23 | 0.997 | +1.7% | -6.5% | 77.24 → 77.04 | 234.02 → 228.60 | -5.41 | 0.977 |
| 15 | 43.14 → 43.87 | +0.73 | 1.017 | -0.9% | +2.2% | 42.79 → 43.40 | 215.19 → 214.08 | -1.10 | 0.995 |
| 16 | 75.68 → 77.01 | +1.32 | 1.017 | +7.4% | -7.1% | 73.23 → 74.72 | 226.42 → 228.74 | +2.32 | 1.010 |
| 17 | 164.62 → 168.95 | +4.33 | 1.026 | -7.2% | +3.7% | 164.20 → 168.61 | 338.41 → 334.64 | -3.77 | 0.989 |
| 18 | 182.39 → 180.82 | -1.57 | 0.991 | +3.8% | -3.4% | 181.80 → 180.42 | 361.52 → 353.56 | -7.96 | 0.978 |
| 19 | 83.95 → 83.96 | +0.01 | 1.000 | +3.2% | -13.7% | 83.50 → 83.56 | 249.36 → 258.91 | +9.55 | 1.038 |
| 20 | 208.12 → 207.89 | -0.23 | 0.999 | -4.3% | +0.1% | 207.51 → 207.48 | 373.41 → 370.38 | -3.04 | 0.992 |
| 21 | 253.64 → 258.65 | +5.00 | 1.020 | +7.5% | -18.5% | 253.22 → 258.15 | 397.43 → 390.25 | -7.17 | 0.982 |
| 22 | 197.06 → 172.52 | -24.54 | 0.875 | -9.7% | -12.8% | 196.62 → 172.04 | 336.40 → 325.12 | -11.28 | 0.966 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 84.38 → 86.58 | +2.20 | 1.026 | +2.3% | +10.0% | 83.95 → 86.25 | 236.16 → 251.14 | +14.98 | 1.063 |
| 2 | 27.66 → 29.05 | +1.39 | 1.050 | +4.1% | +5.3% | 27.24 → 28.60 | 193.70 → 202.95 | +9.25 | 1.048 |
| 3 | 70.82 → 67.75 | -3.07 | 0.957 | +3.5% | -7.9% | 70.39 → 67.47 | 242.52 → 235.22 | -7.30 | 0.970 |
| 4 | 32.51 → 34.45 | +1.94 | 1.060 | +8.5% | -6.0% | 32.23 → 33.91 | 191.28 → 196.02 | +4.75 | 1.025 |
| 5 | 61.83 → 64.27 | +2.45 | 1.040 | -6.2% | +16.9% | 61.53 → 64.00 | 236.66 → 262.44 | +25.77 | 1.109 |
| 6 | 39.22 → 40.18 | +0.96 | 1.025 | +10.7% | -2.3% | 38.98 → 39.95 | 186.19 → 201.02 | +14.83 | 1.080 |
| 7 | 61.17 → 69.52 | +8.34 | 1.136 | +21.3% | +7.7% | 60.98 → 69.14 | 252.69 → 242.97 | -9.72 | 0.962 |
| 8 | 72.21 → 73.48 | +1.28 | 1.018 | +3.3% | +1.3% | 72.02 → 73.21 | 258.27 → 267.88 | +9.60 | 1.037 |
| 9 | 118.47 → 134.79 | +16.33 | 1.138 | +14.8% | +10.7% | 117.60 → 132.74 | 286.96 → 289.78 | +2.82 | 1.010 |
| 10 | 104.27 → 100.03 | -4.24 | 0.959 | -10.6% | -4.1% | 103.92 → 99.55 | 274.88 → 271.73 | -3.15 | 0.989 |
| 11 | 32.03 → 31.20 | -0.83 | 0.974 | -12.3% | -0.2% | 29.09 → 28.23 | 199.45 → 222.85 | +23.40 | 1.117 |
| 12 | 61.89 → 65.77 | +3.88 | 1.063 | +15.2% | +1.1% | 61.50 → 65.54 | 220.51 → 232.80 | +12.29 | 1.056 |
| 13 | 66.95 → 71.15 | +4.20 | 1.063 | +0.6% | +17.9% | 66.57 → 70.97 | 192.43 → 204.05 | +11.62 | 1.060 |
| 14 | 47.19 → 48.73 | +1.54 | 1.033 | -2.3% | +7.6% | 46.98 → 48.53 | 200.16 → 215.00 | +14.84 | 1.074 |
| 15 | 44.32 → 45.37 | +1.05 | 1.024 | -4.5% | +5.6% | 44.12 → 45.04 | 213.14 → 219.48 | +6.33 | 1.030 |
| 16 | 32.97 → 34.99 | +2.01 | 1.061 | +1.2% | +6.4% | 31.42 → 33.57 | 191.35 → 190.71 | -0.64 | 0.997 |
| 17 | 119.40 → 122.21 | +2.81 | 1.024 | +18.0% | -7.6% | 119.09 → 122.03 | 294.66 → 290.64 | -4.02 | 0.986 |
| 18 | 86.05 → 74.25 | -11.80 | 0.863 | +4.7% | -31.0% | 85.62 → 73.84 | 261.27 → 251.29 | -9.98 | 0.962 |
| 19 | 86.09 → 79.94 | -6.15 | 0.929 | +7.8% | -7.9% | 85.81 → 79.73 | 260.91 → 249.96 | -10.95 | 0.958 |
| 20 | 82.80 → 67.00 | -15.80 | 0.809 | -19.1% | -16.7% | 82.47 → 66.67 | 268.28 → 254.18 | -14.10 | 0.947 |
| 21 | 146.17 → 158.84 | +12.67 | 1.087 | +0.5% | +15.4% | 145.76 → 158.63 | 300.92 → 313.64 | +12.72 | 1.042 |
| 22 | 44.81 → 41.80 | -3.01 | 0.933 | -17.7% | +0.8% | 44.52 → 41.52 | 202.19 → 205.43 | +3.24 | 1.016 |

### Rechecking regressions

The default and bounded repeats ran on CPU 26. The four-worker repeats ran on CPUs 9,11,3,22. We used four cold and four warm samples per query per invocation. We repeated Q13 in every mode, Q1 on bounded and both parallel runs, Q15 on both parallel runs and Q20 on parallel spill. We also repeated queries slower in both orders with a pooled increase of at least 2 ms or 2%, and any query up at least 10 ms or 10% regardless of order. We checked large gains by repeating any query that saved at least 50 ms. Selection used unrounded medians. Default and four-worker spill ran B1, A1, A2, B2. Bounded and the parallel no-spill control ran A1, B1, B2, A2. The last column reports maximum sibling CPU activity across each set of invocations.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 6 | 35.10 → 35.00 | -0.3% | +1.4% | -1.7% | 173.17 → 177.75 | 0.6% |
| spill | 9 | 575.26 → 593.39 | +3.2% | +2.5% | +3.3% | 770.15 → 779.96 | 0.6% |
| spill | 13 | 277.25 → 81.47 | -70.6% | -70.7% | -70.6% | 362.58 → 196.41 | 0.6% |
| spill | 16 | 72.01 → 72.62 | +0.9% | +0.9% | +0.6% | 223.81 → 224.00 | 0.6% |
| bounded | 1 | 265.53 → 264.15 | -0.5% | -1.0% | -0.8% | 430.72 → 427.31 | 2.3% |
| bounded | 2 | 65.36 → 65.69 | +0.5% | +1.3% | -0.4% | 236.42 → 237.08 | 2.3% |
| bounded | 3 | 93.49 → 94.12 | +0.7% | +0.4% | -0.2% | 263.76 → 265.07 | 2.3% |
| bounded | 8 | 90.16 → 88.82 | -1.5% | -2.1% | -3.5% | 271.98 → 272.15 | 2.3% |
| bounded | 13 | 209.16 → 198.81 | -5.0% | -5.6% | -4.3% | 347.17 → 342.57 | 2.3% |
| bounded | 17 | 156.36 → 155.72 | -0.4% | +0.2% | -0.8% | 309.55 → 312.21 | 2.3% |
| parallel-spill | 1 | 392.16 → 366.09 | -6.6% | +5.3% | -9.8% | 429.18 → 397.61 | 5.7% |
| parallel-spill | 2 | 73.01 → 70.81 | -3.0% | -2.8% | -4.5% | 239.61 → 232.87 | 5.7% |
| parallel-spill | 4 | 738.51 → 658.93 | -10.8% | +4.6% | -26.0% | 841.79 → 860.61 | 5.7% |
| parallel-spill | 5 | 96.29 → 96.42 | +0.1% | -1.0% | +15.0% | 279.46 → 274.98 | 5.7% |
| parallel-spill | 9 | 670.04 → 596.13 | -11.0% | +2.2% | -11.0% | 726.34 → 703.54 | 5.7% |
| parallel-spill | 10 | 184.42 → 182.83 | -0.9% | +11.0% | -8.7% | 356.82 → 351.95 | 5.7% |
| parallel-spill | 13 | 270.55 → 76.51 | -71.7% | -71.8% | -71.6% | 373.45 → 206.10 | 5.7% |
| parallel-spill | 15 | 47.82 → 50.85 | +6.3% | +6.0% | +6.4% | 211.96 → 225.51 | 5.7% |
| parallel-spill | 20 | 207.37 → 192.91 | -7.0% | -8.2% | -1.9% | 377.03 → 383.13 | 5.7% |
| parallel | 1 | 79.98 → 93.29 | +16.6% | -22.4% | +42.5% | 239.36 → 241.92 | 14.9% |
| parallel | 2 | 26.93 → 28.33 | +5.2% | +4.8% | +3.6% | 192.58 → 193.24 | 14.9% |
| parallel | 7 | 73.73 → 61.42 | -16.7% | -7.0% | -17.8% | 245.70 → 240.72 | 14.9% |
| parallel | 9 | 124.76 → 122.48 | -1.8% | +6.4% | -8.7% | 283.49 → 281.85 | 14.9% |
| parallel | 12 | 71.77 → 64.72 | -9.8% | -11.9% | -9.9% | 231.94 → 230.40 | 14.9% |
| parallel | 13 | 71.04 → 67.38 | -5.2% | -1.0% | -8.2% | 198.57 → 193.62 | 14.9% |
| parallel | 15 | 42.59 → 46.38 | +8.9% | +8.1% | +0.3% | 217.47 → 221.73 | 14.9% |
| parallel | 16 | 34.54 → 35.86 | +3.8% | +3.2% | +3.0% | 202.06 → 201.05 | 14.9% |
| parallel | 21 | 154.01 → 164.73 | +7.0% | +2.9% | +9.9% | 307.12 → 314.21 | 14.9% |

On another core with default spill settings, the Q13 gain held in both orders. The Q6 result split by order. Q16 remained 0.9% slower. Q9 was slower by 2.5% and 3.3% in the repeat pairs, a pooled increase of 18.13 ms. The four repeat profiles each allocated about 116.3 MB, peaked at 101.8 MiB of tracked state and spent 460 to 490 ms in the join chain. Q9 never buffered a left join, but shares the spill output code. The profiles do not isolate a cause. Recheck this regression alongside the right-side inner join builds.

In the bounded comparison Q2, Q3 and Q17 split by order and Q8 improved in both. Q13 fell by 5.0% in the repeat and still used partitioning.

With four workers and spill enabled, Q13 fell by 71.7%. Q4 and Q9 each improved by about 11% overall but changed direction between orders. Q1, Q5 and Q10 split as well. Q2 and Q20 improved in both orders. Q15 rose from 47.82 to 50.85 ms (+6.3%), with a slowdown in both pairs. The full matrix was mixed for Q15. This leaves a parallel regression to investigate on a quieter host.

The no-spill repeat recorded slower Q2, Q15, Q16 and Q21 in both orders. The large Q1 increase (+16.6%) split by order. Q7, Q12 and Q13 improved in both pairs and Q9 split. Sibling CPU activity reached 14.9% in B2. These results prompted the additional comparison below.

### Additional parallel comparison

We moved to CPUs 12,19,27,2, reversed both execution orders and increased each invocation to six cold and six warm samples per query. Q2, Q15, Q16 and Q21 were slower in both orders in the no-spill repeat. Q9 had a one-worker regression and Q13 exercises the new code with spill enabled. The no-spill run came first in B1, A1, A2, B2 order. The spill run followed in A1, B1, B2, A2 order. Times are in milliseconds across twelve samples per wheel.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| parallel | 2 | 28.17 → 27.50 | -2.4% | -2.8% | -2.9% | 193.66 → 195.03 | 12.3% |
| parallel | 9 | 142.64 → 148.20 | +3.9% | -2.8% | +4.2% | 309.35 → 308.77 | 12.3% |
| parallel | 13 | 74.58 → 71.72 | -3.8% | -11.9% | +15.6% | 207.61 → 205.98 | 12.3% |
| parallel | 15 | 50.92 → 51.03 | +0.2% | -6.8% | +3.6% | 227.33 → 229.69 | 12.3% |
| parallel | 16 | 36.97 → 35.99 | -2.6% | +1.5% | -4.4% | 201.63 → 198.84 | 12.3% |
| parallel | 21 | 179.66 → 172.46 | -4.0% | -12.0% | -1.6% | 332.44 → 322.55 | 12.3% |
| parallel-spill | 2 | 72.39 → 71.50 | -1.2% | +0.6% | -3.3% | 239.87 → 239.02 | 6.6% |
| parallel-spill | 9 | 578.60 → 590.64 | +2.1% | -2.2% | +8.3% | 717.72 → 723.96 | 6.6% |
| parallel-spill | 13 | 284.21 → 83.40 | -70.7% | -70.0% | -71.6% | 374.27 → 212.63 | 6.6% |
| parallel-spill | 15 | 56.28 → 58.71 | +4.3% | -6.5% | +20.6% | 230.41 → 239.83 | 6.6% |
| parallel-spill | 16 | 76.04 → 76.84 | +1.1% | +0.9% | -0.2% | 233.19 → 234.85 | 6.6% |
| parallel-spill | 21 | 275.71 → 299.78 | +8.7% | +26.7% | -7.0% | 414.64 → 405.25 | 6.6% |

Without spill, Q2 and Q21 improved in both orders. Q9, Q13, Q15 and Q16 split by order. Sibling activity still reached 12.3%, so the change of cores did not eliminate contention.

With spill enabled, Q13 improved by 70.7%, with both orders improving by about 70%. Every other query in this group split by order. The 4.3% increase in Q15 combined a 6.5% improvement with a 20.6% slowdown. Q21 also varied widely, from a 26.7% increase to a 7.0% decrease. These results support a narrower claim about Q13 when the right input fits. The parallel changes in Q15 and Q21 remain unresolved.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedLeftJoinTests.cs) exercise a single-use source, sliced keys, mixed integer widths, duplicate order, projected-away buffers, row and memory limits, disk quota refusal, oversized probe rows on both matches and misses, and cancellation during build and probe. The [installed Python tests](../../tests/joins/test_buffered_left_join.py) cover null keys and payloads, minimum signed keys, duplicate matches, unmatched probes, early cursor close, the scalar switch and ineligible payloads.

An earlier draft used the ordinary typed join output path and missed the spill path’s output reservation. In the installed wheel check, one probe row contained 100,000 copies of a three-byte UTF-8 character. The build had 64 signed integer keys and an integer payload. With a 128 KiB cap the corrected version rejected a 200,152-byte output reservation with Arrow spill both enabled and disabled. The native regression cases also verify that the state and spill accounts return to zero.

Both installed Release wheels passed DuckDB answer checks in both execution orders. We checked identical inputs, matching results and released state. The Release build passed all 2,952 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,038 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data runs used loopback-only isolation, generated inputs or local fixtures, and resource supervision with a 16 GiB available RAM floor and 20 GiB free disk floor. The table shows sampled extremes for each set of measurements.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.9 | 101.5 | 442.6 |
| Bounded | 562.8 | 101.6 | 442.6 |
| spill | 586.4 | 101.0 | 442.6 |
| bounded | 581.9 | 101.0 | 442.6 |
| parallel-spill | 621.9 | 101.6 | 442.6 |
| parallel | 591.4 | 101.7 | 442.5 |
| Repeat spill | 562.6 | 102.1 | 442.4 |
| Repeat bounded | 564.3 | 102.3 | 442.4 |
| Repeat parallel-spill | 595.9 | 102.3 | 442.4 |
| Repeat parallel | 566.2 | 103.0 | 442.4 |
| Additional parallel | 566.3 | 101.6 | 442.4 |
| Additional parallel-spill | 583.9 | 102.1 | 442.4 |

## Next target

Investigate integer membership for semi and anti joins. The Q4 semi join checks 5,552 probes against 379,809 build rows. Q22 has an anti join on a repeated key. Both are candidates for a compact set that can resume partitioning at the first distinct key that fails admission. Bounded Q1 and its repeated decimal operations also remain open.

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. The development wheels both carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `e9e9adcfba9aa67f5bc0d07c6a079cc527c70205` | `b612c894abc5e6343884569b06faa413405f9fe5484f416646ff8736f5ec67cf` |
| B | `32e417d2debb89b195c665bc85578da59f5f9383` | `845327337b562999f4fa7b8a7f048aa96646a660d5243246e7c31f38380303ca` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(23 5 13 15)

supervise_left_join() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_left_joins() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 id py pair
  shift 5
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_left_join "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 \
      --queries "$queries" --runs "$samples" --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" \
      "$@" \
      --output "$out/$name-$id.json" >"$out/$name-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

samples=4
compare_left_joins default 'a1 b1 b2 a2' 8 1 13,20
compare_left_joins bounded 'b1 a1 a2 b2' 8 1 13,20 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_left_join "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_left_joins repeat-default 'b1 a1 a2 b2' 26 1 6,9,13,16
compare_left_joins repeat-bounded 'a1 b1 b2 a2' 26 1 1,2,3,8,13,17 --max-memory-bytes 67108864 --max-state-rows 32768
compare_left_joins repeat-parallel 'b1 a1 a2 b2' 9,11,3,22 4 1,2,4,5,9,10,13,15,20
compare_left_joins repeat-control 'a1 b1 b2 a2' 9,11,3,22 4 1,2,7,9,12,13,15,16,21 --no-spill
samples=6
compare_left_joins check-control 'b1 a1 a2 b2' 12,19,27,2 4 2,9,13,15,16,21 --no-spill
compare_left_joins check-parallel 'a1 b1 b2 a2' 12,19,27,2 4 2,9,13,15,16,21
```
