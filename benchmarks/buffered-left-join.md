# Keeping narrow left joins in Arrow

**With spill enabled and a build that fit in memory, Q13 fell from 276.45 to 69.04 ms warm (−75.0%) on one worker.** Tracked state fell from 37.68 to 10.84 MiB and worker allocations from 46.11 to 18.76 MB. At the smaller state limit the build still spilled. Both versions wrote exactly 2,524,832 bytes.

## Why spill settings mattered

The [earlier measurements](integer-join-partitions.md#repeating-the-slowdowns) showed a gap between two ways to run the same join. Disabling spill let the typed hash join retain entire Arrow batches. Enabling spill staged individual rows for possible partitioning, even when the join never wrote a file.

The new [C# reader](../src/QEngine/Operators/BufferedLeftJoin.cs) tries the typed path for a left join with one signed 32-bit or 64-bit integer key and one such payload. It checks the observed row count and retains a prefix with explicit memory reservations. It allows for a distinct key per row and limits the build estimate to one fifth of available memory. Even a small projection can keep large source buffers alive. The reader declines a batch if retaining its owners exceeds the minimum charge for staging the corresponding non-null keys and payloads.

A complete build goes to the hash join. On a decline, the existing partitioner takes the prefix, the batch that exceeded the limit and the remainder of the same iterator. No second scan is required. This is deliberately conservative. Sharing a buffer between batches can cause an overestimate and an early decline. The [join guide](../docs/join-planning.md#keeping-a-left-join-in-arrow) describes eligibility and counters.

## Focused comparisons

A is the [decimal merge page build](decimal-merge-pages.md). B adds the Arrow prefix. Both installed Release wheels used generated SF 0.1 data and a single worker on CPU 19. Each invocation recorded four cold and four warm samples per query. Times in milliseconds include consuming and converting the result in Python. Setup, profiling and DuckDB verification ran separately. All answers matched. Pooled medians use eight samples per wheel. Pair columns compare warm medians within each order. Sibling activity peaked at 1.8%.

The default limits were 256 MiB and 1,000,000 rows in A1, B1, B2, A2 order. The bounded run used 64 MiB and 32,768 rows in B1, A1, A2, B2 order. Both allowed up to 1 GiB of spill.

| Limits | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 276.45 → 69.04 | -75.0% | -75.1% | -74.4% | 361.32 → 185.12 |
| Default | 20 | 192.30 → 191.98 | -0.2% | -2.1% | +1.6% | 369.17 → 368.31 |
| Bounded | 13 | 210.05 → 197.75 | -5.9% | -6.3% | -5.4% | 341.98 → 344.24 |
| Bounded | 20 | 163.46 → 164.20 | +0.4% | -2.7% | +1.5% | 350.67 → 352.49 |

The following costs are medians of two separate profiles per wheel. Worker peak includes runtime and library memory. Allocations are cumulative. Join time sums exclusive time in join operators.

| Limits | Q | Join ms A → B | Peak tracked MiB | Allocated MB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 203.66 → 24.57 | 37.68 → 10.84 | 46.11 → 18.76 | 183.77 → 131.96 | 0.00 → 0.00 |
| Default | 20 | 109.73 → 110.76 | 26.27 → 26.27 | 65.24 → 65.24 | 160.38 → 164.98 | 0.00 → 0.00 |
| Bounded | 13 | 151.86 → 155.76 | 9.71 → 9.71 | 61.21 → 61.21 | 131.41 → 125.70 | 2.52 → 2.52 |
| Bounded | 20 | 53.62 → 53.06 | 13.15 → 13.15 | 40.98 → 40.97 | 131.44 → 131.70 | 3.54 → 3.54 |

In Q13, the new counter recorded 148,318 build rows with the default limits. The join returned 153,318 rows. Neither wheel spilled. Under the tighter limits B reported zero buffered rows. Both wheels gathered 130,550 rows for Arrow partitioning, created 16 spill runs and reached 9.71 MiB of tracked state. The lower warm time on that input did not coincide with a reduction in join time. Q20 exercises other joins and moved in opposite directions between orders.

## All 22 queries

The two new [matrix modes](../scripts/run_tpch_matrix.py) cover the default spill settings. The one-worker runs used CPU 7. Four workers used CPUs 7, 27, 6 and 1. The bounded run used the tighter limits above. The parallel control disabled spill. Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query in each invocation. Totals sum per-query medians in milliseconds across four samples per wheel.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 3,780.79 → 3,550.39 | -6.1% | 7,387.53 → 7,168.49 | -3.0% | 5, 10, 11, 21 |
| bounded | 2,966.94 → 2,948.43 | -0.6% | 6,602.34 → 6,581.29 | -0.3% | 1, 3, 5, 9, 14, 19 |
| parallel-spill | 4,123.17 → 3,958.65 | -4.0% | 7,431.11 → 7,255.20 | -2.4% | 1, 6, 20, 21 |
| parallel | 1,517.04 → 1,499.40 | -1.2% | 5,186.98 → 5,134.03 | -1.0% | 3, 5, 6, 8, 13, 21 |

Only Q13 recorded buffered left join rows. With the default limits and spill enabled, all four candidate profiles reported exactly 148,318. Its warm median fell from 275.24 to 68.68 ms on one worker and from 282.81 to 68.87 ms on four. The improvement exceeded the entire four-worker total gain. On four workers Q1 added 24.26 ms and Q20 added 14.17 ms. Both were slower in both orders. The tighter bounded comparison had a 15.14 ms increase on Q1.

The four-worker no-spill control never entered the new code. It showed large changes in both directions, including Q6 at +25.2%, Q13 at +12.2% and Q1 at −18.5%. The repeats below check which changes persisted on different cores. The control data and small sample count limit any conclusions about changes outside the target query.

For costs, sum per-query medians of allocation, GC pause and spill writes. Peaks are maxima over the 22 queries and both profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 833.2 → 805.9 | 679.9 → 656.6 | 101.8 → 101.8 | 3.2 → 3.2 | 3.2 → 3.2 | 300.3 → 300.8 |
| bounded | 640.7 → 640.7 | 303.4 → 300.7 | 19.0 → 19.0 | 35.5 → 35.5 | 7.6 → 7.6 | 185.5 → 177.8 |
| parallel-spill | 833.9 → 806.6 | 780.2 → 728.4 | 101.8 → 101.8 | 3.2 → 3.2 | 3.2 → 3.2 | 369.3 → 362.2 |
| parallel | 345.5 → 345.7 | 193.6 → 195.9 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 238.6 → 226.9 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 279.23 → 275.22 | -4.01 | 0.986 | -2.5% | -11.8% | 278.69 → 274.70 | 437.93 → 431.27 | -6.66 | 0.985 |
| 2 | 70.45 → 67.33 | -3.12 | 0.956 | -1.7% | -5.6% | 69.89 → 66.68 | 242.45 → 231.54 | -10.91 | 0.955 |
| 3 | 96.83 → 94.59 | -2.25 | 0.977 | +6.0% | -11.3% | 96.38 → 94.13 | 264.65 → 261.04 | -3.61 | 0.986 |
| 4 | 622.91 → 592.97 | -29.93 | 0.952 | -5.4% | -3.8% | 622.52 → 592.60 | 829.70 → 809.93 | -19.77 | 0.976 |
| 5 | 106.13 → 113.05 | +6.93 | 1.065 | +5.6% | +6.6% | 105.71 → 112.62 | 287.45 → 284.57 | -2.88 | 0.990 |
| 6 | 35.05 → 34.47 | -0.59 | 0.983 | -1.3% | +0.7% | 34.76 → 34.11 | 175.84 → 181.45 | +5.61 | 1.032 |
| 7 | 88.55 → 86.94 | -1.61 | 0.982 | -3.8% | -0.6% | 88.12 → 86.47 | 262.80 → 263.51 | +0.71 | 1.003 |
| 8 | 90.45 → 88.16 | -2.29 | 0.975 | -8.4% | +8.6% | 90.03 → 87.70 | 270.93 → 267.89 | -3.04 | 0.989 |
| 9 | 583.03 → 579.96 | -3.07 | 0.995 | +0.5% | -1.0% | 582.35 → 579.28 | 776.34 → 770.13 | -6.21 | 0.992 |
| 10 | 192.92 → 198.50 | +5.58 | 1.029 | +0.3% | +7.5% | 192.44 → 197.98 | 372.05 → 370.36 | -1.69 | 0.995 |
| 11 | 39.09 → 39.32 | +0.23 | 1.006 | +1.5% | +1.0% | 36.01 → 36.16 | 198.94 → 198.56 | -0.38 | 0.998 |
| 12 | 59.85 → 59.26 | -0.59 | 0.990 | -0.9% | -1.1% | 59.48 → 58.89 | 211.42 → 208.06 | -3.36 | 0.984 |
| 13 | 275.24 → 68.68 | -206.57 | 0.250 | -74.4% | -75.5% | 274.82 → 68.23 | 361.52 → 191.36 | -170.16 | 0.529 |
| 14 | 80.12 → 81.00 | +0.88 | 1.011 | +2.8% | -0.6% | 79.73 → 80.59 | 233.33 → 241.06 | +7.73 | 1.033 |
| 15 | 49.74 → 49.75 | +0.01 | 1.000 | +0.9% | -1.3% | 49.33 → 49.33 | 209.01 → 215.23 | +6.22 | 1.030 |
| 16 | 71.50 → 71.99 | +0.49 | 1.007 | +1.2% | -0.4% | 69.53 → 69.89 | 226.34 → 227.35 | +1.01 | 1.004 |
| 17 | 157.85 → 161.53 | +3.68 | 1.023 | -0.3% | +3.8% | 157.43 → 161.12 | 315.43 → 322.37 | +6.94 | 1.022 |
| 18 | 187.78 → 184.20 | -3.57 | 0.981 | +0.1% | -8.4% | 187.27 → 183.35 | 361.46 → 354.48 | -6.98 | 0.981 |
| 19 | 82.71 → 83.39 | +0.68 | 1.008 | +1.8% | -0.1% | 82.30 → 82.97 | 247.19 → 244.13 | -3.06 | 0.988 |
| 20 | 191.81 → 190.76 | -1.05 | 0.995 | -1.1% | -2.1% | 191.39 → 190.34 | 376.81 → 364.69 | -12.12 | 0.968 |
| 21 | 229.26 → 240.79 | +11.53 | 1.050 | +8.5% | +4.3% | 228.78 → 240.32 | 396.18 → 401.48 | +5.30 | 1.013 |
| 22 | 190.29 → 188.54 | -1.75 | 0.991 | +2.7% | -3.5% | 188.07 → 185.28 | 329.78 → 328.04 | -1.73 | 0.995 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 270.48 → 285.63 | +15.14 | 1.056 | +2.5% | +6.6% | 270.00 → 285.04 | 428.24 → 450.43 | +22.19 | 1.052 |
| 2 | 67.31 → 65.05 | -2.26 | 0.966 | -4.2% | +6.7% | 66.74 → 64.48 | 244.50 → 239.26 | -5.24 | 0.979 |
| 3 | 93.92 → 97.38 | +3.45 | 1.037 | +0.7% | +5.0% | 93.45 → 96.88 | 267.92 → 271.32 | +3.39 | 1.013 |
| 4 | 114.37 → 111.53 | -2.83 | 0.975 | -2.4% | -2.8% | 113.99 → 111.17 | 269.15 → 272.12 | +2.97 | 1.011 |
| 5 | 102.38 → 104.64 | +2.26 | 1.022 | +2.1% | +1.6% | 101.97 → 104.23 | 278.67 → 277.34 | -1.33 | 0.995 |
| 6 | 35.35 → 35.76 | +0.41 | 1.012 | -0.1% | +15.3% | 34.99 → 35.39 | 176.86 → 181.86 | +5.00 | 1.028 |
| 7 | 88.01 → 87.14 | -0.87 | 0.990 | -2.7% | +1.2% | 87.59 → 86.72 | 268.91 → 258.98 | -9.93 | 0.963 |
| 8 | 89.92 → 93.52 | +3.60 | 1.040 | -1.2% | +5.2% | 89.50 → 93.11 | 277.48 → 266.84 | -10.64 | 0.962 |
| 9 | 312.03 → 318.63 | +6.59 | 1.021 | +2.1% | +2.1% | 311.40 → 317.99 | 481.72 → 495.50 | +13.78 | 1.029 |
| 10 | 222.42 → 212.73 | -9.69 | 0.956 | -1.0% | -5.9% | 221.90 → 211.17 | 391.13 → 386.78 | -4.36 | 0.989 |
| 11 | 41.13 → 40.81 | -0.32 | 0.992 | -0.1% | -0.7% | 37.92 → 37.56 | 206.27 → 198.36 | -7.91 | 0.962 |
| 12 | 61.12 → 60.19 | -0.93 | 0.985 | -2.0% | -1.5% | 60.75 → 59.85 | 218.12 → 208.56 | -9.56 | 0.956 |
| 13 | 215.53 → 198.53 | -17.00 | 0.921 | -7.5% | -8.2% | 215.09 → 197.95 | 352.24 → 341.71 | -10.53 | 0.970 |
| 14 | 79.82 → 80.40 | +0.58 | 1.007 | +15.2% | +0.1% | 79.41 → 79.99 | 230.85 → 234.17 | +3.32 | 1.014 |
| 15 | 50.02 → 49.98 | -0.04 | 0.999 | -1.1% | +0.1% | 49.64 → 49.56 | 211.61 → 214.33 | +2.73 | 1.013 |
| 16 | 72.60 → 71.47 | -1.13 | 0.984 | -3.0% | -0.9% | 70.65 → 69.59 | 229.45 → 225.89 | -3.56 | 0.985 |
| 17 | 160.48 → 159.18 | -1.30 | 0.992 | -2.2% | +3.3% | 160.06 → 158.76 | 323.30 → 322.77 | -0.53 | 0.998 |
| 18 | 204.98 → 199.79 | -5.19 | 0.975 | -4.3% | -1.4% | 204.49 → 199.32 | 379.20 → 371.72 | -7.48 | 0.980 |
| 19 | 82.90 → 82.90 | +0.00 | 1.000 | +3.5% | +0.1% | 82.52 → 82.52 | 243.30 → 244.92 | +1.62 | 1.007 |
| 20 | 174.09 → 166.84 | -7.25 | 0.958 | -1.0% | -4.3% | 173.70 → 166.48 | 359.15 → 349.81 | -9.34 | 0.974 |
| 21 | 297.53 → 297.09 | -0.44 | 0.999 | -0.8% | -0.4% | 297.13 → 296.72 | 466.17 → 471.35 | +5.18 | 1.011 |
| 22 | 130.55 → 129.23 | -1.32 | 0.990 | -1.1% | -1.4% | 130.13 → 128.82 | 298.10 → 297.27 | -0.83 | 0.997 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 390.89 → 415.15 | +24.26 | 1.062 | +4.9% | +12.5% | 390.28 → 414.62 | 405.17 → 405.18 | +0.02 | 1.000 |
| 2 | 72.87 → 67.63 | -5.24 | 0.928 | -3.7% | -7.5% | 72.31 → 66.97 | 240.85 → 237.81 | -3.03 | 0.987 |
| 3 | 96.30 → 99.50 | +3.20 | 1.033 | +5.0% | -5.2% | 95.78 → 99.03 | 283.03 → 275.44 | -7.60 | 0.973 |
| 4 | 709.14 → 712.08 | +2.93 | 1.004 | -5.6% | +7.3% | 708.78 → 711.72 | 860.02 → 864.57 | +4.56 | 1.005 |
| 5 | 96.85 → 93.62 | -3.24 | 0.967 | -12.9% | -7.1% | 96.52 → 93.04 | 284.30 → 279.88 | -4.42 | 0.984 |
| 6 | 36.99 → 39.16 | +2.17 | 1.059 | +7.2% | +12.6% | 36.53 → 38.78 | 194.87 → 184.01 | -10.86 | 0.944 |
| 7 | 82.46 → 91.99 | +9.52 | 1.115 | -3.1% | +20.9% | 82.06 → 91.47 | 267.22 → 277.53 | +10.32 | 1.039 |
| 8 | 90.61 → 83.31 | -7.30 | 0.919 | -11.1% | -7.4% | 90.18 → 82.88 | 270.49 → 275.11 | +4.63 | 1.017 |
| 9 | 670.51 → 687.08 | +16.57 | 1.025 | -21.2% | +29.6% | 669.45 → 686.33 | 728.01 → 688.76 | -39.25 | 0.946 |
| 10 | 181.08 → 171.31 | -9.77 | 0.946 | -5.8% | -5.9% | 180.61 → 170.50 | 352.68 → 348.39 | -4.29 | 0.988 |
| 11 | 39.50 → 39.38 | -0.12 | 0.997 | -7.4% | +5.6% | 35.93 → 36.14 | 207.82 → 213.71 | +5.89 | 1.028 |
| 12 | 64.52 → 63.65 | -0.87 | 0.986 | -24.6% | +38.3% | 64.02 → 63.24 | 235.38 → 229.24 | -6.14 | 0.974 |
| 13 | 282.81 → 68.87 | -213.95 | 0.244 | -77.0% | -73.1% | 282.46 → 68.35 | 387.08 → 202.42 | -184.66 | 0.523 |
| 14 | 79.19 → 76.52 | -2.67 | 0.966 | +3.9% | -5.4% | 78.68 → 76.17 | 238.41 → 234.24 | -4.17 | 0.983 |
| 15 | 47.69 → 48.42 | +0.72 | 1.015 | -7.1% | +1.5% | 47.28 → 47.95 | 220.86 → 220.43 | -0.43 | 0.998 |
| 16 | 78.08 → 75.44 | -2.64 | 0.966 | -7.5% | -1.9% | 76.07 → 73.05 | 227.77 → 231.16 | +3.40 | 1.015 |
| 17 | 169.34 → 166.77 | -2.56 | 0.985 | -2.4% | -5.4% | 169.01 → 166.41 | 323.91 → 346.24 | +22.33 | 1.069 |
| 18 | 196.46 → 193.16 | -3.31 | 0.983 | -2.0% | +0.9% | 196.06 → 192.44 | 352.43 → 363.03 | +10.60 | 1.030 |
| 19 | 81.58 → 81.34 | -0.24 | 0.997 | -4.9% | +6.1% | 81.18 → 80.90 | 248.74 → 249.43 | +0.68 | 1.003 |
| 20 | 191.65 → 205.82 | +14.18 | 1.074 | +11.9% | +5.8% | 191.22 → 205.51 | 366.80 → 386.24 | +19.44 | 1.053 |
| 21 | 277.16 → 285.99 | +8.84 | 1.032 | +9.4% | +4.2% | 276.56 → 285.48 | 394.39 → 395.26 | +0.87 | 1.002 |
| 22 | 187.47 → 192.47 | +5.01 | 1.027 | +9.4% | -1.6% | 186.98 → 191.69 | 340.88 → 347.11 | +6.22 | 1.018 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 89.32 → 72.84 | -16.48 | 0.815 | -9.5% | -18.6% | 88.94 → 72.51 | 237.59 → 249.34 | +11.75 | 1.049 |
| 2 | 27.18 → 27.65 | +0.47 | 1.017 | +4.9% | -5.2% | 26.64 → 27.16 | 192.34 → 191.87 | -0.47 | 0.998 |
| 3 | 58.83 → 65.97 | +7.14 | 1.121 | +5.7% | +9.4% | 58.55 → 65.55 | 246.74 → 233.86 | -12.88 | 0.948 |
| 4 | 33.65 → 32.17 | -1.48 | 0.956 | -4.4% | -4.7% | 33.29 → 31.93 | 198.74 → 189.01 | -9.73 | 0.951 |
| 5 | 61.15 → 69.24 | +8.09 | 1.132 | +13.3% | +9.3% | 60.92 → 68.93 | 240.16 → 240.49 | +0.33 | 1.001 |
| 6 | 35.73 → 44.72 | +8.99 | 1.252 | +20.9% | +18.0% | 35.51 → 44.38 | 192.44 → 185.79 | -6.65 | 0.965 |
| 7 | 73.01 → 62.77 | -10.24 | 0.860 | -15.6% | -16.3% | 72.74 → 62.48 | 254.14 → 241.54 | -12.60 | 0.950 |
| 8 | 68.80 → 77.76 | +8.96 | 1.130 | +8.4% | +8.0% | 68.47 → 77.51 | 244.64 → 251.40 | +6.75 | 1.028 |
| 9 | 125.01 → 123.51 | -1.50 | 0.988 | -6.5% | +6.6% | 124.32 → 122.16 | 290.77 → 285.57 | -5.20 | 0.982 |
| 10 | 104.19 → 102.55 | -1.64 | 0.984 | -13.5% | +3.4% | 103.91 → 102.15 | 286.85 → 274.11 | -12.74 | 0.956 |
| 11 | 32.33 → 32.26 | -0.07 | 0.998 | -0.3% | +10.5% | 29.32 → 29.32 | 206.89 → 200.76 | -6.13 | 0.970 |
| 12 | 67.47 → 62.32 | -5.16 | 0.924 | -7.9% | -0.8% | 67.32 → 61.97 | 226.64 → 225.70 | -0.94 | 0.996 |
| 13 | 65.71 → 73.69 | +7.99 | 1.122 | +6.7% | +20.0% | 65.54 → 73.44 | 188.90 → 194.12 | +5.23 | 1.028 |
| 14 | 47.79 → 46.07 | -1.71 | 0.964 | -5.7% | +4.9% | 47.49 → 45.71 | 205.24 → 208.88 | +3.63 | 1.018 |
| 15 | 43.65 → 40.46 | -3.18 | 0.927 | +1.2% | -25.9% | 43.35 → 40.22 | 221.78 → 217.74 | -4.04 | 0.982 |
| 16 | 34.20 → 33.81 | -0.40 | 0.988 | +2.8% | -17.4% | 32.78 → 32.29 | 201.44 → 187.41 | -14.04 | 0.930 |
| 17 | 124.24 → 120.29 | -3.96 | 0.968 | -1.8% | +17.8% | 124.01 → 120.07 | 285.84 → 289.82 | +3.98 | 1.014 |
| 18 | 76.76 → 73.90 | -2.86 | 0.963 | -4.7% | -5.6% | 76.37 → 73.60 | 255.81 → 252.32 | -3.49 | 0.986 |
| 19 | 85.59 → 79.83 | -5.76 | 0.933 | +1.6% | -9.9% | 85.42 → 79.67 | 237.79 → 256.61 | +18.82 | 1.079 |
| 20 | 76.03 → 68.95 | -7.07 | 0.907 | -5.3% | -10.4% | 75.78 → 68.69 | 252.66 → 252.49 | -0.17 | 0.999 |
| 21 | 144.04 → 150.80 | +6.75 | 1.047 | +7.2% | +3.0% | 143.72 → 150.46 | 317.03 → 309.78 | -7.25 | 0.977 |
| 22 | 42.38 → 37.85 | -4.53 | 0.893 | -23.6% | -9.3% | 42.07 → 37.51 | 202.54 → 195.42 | -7.12 | 0.965 |

### Rechecking regressions

The default and bounded repeats ran on CPU 24, the four-worker repeats on CPUs 13,14,8,18. We used four cold and four warm samples per query per invocation. Default and four-worker spill ran B1, A1, A2, B2. Bounded and the parallel no-spill control ran A1, B1, B2, A2. The last column reports maximum sibling CPU activity across each set of invocations.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 5 | 106.73 → 104.85 | -1.8% | -0.7% | -1.4% | 279.99 → 273.33 | 1.4% |
| spill | 13 | 281.75 → 68.34 | -75.7% | -76.5% | -75.4% | 366.02 → 183.62 | 1.4% |
| spill | 21 | 241.51 → 239.20 | -1.0% | -3.5% | +5.6% | 395.51 → 396.31 | 1.4% |
| bounded | 1 | 268.08 → 270.72 | +1.0% | +1.0% | +1.1% | 423.91 → 438.69 | 2.4% |
| bounded | 5 | 104.76 → 104.41 | -0.3% | -0.8% | -0.4% | 276.03 → 271.37 | 2.4% |
| bounded | 9 | 309.81 → 311.77 | +0.6% | -0.3% | +1.0% | 484.00 → 479.63 | 2.4% |
| bounded | 13 | 210.15 → 199.25 | -5.2% | -5.0% | -5.9% | 343.95 → 342.26 | 2.4% |
| parallel-spill | 1 | 363.27 → 393.47 | +8.3% | +6.9% | +9.4% | 414.32 → 415.16 | 7.8% |
| parallel-spill | 6 | 40.47 → 42.51 | +5.0% | -9.6% | +9.3% | 193.87 → 192.95 | 7.8% |
| parallel-spill | 13 | 283.76 → 68.19 | -76.0% | -78.3% | -72.7% | 378.36 → 195.62 | 7.8% |
| parallel-spill | 20 | 234.81 → 216.70 | -7.7% | -7.7% | -9.0% | 382.47 → 371.39 | 7.8% |
| parallel-spill | 21 | 271.21 → 262.30 | -3.3% | -9.2% | -3.7% | 395.26 → 395.67 | 7.8% |
| parallel | 3 | 61.85 → 69.28 | +12.0% | +11.5% | -0.7% | 240.17 → 243.49 | 7.4% |
| parallel | 5 | 61.68 → 64.07 | +3.9% | -10.0% | +5.6% | 242.18 → 243.27 | 7.4% |
| parallel | 6 | 37.10 → 38.24 | +3.1% | -4.9% | +15.5% | 193.32 → 197.14 | 7.4% |
| parallel | 8 | 71.88 → 79.44 | +10.5% | +7.2% | +11.8% | 250.22 → 272.65 | 7.4% |
| parallel | 13 | 68.28 → 72.86 | +6.7% | +1.3% | +12.4% | 207.16 → 202.17 | 7.4% |
| parallel | 15 | 44.39 → 50.17 | +13.0% | +13.8% | +16.0% | 216.79 → 235.18 | 7.4% |
| parallel | 21 | 152.06 → 147.62 | -2.9% | -4.0% | -2.5% | 313.69 → 312.06 | 7.4% |
| parallel | 22 | 39.23 → 41.68 | +6.2% | -3.6% | +5.2% | 206.39 → 205.47 | 7.4% |

The Q13 improvement with default spill settings repeated on one and four workers. On one worker the Q5 and Q21 regressions did not repeat. The bounded Q9 change was small and split by order. With four workers and spill enabled, Q20 and Q21 improved in both repeat orders.

Q1 needs follow-up. It remained slower in both bounded orders by about 1% and in both four-worker spill orders by 6.9% and 9.4%. Four-worker warm medians varied widely between invocations, from 319.92 to 401.09 ms on A and from 341.87 to 438.92 ms on B. Its four groups retained all 591,856 input rows with a peak charge of 23,088 bytes in every repeat. The query has no join. These results establish a repeatable difference in this test, without identifying its cause.

In the no-spill control, Q8 and Q13 remained slower in both repeat orders (+10.5% and +6.7% pooled). Q15 moved from a 7.3% gain in the full matrix to a 13.0% loss on repeat. The regressions on Q3, Q5 and Q6 split by order and Q21 improved in both. The no-spill build and probe implementations are unchanged. Sibling activity reached 7.4% on the no-spill repeat. Treat these differences as unresolved and recheck on an idle host before making a broad claim about parallel execution.

## Verification

The [native tests](../tests/QEngine.Tests/BufferedLeftJoinTests.cs) exercise a single-use source, sliced keys, mixed integer widths, duplicate order, projected-away buffers, row and memory limits, disk quota refusal and cancellation during build and probe. The [installed Python tests](../tests/test_buffered_left_join.py) cover null keys and payloads, minimum signed keys, duplicate matches, unmatched probes, early cursor close, the scalar switch and ineligible payloads.

Both installed Release wheels passed DuckDB answer checks in both execution orders. We checked identical inputs, matching results and released state. The Release build passed all 2,950 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,038 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data runs used loopback-only isolation, generated inputs or local fixtures, and resource supervision with a 16 GiB available RAM floor and 20 GiB free disk floor. The table shows sampled extremes for each set of measurements.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.6 | 102.6 | 444.0 |
| Bounded | 562.8 | 102.7 | 444.0 |
| spill | 619.2 | 102.3 | 443.9 |
| bounded | 623.2 | 102.0 | 443.7 |
| parallel-spill | 626.1 | 101.3 | 443.7 |
| parallel | 583.3 | 101.6 | 443.8 |
| Repeat spill | 562.6 | 101.8 | 443.6 |
| Repeat bounded | 562.8 | 102.6 | 443.6 |
| Repeat parallel-spill | 566.3 | 102.5 | 443.6 |
| Repeat parallel | 567.1 | 102.2 | 443.6 |

## Next target

Investigate integer membership for semi and anti joins. With spill enabled, four-worker Q4 took 712.08 ms and allocated 148.25 MB on the candidate. With spill disabled it took 32.17 ms and allocated 4.84 MB. The semi join checks 5,552 probes against 379,809 build rows. Q22 has an anti join with a similar gap. Both are candidates for a compact set that can resume partitioning at the first distinct key that fails admission. Bounded Q1 and its repeated decimal operations also remain open.

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. The development wheels both carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `e9e9adcfba9aa67f5bc0d07c6a079cc527c70205` | `b612c894abc5e6343884569b06faa413405f9fe5484f416646ff8736f5ec67cf` |
| B | `c9b86af75ebee9edc32d396d613651e437ac6fbc` | `ecd68a81b1e50db856ac2ee87d3c0c501111cb920b309821559e030cd93a7e65` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(7 27 6 1)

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
      taskset -c "$affinity" "$py" -I benchmarks/tpch.py --scale-factor 0.1 \
      --queries "$queries" --runs 4 --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" \
      "$@" \
      --output "$out/$name-$id.json" >"$out/$name-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 scripts/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

compare_left_joins default 'a1 b1 b2 a2' 19 1 13,20
compare_left_joins bounded 'b1 a1 a2 b2' 19 1 13,20 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_left_join "matrix-$mode" python3 -m scripts.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_left_joins repeat-default 'b1 a1 a2 b2' 24 1 5,13,21
compare_left_joins repeat-bounded 'a1 b1 b2 a2' 24 1 1,5,9,13 --max-memory-bytes 67108864 --max-state-rows 32768
compare_left_joins repeat-parallel 'b1 a1 a2 b2' 13,14,8,18 4 1,6,13,20,21
compare_left_joins repeat-control 'a1 b1 b2 a2' 13,14,8,18 4 3,5,6,8,13,15,21,22 --no-spill
```
