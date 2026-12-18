# 0.95 Arrow join replay

**Keep both spill changes.** With 64 MiB of tracked state and 32,768 state rows, the warm median for Q9 fell 61.3% on one core and 60.2% on four. Managed worker allocation on one core dropped from 231 MB to 78 MB. Q21, which used only the small-batch change, improved 6.3% and 8.1% respectively. These results apply to the generated scale factor 0.1 inputs below.

## Where the work went

Q9 was the largest warm query in the [0.94 bounded run](adaptive-group-capacity.md#bounded-results). Its orders and partsupp builds spilled 150,000 and 80,000 rows respectively. In the first one-core baseline profile, 32,160 rows left the join chain in 4,721 batches. The next join could turn each of those small batches into eight more IPC pages. Rebuilding a hash table from a partition also created a scalar row, boxed key and duplicate list for many build rows that no probe would need.

We wanted the same verified answers, lower Q9 worker allocation and a lower Q9 warm median in both execution orders at both widths. The candidate changes two steps in the C# inner join.

1. [Combine small probe batches](../../docs/join-planning.md#packing-small-probe-batches) before distributing their rows to the spill files. The driver charges pinned input buffers and the output copy separately. Large batches pass directly to partitioning.
2. [Index one fixed-width payload](../../docs/join-planning.md#indexed-payload-replay) when the ordinary replay limits already admit the partition. The dictionary holds the last build position for each key. A circular list of positions preserves all duplicates in original order. The probe gathers from one contiguous Arrow column. It never has to keep a cursor-owned page alive in the returned result.

The index applies only to one or two integer keys with one eligible payload. Q21 uses the earlier unique-key replay for two of its joins. Its remaining join also stayed outside the new payload index. This gives a second example of the effect of packing alone. The [full run](#all-22-queries) also covers Q20, which uses the new index.

## Focused results

A is 0.94 and B is 0.95. Each worker count used A1, B1, B2, A2 order. Each invocation ran three independent cold/warm pairs for each query. Times are pooled medians in milliseconds over six samples per wheel. Pair columns compare warm medians within each execution order. First pull measures submission through the first Arrow pull on a warm worker. Cold uses a new worker. Both totals include reading all results and converting them to Python rows. Session setup, data generation, profiling and verification are outside the timer.

| Workers | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9 | 917.36 → 354.63 | -61.3% | -61.6% | -61.2% | 916.71 → 353.96 | 1,079.36 → 530.10 |
| 1 | 21 | 573.97 → 537.99 | -6.3% | -9.2% | -4.1% | 573.56 → 537.55 | 747.60 → 714.91 |
| 4 | 9 | 1,314.42 → 522.52 | -60.2% | -70.4% | -55.0% | 1,313.70 → 521.74 | 1,309.91 → 509.53 |
| 4 | 21 | 560.93 → 515.52 | -8.1% | -7.7% | -5.6% | 560.57 → 515.14 | 573.17 → 542.98 |

Profiles were collected separately after the timed actions. The following values are medians across two profiles per wheel. The first three counters are new and count work on the new paths. A zero in an older build means that path was absent. The final three columns refer to the join chain alone. Exclusive allocation covers the driving thread.

| Workers | Q | Probe rows packed | Input batches saved | Build rows indexed | Output batches | Exclusive ms | Exclusive MB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9 | 0 → 64,320 | 0 → 128 | 0 → 230,000 | 4,721.5 → 72.0 | 823.62 → 274.80 | 219.30 → 73.62 |
| 1 | 21 | 0 → 33,832 | 0 → 113 | 0 → 0 | 317.0 → 9.0 | 203.27 → 167.80 | 61.28 → 56.19 |
| 4 | 9 | 0 → 64,320 | 0 → 128 | 0 → 230,000 | 4,725.5 → 72.0 | 897.50 → 344.66 | 219.36 → 73.58 |
| 4 | 21 | 0 → 33,832 | 0 → 113 | 0 → 0 | 317.0 → 9.0 | 239.82 → 221.23 | 61.28 → 56.19 |

A separate one-core packing-only wheel ran the same three pairs once. Q9 measured 685 ms warm, with 167.07 MB allocated and 10.60 MB written. That intermediate run helps distinguish the changes but has no reverse-order replicate. The combined comparison above is stronger evidence. On four cores the two paired Q9 improvements ranged from 55.0% to 70.4%. Even after both changes, four workers took longer than one on Q9.

### Resource costs

These are the Arrow partition and replay counters, including repeated visits. The spill writer still handled the same number of rows in the focused comparisons. Smaller file sizes reflect fewer pages. The last two columns report maxima across the profiles. Tracked state and the process high-water mark measure different things.

| Workers | Q | Partition rows | Replay rows | Written bytes | Peak spill bytes | Peak state MiB | Worker high-water MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9 | 228,784 → 228,784 | 64,320 → 64,320 | 13,454,376 → 10,607,484 | 8,479,476 → 7,439,568 | 10.64 → 10.64 | 156.3 → 149.8 |
| 1 | 21 | 220,144 → 220,144 | 17,714 → 17,714 | 20,174,336 → 19,716,872 | 7,115,288 → 7,115,288 | 6.78 → 6.78 | 136.2 → 134.4 |
| 4 | 9 | 228,784 → 228,784 | 64,320 → 64,320 | 13,456,352 → 10,607,564 | 8,504,756 → 7,527,492 | 10.64 → 10.64 | 225.5 → 209.3 |
| 4 | 21 | 220,144 → 220,144 | 17,714 → 17,714 | 20,175,872 → 19,718,408 | 7,116,248 → 7,116,248 | 6.78 → 6.78 | 174.0 → 173.4 |

Managed allocation and GC here include all .NET worker threads during the separate profile. Counts can be fractional because the table shows medians. Q21's GC pauses rose slightly at both widths.

| Workers | Q | Allocated MB | GC pause ms | Gen 0 | Gen 1 | Gen 2 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9 | 230.96 → 78.13 | 167.21 → 30.69 | 38.0 → 18.0 | 27.0 → 16.5 | 17.0 → 15.0 |
| 1 | 21 | 223.02 → 217.80 | 40.57 → 41.47 | 36.0 → 36.0 | 32.5 → 32.5 | 30.0 → 30.5 |
| 4 | 9 | 231.15 → 78.16 | 180.60 → 43.39 | 38.0 → 17.0 | 28.5 → 16.0 | 18.0 → 13.5 |
| 4 | 21 | 237.78 → 232.58 | 51.21 → 51.54 | 37.0 → 37.0 | 35.0 → 36.0 | 34.0 → 34.0 |

## All 22 queries

The [matrix runner](run_tpch_matrix.py) ran one client in A1, B1, B2, A2 order. Each invocation ran two cold/warm pairs per query, giving four samples per wheel. DuckDB supplied the reference answers. The [comparison checks](compare-tpch.md) also verify input identity, settings, SQL and result digests. We kept every sample.

- **Bounded** uses one core and one thread per engine, 64 MiB tracked state, 32,768 state rows and a 1 GiB spill quota. The focused comparisons used these limits at one and four workers with matching CPU counts.
- **Parallel** uses four cores and four threads per engine, 256 MiB tracked state and one million state rows, with spill disabled. Neither new path can run under those settings.

Each total sums per-query medians in milliseconds. The final column lists every warm slowdown seen in both execution orders, including small differences.

| Mode | Warm A → B | Change | Cold A → B | Change | Warm regressions in both orders |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 4,673.48 → 4,061.14 | -13.1% | 8,331.65 → 7,797.95 | -6.4% | 4, 6, 7, 12, 17, 18 |
| parallel | 1,458.43 → 1,452.06 | -0.4% | 4,974.72 → 4,885.98 | -1.8% | 8, 21 |

The following table sums per-query profile medians for managed allocation, GC pauses and cumulative writes. Peak columns show the largest individual value across queries and invocations. All final tracked query memory and spill reservations were zero.

| Mode | Allocated MB | GC pause ms | Peak state MiB | Written MB | Peak live spill MB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 1,152.6 → 971.5 | 571.5 → 430.6 | 19.0 → 19.0 | 56.9 → 53.5 | 8.5 → 7.7 | 191.2 → 185.4 |
| parallel | 345.3 → 345.1 | 208.0 → 199.3 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 250.9 → 231.2 |

Q9 saved 566 ms of the 612 ms reduction in the bounded warm sum. Q20 indexed 54,539 build rows. Its warm median fell 14.6% and its worker allocation fell from 131 to 108 MB. Q21 improved 4.2% overall but its second pair rose 0.2%. In this matrix only Q9, Q20 and Q21 combined probe batches. Only Q9 and Q20 indexed payloads.

Six bounded queries ran slower in both orders. The largest warm increases were Q18 (+28.04 ms) and Q17 (+11.52 ms). Q13 had the largest cold increase (+27.67 ms). Q18 is now the largest bounded warm query at 610 ms. Its first candidate profile spent 527 ms and 161 MB of driving-thread allocation in the busiest scan pipeline. The partial reducer combined 592,388 overflow rows into 147,952 partials, with 9.47 MB of spill writes across the query. Investigate sorting and merging those partials while preserving decimal precision and handling changes in key order.

The four-core comparison without spill showed little total change. The sum of warm medians fell 0.4% and the cold sum fell 1.8%. Q21 rose 14.85 ms warm and Q8 rose 6.29 ms, both in the same direction across orders. Q9 fell 12.76 ms. No adaptive packing or indexed replay occurred in this mode. These timings do not demonstrate an improvement to memory-only execution.

### Per-query observations

Times are in milliseconds. A ratio above one means the candidate took longer. Pair percentages compare warm medians within each execution order.

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 277.37 → 270.10 | -7.27 | 0.974 | +1.5% | -4.8% | 276.78 → 269.52 | 453.32 → 431.26 | -22.05 | 0.951 |
| 2 | 70.24 → 68.90 | -1.33 | 0.981 | +0.2% | -3.3% | 69.68 → 68.37 | 243.49 → 242.56 | -0.92 | 0.996 |
| 3 | 97.98 → 95.70 | -2.27 | 0.977 | +3.0% | -4.6% | 97.49 → 95.22 | 270.75 → 271.25 | +0.50 | 1.002 |
| 4 | 159.47 → 162.61 | +3.15 | 1.020 | +2.9% | +3.0% | 159.09 → 162.25 | 321.63 → 325.00 | +3.37 | 1.010 |
| 5 | 106.64 → 106.31 | -0.33 | 0.997 | -0.8% | +2.3% | 106.24 → 105.89 | 282.01 → 280.06 | -1.96 | 0.993 |
| 6 | 34.63 → 35.67 | +1.04 | 1.030 | +1.3% | +3.3% | 34.39 → 35.29 | 174.42 → 184.22 | +9.80 | 1.056 |
| 7 | 87.68 → 90.83 | +3.15 | 1.036 | +3.5% | +1.8% | 87.23 → 90.41 | 260.01 → 269.87 | +9.85 | 1.038 |
| 8 | 92.14 → 95.12 | +2.97 | 1.032 | +5.8% | -1.1% | 91.72 → 94.69 | 274.74 → 274.03 | -0.71 | 0.997 |
| 9 | 926.04 → 360.34 | -565.70 | 0.389 | -60.4% | -61.5% | 925.38 → 359.70 | 1,098.45 → 551.03 | -547.41 | 0.502 |
| 10 | 226.33 → 226.21 | -0.12 | 0.999 | +4.1% | -1.7% | 225.79 → 225.70 | 396.69 → 403.18 | +6.49 | 1.016 |
| 11 | 40.79 → 41.15 | +0.37 | 1.009 | +2.2% | -1.7% | 37.49 → 37.96 | 198.07 → 206.14 | +8.07 | 1.041 |
| 12 | 59.59 → 61.17 | +1.58 | 1.026 | +0.5% | +4.6% | 59.22 → 60.76 | 211.42 → 223.34 | +11.92 | 1.056 |
| 13 | 232.72 → 238.21 | +5.49 | 1.024 | +8.7% | -2.1% | 232.29 → 237.78 | 365.01 → 392.68 | +27.67 | 1.076 |
| 14 | 83.37 → 84.33 | +0.96 | 1.011 | +3.3% | -1.3% | 82.94 → 83.92 | 241.97 → 246.30 | +4.33 | 1.018 |
| 15 | 50.78 → 53.11 | +2.32 | 1.046 | +8.9% | -3.0% | 50.36 → 52.66 | 217.96 → 220.15 | +2.20 | 1.010 |
| 16 | 116.79 → 113.98 | -2.81 | 0.976 | -2.3% | -2.2% | 114.70 → 111.92 | 274.09 → 274.55 | +0.46 | 1.002 |
| 17 | 157.22 → 168.74 | +11.52 | 1.073 | +7.3% | +6.3% | 156.79 → 168.32 | 314.59 → 333.96 | +19.37 | 1.062 |
| 18 | 581.75 → 609.79 | +28.04 | 1.048 | +3.6% | +4.9% | 581.31 → 607.85 | 775.20 → 793.78 | +18.58 | 1.024 |
| 19 | 84.13 → 82.42 | -1.71 | 0.980 | -1.5% | -2.0% | 83.71 → 82.04 | 252.78 → 251.01 | -1.77 | 0.993 |
| 20 | 476.89 → 407.35 | -69.54 | 0.854 | -15.1% | -14.0% | 476.53 → 406.98 | 653.81 → 591.92 | -61.89 | 0.905 |
| 21 | 572.35 → 548.10 | -24.26 | 0.958 | -7.8% | +0.2% | 571.96 → 547.66 | 738.38 → 713.19 | -25.20 | 0.966 |
| 22 | 138.59 → 141.01 | +2.42 | 1.017 | -0.3% | +7.3% | 138.20 → 140.64 | 312.88 → 318.47 | +5.59 | 1.018 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 80.24 → 91.61 | +11.37 | 1.142 | +29.5% | -7.4% | 79.94 → 91.24 | 220.75 → 218.21 | -2.54 | 0.988 |
| 2 | 40.49 → 28.29 | -12.20 | 0.699 | -31.1% | -16.3% | 40.14 → 27.94 | 196.09 → 193.23 | -2.86 | 0.985 |
| 3 | 50.67 → 51.82 | +1.14 | 1.023 | -8.8% | +5.0% | 50.43 → 51.54 | 219.29 → 220.94 | +1.64 | 1.007 |
| 4 | 30.40 → 24.61 | -5.79 | 0.810 | -14.1% | -16.9% | 30.24 → 24.44 | 179.55 → 179.38 | -0.17 | 0.999 |
| 5 | 62.14 → 56.44 | -5.70 | 0.908 | +1.1% | -9.3% | 61.94 → 56.24 | 233.03 → 221.97 | -11.07 | 0.953 |
| 6 | 35.54 → 27.28 | -8.26 | 0.767 | -15.9% | -18.2% | 35.37 → 27.12 | 173.60 → 167.37 | -6.23 | 0.964 |
| 7 | 49.15 → 46.37 | -2.78 | 0.943 | +0.2% | -5.2% | 48.96 → 46.15 | 237.00 → 231.62 | -5.39 | 0.977 |
| 8 | 50.93 → 57.22 | +6.29 | 1.124 | +2.8% | +17.2% | 50.74 → 57.04 | 243.32 → 235.51 | -7.81 | 0.968 |
| 9 | 120.63 → 107.87 | -12.76 | 0.894 | -10.6% | -11.2% | 120.10 → 107.27 | 268.06 → 267.42 | -0.64 | 0.998 |
| 10 | 99.66 → 90.76 | -8.91 | 0.911 | -15.9% | -3.7% | 99.31 → 90.45 | 266.67 → 258.06 | -8.61 | 0.968 |
| 11 | 38.71 → 35.19 | -3.53 | 0.909 | +9.2% | -23.5% | 35.08 → 31.45 | 199.89 → 195.62 | -4.27 | 0.979 |
| 12 | 61.31 → 54.85 | -6.46 | 0.895 | -0.5% | -12.4% | 61.14 → 54.67 | 220.37 → 215.73 | -4.64 | 0.979 |
| 13 | 68.97 → 73.75 | +4.78 | 1.069 | -8.8% | +15.5% | 68.80 → 73.56 | 187.17 → 191.74 | +4.57 | 1.024 |
| 14 | 69.68 → 68.56 | -1.12 | 0.984 | +14.5% | -8.4% | 69.50 → 68.38 | 215.82 → 207.88 | -7.94 | 0.963 |
| 15 | 39.86 → 35.52 | -4.34 | 0.891 | -0.2% | -11.6% | 39.66 → 35.33 | 210.36 → 204.11 | -6.26 | 0.970 |
| 16 | 38.09 → 38.87 | +0.79 | 1.021 | +6.7% | -8.1% | 36.08 → 36.64 | 199.60 → 192.41 | -7.19 | 0.964 |
| 17 | 112.42 → 111.26 | -1.15 | 0.990 | +4.4% | -13.1% | 112.23 → 111.08 | 262.92 → 258.78 | -4.14 | 0.984 |
| 18 | 67.81 → 81.22 | +13.41 | 1.198 | -13.9% | +32.5% | 67.51 → 80.92 | 253.25 → 243.79 | -9.46 | 0.963 |
| 19 | 70.75 → 70.85 | +0.10 | 1.001 | -9.3% | +10.7% | 70.56 → 70.68 | 233.56 → 226.66 | -6.89 | 0.970 |
| 20 | 64.35 → 69.86 | +5.51 | 1.086 | -9.6% | +31.1% | 64.18 → 69.70 | 252.15 → 244.72 | -7.43 | 0.971 |
| 21 | 157.38 → 172.24 | +14.85 | 1.094 | +5.3% | +10.8% | 157.16 → 172.03 | 293.75 → 296.80 | +3.05 | 1.010 |
| 22 | 49.23 → 57.62 | +8.38 | 1.170 | +32.3% | -11.1% | 49.00 → 57.40 | 208.51 → 214.05 | +5.54 | 1.027 |

## Earlier four-core regressions

The [0.94 recheck](adaptive-group-capacity.md#current-wheels-with-spill-disabled) found Q17 and Q22 slower in both execution orders with spill disabled. We tested the same earlier **0.93 → 0.94** wheels on a different set of four cores. Each condition ran four cold/warm pairs per invocation for eight samples per wheel. DuckDB and the .NET processor count stayed at four. We varied the Parquet and execution limits independently, keeping four logical CPUs available. Each row describes a separate wheel comparison.

| Execution / Parquet | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Allocated MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 / 4 | 17 | 97.23 → 106.71 | +9.8% | -0.4% | +12.4% | 97.02 → 106.51 | 266.56 → 273.47 | 8.56 → 8.56 |
| 4 / 4 | 22 | 50.97 → 46.90 | -8.0% | +0.7% | -8.6% | 50.76 → 46.67 | 216.11 → 215.33 | 7.22 → 7.16 |
| 4 / 1 | 17 | 133.41 → 142.89 | +7.1% | +19.6% | -3.5% | 133.22 → 142.69 | 292.15 → 274.90 | 8.47 → 9.05 |
| 4 / 1 | 22 | 59.87 → 47.16 | -21.2% | -27.7% | -13.2% | 59.59 → 46.91 | 215.21 → 213.92 | 7.18 → 7.18 |
| 1 / 4 | 17 | 88.09 → 103.31 | +17.3% | +20.1% | +5.5% | 87.88 → 103.09 | 253.33 → 254.19 | 8.43 → 8.43 |
| 1 / 4 | 22 | 54.50 → 44.68 | -18.0% | -5.6% | -21.6% | 54.27 → 44.43 | 216.20 → 223.00 | 7.16 → 7.16 |

Q17 had a higher pooled warm median in all three configurations. Both orders were slower with one execution worker and four Parquet readers. Reducing compute parallelism alone did not remove this difference. The all-four comparison showed essentially unchanged allocation and opposite directions across orders. Q22 reversed its earlier slowdown in the pooled results for all three configurations, with both orders faster in the two reduced-width checks. Neither setting consistently explained both queries. We left defaults unchanged and kept Q17 open for a scan-level investigation.

### Current wheels on the alternate cores

We repeated Q8 and Q21 on **0.94 → 0.95** using the same four alternate cores with both limits set to four, eight samples per wheel and spill disabled. These queries were slower in both orders on the original four cores.

| Execution / Parquet | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Allocated MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 / 4 | 8 | 58.45 → 64.23 | +9.9% | +8.8% | +3.8% | 58.23 → 63.96 | 232.58 → 245.75 | 7.63 → 7.61 |
| 4 / 4 | 21 | 161.97 → 156.28 | -3.5% | -4.8% | -3.8% | 161.75 → 156.07 | 310.80 → 296.27 | 71.01 → 70.98 |

Q8 was slower in both orders on the second set of cores as well. The pooled increase was 5.78 ms (+9.9%) with nearly unchanged worker allocation. Q21 improved 3.5% on the repeat, reversing the earlier result. Q8 remains an open regression on the no-spill path. Further work should compare its scan and join timings separately. The current measurements do not identify a cause.

## Resource supervision

[Local supervision](../../scripts/ci/watch_resources.py) sampled the child process tree, including Python and DuckDB. The reported peaks can miss short spikes. Adding process RSS can double-count shared pages. Resource minima cover the relevant invocations. The final four rows cover the alternate cores.

| Condition | Peak sampled tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Focus, one worker | 571.1 | 100.9 | 465.5 |
| Focus, four workers | 575.1 | 101.3 | 465.4 |
| bounded | 595.4 | 101.0 | 465.3 |
| parallel | 600.5 | 101.4 | 465.1 |
| Earlier wheels, 4 / 4 | 573.8 | 101.4 | 465.1 |
| Earlier wheels, 4 / 1 | 573.6 | 101.3 | 465.1 |
| Earlier wheels, 1 / 4 | 574.1 | 101.2 | 465.1 |
| Current wheels, 4 / 4 | 573.9 | 101.5 | 464.9 |

## Verification

The Release build passed 2,902 native tests. The installed wheel passed 1,976 Python tests. The [native cases](../../tests/QEngine.Tests/ArrowJoinSpillTests.cs) check nanosecond timestamps, exact floating-point bit patterns, build order, cancellation, early disposal and a disk quota failure while draining a combined probe batch. [Python coverage](../../tests/joins/test_join_replay.py) includes nullable integer and composite keys, duplicate matches across frames, Decimal128 payloads and fallback for multiple payloads, tight budgets, variable widths, outer joins and a skewed key. Ruff and both mypy checks passed.

Classic Spark checks passed on 3.5.8 with Java 17 (42) and 4.3.0 with Java 21 (46). The [installation rehearsal](../../docs/query-api-audit.md#upgrade-and-rollback-rehearsal) covered 0.94 → 0.95 → 0.94 on CPython 3.10.20 with PyArrow 18.0.0. Checking the rolled-back worker against the newer wheel failed as expected. All data tests used generated inputs and disposable local storage in loopback-only network namespaces.

## Reproduce the comparisons

Follow the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0, PyArrow 26.0.1, pandas 3.1.1 and Polars 2.2.0. Install each Release wheel in a separate virtual environment. These development wheels all carry package version 0.88.0. The hashes identify the archives used here. Rebuilding can change an archive hash.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.93 | `204dbeafc3da63912353ffa941cf63f5394a5bb3` | `e423c40edc373bc6c0376c8e6d202c7902d92ba1402cecc33475aecbd58166ce` |
| 0.94 | `c7f41eea958861cfb668acf2d83420258c7fc355` | `56ca668d4d16e3fdae317d15b961aae5423f0caa08e097765dbd00c110b1df08` |
| Packing only | `6d6db27742a1a2f9b386cca78a60d746749fd1ee` | `95fe39516a274cabde32bfa10a89049802bcf92922a0fea34a5f9bfe62eec5d3` |
| 0.95 | `1c7e62f1ac24f02e00fafd9722db8703616c17b9` | `ec45c2958dcc324615b6c7e00f2294d3eefe2075973f8361410614e693c0797b` |

The [TPC-H-derived driver](tpch.md) regenerated the SF 0.1 inputs on every invocation. Lineitem had 600,572 rows in 19 row groups with SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. Results cover one local client on an AMD Ryzen Threadripper 3970X. They do not establish performance on production data, larger scale factors or concurrent workloads.

Set `PRE`, `A`, `PACK` and `B` to absolute Python executable paths in the four environments above. Keep interpreter symlinks intact. Choose available logical CPUs on separate physical cores. Keep the raw reports private.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(24 25 26 27)
other=28,29,30,31
supervise_query_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh "$@"
}

run_queries() {
  local id=$1 py=$2 affinity=$3 width=$4
  shift 4
  export DOTNET_PROCESSOR_COUNT=$width
  supervise_query_run "$id" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 \
    --phase-timings --duckdb-threads "$width" "$@" \
    --output "$out/$id.json" >"$out/$id.log"
}

compare_queries() {
  local name=$1 earlier=$2 later=$3
  shift 3
  local run py pair
  for run in a1 b1 b2 a2; do
    py=$earlier
    if [[ $run == b* ]]; then py=$later; fi
    run_queries "$name-$run" "$py" "$@"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json" >/dev/null
  done
}

limits=(--max-memory-bytes 67108864 --max-state-rows 32768 --queries 9,21 --runs 3)
run_queries packing "$PACK" "${cpus[0]}" 1 --execution-parallelism 1 \
  --parquet-parallelism 1 "${limits[@]}"
for width in 1 4; do
  affinity=$(IFS=,; echo "${cpus[*]:0:width}")
  compare_queries "focus$width" "$A" "$B" "$affinity" "$width" \
    --execution-parallelism "$width" --parquet-parallelism "$width" "${limits[@]}"
done
for mode in bounded parallel; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
for widths in '4 4' '4 1' '1 4'; do
  set -- $widths
  compare_queries "control-$1-$2" "$PRE" "$A" "$other" 4 --queries 17,22 \
    --no-spill --runs 4 --execution-parallelism "$1" --parquet-parallelism "$2"
done
compare_queries current "$A" "$B" "$other" 4 --queries 8,21 --no-spill \
  --runs 4 --execution-parallelism 4 --parquet-parallelism 4
```
