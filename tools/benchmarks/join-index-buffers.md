# Reusing index buffers in a spilled join

**The [final build](#single-worker-policy) cut managed allocation on Q9 by about 18% when it spilled on a single worker.** At scale factor 0.25 the worker allocated about 23 MB less per query and warm medians fell 7.3% and 2.6% in two comparisons. The tracked memory peak barely changed. Three of four early comparisons with four workers slowed down, so reuse requires both parallelism settings to be one. Elapsed time across all 22 queries varied with the limits.

## What the profile showed

The [previous Q9 study](adaptive-join-partitions.md) enabled indexed replay for 375,000 orders and 200,000 supply costs. With a 32,768-row cap this still required building 24 indexes in succession. The goal here was to reduce worker allocation on Q9 without changing row or memory limits, spill layout, or the amount of data read. A secondary question was whether this would explain the slower four-worker result.

A separate diagnostic build timed 1,440 calls to the Arrow writer and 1,488 reader calls including end-of-stream checks at SF 0.25. Median cumulative time per query was 43 ms writing and 20 ms reading with one worker, then 51 and 26 ms with four. Staging, including the writes, took 154 and 224 ms. Loading and indexing the build partitions, including the build reads, took 49 and 81 ms and allocated 26.6 MB on the execution thread. These timers overlap. Each median uses three warm runs and one profile. The diagnostic build is excluded from every comparison below.

The [new reader](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) reuses the storage for one partition at a time. It still rereads each partition's own Arrow frames and rebuilds the dictionary and duplicate chains. This avoids a fresh dictionary, link array, value array and validity bitmap for similar-sized partitions. The [replay rules](../../docs/join-planning.md#indexed-payload-replay) retain the earlier limits, check each actual partition and drop storage before fallback. Tests keep previous output alive, change null positions and partition sizes, and cancel the reader after reuse starts.

## Paired Q9 and Q21 measurements

A is the adaptive build. B adds buffer reuse at all parallelism settings. C limits reuse to one execution worker and one Parquet reader. The initial measurements below compare A and B. The [final comparison](#single-worker-policy) tests A against C. A/A runs the identical A wheel under both labels. At scale factor (SF) 0.25 the generated Parquet input includes 1,499,579 line items. At SF 0.1 it includes 600,572. Every Q9 run returned 175 rows. DuckDB verified every result.

Tight limits use 64 MiB of tracked memory and 32,768 state rows. The defaults use 256 MiB and 1,000,000 state rows. Both allow 1 GiB of spill. All rows in this table use tight limits except those marked default. Cold includes startup. Warm repeats the query on the same worker. Both end after Python row collection. Each change compares pooled medians. The two pairs compare the first and last two invocations separately. Negative values indicate lower time. Sibling load is the highest average utilization of any paired SMT thread during an invocation.

| Builds | Workers | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | 0.25 | Q9 | 650.47 → 653.01 | +0.4% | -0.9% | +0.8% | 829.47 → 825.17 | 6.0% |
| A/B | 1 | 0.25 | Q9 | 701.11 → 683.92 | -2.5% | <0.1% drop | -8.8% | 876.78 → 895.46 | 9.7% |
| A/B repeat | 1 | 0.25 | Q9 | 693.27 → 650.84 | -6.1% | -8.3% | -1.4% | 865.81 → 837.99 | 4.0% |
| A/A | 4 | 0.25 | Q9 | 872.26 → 984.94 | +12.9% | +23.8% | +11.7% | 1,153.07 → 970.95 | 26.0% |
| A/B | 4 | 0.25 | Q9 | 979.46 → 1,108.26 | +13.1% | +16.1% | +3.6% | 1,171.59 → 1,261.54 | 16.3% |
| A/A repeat | 4 | 0.25 | Q9 | 927.34 → 927.88 | +0.1% | -9.4% | +6.5% | 1,244.00 → 1,197.37 | 17.0% |
| A/B repeat | 4 | 0.25 | Q9 | 975.89 → 1,144.45 | +17.3% | +9.7% | +26.3% | 1,127.20 → 1,240.68 | 8.5% |
| A/B alone 1 | 4 | 0.25 | Q9 | 1,022.28 → 1,123.54 | +9.9% | +29.5% | +1.9% | 1,108.14 → 1,078.42 | 26.1% |
| A/B alone 2 | 4 | 0.25 | Q9 | 949.63 → 916.68 | -3.5% | -16.2% | +9.5% | 1,214.74 → 992.66 | 9.4% |
| A/B default | 1 | 0.25 | Q9 | 475.52 → 480.11 | +1.0% | -2.1% | +0.7% | 636.27 → 642.94 | 8.6% |
| A/B default 2 | 1 | 0.25 | Q9 | 489.50 → 506.81 | +3.5% | +3.7% | +3.4% | 653.50 → 668.16 | 5.7% |
| A/B default 3 | 1 | 0.25 | Q9 | 486.27 → 497.09 | +2.2% | -2.5% | +6.3% | 658.57 → 660.15 | 5.5% |
| A/B | 1 | 0.1 | Q9 | 273.45 → 270.66 | -1.0% | -1.1% | +9.1% | 451.66 → 470.53 | 18.4% |
| A/B | 1 | 0.1 | Q21 | 206.33 → 207.33 | +0.5% | -0.4% | +3.9% | 374.64 → 386.17 | 18.4% |
| A/B | 4 | 0.1 | Q9 | 422.33 → 372.40 | -11.8% | +9.1% | -17.0% | 446.71 → 474.31 | 21.8% |
| A/B | 4 | 0.1 | Q21 | 254.20 → 223.57 | -12.1% | -17.7% | +15.0% | 390.02 → 412.61 | 21.8% |

The first two four-worker comparisons both slowed down. The first slowdown measured 13.1%. With the order reversed on another set of cores it measured 17.3%. A/A measured +12.9% and +0.1% respectively. The last two comparisons ran back to back on a third set of cores with no other local test suites or builds running. Of these, the first comparison was 9.9% slower, the second 3.5% faster. Only one of those four pairs favored reuse. Sibling load and the A/A changes make the size of the penalty uncertain.

The smaller four-worker Q9 and Q21 comparisons changed direction by run order. With one worker Q9 took 1.0% less time and Q21 took 0.5% more. With default limits at SF 0.25, Q9 did not spill and warm medians rose by 1.0%, 3.5% and 2.2%. The tested optimization never runs on this resident path.

## Worker costs

Phase timings come from warm samples. A separate profile on the last worker of each invocation measures worker CPU, managed allocation and GC pauses. The tracked peak covers the query's accounts. The worker peak covers its process lifetime, including runtime and native memory. RSS is the maximum sampled process-tree size in MiB, including the driver, input generation and DuckDB. These scopes differ.

| Workers | SF | Query | First pull ms | Python ms | CPU ms | Allocated MB | GC pause ms | Tracked MiB | Worker peak MiB | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 0.25 | Q9 | 700.38 → 683.15 | 0.39 → 0.37 | 713.28 → 667.80 | 126.58 → 103.27 | 60.04 → 54.47 | 5.14 → 5.14 | 132.83 → 133.71 | 723.1 |
| 1 repeat | 0.25 | Q9 | 692.62 → 650.19 | 0.37 → 0.35 | 673.77 → 650.56 | 126.53 → 103.28 | 53.83 → 53.10 | 5.14 → 5.14 | 144.05 → 137.15 | 640.8 |
| 4 | 0.25 | Q9 | 978.72 → 1,107.24 | 0.38 → 0.51 | 1,310.88 → 1,770.56 | 126.87 → 103.25 | 65.10 → 78.76 | 5.15 → 5.17 | 243.64 → 213.08 | 737.8 |
| 4 repeat | 0.25 | Q9 | 974.92 → 1,143.69 | 0.44 → 0.41 | 1,331.06 → 1,746.39 | 126.83 → 103.45 | 73.49 → 76.12 | 5.16 → 5.13 | 234.31 → 237.66 | 640.9 |
| 4 alone 1 | 0.25 | Q9 | 1,021.59 → 1,122.79 | 0.47 → 0.34 | 1,249.50 → 1,534.19 | 126.90 → 103.41 | 72.70 → 75.35 | 5.15 → 5.18 | 227.12 → 213.66 | 641.2 |
| 4 alone 2 | 0.25 | Q9 | 948.76 → 915.73 | 0.39 → 0.40 | 1,111.40 → 1,242.03 | 126.83 → 103.68 | 67.91 → 67.41 | 5.13 → 5.18 | 223.76 → 225.51 | 641.8 |
| 1 default | 0.25 | Q9 | 465.51 → 479.42 | 0.38 → 0.35 | 519.16 → 486.43 | 74.79 → 74.79 | 10.84 → 10.11 | 83.51 → 83.51 | 165.58 → 187.91 | 638.6 |
| 1 default 2 | 0.25 | Q9 | 488.83 → 506.10 | 0.36 → 0.37 | 487.72 → 509.82 | 74.77 → 74.76 | 10.30 → 9.72 | 83.51 → 83.51 | 188.73 → 189.98 | 639.0 |
| 1 default 3 | 0.25 | Q9 | 485.50 → 496.37 | 0.35 → 0.34 | 488.82 → 483.00 | 74.78 → 74.78 | 10.87 → 11.42 | 83.51 → 83.51 | 190.37 → 190.44 | 637.9 |
| 1 | 0.1 | Q9 | 272.68 → 269.86 | 0.39 → 0.38 | 278.25 → 264.65 | 50.06 → 40.95 | 18.32 → 18.99 | 3.57 → 3.57 | 139.45 → 137.52 | 562.3 |
| 1 | 0.1 | Q21 | 205.63 → 206.92 | 0.08 → 0.08 | 206.07 → 206.64 | 70.94 → 70.88 | 13.93 → 13.87 | 2.54 → 2.54 | 115.13 → 114.82 | 562.3 |
| 4 | 0.1 | Q9 | 421.61 → 371.65 | 0.38 → 0.37 | 616.03 → 423.93 | 50.17 → 41.12 | 26.73 → 24.28 | 3.56 → 3.59 | 199.34 → 191.04 | 566.1 |
| 4 | 0.1 | Q21 | 253.73 → 223.10 | 0.09 → 0.08 | 278.43 → 301.76 | 71.05 → 71.10 | 14.98 → 14.90 | 2.54 → 2.54 | 157.85 → 158.85 | 566.1 |

At SF 0.25 on one worker the first comparison rebuilt 526,561 of 575,000 rows in reused buffers. Allocation fell from 126.58 to 103.27 MB. The repeat saved 23.25 MB. The first pair of profiles still recorded 38 generation-two collections per query on both builds. Cumulative allocation and peak memory measure different costs. The tracked peak in both one-worker comparisons remained 5.14 MiB.

All large Q9 spills still wrote 48 runs. Writes moved from 26,514,060 to 26,514,140 bytes in the first one-core comparison. Small differences in frame sizes also occur across invocations of a single wheel. Q21 used no payload index and wrote 10,571,992 bytes in 52 runs at SF 0.1. At default limits Q9 stayed resident with a tracked peak of 83.51 MiB. Its first comparison showed 22.33 MiB higher peak worker memory. The two repeats showed increases of 1.25 and 0.07 MiB.

DuckDB took 121.44 ms with one thread and 63.84 ms with four on the initial large B inputs. Both engines collected results into Python rows. Resource limits differ and substantial performance gaps remain.

## Probe density and duplicate keys

The [join driver](join_partition_keys.py) checks the result schema, row count and two sums against DuckDB. Single-key builds have 150,000 rows. Paired keys have 80,000. Case names give the probe count and number of distinct probes. Timings measure warm collection into Arrow. The final column gives the median number of rows indexed in reused storage. Each unchanged control ran on the same core as its comparison.

| Core | Case | A/A change | Warm ms | Change | Pair 1 | Pair 2 | Allocated MB | GC pause ms | Reused rows |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 24 | single-32000-29000 | +7.1% | 79.94 → 79.69 | -0.3% | +3.5% | -3.6% | 19.52 → 13.81 | 5.46 → 10.56 | 131,250 |
| 24 | pairs-32000-4300 | -3.1% | 86.42 → 95.70 | +10.7% | +18.2% | -0.6% | 19.03 → 15.75 | 8.42 → 13.97 | 70,078 |
| 24 | pairs-32000-32000 | +8.5% | 88.70 → 87.66 | -1.2% | -2.3% | -1.3% | 19.23 → 15.80 | 7.70 → 11.58 | 70,053 |
| 24 | pairs-80000-80000 | -3.7% | 108.22 → 108.68 | +0.4% | +6.6% | -2.9% | 22.26 → 18.89 | 9.84 → 13.23 | 70,029 |
| 24 | single-6000-6000 | -3.3% | 71.12 → 70.43 | -1.0% | -7.1% | -1.3% | 18.20 → 12.49 | 5.78 → 3.13 | 131,250 |
| 25 | single-32000-29000 | -18.2% | 79.10 → 83.20 | +5.2% | +6.2% | +4.7% | 19.52 → 13.81 | 5.80 → 8.30 | 131,250 |
| 25 | pairs-32000-4300 | +2.8% | 85.62 → 85.37 | -0.3% | +0.6% | -0.5% | 19.22 → 15.72 | 7.44 → 11.00 | 70,008 |
| 25 | pairs-32000-32000 | +1.8% | 87.27 → 86.67 | -0.7% | +0.7% | -2.9% | 19.16 → 15.76 | 6.16 → 11.45 | 69,946 |
| 25 | pairs-80000-80000 | -2.4% | 107.41 → 107.58 | +0.2% | -2.8% | +0.9% | 22.40 → 18.90 | 7.40 → 12.05 | 70,064 |
| 25 | single-6000-6000 | -4.8% | 70.20 → 71.21 | +1.4% | +6.5% | +1.1% | 18.20 → 12.49 | 5.86 → 1.88 | 131,250 |

The five cases used 15–31% less managed memory on both cores. GC pauses often rose on paired keys. The case with 4,300 distinct probes rose 10.7% on core 24, then fell 0.3% on core 25. The single-key case with 29,000 distinct probes slowed 5.2% on core 25 after a 0.3% reduction on core 24. The unchanged control on core 25 moved by 18.2% for that case.

## All 22 queries

One worker at SF 0.1. The totals below sum warm medians across queries. Individual cells show A → B in ms. **↑** marks a slowdown in both pairs even when small.

| Limits | A ms | B ms | Change |
| --- | ---: | ---: | ---: |
| Tight | 2,640.71 | 2,705.06 | +2.4% |
| Tight repeat | 2,518.69 | 2,556.83 | +1.5% |
| Default | 2,307.71 | 2,333.46 | +1.1% |
| Default repeat | 2,212.10 | 2,238.23 | +1.2% |
| Spill disabled | 1,517.17 | 1,557.91 | +2.7% |
| Spill disabled repeat | 1,568.42 | 1,548.19 | -1.3% |

Only Q9 and Q20 reused buffers at SF 0.1, both with tight limits. Q20 allocated 29.84 → 27.11 MB, then 29.84 → 27.15 MB on the repeat. Warm time moved by −4.4% and +0.4%. The small Q9 ran 4.8% and 2.7% slower within the suite despite the lower allocations. Neither comparison establishes a suite-wide speedup.

Q2 slowed in both orders in both tight comparisons. Q17 and Q19 slowed 19.0% and 19.9% initially, then improved by 1.0% and 0.4% on the repeat. At the defaults Q1 and Q18 slowed in both orders both times. Q13's 15.5% increase at the defaults changed to a 0.7% decrease. No query was slower in both orders in both comparisons with spill disabled. The [roadmap](../../docs/roadmap.md#analytical-execution-after-milestone-098) tracks the outstanding checks.

| Query | Tight | Tight repeat | Default | Default repeat | Spill disabled | Spill disabled repeat |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 186.98 → 184.45 (-1.4%) | 178.98 → 189.87 (+6.1%) **↑** | 182.11 → 205.77 (+13.0%) **↑** | 179.99 → 185.79 (+3.2%) **↑** | 99.65 → 103.75 (+4.1%) **↑** | 103.09 → 105.36 (+2.2%) |
| Q2 | 68.18 → 72.40 (+6.2%) **↑** | 66.20 → 67.53 (+2.0%) **↑** | 73.94 → 72.90 (-1.4%) | 69.58 → 70.90 (+1.9%) | 26.59 → 27.27 (+2.6%) **↑** | 27.16 → 27.07 (-0.3%) |
| Q3 | 108.51 → 101.89 (-6.1%) | 96.78 → 95.24 (-1.6%) | 96.73 → 98.87 (+2.2%) **↑** | 99.61 → 98.63 (-1.0%) | 61.11 → 64.82 (+6.1%) **↑** | 65.87 → 65.07 (-1.2%) |
| Q4 | 106.33 → 103.80 (-2.4%) | 98.04 → 101.08 (+3.1%) **↑** | 48.27 → 47.83 (-0.9%) | 45.48 → 45.53 (+0.1%) | 29.19 → 29.61 (+1.4%) | 30.52 → 30.41 (-0.4%) |
| Q5 | 110.09 → 110.89 (+0.7%) | 108.53 → 107.84 (-0.6%) | 116.44 → 109.53 (-5.9%) | 111.33 → 108.34 (-2.7%) | 64.92 → 66.42 (+2.3%) | 66.07 → 69.42 (+5.1%) **↑** |
| Q6 | 36.78 → 39.94 (+8.6%) | 35.21 → 35.11 (-0.3%) | 36.59 → 37.14 (+1.5%) | 35.76 → 37.12 (+3.8%) **↑** | 35.34 → 36.29 (+2.7%) | 36.13 → 35.97 (-0.4%) |
| Q7 | 93.88 → 91.93 (-2.1%) | 90.01 → 90.32 (+0.3%) | 94.28 → 92.19 (-2.2%) | 87.29 → 91.46 (+4.8%) **↑** | 61.68 → 61.81 (+0.2%) | 60.63 → 62.54 (+3.1%) **↑** |
| Q8 | 100.99 → 103.52 (+2.5%) | 90.39 → 94.27 (+4.3%) **↑** | 102.01 → 98.39 (-3.5%) | 93.72 → 100.31 (+7.0%) **↑** | 74.76 → 78.02 (+4.4%) **↑** | 74.61 → 74.41 (-0.3%) |
| Q9 | 262.26 → 274.83 (+4.8%) | 258.65 → 265.60 (+2.7%) | 229.80 → 228.77 (-0.4%) | 218.07 → 217.76 (-0.1%) | 135.39 → 140.89 (+4.1%) | 147.06 → 139.76 (-5.0%) |
| Q10 | 236.79 → 239.13 (+1.0%) | 212.51 → 221.89 (+4.4%) | 210.89 → 206.79 (-1.9%) | 204.71 → 206.67 (+1.0%) **↑** | 114.85 → 126.55 (+10.2%) | 121.05 → 120.80 (-0.2%) |
| Q11 | 42.64 → 43.81 (+2.7%) | 41.92 → 42.07 (+0.4%) **↑** | 42.52 → 44.84 (+5.5%) | 42.35 → 41.67 (-1.6%) | 31.65 → 31.50 (-0.5%) | 32.90 → 32.02 (-2.7%) |
| Q12 | 61.95 → 63.00 (+1.7%) | 62.11 → 60.98 (-1.8%) | 63.15 → 62.83 (-0.5%) | 61.87 → 61.83 (-0.1%) | 69.48 → 71.62 (+3.1%) **↑** | 71.39 → 70.49 (-1.3%) |
| Q13 | 211.23 → 216.49 (+2.5%) | 203.71 → 204.52 (+0.4%) **↑** | 90.17 → 104.17 (+15.5%) **↑** | 86.39 → 85.77 (-0.7%) | 80.78 → 93.31 (+15.5%) | 87.90 → 85.40 (-2.8%) |
| Q14 | 83.27 → 86.86 (+4.3%) | 83.92 → 81.50 (-2.9%) | 86.31 → 84.64 (-1.9%) | 82.66 → 82.44 (-0.3%) | 47.19 → 47.37 (+0.4%) | 47.86 → 48.16 (+0.6%) **↑** |
| Q15 | 47.16 → 47.72 (+1.2%) | 45.80 → 45.12 (-1.5%) | 47.51 → 47.20 (-0.7%) | 46.13 → 44.89 (-2.7%) | 38.08 → 37.84 (-0.6%) | 39.72 → 37.87 (-4.7%) |
| Q16 | 63.49 → 65.08 (+2.5%) **↑** | 62.70 → 61.82 (-1.4%) | 65.51 → 66.21 (+1.1%) | 63.71 → 64.23 (+0.8%) | 33.09 → 32.67 (-1.3%) | 33.19 → 33.70 (+1.5%) |
| Q17 | 171.03 → 203.61 (+19.0%) **↑** | 163.32 → 161.77 (-1.0%) | 177.92 → 182.06 (+2.3%) | 162.62 → 160.84 (-1.1%) | 98.24 → 97.53 (-0.7%) | 101.57 → 97.13 (-4.4%) |
| Q18 | 182.49 → 175.96 (-3.6%) | 172.12 → 172.41 (+0.2%) **↑** | 164.67 → 169.88 (+3.2%) **↑** | 151.02 → 162.20 (+7.4%) **↑** | 73.90 → 70.60 (-4.5%) | 73.10 → 70.95 (-2.9%) |
| Q19 | 86.12 → 103.24 (+19.9%) **↑** | 84.24 → 83.93 (-0.4%) | 88.91 → 85.85 (-3.4%) | 84.11 → 91.44 (+8.7%) **↑** | 84.10 → 83.03 (-1.3%) | 84.46 → 84.36 (-0.1%) |
| Q20 | 131.52 → 125.74 (-4.4%) | 122.10 → 122.60 (+0.4%) | 109.05 → 108.82 (-0.2%) | 112.47 → 107.49 (-4.4%) | 68.56 → 68.54 (-0.0%) | 75.59 → 70.97 (-6.1%) |
| Q21 | 203.68 → 206.29 (+1.3%) | 198.26 → 206.56 (+4.2%) **↑** | 134.85 → 133.52 (-1.0%) | 130.13 → 129.16 (-0.7%) | 145.54 → 145.69 (+0.1%) | 147.85 → 145.06 (-1.9%) |
| Q22 | 45.33 → 44.48 (-1.9%) | 43.17 → 44.79 (+3.8%) | 46.10 → 45.25 (-1.9%) | 43.12 → 43.76 (+1.5%) | 43.05 → 42.80 (-0.6%) | 40.73 → 41.28 (+1.4%) |

## Single-worker policy

C limits reuse to joins where execution and Parquet parallelism are both one. With either set above one the join still builds the full payload index when eligible. It allocates storage separately for each partition. The [tests](../../tests/QEngine.Tests/ArrowJoinSpillTests.cs) cover both settings together and separately, and compare the exact output with ordinary replay.

The following measurements compare the adaptive build A directly with C on the same generated data. Each comparison uses four invocations. Q9 uses tight limits at SF 0.25. Worker costs use the same definitions as the [earlier profiles](#worker-costs).

| Builds | Workers | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/C | 1 | 0.25 | Q9 | 735.71 → 681.71 | -7.3% | -3.1% | -13.8% | 889.52 → 854.05 | 6.1% |
| A/C repeat | 1 | 0.25 | Q9 | 708.04 → 689.77 | -2.6% | -3.9% | +0.8% | 877.14 → 851.30 | 12.6% |
| A/C | 4 | 0.25 | Q9 | 974.57 → 872.57 | -10.5% | -16.9% | -2.4% | 1,187.08 → 1,246.17 | 31.9% |
| A/C repeat | 4 | 0.25 | Q9 | 1,090.70 → 949.54 | -12.9% | -12.9% | -5.7% | 1,249.32 → 1,284.88 | 11.9% |

| Workers | First pull ms | Python ms | CPU ms | Allocated MB | GC pause ms | Tracked MiB | Worker peak MiB | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 734.98 → 681.00 | 0.37 → 0.39 | 701.94 → 893.77 | 126.72 → 103.17 | 61.13 → 62.79 | 5.12 → 5.10 | 134.27 → 139.99 | 736.9 |
| 1 repeat | 707.29 → 679.94 | 0.37 → 0.37 | 732.15 → 671.53 | 126.63 → 103.25 | 60.53 → 59.25 | 5.15 → 5.12 | 141.16 → 118.58 | 634.1 |
| 4 | 973.51 → 871.77 | 0.38 → 0.37 | 1,254.86 → 1,240.44 | 126.91 → 126.89 | 68.88 → 68.17 | 5.15 → 5.15 | 240.44 → 210.75 | 734.2 |
| 4 repeat | 1,089.87 → 948.63 | 0.38 → 0.39 | 1,217.47 → 1,371.52 | 126.82 → 126.96 | 70.15 → 70.15 | 5.19 → 5.17 | 218.76 → 221.36 | 642.2 |

With one worker, both comparisons rebuilt about 526,600 of 575,000 indexed rows in reused storage. Allocation fell 23.55 and 23.38 MB. The warm medians were 7.3% and 2.6% lower. Three of the four pairs were faster, while worker peak and GC pauses moved in both directions. One separate profile on C used 1,114 ms of CPU, which pushed the first comparison's profile median up. Keep the change for the reduction in allocation.

With four workers, both comparisons indexed all 575,000 rows without reusing storage. Allocation stayed close to 127 MB. Warm times fell 10.5% and 12.9%, while both cold medians rose. The unchanged wheel itself moved by 12.9% in the earlier control. These numbers do not establish a speedup in parallel execution. Every configuration wrote about 26.51 MB in 48 runs.

### All 22 queries on C

One worker at SF 0.1. Totals sum the warm medians. The table below lists the same individual A → C comparisons in ms. **↑** marks slower results in both orders.

| Limits | A ms | C ms | Change |
| --- | ---: | ---: | ---: |
| Tight | 3,030.28 | 2,968.58 | -2.0% |
| Default | 2,268.49 | 2,330.55 | +2.7% |
| Spill disabled | 1,592.99 | 1,616.81 | +1.5% |

Q9 and Q20 were the only queries that reused storage, both under tight limits. Their worker allocations fell from 50.11 to 41.01 MB and 29.87 to 27.13 MB. Q9 ran 9.8% faster in the suite. Q20 took 16.91 ms longer. At the defaults Q1 slowed again, Q10 slowed 13.9% and Q18 changed direction. Q14 was slower in both orders at every setting. These shared-host measurements establish neither a general speedup nor a cause for the changes on paths without reuse.

| Query | Tight | Default | Spill disabled |
| --- | --- | --- | --- |
| Q1 | 240.40 → 214.88 (-10.6%) | 178.56 → 186.03 (+4.2%) **↑** | 102.60 → 109.42 (+6.7%) **↑** |
| Q2 | 75.24 → 75.02 (-0.3%) | 72.71 → 73.89 (+1.6%) **↑** | 27.48 → 27.83 (+1.3%) |
| Q3 | 111.65 → 105.37 (-5.6%) | 95.00 → 100.63 (+5.9%) **↑** | 65.65 → 65.31 (-0.5%) |
| Q4 | 108.35 → 108.97 (+0.6%) | 49.29 → 46.63 (-5.4%) | 30.85 → 29.56 (-4.2%) |
| Q5 | 114.92 → 114.01 (-0.8%) | 119.95 → 110.56 (-7.8%) | 67.65 → 67.23 (-0.6%) |
| Q6 | 49.28 → 38.25 (-22.4%) | 37.36 → 36.82 (-1.4%) | 36.90 → 36.85 (-0.1%) |
| Q7 | 107.83 → 98.15 (-9.0%) | 93.17 → 96.16 (+3.2%) **↑** | 64.40 → 62.14 (-3.5%) |
| Q8 | 97.67 → 105.91 (+8.4%) | 97.70 → 99.58 (+1.9%) **↑** | 76.65 → 76.26 (-0.5%) |
| Q9 | 323.73 → 292.13 (-9.8%) | 217.70 → 233.15 (+7.1%) **↑** | 146.79 → 153.13 (+4.3%) |
| Q10 | 255.99 → 263.85 (+3.1%) | 207.76 → 236.69 (+13.9%) **↑** | 124.38 → 127.58 (+2.6%) |
| Q11 | 46.48 → 48.67 (+4.7%) **↑** | 41.85 → 42.42 (+1.4%) | 32.20 → 32.18 (-0.0%) **↑** |
| Q12 | 68.57 → 69.61 (+1.5%) | 61.62 → 64.97 (+5.4%) **↑** | 72.43 → 71.93 (-0.7%) |
| Q13 | 244.71 → 252.36 (+3.1%) **↑** | 85.19 → 84.67 (-0.6%) | 92.55 → 90.69 (-2.0%) |
| Q14 | 91.35 → 95.84 (+4.9%) **↑** | 85.06 → 88.29 (+3.8%) **↑** | 47.65 → 55.64 (+16.8%) **↑** |
| Q15 | 50.58 → 50.80 (+0.4%) | 45.85 → 47.10 (+2.7%) **↑** | 40.30 → 40.95 (+1.6%) |
| Q16 | 75.22 → 69.30 (-7.9%) | 64.38 → 68.45 (+6.3%) **↑** | 34.14 → 34.98 (+2.5%) |
| Q17 | 193.44 → 211.48 (+9.3%) | 169.66 → 171.27 (+1.0%) | 103.75 → 106.65 (+2.8%) |
| Q18 | 231.55 → 231.16 (-0.2%) | 167.29 → 162.72 (-2.7%) | 74.38 → 75.38 (+1.3%) |
| Q19 | 94.56 → 97.23 (+2.8%) **↑** | 88.44 → 85.33 (-3.5%) | 88.26 → 85.87 (-2.7%) |
| Q20 | 131.06 → 147.97 (+12.9%) **↑** | 105.26 → 110.99 (+5.4%) | 71.27 → 71.99 (+1.0%) |
| Q21 | 270.31 → 228.53 (-15.5%) | 136.28 → 134.44 (-1.4%) | 151.19 → 152.88 (+1.1%) **↑** |
| Q22 | 47.37 → 49.09 (+3.6%) | 48.45 → 49.74 (+2.7%) | 41.53 → 42.34 (+1.9%) |

### Checking Q20 and Q1 separately

Q20 used the new buffers in the tight suite. Q1 ran without them at default limits. Each control ran the identical A wheel in both positions, followed by a comparison against C on the same core with the order reversed.

| Builds | Workers | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | 0.1 | Q20 | 123.09 → 122.43 | -0.5% | +1.0% | -1.9% | 310.53 → 306.57 | 2.0% |
| A/C | 1 | 0.1 | Q20 | 122.72 → 122.50 | -0.2% | -6.8% | +4.3% | 303.48 → 309.73 | 6.0% |
| A/A | 1 | 0.1 | Q1 | 176.81 → 178.95 | +1.2% | -0.5% | +3.2% | 338.13 → 341.95 | 1.8% |
| A/C | 1 | 0.1 | Q1 | 178.38 → 184.89 | +3.7% | +2.6% | +3.8% | 337.13 → 336.17 | 4.4% |

| Query | First pull ms | Python ms | CPU ms | Allocated MB | GC pause ms | Tracked MiB | Worker peak MiB | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q20 | 122.35 → 122.09 | 0.05 → 0.05 | 121.27 → 121.60 | 29.85 → 27.13 | 8.82 → 9.81 | 4.23 → 4.23 | 117.82 → 114.37 | 562.2 |
| Q1 | 177.57 → 184.38 | 0.13 → 0.13 | 175.38 → 176.72 | 63.64 → 63.64 | 4.25 → 4.56 | 0.02 → 0.02 | 118.69 → 123.28 | 562.4 |

Q20's 12.9% increase did not repeat in isolation. Warm time changed by −0.2% against −0.5% for A/A. It reused storage for a median of 47,648 of 54,539 rows. Managed allocation fell by 2.72 MB. Both wrote about 3.54 MB in 19 runs.

Q1 still took 6.51 ms longer at default limits. It was slower in both orders. The unchanged comparison moved by +1.2% overall and +3.2% in the second pair. Q1 has no join and did not spill. Allocation remained at 63.64 MB. Recheck filter and decimal aggregation CPU time separately before attributing the difference.

### Parquet reader count

The same C wheel ran Q9 at SF 0.25 under tight limits with execution parallelism fixed at four. Only the Parquet reader limit changed. Each setting used the same SQL, input hashes and four cores. The driver checked all 175 rows against DuckDB. All six profiles indexed 575,000 rows, reused zero rows and wrote about 26.51 MB in 48 runs. Warm and cold times pool the two passes. The first and reverse columns show separate warm medians.

| Readers | Warm ms | First pass ms | Reverse ms | Cold ms | CPU ms | Allocated MB | GC pause ms | Tracked MiB | Worker peak MiB | RSS MiB | Sibling load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 888.59 | 925.17 | 852.01 | 1,292.61 | 1,214.43 | 126.66 | 55.35 | 5.17 | 147.14 | 641.2 | 20.3% |
| 2 | 995.75 | 1,072.08 | 919.42 | 1,251.49 | 1,604.35 | 126.83 | 67.26 | 5.14 | 198.07 | 638.9 | 16.3% |
| 4 | 936.61 | 932.12 | 941.10 | 1,314.92 | 1,226.07 | 126.82 | 73.75 | 5.16 | 231.76 | 640.6 | 20.2% |

One reader had the lowest warm median on both passes. Against four readers, the first difference was only 6.95 ms, the reverse difference 89.09 ms. The peak worker footprint rose by 84.62 MiB from one to four readers while tracked query memory stayed near 5.15 MiB. Two readers had the lowest pooled cold median and the highest pooled warm median. Keep the current defaults. Measure the lifetime of decoded pages, scheduling delays and GC activity on dedicated cores before changing reader concurrency.

## Alternatives tested locally

These were separate, discarded experiments on A. Each used tight Q9 at SF 0.25 with three runs per invocation. They are excluded from all A/B results above.

- Copying fixed-width null-free probe columns into contiguous managed arrays before partitioning changed warm time from 656.47 to 651.44 ms on core 13 in ABBA order. Allocation changed from 126.52 to 126.64 MB and worker peak rose by 5.44 MiB. Keep the existing Arrow concatenation.
- Counting destinations and scattering positions into one stable selection for null-free integer keys saved about 2.7 MB. It changed warm latency by −0.2% on core 13 in ABBA order and +7.7% on cores 20,6,22,14 in BAAB order. Keep the existing partition routing loop.

## Reproduce

Use the [installed Linux Release wheel procedure](filtered-parquet-reads.md#reproduce) at the three revisions below. All report QEngine 0.88.0. Independent builds reproduced both candidate wheels and their CycloneDX inventories byte for byte. The shared Linux x86-64 machine used an AMD Ryzen Threadripper 3970X, .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0.

| Build | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `3d5d2c82845d869f4efa2367c57de0215699cec4` | `ca77a5570b6f2f13137e44ef0e94d69d05306aeec0cbe197ba9ab83683821b87` |
| B | `ce6e00503b68ca7eff7a5630ff0f19227cb603c0` | `442227acf2d34c42bd7f7e1cd818e95decaf4f95754250eda8108011047aab19` |
| C | `593c29f1a1e191049af565bf59f6f73bd3dc413a` | `3f5b43fb3f92cc94816d1db585d01c163b5670973822126d285a139532315ce5` |

Use the drivers at C and set A and B to absolute paths to the installed interpreters. For the A/C comparison, set B to the interpreter with C installed. Order labels still refer to the two shell variables. The following runs large Q9 with tight limits and one worker. Use idle physical cores appropriate to your machine and a fresh output directory for each comparison.

```bash
set -eu
out=$(mktemp -d)
for run in a1 b1 b2 a2; do
    py=$A
    if [[ $run == b* ]]; then py=$B; fi
    python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
        --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
        --report "$out/resources-$run.json" -- scripts/iceberg/offline.sh \
        env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
        taskset -c 13 "$py" -I tools/benchmarks/tpch.py --scale-factor 0.25 --queries 9 \
        --max-memory-bytes 67108864 --max-state-rows 32768 \
        --runs 5 --phase-timings --execution-parallelism 1 --parquet-parallelism 1 \
        --duckdb-threads 1 --output "$out/$run.json"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" --output "$out/$1-$2.json"
done
```

For BAAB run `b1 a1 a2 b2`. For A/A use A throughout. Set the processor count and all three parallelism or thread flags to four for the four-core rows. Each run is one cold and warm pair per query per invocation. Adjust the scale factor, query list and run count as shown. For all queries omit `--queries`. For default limits remove the memory and row flags. For spill disabled also set `--no-spill`.

| Workload | SF | Builds | Order | CPU IDs | Runs |
| --- | --- | --- | --- | --- | ---: |
| Q9 tight | 0.25 | A/A | ABBA | 13 | 3 |
| Q9 tight | 0.25 | A/B | ABBA | 13 | 5 |
| Q9 tight repeat | 0.25 | A/B | BAAB | 25 | 4 |
| Q9 tight | 0.25 | A/A | ABBA | 20,6,22,14 | 3 |
| Q9 tight | 0.25 | A/B | BAAB | 20,6,22,14 | 5 |
| Q9 tight repeat | 0.25 | A/A | BAAB | 21,19,15,26 | 3 |
| Q9 tight repeat | 0.25 | A/B | ABBA | 21,19,15,26 | 5 |
| Q9 tight alone 1 | 0.25 | A/B | BAAB | 10,3,18,17 | 3 |
| Q9 tight alone 2 | 0.25 | A/B | ABBA | 10,3,18,17 | 3 |
| Q9 default | 0.25 | A/B | BAAB | 13 | 3 |
| Q9 default 2 | 0.25 | A/B | ABBA | 13 | 2 |
| Q9 default 3 | 0.25 | A/B | BAAB | 13 | 2 |
| Q9,21 tight | 0.1 | A/B | BAAB | 13 | 4 |
| Q9,21 tight | 0.1 | A/B | ABBA | 20,6,22,14 | 4 |
| All queries tight | 0.1 | A/B | BAAB | 26 | 2 |
| All queries default | 0.1 | A/B | ABBA | 8 | 2 |
| All queries tight repeat | 0.1 | A/B | ABBA | 22 | 2 |
| All queries default repeat | 0.1 | A/B | BAAB | 24 | 2 |
| All queries spill disabled | 0.1 | A/B | BAAB | 8 | 2 |
| All queries spill disabled repeat | 0.1 | A/B | ABBA | 12 | 2 |
| Q9 tight | 0.25 | A/C | ABBA | 13 | 4 |
| Q9 tight repeat | 0.25 | A/C | BAAB | 25 | 4 |
| Q9 tight | 0.25 | A/C | BAAB | 14,20,18,17 | 4 |
| Q9 tight repeat | 0.25 | A/C | ABBA | 21,19,15,26 | 4 |
| All queries tight | 0.1 | A/C | ABBA | 28 | 2 |
| All queries default | 0.1 | A/C | ABBA | 24 | 2 |
| All queries spill disabled | 0.1 | A/C | BAAB | 12 | 2 |
| Q20 tight | 0.1 | A/A | ABBA | 12 | 6 |
| Q20 tight | 0.1 | A/C | BAAB | 12 | 6 |
| Q1 default | 0.1 | A/A | BAAB | 25 | 6 |
| Q1 default | 0.1 | A/C | ABBA | 25 | 6 |

For the five join cases use the same one-core supervisor and change the driver command after `-I` to `tools/benchmarks/join_partition_keys.py --runs 8`. Save its JSON from standard output and compare the inputs, answers and profiles. Run unchanged ABBA then A/B in BAAB order on core 24. Repeat on core 25 with 12 runs in ABBA order for both comparisons.

Some comparisons ran concurrently on separate physical cores. All data tests used disposable inputs with loopback-only networking. The supervisor required 16 GiB of available RAM and 20 GiB of free disk. Every profile finished with zero tracked memory and spill bytes. This study does not measure concurrent client throughput or production workloads.

For the [reader comparison](#parquet-reader-count) use C on cores 23,16,8,27. Run the tight SF 0.25 Q9 command with three runs, processor count, execution parallelism and DuckDB threads all set to four. Set `--parquet-parallelism` to 1, 2, 4, 4, 2 and 1 in that order. Compare the two reports at each reader count with `tools/benchmarks/compare_tpch.py`. Across reader counts check input hashes, both SQL texts, column names and all result rows directly. The comparison tool requires identical parallelism settings.
