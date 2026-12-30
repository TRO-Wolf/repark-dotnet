# Clustered sorting, composite spill rows and date lookup batches

December 30, 2026. This follows the [one-pass writer study](pair-pages-and-composite-misses.md). We kept three targeted changes for measured CPU or allocation savings. Cold and warm results varied on the shared host. The full suite does not establish an end-to-end speedup.

## Decisions

- **Q10** — Keep the [deferred ID filter](../../docs/adaptive-aggregation.md#serial-bounds-and-shared-semantics) and [shared composite key values](../../src/RePark/Operators/Sort/StatefulExternalSort.cs). At SF 0.1 all 3,767 groups fit, avoiding an 8,216-byte filter. At SF 0.5 aggregate allocation fell from 101.83 to about 93.65 MiB in both orders. The worker saved about 8.2 MiB with the same 8,192 resident groups, 32,466 overflow rows and 22,421,856 bytes written. The final warm comparisons took 4.6% and 6.0% less time, with higher CPU in both sets of separate profiles. The [grouping control](#composite-grouping-control) isolates the allocation benefit on adjacent repeats. Timing remains uncertain.
- **Q21** — Keep [direct null-first comparisons](../../src/RePark/Operators/Distinct/IntegerPairRuns.cs) for short groups. In the instrumented trial, driving-thread sort CPU fell from 15.0 to 9.8 ms and from 24.1 to 8.8 ms. These figures include both the comparison and the method-level JIT hint. In the final focused test, distinct-count operator time fell in both orders. Warm query time changed by +10.7% and −3.4%. Both builds replayed 917,427 pairs and wrote 10,029,544 bytes in 52 runs. Keep worker latency open.
- **Q9** — Reject the larger [probe packing](../../docs/join-planning.md#packing-small-probe-batches) limit. At SF 0.5 output batches fell from 984 to 504, worker allocation fell about 6.3 MiB and the join wrote 266,768 fewer bytes. Tracked state rose from 7.04 to 7.97 MiB. Worker peak RSS and warm time increased in all four comparisons. The [repeat](#follow-up-measurements-for-the-trial) took 15.2% and 16.5% longer warm. The final wheel uses the original limit and retains tests for sliced probes and duplicate matches.
- **All queries** — In the [final full runs](#final-22-query-suites) bounded warm totals changed by −0.2% and −1.5%, within the 3.4% unchanged difference. Bounded cold totals rose by 5.4% and 2.4%. The forward cold increase included 238 ms from Q21 alone. Serial warm totals increased 18.1% and 3.5%, and serial cold totals increased 8.5% and 8.2%. See the [serial follow-up](#serial-follow-up) and [per-query changes](#final-per-query-changes). No reader, runtime or memory defaults changed.

## Method

We built and installed Linux x64 Release wheels with SDK 11.0.100 and the locked packages. Python 3.12 ran each wheel in a separate environment. DuckDB 2.0.0 and its matching TPC-H extension generated local Parquet inputs and reference results. The scale factors 0.1, 0.5 and 0.55 had 600,572, 2,999,671 and 3,299,774 line items and 150,000, 750,000 and 825,000 orders. We checked the generated file hashes across comparisons. All data checks ran offline with loopback networking and disposable inputs.

| Build | Source | Wheel SHA-256 |
| --- | --- | --- |
| A | Baseline `416382c` | `08316c6b046c0f55cd8af3b3f3d4ed619dd53bcea096542501e6be44dd17e1f0` |
| B | Trial with larger date probe batches `3ed5177` | `541fa90186247d3c472f01f5b65265ee5fe0a145fff2aa53469d2bcdbf31a880` |
| C | Final engine `5c52518` | `249a78a03d3911a825e789f61ab8ff6c7041929927ae2a3696894c855279414a` |
| D | A with only the writer file from `2e2637b` | `4afeed6e39315d7ebf1861f672567f0876775f1db5d9fcbbf97719f04f3100b3` |
| E | A with temporary thread CPU timers | `6170469ad3a4ca097fcd1d6719e76ad9ea0d7b30783a7c944701740d1f14ccbd` |
| F | B with the same temporary timers | `2426b436096722185b800cb48a21deea237e9419503b13225c0ffdfb32128af5` |

Forward (F) runs A, C, C, A for the final engine and A, B, B, A for the trial. Reverse (R) interchanges the two builds. The arrows always show the older build first. AA uses two installations of the baseline. The writer experiment substitutes D and A. The thread CPU experiment substitutes E and F. Positive changes indicate increases. Each cell averages two leg medians per build. Each leg ran one cold action and warm repeats in a single session per query, followed by separate profiles. First-pull and conversion times are components of total time. Queries ran one client at a time per comparison, pinned to physical cores. Some checks overlapped on separate core sets and host contention changed over time. The cores were shared with other applications.

All runs used 8,192-row batches. Bounded execution used 32,768 state rows, 64 MiB of tracked memory and up to 1 GiB of spill. Four-CPU runs used four execution lanes and up to four readers. A single CPU used one lane and one reader. The serial control disabled spill and allowed one million state rows and 256 MiB.

| Matrix | SF | CPUs | Warm actions per leg | Profiles per leg |
| --- | --- | --- | --- | --- |
| Final Q21, Q10, Q9 | 0.1 | 4 | 4 | 2 |
| Final Q9, Q10 | 0.5 | 1 | 4 | 1 |
| Serial follow-up Q13, Q14, Q15, Q9, Q21 | 0.1 | 1 | 5 | 1 |
| Trial Q21, Q1, Q18, Q10, Q9 | 0.1 | 4 | 5 | 2 |
| Trial Q9, Q10 | 0.5 | 1 | 3 | 2 |
| All 22 queries, bounded and serial | 0.1 | 4 and 1 | 2 | 1 |
| Trial follow-up Q21, Q7, Q10, Q12, Q13 | 0.1 | 4 | 4 | 1 |
| Trial follow-up Q9, Q10 | 0.5 | 1 | 4 | 1 |

## Final wheel

The final comparison uses A and C. Both use the original Q9 packing limit. SF 0.1 had four CPUs, four warm actions and two profiles per leg. SF 0.5 had one CPU, four warm actions and one profile per leg. Times are milliseconds. Positive changes mean longer execution. Each adjacent pair compares the two neighboring legs.

| Run | Cold | Cold schema | First pull | Warm | Adjacent warm changes | Warm Python | Worker CPU |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 · F · Q21 | 311.9 → 301.9 (-3.2%) | 78.0 → 75.2 | 311.1 → 301.1 | 143.6 → 158.9 (+10.7%) | +4.2%, +18.2% | 0.09 → 0.09 | 238.3 → 230.7 |
| 0.1 · F · Q10 | 241.0 → 256.6 (+6.5%) | 84.0 → 83.8 | 239.7 → 255.5 | 90.2 → 74.9 (-16.9%) | +7.7%, -33.4% | 0.20 → 0.19 | 160.7 → 190.4 |
| 0.1 · F · Q9 | 278.4 → 272.4 (-2.1%) | 87.5 → 89.2 | 277.4 → 271.4 | 141.3 → 125.8 (-11.0%) | +2.3%, -23.6% | 0.50 → 0.41 | 235.4 → 197.6 |
| 0.1 · R · Q21 | 307.4 → 307.8 (+0.1%) | 79.3 → 76.4 | 306.8 → 306.8 | 137.9 → 133.2 (-3.4%) | -12.9%, +6.4% | 0.09 → 0.10 | 239.6 → 245.3 |
| 0.1 · R · Q10 | 246.3 → 240.4 (-2.4%) | 86.1 → 83.4 | 245.2 → 239.2 | 83.7 → 75.9 (-9.2%) | +8.1%, -22.5% | 0.20 → 0.20 | 161.0 → 155.1 |
| 0.1 · R · Q9 | 280.3 → 271.2 (-3.3%) | 93.7 → 89.2 | 279.1 → 269.8 | 124.9 → 126.7 (+1.4%) | +10.5%, -7.5% | 0.52 → 0.52 | 204.8 → 199.5 |
| 0.5 · F · Q9 | 861.3 → 917.2 (+6.5%) | 108.2 → 99.7 | 860.4 → 916.6 | 744.0 → 773.6 (+4.0%) | -0.6%, +9.1% | 0.36 → 0.36 | 840.2 → 886.9 |
| 0.5 · F · Q10 | 1,314.3 → 1,265.1 (-3.7%) | 106.1 → 103.2 | 1,313.4 → 1,262.9 | 1,337.2 → 1,276.2 (-4.6%) | -19.7%, +18.8% | 0.17 → 0.21 | 1,820.3 → 1,960.7 |
| 0.5 · R · Q9 | 789.1 → 805.7 (+2.1%) | 94.4 → 103.5 | 788.6 → 804.8 | 866.1 → 749.1 (-13.5%) | -19.0%, -8.5% | 0.32 → 0.32 | 957.3 → 818.3 |
| 0.5 · R · Q10 | 1,216.3 → 1,218.7 (+0.2%) | 99.0 → 95.2 | 1,215.6 → 1,218.2 | 1,169.1 → 1,098.6 (-6.0%) | +0.2%, -12.4% | 0.17 → 0.17 | 1,397.4 → 1,488.9 |

The operator columns sum exclusive driving-thread profiles for filtered distinct count on Q21, join chains on Q9 and aggregation on Q10. GC, JIT and allocation cover the worker. RSS is the worker process high-water mark. State is the tracked memory peak.

| Run | Operator ms | Operator MiB | Worker MiB | GC ms | Gen 2 | JIT ms | RSS MiB | State MiB | Runs | Bytes written |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 · F · Q21 | 63.0 → 50.5 | 4.872 → 4.872 | 29.93 → 29.94 | 19.2 → 18.6 | 10.5 → 10.2 | 0.2 → 0.2 | 182.2 → 183.6 | 3.072 → 3.072 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.1 · F · Q10 | 30.3 → 36.2 | 5.937 → 5.930 | 11.40 → 11.33 | 14.8 → 17.0 | 6.8 → 7.0 | 0.2 → 0.2 | 231.0 → 236.5 | 8.482 → 8.475 | 0 → 0 | 0 → 0 |
| 0.1 · F · Q9 | 108.5 → 79.9 | 23.272 → 23.296 | 27.63 → 27.69 | 21.0 → 16.5 | 9.5 → 9.2 | 1.9 → 4.5 | 218.2 → 221.1 | 3.584 → 3.584 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.1 · R · Q21 | 55.7 → 54.1 | 4.888 → 4.872 | 29.97 → 29.94 | 17.3 → 19.7 | 10.5 → 10.8 | 3.5 → 0.2 | 183.9 → 180.2 | 3.072 → 3.072 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.1 · R · Q10 | 28.9 → 29.8 | 5.937 → 5.929 | 11.40 → 11.39 | 15.2 → 16.1 | 7.0 → 6.0 | 0.2 → 0.2 | 236.2 → 234.4 | 8.482 → 8.475 | 0 → 0 | 0 → 0 |
| 0.1 · R · Q9 | 81.5 → 78.3 | 23.319 → 23.272 | 27.70 → 27.63 | 19.0 → 15.8 | 9.8 → 7.5 | 0.1 → 0.1 | 222.5 → 225.7 | 3.584 → 3.584 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.5 · F · Q9 | 428.7 → 466.2 | 91.830 → 91.830 | 112.98 → 112.98 | 73.2 → 70.7 | 67.0 → 66.5 | 0.0 → 0.0 | 136.7 → 143.2 | 7.044 → 7.044 | 48 → 48 | 26,175,976 → 26,175,976 |
| 0.5 · F · Q10 | 745.4 → 790.5 | 101.825 → 93.653 | 235.31 → 227.14 | 173.0 → 177.9 | 39.0 → 44.0 | 27.0 → 26.4 | 223.1 → 211.6 | 32.014 → 32.014 | 18 → 18 | 22,421,856 → 22,421,856 |
| 0.5 · R · Q9 | 547.3 → 417.4 | 91.830 → 91.870 | 112.98 → 113.02 | 68.1 → 68.2 | 67.0 → 67.0 | 0.0 → 0.0 | 137.8 → 128.8 | 7.044 → 7.044 | 48 → 48 | 26,175,976 → 26,175,976 |
| 0.5 · R · Q10 | 532.8 → 535.8 | 101.827 → 93.644 | 235.31 → 227.12 | 165.4 → 140.9 | 42.0 → 42.0 | 0.0 → 0.0 | 222.5 → 202.4 | 32.014 → 32.014 | 18 → 18 | 22,421,856 → 22,421,856 |

### Final 22-query suites

AA is the earlier control on each CPU set. Runs used two warm actions and one profile per leg. Times sum the per-query medians. RSS, state and spill use the largest per-query peak in each leg.

| Mode | Order | Cold ms | Warm ms | CPU ms | Worker MiB | GC ms | RSS MiB | State MiB | Peak spill bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bounded | AA | 4,886.1 → 4,896.5 (+0.2%) | 1,334.7 → 1,380.5 (+3.4%) | 1,978.2 → 2,030.1 | 198.59 → 198.75 | 157.4 → 158.3 | 210.7 → 215.1 | 8.48 → 8.48 | 5,172,368 → 5,172,368 |
| Bounded | F | 5,161.5 → 5,438.3 (+5.4%) | 1,497.4 → 1,495.0 (-0.2%) | 2,027.1 → 2,285.9 | 198.71 → 198.55 | 162.5 → 154.0 | 214.8 → 223.9 | 8.48 → 8.47 | 5,172,368 → 5,172,368 |
| Bounded | R | 4,784.4 → 4,901.4 (+2.4%) | 1,338.9 → 1,318.7 (-1.5%) | 1,890.1 → 1,923.6 | 198.22 → 198.42 | 145.1 → 157.7 | 212.2 → 212.9 | 8.48 → 8.47 | 5,172,368 → 5,172,368 |
| Serial | AA | 5,809.3 → 5,306.6 (-8.7%) | 1,256.1 → 1,114.8 (-11.2%) | 1,217.5 → 1,110.4 | 189.82 → 189.80 | 90.0 → 81.6 | 160.1 → 159.9 | 58.46 → 58.46 | 0 → 0 |
| Serial | F | 5,638.9 → 6,120.2 (+8.5%) | 1,178.1 → 1,390.9 (+18.1%) | 1,227.8 → 1,332.3 | 189.64 → 189.70 | 97.9 → 106.6 | 158.3 → 160.3 | 58.46 → 58.46 | 0 → 0 |
| Serial | R | 4,780.2 → 5,173.4 (+8.2%) | 998.4 → 1,033.3 (+3.5%) | 986.9 → 1,031.0 | 189.73 → 189.80 | 70.0 → 76.8 | 160.0 → 163.3 | 58.46 → 58.46 | 0 → 0 |

### Final per-query changes

Each cell gives the unchanged, forward and reverse differences, in that order.

| Query | Bounded cold | Bounded warm | Serial cold | Serial warm |
| --- | --- | --- | --- | --- |
| Q1 | -8.8%, -3.5%, +26.4% | +15.2%, -33.0%, +52.0% | -2.8%, +7.3%, +2.0% | -0.4%, +0.7%, +6.9% |
| Q2 | +9.2%, +12.9%, +21.9% | +3.7%, -13.1%, +1.6% | +3.9%, +10.6%, +0.3% | +9.9%, +4.7%, -0.9% |
| Q3 | -0.1%, -1.1%, +4.4% | +5.6%, -11.0%, +15.7% | +4.7%, +20.0%, +14.9% | +9.5%, +18.8%, -2.6% |
| Q4 | -8.6%, -2.9%, +1.7% | -12.8%, +11.3%, +9.0% | -3.6%, +19.0%, +1.4% | -4.1%, +7.4%, -1.9% |
| Q5 | -0.7%, +0.5%, +4.8% | +5.7%, +0.1%, +8.2% | -0.8%, +12.9%, +92.3% | +2.8%, +26.8%, +17.8% |
| Q6 | -6.2%, +2.6%, +1.1% | +7.1%, -0.6%, +6.5% | -11.6%, +5.9%, +5.8% | -6.3%, +53.6%, -0.2% |
| Q7 | -5.1%, -4.8%, +5.8% | +13.9%, -16.7%, +13.7% | -6.7%, +8.3%, +0.1% | +2.4%, +14.8%, +5.2% |
| Q8 | +0.8%, -8.2%, +2.3% | +11.3%, +10.5%, -9.3% | +3.7%, +15.7%, +3.6% | +7.4%, -3.0%, +5.1% |
| Q9 | +1.0%, -5.3%, -2.7% | -11.7%, -16.9%, -6.8% | -17.3%, +7.9%, +3.3% | -19.2%, +28.9%, +2.9% |
| Q10 | -2.9%, -8.3%, -5.4% | +15.6%, +8.7%, -7.4% | +0.1%, -5.3%, +5.4% | -14.3%, +3.3%, +1.4% |
| Q11 | +4.9%, -2.7%, +2.2% | +16.2%, -16.1%, -1.0% | -12.4%, -7.6%, +1.2% | -7.9%, +53.4%, +7.4% |
| Q12 | +0.3%, -17.5%, -2.4% | -1.9%, -30.3%, -10.8% | -9.7%, +23.1%, -0.4% | -20.4%, -17.8%, +2.1% |
| Q13 | -2.7%, -2.2%, +0.6% | +13.9%, +32.3%, +2.3% | -0.9%, +36.3%, +4.4% | -17.3%, +82.4%, +12.8% |
| Q14 | +5.9%, -3.9%, +4.2% | -1.5%, -13.8%, +0.4% | -5.8%, +22.0%, +8.8% | -12.9%, +87.1%, +1.7% |
| Q15 | -1.1%, +7.3%, +5.6% | +15.9%, -64.3%, -0.3% | -19.4%, +7.6%, +6.3% | -17.6%, +96.0%, +3.6% |
| Q16 | -1.9%, +2.5%, -4.8% | -1.0%, -0.7%, -9.0% | -15.2%, +0.3%, +5.5% | -24.3%, +3.9%, +6.1% |
| Q17 | +1.5%, +5.1%, -3.0% | +3.0%, +59.6%, +2.4% | -18.5%, +0.1%, +2.3% | -29.8%, -9.9%, +2.4% |
| Q18 | -2.1%, +3.8%, +3.6% | +1.5%, -8.4%, -19.5% | -7.3%, -3.4%, +6.1% | -1.4%, -7.3%, +1.6% |
| Q19 | +13.2%, +0.6%, +2.2% | +0.4%, +8.4%, +8.2% | -18.3%, -6.8%, +2.3% | -26.5%, -9.0%, +4.8% |
| Q20 | +1.1%, +51.9%, +1.0% | -8.0%, +16.0%, -2.6% | -20.9%, +7.6%, +3.2% | -18.6%, +8.5%, +3.4% |
| Q21 | +4.4%, +68.5%, -3.6% | +4.4%, +38.5%, -18.2% | -8.5%, +10.2%, +0.5% | -5.3%, +9.6%, -2.7% |
| Q22 | +0.8%, -5.9%, -2.8% | -4.1%, -5.5%, +14.2% | -11.9%, +7.8%, +6.0% | -5.3%, +21.0%, -2.0% |

### Largest remaining gaps

These are the five largest warm gaps per mode and the corresponding cold times, averaged across four C legs with their DuckDB controls. Times are milliseconds.

| Mode | Query | Warm | DuckDB warm | Warm gap | Cold | DuckDB cold |
| --- | --- | --- | --- | --- | --- | --- |
| Bounded | Q21 | 162.5 | 26.4 | 136.1 | 442.6 | 27.6 |
| Bounded | Q9 | 122.0 | 23.4 | 98.6 | 285.5 | 25.7 |
| Bounded | Q17 | 96.2 | 13.5 | 82.8 | 239.8 | 14.9 |
| Bounded | Q13 | 95.3 | 14.2 | 81.1 | 202.8 | 16.0 |
| Bounded | Q18 | 97.6 | 18.2 | 79.5 | 255.7 | 20.7 |
| Serial | Q13 | 102.4 | 32.0 | 70.4 | 223.7 | 36.3 |
| Serial | Q19 | 74.0 | 26.7 | 47.3 | 244.9 | 27.9 |
| Serial | Q1 | 76.5 | 29.2 | 47.3 | 218.8 | 33.6 |
| Serial | Q9 | 90.5 | 49.0 | 41.5 | 302.0 | 56.6 |
| Serial | Q10 | 71.9 | 36.0 | 35.9 | 287.4 | 41.1 |

## Serial follow-up

Q13, Q14 and Q15 contributed 129 ms of the 213 ms forward warm increase. This follow-up repeated all three with Q9 and Q21 in separate sessions after the other matrices finished. The CPU was the same as the serial suite. Each leg had five warm actions and one profile. Results are sensitive to host load.

| Order | Query | Cold ms | Warm ms | Adjacent warm changes | CPU ms | Worker MiB | GC ms | JIT ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| AA | Q13 | 168.7 → 176.1 (+4.4%) | 60.4 → 66.3 (+9.7%) | +34.1%, -11.5% | 62.7 → 64.6 | 9.39 → 9.39 | 2.2 → 2.3 | 0.0 → 0.0 | 132.4 → 133.9 |
| AA | Q14 | 204.4 → 211.2 (+3.3%) | 34.3 → 37.6 (+9.6%) | -2.6%, +23.3% | 35.1 → 42.2 | 2.10 → 2.10 | 1.1 → 1.3 | 0.0 → 0.0 | 122.0 → 122.9 |
| AA | Q15 | 193.3 → 186.9 (-3.3%) | 26.4 → 24.6 (-6.8%) | -11.0%, -2.2% | 27.9 → 24.1 | 2.80 → 2.80 | 4.5 → 3.1 | 0.0 → 0.0 | 134.6 → 123.9 |
| AA | Q9 | 267.5 → 277.4 (+3.7%) | 76.1 → 68.9 (-9.4%) | -17.4%, +0.3% | 76.2 → 70.2 | 7.61 → 7.61 | 2.8 → 2.4 | 0.0 → 0.0 | 146.2 → 145.0 |
| AA | Q21 | 266.5 → 281.3 (+5.6%) | 66.4 → 67.6 (+1.8%) | +4.0%, -0.4% | 61.5 → 68.7 | 29.82 → 29.83 | 3.7 → 7.3 | 0.0 → 0.0 | 139.3 → 135.1 |
| F | Q13 | 163.1 → 180.5 (+10.7%) | 56.8 → 61.7 (+8.5%) | +28.4%, -8.3% | 63.8 → 66.0 | 9.39 → 9.39 | 2.7 → 4.0 | 0.0 → 0.0 | 131.2 → 135.3 |
| F | Q14 | 195.7 → 204.0 (+4.2%) | 34.8 → 39.8 (+14.6%) | +35.6%, -4.7% | 37.1 → 36.5 | 2.10 → 2.10 | 1.4 → 1.2 | 0.0 → 0.0 | 123.0 → 123.8 |
| F | Q15 | 184.1 → 194.6 (+5.7%) | 23.8 → 24.6 (+3.5%) | +4.3%, +2.6% | 26.1 → 24.5 | 2.80 → 2.81 | 4.2 → 3.5 | 0.0 → 0.0 | 114.7 → 119.6 |
| F | Q9 | 266.8 → 277.7 (+4.1%) | 68.3 → 73.2 (+7.1%) | -6.5%, +22.4% | 70.2 → 72.7 | 7.61 → 7.61 | 2.9 → 2.7 | 0.0 → 0.0 | 144.3 → 144.7 |
| F | Q21 | 277.1 → 266.0 (-4.0%) | 65.3 → 65.2 (-0.2%) | +0.0%, -0.4% | 65.5 → 62.9 | 29.82 → 29.84 | 6.5 → 5.0 | 0.0 → 0.0 | 135.0 → 137.6 |
| R | Q21 | 255.2 → 266.7 (+4.5%) | 62.3 → 62.8 (+0.9%) | -1.8%, +3.7% | 62.3 → 62.1 | 29.83 → 29.83 | 5.3 → 5.1 | 0.0 → 0.0 | 136.8 → 138.8 |
| R | Q9 | 245.5 → 252.6 (+2.9%) | 65.4 → 65.7 (+0.5%) | +1.1%, -0.1% | 64.7 → 66.0 | 7.62 → 7.61 | 2.0 → 2.1 | 0.0 → 0.0 | 150.8 → 144.5 |
| R | Q15 | 166.9 → 180.0 (+7.8%) | 23.3 → 23.7 (+1.7%) | +3.1%, +0.2% | 24.0 → 24.6 | 2.80 → 2.80 | 3.3 → 3.6 | 0.0 → 0.0 | 129.5 → 120.5 |
| R | Q14 | 184.2 → 185.8 (+0.9%) | 34.1 → 32.9 (-3.5%) | -0.5%, -6.4% | 33.2 → 34.4 | 2.10 → 2.10 | 1.0 → 1.1 | 0.0 → 0.0 | 120.8 → 115.8 |
| R | Q13 | 152.7 → 155.2 (+1.6%) | 50.6 → 52.1 (+3.0%) | +13.7%, -6.6% | 49.2 → 53.8 | 9.39 → 9.39 | 2.1 → 2.3 | 0.0 → 0.0 | 127.2 → 137.2 |

The forward full-suite spikes of 82–96% for Q13 through Q15 did not recur at that magnitude. Q13 was still slower warm by 8.5% and 3.0%, Q15 by 3.5% and 1.7%. Q14 changed direction. The unchanged warm differences were +9.7%, −6.8% and +9.6% respectively. The limited repeats leave these smaller differences unresolved. The new aggregate sort buffer and deferred bitmap only apply when spill is enabled.

## Composite grouping control

To isolate key copying from joins, we used a single reader on one core and generated three local Snappy Parquet files. The query grouped by an integer and two strings and summed a nullable Decimal128(18, 2) column. Each key appeared three times. The clustered and scattered inputs have the same number of rows and keys. We checked every result against DuckDB outside the timed Arrow call, including counts, values and nulls. The engine output uses [Spark decimal widening](../../src/RePark/Operators/Aggregates/StatefulAggregate.cs), yielding Decimal128(28, 2).

| Case | Order | Cold ms | Warm ms | Worker CPU ms | Pipeline MiB | Worker MiB | Peak state MiB | Overflow rows | Spill bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| resident | F | 101.0 → 100.7 | 10.2 → 11.1 (+8.7%) | 9.1 → 10.7 | 1.664 → 1.668 | 1.68 → 1.69 | 0.86 → 0.85 | 0 → 0 | 0 → 0 |
| resident | R | 104.1 → 113.8 | 10.9 → 10.2 (-6.6%) | 10.0 → 9.8 | 1.664 → 1.656 | 1.68 → 1.68 | 0.86 → 0.85 | 0 → 0 | 0 → 0 |
| cluster | F | 304.4 → 288.1 | 398.6 → 479.1 (+20.2%) | 300.8 → 238.2 | 50.645 → 47.659 | 50.71 → 47.72 | 11.49 → 11.49 | 29,424 → 29,424 | 4,108,672 → 4,108,672 |
| cluster | R | 313.7 → 304.0 | 455.2 → 340.8 (-25.1%) | 318.1 → 400.9 | 50.648 → 47.659 | 50.71 → 47.72 | 11.49 → 11.49 | 29,424 → 29,424 | 4,108,672 → 4,108,672 |
| scattered | F | 428.7 → 456.2 | 499.5 → 469.3 (-6.0%) | 258.9 → 277.9 | 82.983 → 82.986 | 83.06 → 83.06 | 10.63 → 10.63 | 47,856 → 47,856 | 6,680,768 → 6,680,768 |
| scattered | R | 448.2 → 522.6 | 619.2 → 590.0 (-4.7%) | 345.3 → 282.0 | 82.987 → 82.986 | 83.06 → 83.06 | 10.63 → 10.63 | 47,856 → 47,856 | 6,680,768 → 6,680,768 |

The clustered inputs reduced worker allocation by 2.99 MiB in both orders. Neither order showed a corresponding change for scattered keys. The pipeline column measures the driving thread inside the fused scan and grouping stage. Output conversion to Python happened after the timer. Each leg used a fresh session per case, one cold action, five warm repeats and two separate profiles.

For reproduction use PyArrow 26.0.1 and 16,384-row Parquet groups. Let N be 2,000 in the resident case and 18,000 otherwise. Use indices i from 0 to 3N − 1. For resident and clustered inputs use k = (floor(i / 3) × 7919) mod N. For scattered use k = (i × 7919) mod N. Build the code from 32 repetitions of 界 followed by k in base ten. The region is `west-` followed by k mod 51. The amount is null at multiples of 31 and otherwise ((i mod 509) − 254) / 100 with scale two. Time `toArrow()` on one reused frame and compare the sorted outputs outside the timer.

```sql
SELECT k, code, region, SUM(amount) AS total FROM t GROUP BY k, code, region
```

## Q21 worker lifetime

These sessions isolated the writer and then evaluated the trial. Every leg measured three separate worker lifetimes. Fresh starts with a query. Prestarted begins with two parse requests. The third session primes the runtime observer after parsing and measures per-action JIT and GC differences. The last three columns use this third session. CPU samples use process counters with 10 ms resolution. Values are in milliseconds. The first two and last two warm columns use fresh workers.

| Comparison | Warm calls | Order | Fresh cold | Fresh warm | First two | Last two | Prestarted warm | Observed warm | CPU | JIT | GC |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| D → A | 2 | F | 324.6 → 330.6 | 137.8 → 137.0 (-0.6%) | 137.8 → 137.0 | 137.8 → 137.0 | 145.5 → 137.4 | 148.9 → 141.2 | 215.0 → 212.5 | 2.7 → 6.7 | 16.5 → 16.3 |
| D → A | 4 | F | 304.2 → 314.9 | 144.5 → 149.3 (+3.3%) | 142.1 → 139.8 | 146.7 → 154.4 | 162.6 → 155.2 | 144.2 → 153.0 | 225.0 → 232.5 | 15.8 → 18.2 | 15.4 → 15.7 |
| D → A | 9 | F | 311.8 → 311.6 | 164.4 → 153.4 (-6.7%) | 146.2 → 130.7 | 189.8 → 176.8 | 167.5 → 172.9 | 167.4 → 152.8 | 255.0 → 220.0 | 30.2 → 19.7 | 16.7 → 16.3 |
| D → A | 9 | R | 311.5 → 323.3 | 153.6 → 151.9 (-1.2%) | 140.6 → 138.6 | 186.9 → 161.9 | 150.3 → 140.2 | 147.3 → 156.8 | 225.0 → 245.0 | 11.8 → 15.1 | 15.3 → 15.3 |
| D → A | 4 | R | 301.4 → 298.6 | 144.3 → 156.5 (+8.5%) | 138.7 → 150.7 | 151.7 → 156.5 | 163.6 → 156.5 | 145.6 → 151.2 | 227.5 → 222.5 | 15.4 → 10.9 | 14.5 → 15.3 |
| D → A | 2 | R | 300.9 → 303.9 | 143.7 → 146.6 (+2.0%) | 143.7 → 146.6 | 143.7 → 146.6 | 130.7 → 142.7 | 132.4 → 134.0 | 195.0 → 197.5 | 2.3 → 1.2 | 15.1 → 16.4 |
| D → A, PGO off | 4 | F | 306.5 → 301.7 | 131.7 → 131.1 (-0.4%) | 132.3 → 132.7 | 131.7 → 134.8 | 132.3 → 132.7 | 131.9 → 129.9 | 197.5 → 212.5 | 7.4 → 11.5 | 14.7 → 15.4 |
| D → A, PGO off | 4 | R | 310.3 → 307.3 | 132.4 → 128.5 (-2.9%) | 132.6 → 134.1 | 132.9 → 128.2 | 131.1 → 130.1 | 135.2 → 127.7 | 200.0 → 192.5 | 0.0 → 0.0 | 15.8 → 14.7 |
| D → A, PGO off | 9 | F | 313.1 → 304.4 | 127.6 → 126.2 (-1.1%) | 128.6 → 130.6 | 132.1 → 121.6 | 126.3 → 122.0 | 126.5 → 127.9 | 200.0 → 215.0 | 30.0 → 5.2 | 13.8 → 15.0 |
| D → A, PGO off | 9 | R | 330.0 → 321.3 | 134.0 → 127.2 (-5.1%) | 140.3 → 142.7 | 131.1 → 122.7 | 129.9 → 125.3 | 131.0 → 126.6 | 205.0 → 210.0 | 30.4 → 44.8 | 15.4 → 14.6 |
| A → B | 4 | F | 319.6 → 322.8 | 145.1 → 131.9 (-9.1%) | 140.5 → 131.2 | 154.2 → 131.4 | 139.6 → 144.3 | 141.5 → 140.5 | 195.0 → 200.0 | 1.7 → 5.1 | 14.8 → 14.6 |
| A → B | 4 | R | 319.2 → 308.1 | 145.7 → 160.0 (+9.8%) | 138.3 → 144.9 | 147.6 → 169.1 | 158.7 → 136.8 | 155.5 → 143.8 | 252.5 → 200.0 | 31.8 → 5.9 | 15.5 → 15.1 |
| A → B | 9 | F | 316.7 → 324.2 | 166.1 → 151.9 (-8.6%) | 145.7 → 131.7 | 162.1 → 157.9 | 170.7 → 171.6 | 157.5 → 148.9 | 210.0 → 245.0 | 3.3 → 26.9 | 15.8 → 15.6 |
| A → B | 9 | R | 336.9 → 353.1 | 181.6 → 174.9 (-3.7%) | 161.4 → 280.2 | 182.7 → 159.5 | 182.2 → 160.8 | 182.9 → 169.9 | 255.0 → 240.0 | 25.6 → 14.5 | 15.6 → 17.4 |

A versus D showed 3.3% and 8.5% longer warm times after four calls on fresh workers. At nine calls, A took 6.7% and 1.2% less time. With PGO disabled the four-action difference fell to −0.4% and −2.9%. These runs took place later, so they cannot establish causality. B versus A also had mixed four-action results. Keep runtime defaults unchanged.

## Driving thread CPU

E instruments the baseline. F instruments the trial, including the larger Q9 batches. Both sampled the Linux thread CPU clock. The timers exclude time while yielding a result to a parent operator. Measurements include cursor decoding and GC work on that thread. File logging was outside the measured sections. These are separate runs from the latency measurements.

| Q21 order | Width check ms | Sort ms | Remaining write ms | Replay ms |
| --- | --- | --- | --- | --- |
| F | 2.18 → 3.06 | 15.04 → 9.81 | 8.20 → 8.33 | 13.23 → 14.90 |
| R | 2.15 → 2.21 | 24.06 → 8.80 | 7.28 → 7.41 | 12.45 → 12.51 |

| Q9 scale | Reset ms | Build ms | Probe setup ms | Probe and output ms | Output batches | Worker MiB | State MiB | Spill bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.5 | 1.18 → 1.50 | 19.03 → 28.51 | 0.40 → 0.45 | 70.47 → 71.44 | 984 → 504 | 113.03 → 106.70 | 7.04 → 7.97 | 26,175,976 → 25,909,208 |
| 0.55 | 1.31 → 1.56 | 32.62 → 38.12 | 0.50 → 0.65 | 80.59 → 77.57 | 1,440 → 768 | 128.61 → 119.74 | 7.58 → 8.47 | 28,931,224 → 28,558,008 |

## Focused measurements for the trial

These tables compare A and B, including the rejected change to Q9. SF 0.1 used four CPUs. Q1 and Q18 are controls. SF 0.5 used one CPU with the same spill limits. All times are milliseconds. Schema is the cold schema arrival time. First pull includes schema arrival. Python is the warm result conversion time. The two pair deltas compare neighboring legs.

| Run | Cold | Schema | First pull | Warm | Adjacent warm changes | Python | Worker CPU |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 · AA · Q21 | 302.6 → 312.0 | 74.0 → 74.5 | 301.6 → 311.0 | 165.0 → 163.1 (-1.1%) | -4.6%, +3.0% | 0.09 → 0.10 | 276.0 → 264.5 |
| 0.1 · AA · Q1 | 187.1 → 165.3 | 93.0 → 79.0 | 186.0 → 164.2 | 46.1 → 49.0 (+6.4%) | +18.9%, -4.1% | 0.14 → 0.15 | 123.8 → 97.1 |
| 0.1 · AA · Q18 | 246.6 → 239.9 | 78.4 → 75.4 | 245.5 → 238.8 | 96.5 → 114.8 (+19.0%) | +10.1%, +28.0% | 0.15 → 0.16 | 235.6 → 206.6 |
| 0.1 · AA · Q10 | 253.1 → 239.0 | 86.0 → 82.7 | 252.0 → 237.8 | 75.8 → 98.5 (+29.9%) | +12.2%, +48.4% | 0.19 → 0.20 | 144.3 → 219.1 |
| 0.1 · AA · Q9 | 283.1 → 285.9 | 95.4 → 93.9 | 281.9 → 284.8 | 121.5 → 137.2 (+12.9%) | +15.0%, +10.7% | 0.56 → 0.57 | 222.9 → 236.1 |
| 0.1 · F · Q21 | 330.9 → 309.5 | 80.3 → 77.6 | 329.9 → 308.7 | 160.5 → 138.7 (-13.6%) | -12.6%, -14.6% | 0.09 → 0.10 | 252.4 → 200.7 |
| 0.1 · F · Q1 | 174.1 → 179.7 | 83.0 → 85.1 | 172.8 → 178.2 | 46.0 → 45.3 (-1.5%) | -9.7%, +8.4% | 0.16 → 0.14 | 105.9 → 118.7 |
| 0.1 · F · Q18 | 245.1 → 256.1 | 77.2 → 82.2 | 244.1 → 255.0 | 112.9 → 95.2 (-15.7%) | -16.2%, -15.2% | 0.14 → 0.15 | 170.1 → 218.1 |
| 0.1 · F · Q10 | 251.7 → 254.0 | 89.4 → 93.2 | 250.6 → 252.7 | 105.4 → 113.9 (+8.1%) | -37.4%, +78.8% | 0.20 → 0.21 | 164.9 → 207.2 |
| 0.1 · F · Q9 | 309.9 → 293.7 | 100.1 → 97.2 | 308.7 → 292.4 | 184.3 → 157.7 (-14.4%) | -22.3%, -5.8% | 0.53 → 0.59 | 283.3 → 230.8 |
| 0.1 · R · Q21 | 331.1 → 307.9 | 87.9 → 79.3 | 330.1 → 307.0 | 140.3 → 146.4 (+4.4%) | -0.8%, +9.6% | 0.10 → 0.10 | 226.5 → 225.1 |
| 0.1 · R · Q1 | 179.9 → 190.1 | 85.3 → 95.6 | 178.8 → 188.8 | 46.0 → 53.6 (+16.6%) | +23.1%, +9.7% | 0.15 → 0.15 | 101.1 → 106.5 |
| 0.1 · R · Q18 | 248.5 → 241.7 | 78.6 → 76.3 | 247.3 → 240.5 | 126.3 → 123.9 (-1.9%) | +51.5%, -38.5% | 0.16 → 0.16 | 200.6 → 185.7 |
| 0.1 · R · Q10 | 253.2 → 253.9 | 87.2 → 90.4 | 251.8 → 252.4 | 92.5 → 77.0 (-16.8%) | -25.6%, -6.2% | 0.18 → 0.17 | 200.6 → 167.9 |
| 0.1 · R · Q9 | 302.7 → 299.5 | 100.3 → 91.8 | 301.4 → 298.3 | 171.3 → 160.0 (-6.6%) | -17.1%, +4.1% | 0.56 → 0.56 | 267.3 → 262.4 |
| 0.5 · AA · Q9 | 809.2 → 840.6 | 93.5 → 103.1 | 808.5 → 839.4 | 714.4 → 637.8 (-10.7%) | -10.1%, -11.3% | 0.36 → 0.33 | 846.4 → 769.2 |
| 0.5 · AA · Q10 | 1,207.3 → 1,242.8 | 104.3 → 89.2 | 1,206.8 → 1,242.4 | 1,067.9 → 1,010.4 (-5.4%) | -1.7%, -8.8% | 0.15 → 0.17 | 1,506.4 → 1,124.3 |
| 0.5 · F · Q9 | 913.5 → 864.9 | 108.3 → 113.5 | 912.5 → 864.0 | 727.0 → 773.3 (+6.4%) | -3.2%, +16.4% | 0.35 → 0.36 | 857.9 → 814.6 |
| 0.5 · F · Q10 | 1,309.0 → 1,476.0 | 101.0 → 135.6 | 1,308.6 → 1,475.4 | 1,069.6 → 1,147.9 (+7.3%) | +9.5%, +5.0% | 0.16 → 0.17 | 1,517.8 → 1,433.2 |
| 0.5 · R · Q9 | 883.3 → 817.0 | 98.1 → 95.8 | 882.5 → 816.5 | 698.2 → 706.5 (+1.2%) | -0.5%, +2.9% | 0.32 → 0.33 | 713.7 → 805.6 |
| 0.5 · R · Q10 | 1,224.9 → 1,234.1 | 88.7 → 105.9 | 1,224.4 → 1,233.1 | 1,063.3 → 1,156.9 (+8.8%) | +22.6%, -5.2% | 0.15 → 0.16 | 1,062.8 → 1,301.7 |

### Operators and memory

Operator times and allocations are exclusive to the driving thread. The selected operator is filtered distinct count for Q21, join chain for Q9, and aggregation for Q10. Multiple instances are summed per profile. Worker allocation, GC pauses and compilation cover the worker process. RSS is the process lifetime high-water mark at the profile. State is the peak tracked memory.

| Run | Operator ms | Operator MiB | Worker MiB | GC ms | Gen 2 | JIT ms | RSS MiB | State MiB | Runs | Bytes written |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 · AA · Q21 | 75.5 → 60.6 | 4.911 → 4.873 | 30.01 → 29.94 | 21.3 → 19.3 | 11.0 → 11.0 | 3.1 → 8.8 | 199.7 → 191.2 | 3.072 → 3.072 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.1 · AA · Q10 | 23.5 → 38.5 | 5.937 → 5.937 | 11.33 → 11.40 | 17.1 → 19.7 | 6.2 → 7.0 | 0.2 → 3.6 | 245.3 → 245.8 | 8.482 → 8.482 | 0 → 0 | 0 → 0 |
| 0.1 · AA · Q9 | 92.6 → 101.3 | 23.273 → 23.272 | 27.63 → 27.63 | 18.8 → 21.6 | 8.0 → 10.2 | 0.1 → 8.6 | 219.1 → 225.8 | 3.584 → 3.584 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.1 · F · Q21 | 70.2 → 49.9 | 4.888 → 4.889 | 29.97 → 29.98 | 19.7 → 17.4 | 10.8 → 10.5 | 4.4 → 0.2 | 186.8 → 199.4 | 3.072 → 3.072 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.1 · F · Q10 | 26.9 → 39.3 | 5.937 → 5.929 | 11.26 → 11.25 | 16.1 → 19.7 | 6.8 → 6.2 | 0.2 → 4.0 | 243.3 → 224.3 | 8.482 → 8.475 | 0 → 0 | 0 → 0 |
| 0.1 · F · Q9 | 145.5 → 106.7 | 23.296 → 23.249 | 27.67 → 27.60 | 23.6 → 21.4 | 12.0 → 11.5 | 19.8 → 8.0 | 233.0 → 230.7 | 3.584 → 3.584 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.1 · R · Q21 | 61.3 → 52.8 | 4.872 → 4.888 | 29.94 → 29.97 | 19.0 → 19.1 | 9.8 → 10.0 | 0.2 → 0.2 | 182.3 → 192.1 | 3.072 → 3.072 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.1 · R · Q10 | 35.8 → 27.6 | 5.937 → 5.929 | 11.26 → 11.32 | 18.9 → 18.0 | 6.8 → 6.5 | 0.2 → 0.2 | 244.1 → 249.9 | 8.482 → 8.475 | 0 → 0 | 0 → 0 |
| 0.1 · R · Q9 | 126.3 → 128.7 | 23.272 → 23.249 | 27.63 → 27.60 | 21.9 → 22.8 | 10.8 → 11.2 | 24.6 → 10.5 | 228.7 → 221.9 | 3.584 → 3.584 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.5 · AA · Q9 | 430.9 → 377.0 | 91.830 → 91.843 | 112.98 → 112.99 | 70.7 → 69.8 | 66.0 → 65.5 | 0.0 → 0.0 | 141.0 → 140.9 | 7.044 → 7.044 | 48 → 48 | 26,175,976 → 26,175,976 |
| 0.5 · AA · Q10 | 579.0 → 411.6 | 101.828 → 101.824 | 235.32 → 235.32 | 183.2 → 169.4 | 45.2 → 40.0 | 3.8 → 0.0 | 223.2 → 211.8 | 32.014 → 32.014 | 18 → 18 | 22,421,856 → 22,421,856 |
| 0.5 · F · Q9 | 449.0 → 430.9 | 91.832 → 86.098 | 112.98 → 106.67 | 93.5 → 76.2 | 65.5 → 59.8 | 0.0 → 0.0 | 140.7 → 146.0 | 7.044 → 7.969 | 48 → 48 | 26,175,976 → 25,909,208 |
| 0.5 · F · Q10 | 556.3 → 534.3 | 101.827 → 93.647 | 235.31 → 227.12 | 209.5 → 195.9 | 42.8 → 40.2 | 1.7 → 0.0 | 211.8 → 208.5 | 32.014 → 32.014 | 18 → 18 | 22,421,856 → 22,421,856 |
| 0.5 · R · Q9 | 352.1 → 409.4 | 91.830 → 86.097 | 112.98 → 106.67 | 81.0 → 71.7 | 65.0 → 58.8 | 0.0 → 0.0 | 132.6 → 146.2 | 7.044 → 7.969 | 48 → 48 | 26,175,976 → 25,909,208 |
| 0.5 · R · Q10 | 360.4 → 454.9 | 101.822 → 93.651 | 235.30 → 227.15 | 189.2 → 173.1 | 40.2 → 45.5 | 0.0 → 19.5 | 210.9 → 216.3 | 32.014 → 32.014 | 18 → 18 | 22,421,856 → 22,421,856 |

## Follow-up measurements for the trial

After the suite showed cold outliers, we pinned four different cores for the smaller scale and repeated the affected queries. The larger runs kept the original CPU and repeated both orders after the builds finished. The large unchanged comparison is in the [focused measurements](#focused-measurements-for-the-trial).

| Run | Cold ms | Warm ms | Adjacent warm changes | CPU ms | Worker MiB | GC ms | Gen 2 | JIT ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 · AA · Q21 | 307.4 → 309.4 (+0.7%) | 145.3 → 149.5 (+2.9%) | +23.9%, -14.3% | 212.0 → 211.8 | 29.90 → 29.98 | 13.3 → 14.6 | 10.5 → 11.0 | 0.3 → 0.3 | 185.4 → 180.9 |
| 0.1 · AA · Q7 | 240.7 → 219.7 (-8.7%) | 53.4 → 53.5 (+0.1%) | +3.1%, -3.0% | 60.8 → 72.5 | 5.11 → 5.00 | 6.2 → 8.0 | 8.0 → 7.5 | 0.2 → 0.2 | 171.7 → 154.6 |
| 0.1 · AA · Q10 | 236.0 → 253.1 (+7.2%) | 72.2 → 82.6 (+14.3%) | +8.6%, +19.9% | 128.1 → 182.9 | 11.26 → 11.40 | 11.1 → 15.8 | 7.5 → 7.0 | 0.3 → 0.3 | 229.5 → 234.1 |
| 0.1 · AA · Q12 | 207.6 → 205.8 (-0.8%) | 35.7 → 37.1 (+4.0%) | -0.3%, +8.2% | 72.2 → 71.4 | 1.22 → 1.22 | 3.8 → 3.4 | 4.5 → 4.0 | 0.1 → 0.2 | 179.7 → 167.4 |
| 0.1 · AA · Q13 | 191.6 → 200.6 (+4.7%) | 64.6 → 78.0 (+20.8%) | +20.6%, +21.0% | 87.4 → 108.0 | 26.92 → 26.97 | 6.0 → 6.2 | 4.0 → 4.0 | 0.3 → 0.4 | 198.2 → 193.1 |
| 0.1 · F · Q21 | 313.4 → 327.2 (+4.4%) | 138.8 → 151.8 (+9.4%) | +17.3%, +2.0% | 225.1 → 229.8 | 29.97 → 29.90 | 13.9 → 14.8 | 11.0 → 11.0 | 0.3 → 0.3 | 174.2 → 184.0 |
| 0.1 · F · Q7 | 235.1 → 232.3 (-1.2%) | 56.5 → 53.1 (-6.1%) | -13.2%, +1.4% | 58.7 → 76.8 | 5.00 → 5.11 | 6.0 → 8.7 | 7.5 → 8.0 | 0.2 → 0.2 | 155.7 → 155.6 |
| 0.1 · F · Q10 | 246.1 → 239.7 (-2.6%) | 73.3 → 75.6 (+3.1%) | -4.4%, +11.0% | 150.4 → 142.0 | 11.54 → 11.26 | 13.0 → 12.6 | 7.0 → 7.5 | 0.3 → 0.3 | 231.5 → 240.9 |
| 0.1 · F · Q12 | 207.6 → 208.3 (+0.3%) | 35.0 → 39.3 (+12.1%) | -3.0%, +27.0% | 62.3 → 68.8 | 1.22 → 1.32 | 3.8 → 4.1 | 5.0 → 4.5 | 0.2 → 0.1 | 167.6 → 180.5 |
| 0.1 · F · Q13 | 192.3 → 192.3 (+0.0%) | 67.7 → 77.4 (+14.4%) | +35.4%, -6.0% | 89.9 → 108.8 | 26.97 → 26.94 | 6.1 → 7.4 | 3.5 → 3.5 | 0.4 → 0.3 | 198.8 → 199.4 |
| 0.1 · R · Q13 | 193.4 → 195.5 (+1.1%) | 78.8 → 69.2 (-12.2%) | -9.8%, -14.4% | 111.8 → 103.9 | 26.95 → 26.95 | 7.2 → 7.2 | 4.0 → 4.0 | 0.4 → 0.3 | 196.0 → 194.6 |
| 0.1 · R · Q12 | 197.1 → 203.7 (+3.3%) | 35.1 → 36.5 (+4.1%) | +5.0%, +3.1% | 60.5 → 65.2 | 1.22 → 1.32 | 2.9 → 4.0 | 4.0 → 5.0 | 0.1 → 0.1 | 170.4 → 175.2 |
| 0.1 · R · Q10 | 248.1 → 240.8 (-2.9%) | 102.4 → 74.2 (-27.6%) | -7.4%, -40.1% | 146.2 → 109.0 | 11.40 → 11.26 | 11.5 → 10.9 | 7.0 → 7.5 | 0.3 → 0.3 | 233.8 → 227.5 |
| 0.1 · R · Q7 | 227.1 → 238.6 (+5.1%) | 55.3 → 56.0 (+1.2%) | +1.5%, +0.9% | 65.9 → 66.5 | 4.88 → 5.11 | 6.8 → 6.3 | 8.0 → 8.0 | 0.1 → 0.2 | 152.9 → 149.8 |
| 0.1 · R · Q21 | 356.6 → 308.3 (-13.5%) | 147.1 → 146.7 (-0.3%) | +17.9%, -17.3% | 212.8 → 232.0 | 29.90 → 29.91 | 13.3 → 14.1 | 11.0 → 11.0 | 0.3 → 0.4 | 189.0 → 178.8 |
| 0.5 · F · Q9 | 827.7 → 796.4 (-3.8%) | 678.5 → 781.8 (+15.2%) | +5.5%, +25.4% | 742.4 → 826.1 | 112.98 → 106.72 | 62.8 → 56.9 | 67.0 → 66.0 | 0.0 → 0.0 | 137.6 → 142.1 |
| 0.5 · F · Q10 | 1,229.4 → 1,195.4 (-2.8%) | 1,221.7 → 1,030.4 (-15.7%) | -23.3%, -7.6% | 1,835.1 → 1,395.4 | 235.32 → 227.14 | 174.8 → 157.8 | 45.0 → 43.0 | 8.5 → 0.0 | 214.6 → 202.2 |
| 0.5 · R · Q10 | 1,232.7 → 1,215.3 (-1.4%) | 1,089.9 → 1,124.2 (+3.1%) | +4.1%, +2.2% | 1,431.1 → 1,981.0 | 235.30 → 227.14 | 182.3 → 177.8 | 43.5 → 45.0 | 0.0 → 29.9 | 210.6 → 220.2 |
| 0.5 · R · Q9 | 801.1 → 848.9 (+6.0%) | 718.4 → 836.8 (+16.5%) | +28.6%, +4.6% | 769.2 → 909.0 | 112.98 → 106.68 | 59.7 → 65.9 | 67.0 → 66.0 | 0.0 → 0.0 | 129.4 → 137.1 |

Q12 and Q13 had large cold outliers in the forward bounded suite. Their cold changes in these follow-ups were within 3.4% in either direction. Q7 warm time reversed direction. Q9 at SF 0.5 was slower warm in all four follow-up pairs. That result prompted the rollback in C.

## Trial on all 22 queries

These tables compare A with B. Total times sum the per-query leg medians. The memory columns use the largest per-query peak in each leg. CPU and allocation sum separate worker profiles. AA ran on the same cores as its corresponding comparisons. The extra unchanged bounded comparison used the earlier focused CPU set.

| Mode | Order | Cold ms | Warm ms | CPU ms | Worker MiB | GC ms | RSS MiB | State MiB | Peak spill bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bounded | AA | 4,914.0 → 4,841.4 (-1.5%) | 1,393.1 → 1,363.4 (-2.1%) | 1,925.3 → 1,982.1 | 199.44 → 199.59 | 152.9 → 162.6 | 221.2 → 227.9 | 8.48 → 8.48 | 5,172,368 → 5,172,368 |
| Bounded | F | 5,442.1 → 6,037.2 (+10.9%) | 1,619.2 → 1,533.4 (-5.3%) | 2,243.5 → 2,093.8 | 199.43 → 199.39 | 168.1 → 169.0 | 227.4 → 231.6 | 8.48 → 8.47 | 5,172,368 → 5,172,368 |
| Bounded | R | 4,964.0 → 5,374.5 (+8.3%) | 1,323.8 → 1,452.6 (+9.7%) | 1,885.3 → 2,106.0 | 198.96 → 198.67 | 155.8 → 159.4 | 223.1 → 216.2 | 8.48 → 8.47 | 5,172,368 → 5,172,368 |
| Bounded | Extra AA | 4,886.1 → 4,896.5 (+0.2%) | 1,334.7 → 1,380.5 (+3.4%) | 1,978.2 → 2,030.1 | 198.59 → 198.75 | 157.4 → 158.3 | 210.7 → 215.1 | 8.48 → 8.48 | 5,172,368 → 5,172,368 |
| Serial | AA | 5,809.3 → 5,306.6 (-8.7%) | 1,256.1 → 1,114.8 (-11.2%) | 1,217.5 → 1,110.4 | 189.82 → 189.80 | 90.0 → 81.6 | 160.1 → 159.9 | 58.46 → 58.46 | 0 → 0 |
| Serial | F | 5,667.9 → 5,972.7 (+5.4%) | 1,256.5 → 1,280.8 (+1.9%) | 1,192.6 → 1,252.7 | 189.63 → 191.69 | 94.6 → 99.9 | 156.6 → 156.6 | 58.46 → 58.46 | 0 → 0 |
| Serial | R | 5,482.8 → 5,505.1 (+0.4%) | 1,258.0 → 1,232.4 (-2.0%) | 1,193.2 → 1,168.0 | 189.80 → 189.65 | 83.1 → 87.4 | 158.0 → 163.3 | 58.46 → 58.46 | 0 → 0 |

### Individual changes

Each cell lists unchanged, forward and reverse differences in that order. Positive numbers mean longer elapsed time.

| Query | Bounded cold | Bounded warm | Serial cold | Serial warm |
| --- | --- | --- | --- | --- |
| Q1 | -13.7%, +3.6%, +219.0% | -26.8%, +13.8%, +19.4% | -2.8%, +13.9%, -8.4% | -0.4%, +18.7%, -4.3% |
| Q2 | -5.9%, +4.7%, +15.7% | -5.0%, -0.2%, +5.6% | +3.9%, +14.7%, -1.0% | +9.9%, +30.3%, -57.4% |
| Q3 | +5.2%, +8.9%, +0.7% | -6.1%, +62.8%, -1.6% | +4.7%, +22.9%, +15.9% | +9.5%, +19.4%, +47.0% |
| Q4 | -4.0%, +2.8%, +1.3% | -13.6%, -6.6%, +12.5% | -3.6%, +7.6%, +15.8% | -4.1%, +0.2%, +12.8% |
| Q5 | -4.3%, -0.5%, +1.2% | +4.1%, -16.2%, +4.8% | -0.8%, +8.3%, +18.7% | +2.8%, +30.1%, +18.9% |
| Q6 | +10.7%, -2.5%, -2.4% | -3.2%, +0.1%, -5.6% | -11.6%, -1.4%, -3.1% | -6.3%, +17.4%, -54.1% |
| Q7 | +0.4%, +8.1%, -2.9% | +1.2%, +24.7%, +18.3% | -6.7%, +31.9%, +0.2% | +2.4%, +24.6%, -3.2% |
| Q8 | +3.2%, +2.1%, +2.9% | -7.5%, -1.2%, +30.2% | +3.7%, +13.9%, -11.8% | +7.4%, +12.4%, +27.7% |
| Q9 | +9.1%, +8.7%, -0.5% | +30.3%, -15.9%, +16.6% | -17.3%, +16.8%, -5.0% | -19.2%, -2.2%, -13.0% |
| Q10 | -5.9%, -9.4%, +7.3% | -29.1%, -6.3%, +22.3% | +0.1%, +7.9%, +0.6% | -14.3%, +2.0%, -20.1% |
| Q11 | -0.7%, -11.9%, -2.9% | +3.4%, -35.6%, -3.3% | -12.4%, -9.5%, -7.1% | -7.9%, -12.6%, -32.3% |
| Q12 | +0.1%, +121.4%, +1.3% | -5.3%, -46.4%, +15.2% | -9.7%, +6.8%, +36.3% | -20.4%, +13.7%, -6.9% |
| Q13 | -7.7%, +78.3%, -4.6% | +10.3%, -4.7%, +9.4% | -0.9%, +6.5%, +35.1% | -17.3%, +1.9%, +66.9% |
| Q14 | -10.4%, -17.2%, -5.5% | -2.0%, +36.3%, -0.2% | -5.8%, -4.3%, -10.8% | -12.9%, +4.3%, -14.4% |
| Q15 | -3.0%, -20.2%, -4.3% | -34.2%, -69.9%, -2.8% | -19.4%, +1.7%, -18.3% | -17.6%, +17.0%, -21.9% |
| Q16 | +2.2%, +40.8%, -4.1% | -11.3%, +5.4%, +0.3% | -15.2%, -4.2%, -3.5% | -24.3%, +14.6%, +143.8% |
| Q17 | -8.5%, +27.4%, -10.6% | -0.5%, +2.2%, +4.1% | -18.5%, +5.2%, -9.0% | -29.8%, +8.4%, +3.6% |
| Q18 | -9.9%, -4.5%, +10.6% | -20.6%, +11.4%, -3.6% | -7.3%, -21.4%, +1.9% | -1.4%, -34.0%, -16.2% |
| Q19 | +17.6%, +0.7%, +2.0% | +33.7%, +0.7%, +3.4% | -18.3%, +2.5%, -6.7% | -26.5%, -31.6%, -6.8% |
| Q20 | +1.4%, -6.7%, -0.0% | -14.0%, -1.5%, -5.3% | -20.9%, -1.9%, +4.0% | -18.6%, -3.7%, -7.0% |
| Q21 | -1.3%, -4.7%, -3.4% | +16.2%, +2.3%, +26.6% | -8.5%, +4.3%, +0.5% | -5.3%, -0.8%, +15.0% |
| Q22 | -4.0%, +19.0%, +2.5% | -9.5%, +6.0%, +6.2% | -11.9%, -0.1%, -20.1% | -5.3%, -5.6%, -17.4% |

## Next measurements

On the final bounded wheel the largest warm gaps to DuckDB were Q21 and Q9. The next three were Q17, Q13 and Q18, within 3.3 ms of one another. Serial Q13 led a volatile set of results. See [the measured gaps](#largest-remaining-gaps) and [the serial follow-up](#serial-follow-up).

1. Keep the Q21 worker alive across a longer sequence. Compare actions at the same index and sample compilation separately. Measure the join chain and replay after the first ten calls. The earlier writer experiment changed sign between four and nine warm actions. Disabling dynamic PGO removed the four-action difference in that diagnostic. Those sessions ran later and do not isolate a runtime cause. Keep default tiering.
2. For Q9 keep the 4,096-row cap. Vary the byte limit and late skew. Measure IPC reads, matching, output gathering and peak RSS on a quiet core. Check throughput before accepting higher peak memory.
3. For Q10 split first-pass copying, merge copying and decimal accumulation at SF 0.5. Check the fully resident case independently. Keep the existing state and spill limits. Recheck cold Q12 and Q13 and the warm Q7 control alongside Q21.

## Verification and resource limits

The final installed wheel passed the native Iceberg installation check and 2,783 Python tests, including 495 benchmark tests. The locked Release solution passed 4,323 .NET tests. The new tests cover [late pair disorder and signed extremes](../../tests/RePark.Tests/ClusteredPairSpillTests.cs), [distinct amounts on repeated wide keys across sort flushes](../../tests/RePark.Tests/CompositeAggregateAdmissionTests.cs) and [sliced probe batches and duplicate matches at both larger partition counts](../../tests/RePark.Tests/BufferedInnerJoinTests.cs). The focused .NET run also covered quota failures, cancellation, late skew and early disposal.

The first trial and unchanged controls covered 18 matrices with 2,684 timed engine actions and 860 profiles. Eight final matrices added 1,256 timed actions and 416 profiles. All timed results matched DuckDB. Three serial follow-ups added 360 actions and 60 profiles. The separate composite control verified 144 actions and collected 48 profiles. The worker study checked 1,170 more actions across 58 invocations. Thread CPU diagnostics included 112 actions and 19 profiles. We compared output types, results and input hashes across builds and checked the final memory, spill, queue and reader counters. Every profile ended with zero tracked holdings.

The resource supervisor sampled the source and scratch filesystems, available RAM and child process trees every 250 ms. Minimum headroom exceeded 91 GiB of available RAM, 57 GiB of RAM-backed space and 110 GiB of free space on the checkout volume. Peak sampled tree RSS was 875.4 MiB for a matrix, 619.1 MiB for a worker sequence, 856.0 MiB for a thread CPU diagnostic and 3,699.8 MiB for the Python suite. Sums can count shared pages multiple times and omit short peaks. Scratch held build outputs, wheels, data, spills and logs. We released finished environments and shared byte-identical copies of dependencies across installations. The host recorded about 393 MiB of swap-outs during the work. The counter covers all processes. Device writes and attribution to individual commands were not measured.

## Reproduction

Use the [RAM-backed setup and resource wrapper](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and the [matrix and worker functions](short-scans-and-order-lookups.md#reproduction). Build installed wheels from the table above using `scripts/build_wheel.py --no-isolation` with build 1.6.1 and setuptools 84.2.1. Use paths to the installed interpreters for the shell variables below. Run AA with a separate installation of A, then forward and reverse. Use a fresh output name for every invocation. Swap the two interpreters and reverse explicit query lists for reverse runs. Full suites keep their default query order.

```bash
bounded=(--mode parallel-spill --spill bounded)
# Final wheel, four physical cores
measure final "$A" "$C" .1 1 2 1 "${bounded[@]}"
measure sane "$A" "$C" .1 1 4 2 "${bounded[@]}" --queries 21,10,9 --schema-timings
# Trial, four physical cores
measure focus "$A" "$B" .1 1 5 2 "${bounded[@]}" --queries 21,1,18,10,9 --schema-timings
measure all "$A" "$B" .1 1 2 1 "${bounded[@]}"
measure follow "$A" "$B" .1 1 4 1 "${bounded[@]}" --queries 21,7,10,12,13 --schema-timings
# Final wheel, one physical core
measure ones "$A" "$C" .1 1 2 1 --mode serial
measure tail "$A" "$C" .1 1 5 1 --mode serial --queries 13,14,15,9,21 --schema-timings
measure scale "$A" "$C" .5 1 4 1 --mode bounded --queries 9,10 --schema-timings
# Trial, one physical core
measure serial "$A" "$B" .1 1 2 1 --mode serial
measure half "$A" "$B" .5 1 3 2 --mode bounded --queries 9,10 --schema-timings
measure repeat "$A" "$B" .5 1 4 1 --mode bounded --queries 9,10 --schema-timings
```

The final wheel uses the earlier AA controls. Use an extra unchanged bounded suite on the focused cores. The SF 0.5 follow-up uses the original AA control. The final SF 0.5 comparison moved to another physical core. For D, restore only `src/RePark/Operators/Distinct/IntegerPairSort.cs` from the specified revision in a disposable copy of A. Omit `--thread-scheduler` in the linked worker function. Use four cores and call `worker_sessions name "$D" "$A" 21 N` for 2, 4 and 9 warm actions, followed by the reverse order for 9, 4 and 2. Repeat 4 and 9 in both orders with `env DOTNET_TieredPGO=0` between taskset and the interpreter. Repeat 4 and 9 with A and B at runtime defaults. Two preliminary single-leg A installations at two warm actions measured fresh medians of 133.1 and 128.6 ms on the focused cores.

For the separate CPU diagnostic, use disposable source copies and Linux `clock_gettime(CLOCK_THREAD_CPUTIME_ID)`. In [clustered spill](../../src/RePark/Operators/Distinct/ClusteredPairSpill.cs), bracket `RunSchema`, `SortClustered`, the rest of `TryAppend`, and the read loop in `ReplayClusteredPairs`. In [indexed replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs), split at the start of `Replay`, before and after `ReadPayload`, and before opening the probe. Pause timing at each yield and resume when enumeration continues. Sum per action before taking the warm median. Omit cold and profile samples. Keep this instrumentation out of the release build.

Run `python -m tools.benchmarks.tpch` under the offline wrapper with one CPU, one lane and the same bounded limits. Use one session, one profile, Q21 at SF 0.1 with seven warm calls and Q9 with three warm calls. Alternate Q21 and Q9 within each leg. Run E, F, F, E for Q9 at SF 0.5 and F, E, E, F at SF 0.55. Initial baseline diagnostics on another core used five warm Q21 calls and four Q9 calls at each scale. Those put index reset below 1 ms at each scale and probe plus output at 62 and 78 ms. Shared-host variation was substantial across probes.
