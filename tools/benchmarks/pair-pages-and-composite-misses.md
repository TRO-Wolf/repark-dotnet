# Clustered pair pages and composite key misses

December 30, 2026. This follows the [composite grouping and spill replay measurements](composite-groups-and-spill-pages.md). We tested three changes against the same installed baseline. Only the two C# changes for distinct counts and composite grouping are in the final wheel.

## Decisions

- **Q21** — Keep the [one-pass writer](../../docs/adaptive-aggregation.md#reading-clustered-pairs-from-a-single-spill) for lower allocation. Both wheels replayed 917,427 pairs at SF 0.1 and 2,359,106 at SF 0.25. The writer saved about 0.2 and 0.5 MiB per query respectively with the same spill. On one worker, distinct-count operator time fell from 51.1 to 48.8 ms and from 51.7 to 48.9 ms. At SF 0.1 the later four-worker comparison showed lower distinct-count operator time in both orders, with warm end-to-end changes of +9.5% and −7.3%. Fresh worker sequences had higher warm times in four comparisons. In the full bounded suites Q21 improved 15.9% and 6.9% warm. The timing difference needs a controlled test of action count and diagnostics.
- **Q10** — Keep the [leading integer filter](../../docs/adaptive-aggregation.md#serial-bounds-and-shared-semantics) for a repeatable drop in materialization. At SF 0.5, grouping allocated 101.83 MiB on the driver, down from 108.85 MiB in both orders. Worker allocation fell 7.0–7.6 MiB. Warm changes of −9.8% and +7.6% were within a 24.7% unchanged-wheel difference. At SF 0.1 all groups fit. The later four-worker runs took 3.5% and 4.6% longer warm without any overflow to avoid. The filter costs up to 8,216 tracked bytes and can reduce headroom for unusually large string keys. Its effect on overflow counts is workload dependent.
- **Q9** — Reject the change to [fixed-width partition staging](#rejected-partition-writer). On a single worker at SF 0.5 it increased warm time 12.9% and 8.0%. All four adjacent comparisons lost time. With the original writer in C, the corresponding changes were −3.4% and −2.4%, within the unchanged difference of −3.7%. Both builds indexed 750,000 rows, reused storage for 718,760 and kept 48 runs. C keeps the previous Q9 join implementation.
- **Overall** — The 22-query bounded warm totals changed by +0.9% and −2.4%. Serial warm totals changed by −1.9% and −0.7%. The allocation measurements support retaining the two changes. These results do not establish an engine-wide speedup.

### Q10 routing

The filter applies only after the first admission failure. A missing bit proves that an integer cannot match a resident key. A collision or a null ID still requires full equality. No new rows moved between the two paths on these inputs. Both builds reported the following counts.

| SF | Resident groups | Overflow rows | Bytes written |
| --- | --- | --- | --- |
| 0.1 | 3,767 | 0 | 0 |
| 0.25 | 8,192 | 3,822 | 7,988,168 |
| 0.5 | 8,192 | 32,466 | 22,421,856 |

## Method

We built Linux x64 Release wheels with SDK 11.0.100 and locked dependencies. Python 3.12 used each installed wheel in a separate environment. DuckDB 2.0.0 and its matching TPC-H extension generated local Parquet inputs and reference answers. Local data tests ran offline with loopback networking. Scratch files, package builds, data and spills used a private RAM-backed filesystem.

| Build | Source | Wheel SHA-256 |
| --- | --- | --- |
| A | Baseline `1f5ba47` | `49f1633f0073b488ea4172b76d713117fcc1616760b997e320b47248ff001659` |
| B | Temporary trial including the rejected join writer | `03ed8e0b52c3c88aec5c257b43eff7e8078148b5e084fe07ca671fd5de33fd43` |
| C | Final engine at `7185432` | `08316c6b046c0f55cd8af3b3f3d4ed619dd53bcea096542501e6be44dd17e1f0` |

SF 0.1, 0.25 and 0.5 had 600,572, 1,499,579 and 2,999,671 line items and 150,000, 375,000 and 750,000 orders. We pinned one client to four CPUs with four workers and up to four readers unless specified. Spill-enabled runs used 8,192-row batches, 32,768 state rows, 64 MiB of tracked state and a 1 GiB spill quota. Single-worker bounded runs kept those limits on one CPU. Serial controls used one CPU, one reader, one million state rows, 256 MiB of tracked memory and disabled spill.

**AA** compares two installations of A. **F** runs A, C, C, A and **R** runs C, A, A, C. The trial section substitutes B for C. Each leg used one session per query, one cold action, warm repeats and separate profile executions. Tables show baseline → candidate in both orders. Each side is the mean of two leg medians. Adjacent pairs show both warm changes separately. Positive percentages indicate increases. The host ran other jobs. Some measurements overlapped local checks on different CPU sets. Use these figures for engineering decisions, with particular caution around elapsed time.

| Workload | SF | Warm per leg | Profiles per leg |
| --- | --- | --- | --- |
| Four-worker Q21, Q1, Q10 | 0.1 | 9 | 3 |
| Q21, Q10, Q9 | 0.25 | 3 | 2 |
| Q10 | 0.5 | 3 | 1 |
| One-worker Q21, Q10 with spill | 0.1 | 9 | 3 |
| One-worker Q9 with spill | 0.5 | 3 | 2 |
| Full suites | 0.1 | 2 | 1 |

Worker CPU, GC pause, generation 2 collections, allocation and JIT time come from the separate profiles. State is the peak in the query memory ledger. RSS is the worker process high-water mark and can include earlier actions. Cold first pull includes schema arrival. Warm Python time covers result conversion.

## Focused results

SF 0.1 with four workers ran after the larger matrices finished. Q1 is a scan control. Q9 at SF 0.5 uses one worker and forced spill limits. The two smaller scales keep 150,000 and 375,000 order rows respectively.

| Run | Cold ms | Cold first pull ms | Warm ms | Adjacent pairs | Warm Python ms | CPU ms |
| --- | --- | --- | --- | --- | --- | --- |
| Q21 · 0.1 · AA | 320.1 → 328.0 (+2.5%) | 318.9 → 327.4 | 206.3 → 171.3 (-17.0%) | +12.9%, -35.8% | 0.07 → 0.08 | 328.3 → 201.4 (-38.7%) |
| Q21 · 0.1 · F | 313.5 → 329.6 (+5.1%) | 313.1 → 328.8 | 162.8 → 178.2 (+9.5%) | +12.5%, +6.3% | 0.07 → 0.08 | 271.5 → 274.9 (+1.3%) |
| Q21 · 0.1 · R | 328.9 → 321.4 (-2.3%) | 328.4 → 320.5 | 170.9 → 158.5 (-7.3%) | -6.2%, -8.3% | 0.08 → 0.08 | 208.9 → 215.3 (+3.1%) |
| Q1 · 0.1 · AA | 213.8 → 220.3 (+3.0%) | 212.5 → 219.0 | 62.1 → 76.6 (+23.4%) | +18.7%, +28.6% | 0.12 → 0.12 | 95.3 → 96.8 (+1.5%) |
| Q1 · 0.1 · F | 188.6 → 186.8 (-1.0%) | 187.4 → 185.7 | 62.6 → 63.3 (+1.1%) | -6.3%, +8.3% | 0.13 → 0.12 | 106.8 → 99.6 (-6.7%) |
| Q1 · 0.1 · R | 204.5 → 213.7 (+4.5%) | 203.1 → 212.5 | 65.2 → 66.1 (+1.5%) | -17.1%, +23.2% | 0.13 → 0.13 | 102.5 → 98.4 (-4.0%) |
| Q10 · 0.1 · AA | 261.7 → 257.9 (-1.4%) | 260.1 → 256.3 | 108.0 → 123.0 (+14.0%) | +13.1%, +15.3% | 0.17 → 0.16 | 196.3 → 168.7 (-14.1%) |
| Q10 · 0.1 · F | 267.3 → 243.6 (-8.9%) | 266.1 → 242.6 | 108.4 → 112.2 (+3.5%) | +14.5%, -3.2% | 0.17 → 0.16 | 191.2 → 178.5 (-6.6%) |
| Q10 · 0.1 · R | 256.1 → 268.6 (+4.9%) | 254.8 → 267.5 | 108.9 → 113.9 (+4.6%) | -4.6%, +16.2% | 0.18 → 0.16 | 169.5 → 173.0 (+2.0%) |
| Q21 · 0.25 · AA | 663.6 → 655.9 (-1.2%) | 662.6 → 655.3 | 545.4 → 504.8 (-7.4%) | -19.0%, +8.7% | 0.13 → 0.11 | 874.4 → 783.3 (-10.4%) |
| Q21 · 0.25 · F | 605.4 → 558.8 (-7.7%) | 604.7 → 558.0 | 417.8 → 434.0 (+3.9%) | -1.0%, +9.3% | 0.12 → 0.11 | 724.4 → 662.0 (-8.6%) |
| Q21 · 0.25 · R | 566.5 → 536.8 (-5.2%) | 565.8 → 536.2 | 446.7 → 426.5 (-4.5%) | +0.1%, -8.8% | 0.11 → 0.13 | 679.8 → 642.9 (-5.4%) |
| Q10 · 0.25 · AA | 781.3 → 832.3 (+6.5%) | 780.5 → 831.0 | 786.6 → 761.4 (-3.2%) | -20.5%, +19.9% | 0.20 → 0.20 | 1,126.7 → 703.2 (-37.6%) |
| Q10 · 0.25 · F | 615.1 → 735.2 (+19.5%) | 614.2 → 734.2 | 698.9 → 675.4 (-3.4%) | -4.0%, -2.8% | 0.21 → 0.17 | 762.5 → 763.2 (+0.1%) |
| Q10 · 0.25 · R | 624.5 → 659.9 (+5.7%) | 623.7 → 659.2 | 569.3 → 639.9 (+12.4%) | +25.8%, -2.2% | 0.17 → 0.20 | 690.2 → 828.5 (+20.0%) |
| Q9 · 0.25 · AA | 582.1 → 558.6 (-4.0%) | 580.6 → 557.6 | 549.5 → 528.3 (-3.9%) | -0.0%, -8.1% | 0.48 → 0.47 | 867.4 → 806.6 (-7.0%) |
| Q9 · 0.25 · F | 497.4 → 500.5 (+0.6%) | 496.4 → 499.1 | 495.8 → 411.1 (-17.1%) | -20.2%, -13.8% | 0.48 → 0.35 | 802.2 → 786.3 (-2.0%) |
| Q9 · 0.25 · R | 445.9 → 485.9 (+9.0%) | 444.5 → 484.4 | 424.7 → 498.3 (+17.3%) | +5.4%, +29.2% | 0.47 → 0.33 | 711.0 → 781.9 (+10.0%) |
| Q10 · 0.5 · AA | 1,437.4 → 1,694.5 (+17.9%) | 1,436.3 → 1,693.2 | 1,454.7 → 1,094.7 (-24.7%) | -37.5%, -9.2% | 0.20 → 0.20 | 1,316.1 → 1,309.7 (-0.5%) |
| Q10 · 0.5 · F | 1,666.2 → 1,760.6 (+5.7%) | 1,664.6 → 1,759.6 | 1,192.0 → 1,075.0 (-9.8%) | -14.8%, -4.0% | 0.21 → 0.18 | 1,335.9 → 1,282.0 (-4.0%) |
| Q10 · 0.5 · R | 1,796.0 → 1,670.6 (-7.0%) | 1,794.6 → 1,669.3 | 1,142.7 → 1,229.6 (+7.6%) | +25.0%, -8.8% | 0.19 → 0.16 | 1,251.1 → 1,327.4 (+6.1%) |
| Q21 · 1 CPU · 0.1 · AA | 329.8 → 337.2 (+2.2%) | 328.9 → 336.7 | 144.7 → 149.7 (+3.4%) | +1.4%, +5.6% | 0.08 → 0.08 | 148.7 → 154.6 (+3.9%) |
| Q21 · 1 CPU · 0.1 · F | 324.2 → 329.1 (+1.5%) | 323.6 → 328.7 | 145.6 → 141.6 (-2.8%) | -2.8%, -2.7% | 0.07 → 0.07 | 149.1 → 148.6 (-0.3%) |
| Q21 · 1 CPU · 0.1 · R | 325.9 → 315.4 (-3.2%) | 325.2 → 314.9 | 143.0 → 141.3 (-1.2%) | +1.1%, -3.5% | 0.08 → 0.07 | 144.7 → 144.0 (-0.4%) |
| Q10 · 1 CPU · 0.1 · AA | 270.9 → 273.1 (+0.8%) | 270.0 → 272.3 | 99.4 → 100.6 (+1.2%) | -0.2%, +2.7% | 0.16 → 0.17 | 97.8 → 102.5 (+4.7%) |
| Q10 · 1 CPU · 0.1 · F | 261.6 → 277.8 (+6.2%) | 260.4 → 277.0 | 94.6 → 97.2 (+2.8%) | -0.8%, +6.3% | 0.16 → 0.17 | 96.8 → 99.6 (+2.9%) |
| Q10 · 1 CPU · 0.1 · R | 260.0 → 260.9 (+0.3%) | 259.1 → 260.3 | 96.0 → 97.8 (+1.9%) | +5.9%, -1.9% | 0.16 → 0.16 | 98.0 → 99.4 (+1.4%) |
| Q9 · 1 CPU · 0.5 · AA | 856.5 → 848.6 (-0.9%) | 855.6 → 847.6 | 733.7 → 706.6 (-3.7%) | -2.1%, -5.2% | 0.37 → 0.35 | 780.9 → 694.0 (-11.1%) |
| Q9 · 1 CPU · 0.5 · F | 878.8 → 879.1 (+0.0%) | 878.2 → 878.2 | 702.8 → 679.2 (-3.4%) | -7.5%, +1.1% | 0.37 → 0.39 | 813.1 → 763.7 (-6.1%) |
| Q9 · 1 CPU · 0.5 · R | 858.9 → 883.6 (+2.9%) | 857.7 → 882.7 | 748.4 → 730.7 (-2.4%) | +4.5%, -9.0% | 0.36 → 0.33 | 750.7 → 838.8 (+11.7%) |

### Memory and spill

| Run | Allocation MiB | State MiB | RSS MiB | GC ms | Gen 2 | JIT ms | Runs | Bytes written |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 · 0.1 · F | 30.20 → 29.98 | 3.072 → 3.072 | 201.3 → 207.8 | 18.45 → 18.47 | 11.0 → 11.0 | 7.7 → 16.9 | 52 → 52 | 10,029,544 → 10,029,544 |
| Q21 · 0.1 · R | 30.19 → 29.90 | 3.072 → 3.072 | 207.9 → 207.5 | 17.07 → 17.73 | 11.0 → 11.0 | 0.2 → 4.9 | 52 → 52 | 10,029,544 → 10,029,544 |
| Q1 · 0.1 · F | 0.54 → 0.54 | 0.035 → 0.035 | 203.5 → 193.4 | 9.01 → 8.22 | 10.5 → 10.5 | 0.0 → 0.0 | 0 → 0 | 0 → 0 |
| Q1 · 0.1 · R | 0.56 → 0.56 | 0.035 → 0.035 | 193.4 → 189.8 | 8.77 → 9.91 | 10.0 → 11.0 | 0.0 → 0.0 | 0 → 0 | 0 → 0 |
| Q10 · 0.1 · F | 11.40 → 11.28 | 8.475 → 8.482 | 254.5 → 267.7 | 14.34 → 14.05 | 7.0 → 7.0 | 0.0 → 0.0 | 0 → 0 | 0 → 0 |
| Q10 · 0.1 · R | 11.26 → 11.27 | 8.475 → 8.482 | 272.5 → 266.7 | 14.70 → 15.97 | 7.0 → 7.0 | 0.2 → 0.3 | 0 → 0 | 0 → 0 |
| Q21 · 0.25 · F | 63.38 → 62.82 | 4.866 → 4.866 | 187.9 → 200.1 | 52.96 → 56.97 | 27.8 → 28.0 | 95.7 → 92.6 | 56 → 56 | 25,806,688 → 25,806,688 |
| Q21 · 0.25 · R | 63.36 → 62.86 | 4.866 → 4.866 | 196.4 → 199.3 | 56.80 → 54.56 | 27.0 → 27.5 | 85.8 → 83.6 | 56 → 56 | 25,806,688 → 25,806,688 |
| Q10 · 0.25 · F | 97.09 → 96.37 | 15.224 → 15.232 | 326.3 → 321.7 | 84.98 → 84.98 | 19.0 → 18.0 | 138.0 → 94.6 | 16 → 16 | 7,988,168 → 7,988,168 |
| Q10 · 0.25 · R | 96.98 → 96.48 | 15.224 → 15.232 | 322.6 → 325.1 | 83.21 → 80.54 | 18.5 → 16.5 | 181.8 → 182.6 | 16 → 16 | 7,988,168 → 7,988,168 |
| Q9 · 0.25 · F | 68.23 → 68.29 | 4.432 → 4.432 | 255.6 → 253.6 | 57.88 → 56.98 | 32.5 → 32.5 | 153.6 → 131.5 | 32 → 32 | 12,933,680 → 12,933,680 |
| Q9 · 0.25 · R | 68.33 → 68.28 | 4.432 → 4.432 | 246.8 → 278.0 | 55.43 → 54.52 | 32.8 → 32.2 | 130.1 → 169.7 | 32 → 32 | 12,933,680 → 12,933,680 |
| Q10 · 0.5 · F | 242.96 → 235.94 | 32.006 → 32.014 | 389.8 → 358.6 | 216.20 → 202.86 | 41.0 → 38.0 | 304.6 → 248.8 | 18 → 18 | 22,421,856 → 22,421,856 |
| Q10 · 0.5 · R | 243.26 → 235.66 | 32.006 → 32.014 | 395.7 → 375.5 | 202.69 → 197.99 | 41.0 → 41.5 | 216.7 → 268.4 | 18 → 18 | 22,421,856 → 22,421,856 |
| Q21 · 1 CPU · 0.1 · F | 29.95 → 29.74 | 3.072 → 3.072 | 151.7 → 154.8 | 14.26 → 17.73 | 11.0 → 10.5 | 0.0 → 0.0 | 52 → 52 | 10,029,544 → 10,029,544 |
| Q21 · 1 CPU · 0.1 · R | 29.96 → 29.74 | 3.072 → 3.072 | 146.8 → 147.8 | 12.27 → 15.07 | 8.0 → 11.0 | 0.0 → 0.0 | 52 → 52 | 10,029,544 → 10,029,544 |
| Q10 · 1 CPU · 0.1 · F | 11.19 → 11.20 | 8.475 → 8.482 | 178.1 → 177.3 | 12.73 → 13.66 | 7.5 → 8.0 | 0.0 → 0.0 | 0 → 0 | 0 → 0 |
| Q10 · 1 CPU · 0.1 · R | 11.19 → 11.20 | 8.475 → 8.482 | 175.8 → 178.7 | 13.08 → 13.25 | 7.5 → 8.0 | 0.0 → 0.0 | 0 → 0 | 0 → 0 |
| Q9 · 1 CPU · 0.5 · F | 112.98 → 112.98 | 7.044 → 7.044 | 141.8 → 141.1 | 85.18 → 90.20 | 64.8 → 65.8 | 0.0 → 0.0 | 48 → 48 | 26,175,976 → 26,175,976 |
| Q9 · 1 CPU · 0.5 · R | 113.03 → 112.98 | 7.044 → 7.044 | 138.0 → 133.3 | 85.46 → 90.39 | 65.8 → 64.8 | 0.0 → 0.0 | 48 → 48 | 26,175,976 → 26,175,976 |

### Operator profiles

Operator time excludes children. Driver allocation covers only the thread driving that operator. The rows sum matching stages for filtered distinct counts in Q21, grouping in Q10, the join chain in Q9 and the scan pipeline in Q1. Decode time sums work across readers. The cold schema measurement is part of the time to first pull.

| Run | Cold schema ms | Warm first pull ms | Operator ms | Driver MiB | Decode ms | Reader wait ms | Peak live spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 · 0.1 · F | 76.7 → 77.9 | 162.4 → 177.7 | 66.9 → 59.2 | 5.11 → 4.89 | 64.8 → 65.4 | 27.8 → 28.1 | 3.55 → 3.55 |
| Q21 · 0.1 · R | 77.2 → 97.7 | 170.6 → 158.2 | 62.2 → 49.5 | 5.11 → 4.86 | 50.6 → 46.6 | 16.9 → 20.4 | 3.55 → 3.55 |
| Q1 · 0.1 · F | 92.6 → 87.9 | 62.2 → 63.0 | 32.3 → 31.8 | 0.15 → 0.15 | 62.4 → 54.0 | 24.1 → 19.0 | 0.00 → 0.00 |
| Q1 · 0.1 · R | 95.4 → 91.0 | 64.7 → 65.6 | 32.9 → 29.8 | 0.17 → 0.17 | 56.5 → 53.6 | 21.2 → 17.4 | 0.00 → 0.00 |
| Q10 · 0.1 · F | 93.3 → 96.5 | 107.9 → 111.8 | 38.8 → 35.9 | 5.93 → 5.94 | 63.4 → 67.0 | 8.5 → 17.5 | 0.00 → 0.00 |
| Q10 · 0.1 · R | 84.9 → 93.1 | 108.2 → 113.5 | 30.3 → 26.2 | 5.93 → 5.94 | 62.8 → 62.3 | 17.3 → 10.5 | 0.00 → 0.00 |
| Q21 · 0.25 · F | 86.3 → 87.5 | 417.3 → 433.6 | 220.5 → 138.0 | 8.14 → 7.58 | 150.2 → 157.9 | 45.3 → 56.8 | 8.02 → 8.02 |
| Q21 · 0.25 · R | 88.2 → 84.4 | 446.4 → 426.0 | 134.9 → 147.3 | 8.12 → 7.59 | 161.6 → 147.6 | 47.3 → 47.1 | 8.02 → 8.02 |
| Q10 · 0.25 · F | 85.5 → 105.6 | 698.2 → 674.9 | 101.8 → 112.8 | 19.39 → 18.56 | 127.4 → 140.1 | 61.9 → 75.9 | 7.62 → 7.62 |
| Q10 · 0.25 · R | 93.2 → 95.9 | 568.8 → 639.3 | 71.8 → 103.5 | 19.39 → 18.56 | 136.2 → 129.4 | 62.6 → 62.0 | 7.62 → 7.62 |
| Q9 · 0.25 · F | 94.2 → 104.3 | 495.1 → 410.5 | 361.7 → 370.6 | 57.63 → 57.67 | 179.6 → 176.0 | 32.0 → 29.5 | 12.33 → 12.33 |
| Q9 · 0.25 · R | 91.8 → 98.8 | 424.0 → 497.7 | 329.6 → 357.7 | 57.71 → 57.67 | 169.4 → 183.5 | 25.9 → 36.3 | 12.33 → 12.33 |
| Q10 · 0.5 · F | 92.1 → 97.8 | 1,191.4 → 1,074.5 | 281.7 → 306.6 | 108.85 → 101.83 | 274.7 → 250.0 | 133.7 → 108.6 | 15.22 → 15.22 |
| Q10 · 0.5 · R | 110.3 → 93.6 | 1,142.0 → 1,229.1 | 303.9 → 285.1 | 108.85 → 101.83 | 261.1 → 248.9 | 118.1 → 108.1 | 15.22 → 15.22 |
| Q21 · 1 CPU · 0.1 · F | 94.5 → 81.7 | 144.5 → 141.2 | 51.1 → 48.8 | 5.07 → 4.86 | 34.8 → 37.2 | 0.0 → 0.0 | 3.55 → 3.55 |
| Q21 · 1 CPU · 0.1 · R | 95.6 → 80.6 | 142.7 → 141.1 | 51.7 → 48.9 | 5.07 → 4.86 | 33.4 → 35.4 | 0.0 → 0.0 | 3.55 → 3.55 |
| Q10 · 1 CPU · 0.1 · F | 98.9 → 97.8 | 94.2 → 96.8 | 17.7 → 17.5 | 5.93 → 5.94 | 45.8 → 47.4 | 0.0 → 0.0 | 0.00 → 0.00 |
| Q10 · 1 CPU · 0.1 · R | 90.4 → 90.4 | 95.5 → 97.4 | 17.8 → 16.9 | 5.93 → 5.94 | 46.6 → 47.5 | 0.0 → 0.0 | 0.00 → 0.00 |
| Q9 · 1 CPU · 0.5 · F | 100.7 → 110.3 | 702.2 → 678.6 | 410.7 → 384.8 | 91.83 → 91.83 | 238.9 → 248.1 | 0.0 → 0.0 | 24.96 → 24.96 |
| Q9 · 1 CPU · 0.5 · R | 111.3 → 99.3 | 747.9 → 730.2 | 381.2 → 436.7 | 91.87 → 91.83 | 242.1 → 248.4 | 0.0 → 0.0 | 24.96 → 24.96 |

## First action and worker reuse

A worker ran one first action and four warm calls. The prestarted and runtime rows put two parse calls before the first action and show their combined time under setup. Fresh worker startup is inside the first action. Runtime adds per-action diagnostics. The session column sums all five actions without setup. CPU sums action deltas. GC, JIT and allocation use worker totals. RSS is the maximum process high-water mark. Every sequence verified stable worker identity and empty spill storage. The later set followed the full suites and still overlapped other local measurements.

| Worker | Setup ms | First pull ms | First action ms | Warm ms | Session ms | CPU ms | Allocation MiB | GC ms | JIT ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fresh · AA | — | 410.1 → 386.0 | 414.1 → 389.5 (-5.9%) | 202.7 → 203.1 (+0.2%) | 1,220.3 → 1,215.1 | 1,415.0 → 1,410.0 | 153.3 → 153.3 | 76.5 → 72.7 | 135.1 → 169.7 | 176.6 → 184.5 |
| Prestarted · AA | 50.0 → 57.7 | 343.7 → 345.5 | 347.5 → 350.0 (+0.7%) | 203.2 → 200.1 (-1.5%) | 1,179.2 → 1,166.7 | 1,335.0 → 1,400.0 | 153.4 → 153.4 | 73.2 → 73.7 | 136.3 → 219.0 | 175.0 → 177.8 |
| Runtime · AA | 53.8 → 49.9 | 328.1 → 346.3 | 331.5 → 351.1 (+5.9%) | 216.8 → 223.0 (+2.9%) | 1,210.9 → 1,217.2 | 1,480.0 → 1,430.0 | 153.8 → 153.5 | 83.4 → 84.9 | 224.8 → 237.0 | 179.7 → 176.8 |
| Fresh · F | — | 363.0 → 379.1 | 366.5 → 382.2 (+4.3%) | 186.1 → 209.0 (+12.3%) | 1,117.1 → 1,232.2 | 1,355.0 → 1,395.0 | 153.4 → 152.1 | 74.2 → 67.4 | 145.9 → 164.3 | 187.6 → 172.6 |
| Prestarted · F | 53.4 → 49.5 | 297.4 → 343.2 | 300.9 → 346.9 (+15.3%) | 189.9 → 178.0 (-6.3%) | 1,066.7 → 1,055.3 | 1,275.0 → 1,215.0 | 153.5 → 152.4 | 73.3 → 71.0 | 145.0 → 118.2 | 180.2 → 174.0 |
| Runtime · F | 50.2 → 50.4 | 312.3 → 318.9 | 317.0 → 323.0 (+1.9%) | 183.1 → 199.4 (+8.9%) | 1,053.8 → 1,126.7 | 1,275.0 → 1,275.0 | 153.6 → 152.5 | 80.5 → 78.6 | 147.6 → 128.3 | 185.4 → 180.6 |
| Fresh · R | — | 377.6 → 343.3 | 380.7 → 346.7 (-8.9%) | 188.1 → 214.1 (+13.8%) | 1,148.4 → 1,210.7 | 1,330.0 → 1,500.0 | 153.4 → 152.3 | 73.0 → 73.0 | 96.6 → 199.6 | 186.3 → 179.9 |
| Prestarted · R | 57.7 → 51.6 | 344.1 → 337.5 | 346.9 → 341.5 (-1.6%) | 186.6 → 216.6 (+16.1%) | 1,101.9 → 1,204.6 | 1,310.0 → 1,445.0 | 153.5 → 152.3 | 72.1 → 72.4 | 156.4 → 215.5 | 172.0 → 172.6 |
| Runtime · R | 57.9 → 50.4 | 313.4 → 303.9 | 317.3 → 307.0 (-3.2%) | 197.5 → 201.5 (+2.0%) | 1,134.6 → 1,102.5 | 1,370.0 → 1,275.0 | 153.7 → 152.7 | 79.4 → 78.7 | 186.7 → 128.6 | 180.8 → 176.3 |
| Fresh · later AA | — | 363.1 → 374.8 | 366.2 → 378.5 (+3.4%) | 168.5 → 204.3 (+21.2%) | 1,043.0 → 1,237.0 | 1,235.0 → 1,465.0 | 153.3 → 153.4 | 68.1 → 72.8 | 81.5 → 180.7 | 179.3 → 184.0 |
| Prestarted · later AA | 54.5 → 48.2 | 311.2 → 303.6 | 314.1 → 306.1 (-2.5%) | 203.0 → 182.4 (-10.1%) | 1,117.6 → 1,030.4 | 1,295.0 → 1,225.0 | 153.5 → 153.5 | 70.3 → 69.1 | 126.7 → 114.5 | 174.9 → 176.2 |
| Runtime · later AA | 49.7 → 48.1 | 286.7 → 296.9 | 290.8 → 300.0 (+3.1%) | 186.6 → 184.4 (-1.2%) | 1,078.4 → 1,041.0 | 1,330.0 → 1,220.0 | 153.6 → 153.7 | 82.8 → 79.2 | 147.7 → 109.7 | 171.7 → 181.5 |
| Fresh · later F | — | 350.0 → 330.3 | 353.5 → 333.3 (-5.7%) | 163.7 → 177.8 (+8.7%) | 1,024.3 → 1,055.8 | 1,285.0 → 1,185.0 | 153.4 → 152.4 | 69.8 → 64.1 | 145.3 → 100.1 | 175.7 → 171.2 |
| Prestarted · later F | 48.6 → 48.4 | 286.2 → 296.9 | 290.3 → 300.7 (+3.6%) | 156.0 → 149.8 (-4.0%) | 954.9 → 908.9 | 1,130.0 → 1,050.0 | 153.4 → 152.5 | 63.2 → 62.3 | 124.4 → 72.4 | 171.9 → 178.4 |
| Runtime · later F | 47.9 → 45.4 | 305.4 → 300.5 | 309.5 → 304.5 (-1.6%) | 195.1 → 175.9 (-9.8%) | 1,108.9 → 1,011.4 | 1,325.0 → 1,235.0 | 153.6 → 152.5 | 73.6 → 73.1 | 212.1 → 167.2 | 184.7 → 171.0 |
| Fresh · later R | — | 366.3 → 354.3 | 369.1 → 357.8 (-3.1%) | 182.1 → 214.5 (+17.8%) | 1,108.8 → 1,191.1 | 1,345.0 → 1,460.0 | 153.3 → 152.3 | 70.4 → 68.8 | 129.9 → 219.3 | 178.9 → 176.5 |
| Prestarted · later R | 45.9 → 48.7 | 312.8 → 296.9 | 316.5 → 301.5 (-4.7%) | 183.2 → 201.6 (+10.1%) | 1,064.3 → 1,092.1 | 1,265.0 → 1,270.0 | 153.4 → 152.2 | 67.2 → 66.8 | 149.0 → 126.4 | 172.4 → 176.1 |
| Runtime · later R | 49.2 → 47.0 | 293.6 → 288.7 | 297.1 → 291.9 (-1.7%) | 175.1 → 181.8 (+3.8%) | 1,006.4 → 1,031.6 | 1,190.0 → 1,215.0 | 153.7 → 152.6 | 73.5 → 68.9 | 107.7 → 148.8 | 186.7 → 179.1 |

### Fresh worker warm calls

Each column W1 through W4 shows elapsed milliseconds for that position. Warm CPU is the median per action in each leg, from process counters sampled at action boundaries with 10 ms resolution. Context switches are lower bounds per warm action over matched thread IDs. Exited or unobserved threads can be missing. Scheduler wait was unavailable. Switch counts cannot establish the cause of a timing change.

| Run | W1 | W2 | W3 | W4 | Warm CPU ms | Voluntary switches | Involuntary switches |
| --- | --- | --- | --- | --- | --- | --- | --- |
| AA | 183.0 → 188.1 | 208.4 → 192.7 | 209.4 → 234.0 | 205.4 → 210.9 | 242.5 → 252.5 | 640.5 → 777.0 | 387.2 → 559.5 |
| F | 177.6 → 189.1 | 185.0 → 199.6 | 200.0 → 243.5 | 187.9 → 217.7 | 237.5 → 250.0 | 581.0 → 818.5 | 275.0 → 699.2 |
| R | 181.4 → 199.7 | 193.2 → 236.1 | 188.4 → 210.2 | 204.7 → 218.0 | 232.5 → 285.0 | 594.5 → 678.2 | 253.2 → 356.0 |
| Later AA | 160.9 → 217.4 | 151.7 → 233.0 | 181.9 → 196.3 | 182.2 → 211.8 | 207.5 → 262.5 | 658.2 → 798.8 | 332.2 → 504.2 |
| Later F | 164.2 → 162.6 | 163.1 → 210.5 | 161.5 → 170.2 | 182.0 → 179.1 | 225.0 → 207.5 | 670.0 → 625.8 | 324.5 → 311.8 |
| Later R | 183.1 → 170.0 | 162.8 → 229.5 | 187.7 → 217.1 | 206.1 → 216.7 | 240.0 → 275.0 | 546.8 → 670.0 | 148.5 → 387.5 |

The first fresh-worker comparison showed 12.3% and 13.8% higher warm latency. The later comparison measured +8.7% and +17.8%, against +21.2% for unchanged installations. In the later forward order, warm worker CPU fell from 225 to 207.5 ms and JIT fell from 145.3 to 100.1 ms across the sequence. Both rose in reverse. Neither compilation nor scheduling alone explains the four warm losses. The extra startup diagnostics and five-action sequences also differ from the matrix timings.

## All 22 queries

Each sum combines one median per query at SF 0.1. The serial controls disable spill. A suite total can hide individual regressions.

| Mode | Cold ms | Warm ms | Adjacent pairs | CPU ms | Allocation MiB | GC ms | Bytes written |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Bounded · AA | 5,602.4 → 5,580.5 (-0.4%) | 1,749.8 → 1,774.5 (+1.4%) | -1.9%, +4.8% | 2,157.4 → 2,082.0 | 198.8 → 199.0 | 184.2 → 176.2 | 22,162,480 → 22,162,480 |
| Bounded · F | 5,290.9 → 5,265.2 (-0.5%) | 1,625.2 → 1,640.1 (+0.9%) | +2.7%, -0.8% | 1,985.4 → 1,973.8 | 198.7 → 198.9 | 163.2 → 164.6 | 22,162,480 → 22,162,480 |
| Bounded · R | 5,305.5 → 5,271.2 (-0.6%) | 1,657.5 → 1,618.2 (-2.4%) | -2.8%, -1.9% | 1,920.3 → 2,018.9 | 198.9 → 198.7 | 158.7 → 165.8 | 22,162,480 → 22,162,480 |
| Serial · AA | 5,139.6 → 5,508.1 (+7.2%) | 1,075.3 → 1,145.6 (+6.5%) | +12.2%, +1.2% | 1,100.6 → 1,152.4 | 189.8 → 189.6 | 84.2 → 91.0 | 0 → 0 |
| Serial · F | 4,949.4 → 4,941.0 (-0.2%) | 1,049.8 → 1,029.9 (-1.9%) | -2.4%, -1.4% | 1,046.8 → 1,042.0 | 189.6 → 189.7 | 76.7 → 75.8 | 0 → 0 |
| Serial · R | 5,033.9 → 4,981.5 (-1.0%) | 1,041.9 → 1,034.5 (-0.7%) | -5.4%, +4.3% | 1,041.7 → 1,043.9 | 189.9 → 189.6 | 77.0 → 73.8 | 0 → 0 |

### Individual changes

Each triplet lists AA, forward and reverse percentage changes. Positive values indicate more elapsed time.

| Query | Bounded warm | Bounded cold | Serial warm | Serial cold |
| --- | --- | --- | --- | --- |
| Q1 | +1.5%, -2.8%, -5.9% | +12.8%, -0.6%, -3.4% | +22.4%, -1.2%, -1.2% | +16.7%, +2.6%, +1.1% |
| Q2 | +1.7%, +7.5%, -2.2% | +2.0%, -3.8%, -1.0% | +21.1%, -1.8%, -1.9% | +16.6%, -0.0%, -0.6% |
| Q3 | -0.8%, -2.4%, -11.9% | -2.9%, -0.6%, +2.2% | +21.9%, -0.5%, +1.7% | +13.1%, +1.6%, +0.3% |
| Q4 | +2.3%, -2.3%, +17.9% | +3.2%, +6.2%, +1.7% | +1.5%, -1.1%, +2.3% | +7.6%, -0.9%, -1.4% |
| Q5 | -0.5%, +26.3%, -11.1% | -3.4%, +2.1%, +12.8% | +2.6%, +2.2%, -5.5% | +1.1%, +2.2%, -5.4% |
| Q6 | +10.1%, +13.1%, -13.1% | +0.4%, +9.1%, -9.1% | +5.1%, +4.5%, -20.1% | +6.8%, -4.2%, -9.5% |
| Q7 | -9.4%, +10.6%, +3.1% | -2.2%, -4.4%, +1.3% | +11.0%, +0.5%, -3.5% | +13.2%, +2.7%, -5.4% |
| Q8 | +11.3%, +10.3%, -14.5% | +5.1%, +0.1%, -5.8% | +2.5%, -2.9%, +0.8% | +2.1%, -0.7%, -3.2% |
| Q9 | +42.2%, +10.1%, +3.0% | -1.4%, +0.7%, +0.1% | +3.0%, -4.0%, +0.7% | -2.9%, -5.9%, +20.4% |
| Q10 | +21.5%, -5.1%, +17.8% | +9.7%, -0.2%, +4.7% | +6.7%, +1.7%, -4.5% | +11.6%, +1.7%, -5.5% |
| Q11 | -13.6%, +5.9%, +5.9% | +0.9%, +2.4%, -1.9% | -1.5%, -4.1%, -3.6% | +6.2%, -0.7%, -1.6% |
| Q12 | +1.8%, +9.4%, -9.6% | -6.3%, +7.2%, -7.3% | +5.1%, -4.0%, -0.4% | +7.4%, -5.6%, +0.8% |
| Q13 | +26.1%, -6.6%, +5.2% | -3.9%, -9.3%, -2.8% | +7.0%, -1.1%, +3.2% | -0.2%, -1.8%, +4.0% |
| Q14 | -4.7%, +2.2%, -4.7% | -0.0%, -6.3%, +2.1% | +6.6%, +4.4%, -0.1% | +5.5%, +1.0%, -4.1% |
| Q15 | -0.6%, +2.0%, +2.5% | -2.4%, +3.6%, +2.3% | +5.8%, +2.3%, -6.6% | +6.9%, +5.3%, -2.9% |
| Q16 | +0.8%, -9.5%, -9.9% | -3.1%, -2.5%, -1.1% | +6.6%, -2.8%, +5.5% | +44.2%, -2.4%, -1.2% |
| Q17 | +10.4%, -9.3%, -5.0% | -5.3%, -4.9%, -4.2% | +4.0%, -6.8%, +3.8% | -0.3%, -2.6%, -3.0% |
| Q18 | -31.9%, +2.6%, +4.9% | +0.0%, -1.2%, -1.8% | +4.1%, +0.8%, +0.4% | +3.1%, +0.0%, +2.0% |
| Q19 | -16.5%, +5.1%, -7.0% | +1.5%, +0.7%, -0.4% | +4.2%, -0.7%, -1.1% | -0.6%, +1.2%, +1.4% |
| Q20 | -13.5%, +10.2%, -5.7% | -8.3%, +2.3%, -2.0% | +2.3%, +8.0%, +7.6% | +3.5%, +6.3%, -7.6% |
| Q21 | -3.5%, -15.9%, -6.9% | -2.4%, -2.1%, -0.8% | -0.4%, -17.5%, +4.9% | +0.5%, -1.5%, -3.7% |
| Q22 | -15.7%, +7.3%, +4.2% | +1.0%, -4.4%, -1.0% | +3.5%, +0.7%, -3.1% | +5.1%, -1.0%, +1.2% |

### Remaining costs

The five largest warm gaps per mode compare the four candidate legs with their matching DuckDB medians. The timed workloads use the same generated data. The cold columns include the first execution in each engine.

| Mode | Query | Warm ms | DuckDB warm ms | Gap ms | Cold ms | DuckDB cold ms |
| --- | --- | --- | --- | --- | --- | --- |
| Bounded | Q21 | 178.6 | 29.9 | 148.7 | 361.3 | 35.3 |
| Bounded | Q9 | 154.2 | 30.8 | 123.4 | 319.6 | 35.2 |
| Bounded | Q10 | 121.0 | 25.9 | 95.0 | 297.2 | 28.1 |
| Bounded | Q18 | 116.4 | 21.4 | 95.0 | 262.6 | 23.5 |
| Bounded | Q17 | 95.8 | 16.1 | 79.7 | 260.3 | 17.7 |
| Serial | Q19 | 69.5 | 24.5 | 45.0 | 233.6 | 26.8 |
| Serial | Q1 | 71.9 | 28.9 | 42.9 | 209.6 | 33.1 |
| Serial | Q10 | 65.9 | 34.9 | 31.0 | 268.9 | 40.5 |
| Serial | Q17 | 59.9 | 29.4 | 30.5 | 238.9 | 33.4 |
| Serial | Q13 | 58.3 | 28.6 | 29.7 | 166.6 | 33.1 |

### Follow-up checks

We repeated the queries with higher warm time in both orders in the final suites. The bounded repeat had four warm actions per session. The serial repeat had seven. Each used one profile per leg. Triplets give the AA, forward and reverse comparisons.

| Mode | Query | Warm change | Cold change | CPU change | Allocation MiB F | Allocation MiB R |
| --- | --- | --- | --- | --- | --- | --- |
| Bounded | Q7 | -4.8%, -12.4%, -6.0% | +3.2%, -3.8%, -1.0% | -5.2%, -4.7%, +8.8% | 4.88 → 5.00 | 5.00 → 5.00 |
| Bounded | Q9 | +6.8%, -8.7%, -12.0% | -1.7%, +1.5%, -1.6% | -8.4%, -3.9%, -17.2% | 27.61 → 27.61 | 27.68 → 27.74 |
| Bounded | Q11 | -3.9%, -5.3%, +5.2% | -10.3%, -2.2%, +9.0% | +8.9%, -3.2%, +9.7% | 4.23 → 4.23 | 4.25 → 4.26 |
| Bounded | Q15 | -9.1%, +7.6%, -1.7% | -1.4%, +0.5%, -4.9% | -14.2%, +2.1%, -4.6% | 3.28 → 3.31 | 3.28 → 3.28 |
| Bounded | Q18 | -18.5%, -14.5%, +2.0% | -2.0%, -5.7%, -7.7% | -23.6%, -11.4%, -30.9% | 6.38 → 6.47 | 6.46 → 6.47 |
| Bounded | Q22 | +9.8%, +12.1%, -2.2% | -1.8%, -1.8%, +1.0% | +10.3%, +1.0%, -6.4% | 7.03 → 7.03 | 7.03 → 7.06 |
| Serial | Q18 | -2.5%, +0.1%, +3.7% | -0.7%, +0.1%, +2.4% | +0.8%, -5.4%, -5.3% | 22.94 → 22.95 | 22.95 → 22.95 |
| Serial | Q20 | -0.9%, -4.8%, -3.3% | +0.0%, -0.8%, -0.2% | -0.8%, +0.2%, -5.8% | 12.18 → 12.18 | 12.18 → 12.18 |

Among the flagged bounded queries, none was slower in both follow-up orders. Serial Q20 changed direction in both orders and serial Q18 remained 0.1% and 3.7% slower. Recheck Q18 separately before interpreting that difference.

## Rejected partition writer

Trial B included the two retained changes. It also cached an offset-adjusted view of each fixed-width Arrow source column per input batch, including a separate validity reference for nullable columns. Q9 is the primary test of that additional change. The single-worker results below drove the decision to keep the previous staging loop.

| Run | Cold ms | Cold first pull ms | Warm ms | Adjacent pairs | Warm Python ms | CPU ms |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 · 4 CPUs · 0.5 · AA | 1,305.8 → 1,411.8 (+8.1%) | 1,304.8 → 1,410.3 | 1,121.0 → 1,340.7 (+19.6%) | +33.7%, +8.8% | 0.44 → 0.43 | 1,541.0 → 1,741.1 (+13.0%) |
| Q9 · 4 CPUs · 0.5 · F | 1,048.9 → 1,093.3 (+4.2%) | 1,047.8 → 1,091.9 | 987.2 → 1,002.9 (+1.6%) | -3.3%, +7.1% | 0.39 → 0.46 | 1,522.5 → 1,477.7 (-2.9%) |
| Q9 · 4 CPUs · 0.5 · R | 1,030.5 → 1,098.2 (+6.6%) | 1,029.7 → 1,097.4 | 989.1 → 1,001.0 (+1.2%) | +8.1%, -5.6% | 0.44 → 0.38 | 1,439.4 → 1,436.2 (-0.2%) |
| Q9 · 1 CPU · 0.5 · AA | 856.5 → 848.6 (-0.9%) | 855.6 → 847.6 | 733.7 → 706.6 (-3.7%) | -2.1%, -5.2% | 0.37 → 0.35 | 780.9 → 694.0 (-11.1%) |
| Q9 · 1 CPU · 0.5 · F | 856.9 → 846.7 (-1.2%) | 856.3 → 845.8 | 688.5 → 777.0 (+12.9%) | +14.6%, +11.0% | 0.31 → 0.33 | 718.6 → 751.6 (+4.6%) |
| Q9 · 1 CPU · 0.5 · R | 907.4 → 836.6 (-7.8%) | 906.4 → 836.0 | 699.5 → 755.1 (+8.0%) | +6.0%, +10.1% | 0.34 → 0.35 | 759.0 → 962.5 (+26.8%) |

| Run | Allocation MiB | State MiB | RSS MiB | GC ms | Gen 2 | JIT ms | Runs | Bytes written |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 · 4 CPUs · 0.5 · F | 113.33 → 113.36 | 7.044 → 7.044 | 281.5 → 279.4 | 112.52 → 109.84 | 62.5 → 62.8 | 414.8 → 411.4 | 48 → 48 | 26,175,976 → 26,175,976 |
| Q9 · 4 CPUs · 0.5 · R | 113.30 → 113.33 | 7.044 → 7.044 | 276.0 → 287.0 | 111.50 → 111.28 | 62.5 → 63.0 | 354.5 → 367.2 | 48 → 48 | 26,175,976 → 26,175,976 |
| Q9 · 1 CPU · 0.5 · F | 112.98 → 113.00 | 7.044 → 7.044 | 140.8 → 136.4 | 80.69 → 78.78 | 65.5 → 66.0 | 0.0 → 0.0 | 48 → 48 | 26,175,976 → 26,175,976 |
| Q9 · 1 CPU · 0.5 · R | 112.98 → 112.98 | 7.044 → 7.044 | 141.3 → 142.8 | 87.33 → 86.05 | 65.5 → 64.8 | 0.0 → 0.0 | 48 → 48 | 26,175,976 → 26,175,976 |

### Additional probe shapes

The [integer probe benchmark](join_partition_keys.py) forces the right build to spill. Single keys use 150,000 build rows. Pairs use 80,000. The first number in a case is the probe row count and the second is its distinct key count. The separate date join uses 750,000 rows per side with 705,882 non-null matches. Each triplet lists AA, forward and reverse.

| Case | Warm change | CPU change | Allocation MiB F | Allocation MiB R | Written bytes F |
| --- | --- | --- | --- | --- | --- |
| single-32000-29000 | -24.5%, -16.2%, +18.1% | -26.7%, -3.5%, +24.2% | 11.26 → 11.26 | 11.26 → 11.26 | 2,949,568 → 2,949,568 |
| pairs-32000-4300 | +10.9%, -6.1%, -4.7% | +7.7%, -5.7%, +21.0% | 13.91 → 13.90 | 13.96 → 13.87 | 2,276,884 → 2,276,784 |
| pairs-32000-32000 | +26.3%, -23.5%, +2.7% | -16.0%, -30.1%, -7.4% | 13.90 → 13.79 | 13.91 → 13.85 | 2,276,576 → 2,276,980 |
| pairs-80000-80000 | +56.7%, -18.0%, +10.5% | +62.3%, -17.1%, +3.0% | 15.20 → 15.27 | 15.29 → 15.25 | 3,242,744 → 3,242,320 |
| single-6000-6000 | +6.8%, +14.5%, -21.1% | +11.5%, +33.2%, -17.9% | 10.26 → 10.26 | 10.26 → 10.26 | 2,532,032 → 2,532,032 |
| Date lookup | -31.1%, -15.3%, +8.4% | +14.2%, +11.0%, +18.7% | 23.03 → 23.03 | 23.03 → 23.03 | 21,224,696 → 21,224,696 |

### Other trial results

These results belong to B and include the rejected staging change. The later checks repeated queries that took longer warm in both orders of each suite. A, B and the final wheel were each checked against DuckDB. The unchanged controls varied with host load.

| Workload | Query | Warm change | Cold change | CPU change |
| --- | --- | --- | --- | --- |
| Q21 workers | fresh | +0.2%, -0.9%, -3.0% | -5.9%, +6.6%, -5.7% | -0.4%, -7.0%, -4.6% |
| Q21 workers | prestarted | -1.5%, +5.7%, -13.4% | +0.7%, +0.9%, -1.8% | +4.9%, +11.5%, -15.8% |
| Q21 workers | runtime | +2.9%, -6.2%, -13.7% | +5.9%, +17.0%, +5.3% | -3.4%, -3.2%, -3.6% |
| 4 CPUs · 0.1 | Q21 | +1.7%, +11.4%, -2.4% | -3.2%, +0.2%, -7.4% | +56.3%, +8.2%, -24.5% |
| 4 CPUs · 0.1 | Q1 | +19.9%, -9.9%, +15.7% | +1.4%, -7.3%, -5.1% | -17.1%, -3.4%, -1.2% |
| 4 CPUs · 0.1 | Q10 | +21.4%, +2.9%, -22.0% | +3.9%, -0.7%, +0.6% | -11.0%, -2.7%, -23.2% |
| 1 CPU · 0.1 | Q21 | +3.4%, +0.5%, -2.3% | +2.2%, +0.0%, -3.1% | +3.9%, +0.8%, -4.8% |
| 1 CPU · 0.1 | Q10 | +1.2%, -0.8%, -4.6% | +0.8%, +0.4%, -4.0% | +4.7%, +2.0%, -1.4% |
| 4 CPUs · 0.25 | Q21 | -7.4%, -5.3%, -9.2% | -1.2%, -8.4%, -15.0% | -10.4%, -4.8%, -14.3% |
| 4 CPUs · 0.25 | Q10 | -3.2%, +18.6%, +6.2% | +6.5%, +14.4%, +5.5% | -37.6%, -23.2%, +6.4% |
| 4 CPUs · 0.25 | Q9 | -3.9%, +2.8%, -5.8% | -4.0%, +24.9%, +7.6% | -7.0%, -19.9%, -1.8% |
| 4 CPUs · 0.5 | Q10 | -19.9%, +2.5%, +19.0% | +7.6%, +0.1%, -22.4% | -13.6%, -3.7%, -2.9% |
| Q10 repeat | Q10 | -24.7%, +13.0%, +4.7% | +17.9%, -0.3%, -7.4% | -0.5%, -6.6%, -4.9% |
| Bounded suite | All | +1.4%, -1.3%, +4.7% | -0.4%, -1.3%, -0.3% | -3.5%, -0.6%, +6.2% |
| Serial suite | All | +6.5%, +2.9%, +1.8% | +7.2%, +3.4%, +2.2% | +4.7%, +1.8%, +0.8% |
| Bounded repeat | Q4 | -2.7%, -20.3%, +5.9% | -2.4%, -7.8%, +7.6% | +3.4%, -26.3%, +20.1% |
| Bounded repeat | Q5 | +0.1%, +18.1%, +16.7% | +1.2%, +1.7%, +3.7% | +4.3%, +11.6%, +76.4% |
| Bounded repeat | Q7 | +3.8%, -4.9%, +6.3% | -3.2%, +0.4%, +5.4% | +27.0%, +1.6%, +7.4% |
| Bounded repeat | Q9 | -15.6%, +7.9%, -12.1% | +4.4%, -4.7%, -3.6% | +19.1%, -8.6%, -3.4% |
| Bounded repeat | Q20 | -3.0%, +11.8%, +6.3% | -4.2%, +0.2%, +0.3% | -1.0%, +15.5%, +31.7% |
| Bounded repeat | Q22 | -10.5%, -7.3%, -1.7% | +2.0%, -4.5%, +2.7% | +2.9%, +9.3%, +4.3% |
| Serial repeat | Q2 | +0.5%, -1.3%, +23.4% | +3.5%, -0.5%, +23.0% | -0.9%, -4.7%, +24.2% |
| Serial repeat | Q3 | -1.7%, -1.0%, +10.3% | -1.8%, -3.3%, +21.1% | +2.7%, +1.3%, +11.1% |
| Serial repeat | Q6 | -8.1%, -17.6%, +20.8% | -3.4%, -17.5%, +8.4% | -0.8%, -15.4%, +4.8% |
| Serial repeat | Q9 | +1.7%, +2.6%, +6.8% | -0.3%, -0.6%, +0.1% | +8.6%, +1.7%, +2.8% |
| Serial repeat | Q10 | +2.9%, -5.8%, +0.7% | +1.0%, -0.6%, +8.2% | +3.6%, -3.7%, -0.7% |
| Serial repeat | Q12 | +1.2%, +0.0%, +3.7% | -2.1%, +2.1%, +5.7% | +3.7%, +2.1%, +0.6% |
| Serial repeat | Q13 | -4.0%, -4.4%, +7.3% | -2.3%, -1.9%, +7.6% | -11.8%, -6.3%, +5.7% |
| Serial repeat | Q14 | -0.0%, -0.8%, +6.6% | +5.8%, -2.1%, +8.8% | +4.3%, -4.2%, +7.9% |
| Serial repeat | Q15 | +6.1%, +2.2%, +4.7% | +0.3%, +9.2%, +2.5% | -3.1%, -1.7%, +0.7% |
| Serial repeat | Q16 | +10.1%, -2.4%, +7.2% | -6.4%, -0.9%, +2.8% | -6.2%, +2.3%, +3.0% |
| Serial repeat | Q17 | -3.1%, -3.6%, +1.4% | -4.9%, +2.8%, +3.3% | -1.6%, +1.9%, -2.3% |
| Serial repeat | Q22 | +22.4%, -16.7%, +3.9% | +5.3%, -8.8%, +3.7% | +23.4%, -19.3%, +5.2% |

## Validation

Across the controls, trial and final build, the matrices checked 6,080 timed query actions against DuckDB and collected 1,756 subsequent profiles. RePark output schemas, result digests and generated input hashes agreed across the comparisons for each query and scale. No profile retained tracked state, spill or queued Parquet bytes. The startup checks covered another 480 actions. The smaller forced joins verified 420 warm calls. The date comparison checked 108 actions across 12 sessions. In all runs the same input sizes and limits applied to both builds in a comparison.

The final build passed all 4,317 .NET Release tests and 2,783 installed-wheel Python tests. The Python total includes 495 benchmark tests. The native Iceberg installation smoke passed. The data tests used generated tables and isolated networking.

- [Pair page tests](../../tests/RePark.Tests/ClusteredPairSpillTests.cs) compare wide and narrowed spill across both key orders, nonzero offsets, complete data, late nulls, signed extrema, duplicates, a late decrease and a failed write.
- [Composite group tests](../../tests/RePark.Tests/CompositeAggregateAdmissionTests.cs) compare adaptive and ordinary grouping on null IDs, negative IDs, collisions in the low 16 bits, different string fields for the same ID, late updates on both paths, quota failure and retry.
- [Join tests](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) exercise a sliced date input changing from complete to mixed, all-null and complete again. They check every match and the index row count.

The resource supervisor sampled command trees every 250 ms. Maximum sampled RSS includes child processes and can count shared pages more than once. Peaks between samples can be missed. Builds and checks can overlap on different CPU sets. The process-tree peaks describe individual commands. The data remained in RAM-backed scratch storage. Device writes were not measured.

The peak sampled RSS was 877.0 MiB for a query matrix, 612.6 MiB for a worker diagnostic and 328.3 MiB for a standalone join diagnostic. The highest sampled process-tree RSS in the installed Python suite was 3,630.4 MiB. At least 97 GiB of RAM, 59 GiB on the RAM-backed filesystem and 110 GiB on the source volume remained available during supervised checks. The host swap-out counter did not increase during this work.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and the [matrix and worker functions](short-scans-and-order-lookups.md#reproduction). Build A and C from the listed revisions. Set `A`, `AA` and `C` to the interpreter paths of A, a second baseline installation and C. Use a different run name for every call. For unchanged runs replace C with AA. For reverse runs swap A and C and reverse the explicit query lists. Keep the default order for full suites.

```bash
# Pin cpus to four available CPUs and cores to their comma-separated list.
bounded=(--mode parallel-spill --spill bounded)
measure final "$A" "$C" .1 1 2 1 "${bounded[@]}"
measure scale "$A" "$C" .5 1 3 1 "${bounded[@]}" --queries 10 --schema-timings
measure medium "$A" "$C" .25 1 3 2 "${bounded[@]}" --queries 21,10,9 --schema-timings
worker_sessions workers "$A" "$C" 21 4
measure quiet "$A" "$C" .1 1 9 3 "${bounded[@]}" --queries 21,1,10 --schema-timings
# Use one available CPU for the following calls.
measure serfinal "$A" "$C" .1 1 2 1 --mode serial
measure safe "$A" "$C" .5 1 3 2 --mode bounded --queries 9 --schema-timings
measure alone "$A" "$C" .1 1 9 3 --mode bounded --queries 21,10 --schema-timings
```

Repeat the worker comparison after the full suites finish. For the final follow-up use four warm repeats and one profile for bounded Q7, Q9, Q11, Q15, Q18 and Q22. Use seven warm repeats and one profile for serial Q18 and Q20. Run the four-worker SF 0.1 focused comparison after the other matrices. AA controls for the full suites, the SF 0.25 comparison and the single-worker matrices were shared with the trial. The final Q10-only comparison uses the trial's Q10-only AA control.

B was an uncommitted experiment. In the fixed-width writer it prepared a slice of each Arrow values buffer per input batch, stored nullable columns separately and copied each selected cell at its row offset from the slice. The trial used the same matrix settings plus a combined Q9 and Q10 run at SF 0.5 with two warm repeats and two profiles. Follow-up checks used five warm repeats and one profile per query. Run `python -m tools.benchmarks.join_partition_keys --runs 7` on each installed wheel for the smaller forced spills.

For the date control, write Snappy Parquet inputs with 16,384-row groups using PyArrow. For zero-based indices `i` from 0 through 749,999, use Int64 keys `i` on orders and `(i * 7919) % 750000` on probe. The orders Date32 column `d` is null at multiples of 17 and otherwise `i % 20000` days after the Unix epoch. The probe Int64 amount is `i`. In a one-worker bounded session with automatic planning and worker reuse, time one cold and eight warm calls to `toArrow()` and take three profiles. Require 48 runs, 750,000 indexed rows and 1,500,000 partition rows. The expected result is (750,000, 705,882, 281,249,625,000).

```sql
SELECT COUNT(*) AS n, COUNT(d) AS present, SUM(amount) AS total
FROM probe JOIN orders USING (k)
```
