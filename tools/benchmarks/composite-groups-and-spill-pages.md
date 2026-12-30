# Composite grouping and bounded spill replay

December 30, 2026. This follow-up to the [short scan and order lookup study](short-scans-and-order-lookups.md) measures how much data crosses the group overflow path in Q10, how much work Q21 spends producing and replaying distinct pairs and how many spill writers Q9 needs for 750,000 orders.

## Decisions

- **Q10** — Keep [sampling of repeated full keys](../../docs/adaptive-aggregation.md#serial-bounds-and-shared-semantics). With 32,768 state rows the larger sample-qualified allowance admits up to 8,192 groups. At SF 0.5 this removed 18,633 overflow rows, 3,701,504 written bytes and about 45 MiB of allocation per query. Warm time fell 4.6% and 6.2%, within the 7.0% difference between unchanged installations. Profile CPU fell 11.0% and 10.3%. Peak tracked state rose about 1.1 MiB, and peak live spill increased 176 bytes. Keep checking the cost of a repeated prefix followed by many unique keys.
- **Q21** — Reuse storage for [private clustered Int32 pages](../../docs/adaptive-aggregation.md#reading-clustered-pairs-from-a-single-spill). Worker allocation fell by about 7 MiB per query at SF 0.1 and 18 MiB at SF 0.25. The same 917,427 and 2,359,106 pairs reached replay, with unchanged spill volume and state peaks. Cold times in fresh workers changed by −5.9% and +5.0%. With prestarted workers the first action took 0.9% and 2.8% longer, and warm calls took 14.3% and 12.4% longer. In the [final repeat](#q1-and-q21-after-local-jobs-finished) warm calls took 4.4–6.5% longer. Pooling saves allocation. Startup and latency remain open.
- **Q9** — Keep the [large date layout and index reuse](../../docs/join-planning.md) for their resource savings. At SF 0.5, 24 partitions replaced 32. All 750,000 build rows used the index, with 718,760 rebuilt in reused buffers. This removed 16 runs and 189,608 written bytes. Allocation fell about 31.5 MiB. Warm time changed by +7.3% and −8.1% against an unchanged-wheel difference of −15.2%. Profile CPU rose 20.2% and 1.2%. The 150,000- and 375,000-order controls keep the previous layouts.

### Q10 routing

Overflow counts rows sent to the ordered reducer. They do not measure disk writes. At SF 0.25 warm time fell 31.3% and 32.5% while profile CPU rose 11.6% and 46.3%. The separate profiles spent more time in the join chain and attributed about 25 MiB less allocation to grouping. At that scale both wheels wrote 16 runs and the candidate wrote 176 extra bytes despite a substantial reduction in overflow. At SF 0.5 both wrote 18 runs, with a smaller total on the candidate. The physical byte counts include the whole query.

| SF | Resident groups | Overflow rows | Written bytes | Peak live spill bytes |
| --- | --- | --- | --- | --- |
| 0.1 | 2,048 → 3,767 | 4,666 → 0 | 0 → 0 | 0 → 0 |
| 0.25 | 2,048 → 8,192 | 22,340 → 3,822 | 7,987,992 → 7,988,168 | 7,987,992 → 7,988,168 |
| 0.5 | 2,048 → 8,192 | 51,099 → 32,466 | 26,123,360 → 22,421,856 | 15,956,480 → 15,956,656 |

## Setup and interpretation

Local Linux x64 Release wheels used .NET SDK 11.0.100 and the locked dependencies. Python 3.12 used the installed packages. DuckDB 2.0.0 and its matching TPC-H extension generated disposable Parquet inputs and reference results. SF 0.1, 0.25 and 0.5 had 600,572, 1,499,579 and 2,999,671 line items and 150,000, 375,000 and 750,000 orders respectively. Staging, data and scratch directories were on RAM-backed storage. Local data checks used isolated loopback networking.

| Wheel | Source | SHA-256 |
| --- | --- | --- |
| A | `3c8b2fa` | `b1157023e5a3df2022f6f808a761dacc068d5400e0a15a4d81a08e8f6e218790` |
| B | Unpublished trial on A | `a77981b8627fc388bbb88090701e7b05c450290140725996b646086765bebfd3` |
| C | Engine source at `10598ef` | `49f1633f0073b488ea4172b76d713117fcc1616760b997e320b47248ff001659` |

Each bounded client used four pinned CPUs, four execution workers, up to four readers, 8,192-row batches, 32,768 state rows, 64 MiB of tracked state and a 1 GiB spill limit. Serial runs used one CPU, one reader, one million state rows, 256 MiB of tracked state and disabled spill. The host ran other jobs, including local checks on separate CPU sets. The timing differences describe this shared host. They do not establish release throughput or disk performance.

**AA** compares two installations of A. **F** ran A, C, C, A. **R** ran C, A, A, C. The trial used B in place of C. Tables always show baseline → candidate. We averaged two leg medians per side and calculated the percentage change in those averages. Warm pairs compare the adjacent legs independently. Each leg used one new session per query with one cold action, warm repeats, then separate profiling runs. CPU, allocation, GC pause, generation 2 collection count and JIT are worker metrics. State is the peak from the engine ledger. RSS is the worker process high-water mark and can include earlier actions.

| Workload | SF | Warm repeats | Profiles |
| --- | --- | --- | --- |
| Q21, Q10, Q9 | 0.1 | 6 | 3 |
| Q21, Q10, Q9 | 0.25 | 3 | 2 |
| Q9, Q10 | 0.5 | 3 on C comparisons, 2 on AA and trial | 2 |
| Two Q9 clients | 0.5 | 2 each | 1 |
| Full suite in each mode | 0.1 | 2 | 1 |
| Separate Q1 and Q21 check | 0.1 | 9 | 2 |
| Later bounded check | 0.1 | 7 | 2 |
| Later serial check | 0.1 | 4 | 1 |
| Earlier trial | 0.1 | 5 | 2 |

## Latency and CPU

| Run | Cold ms | Cold first pull ms | Warm ms | Warm pairs | Warm Python ms | CPU ms |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 · 0.1 · AA | 335.4 → 301.4 (-10.1%) | 334.2 → 300.5 | 170.4 → 204.0 (+19.7%) | +14.8%, +24.6% | 0.51 → 0.42 | 208.6 → 260.1 (+24.7%) |
| Q9 · 0.1 · F | 342.1 → 303.0 (-11.4%) | 341.3 → 301.6 | 183.4 → 183.0 (-0.2%) | -4.8%, +5.4% | 0.42 → 0.45 | 228.4 → 237.8 (+4.1%) |
| Q9 · 0.1 · R | 343.8 → 349.7 (+1.7%) | 342.4 → 348.5 | 195.5 → 189.9 (-2.9%) | +8.1%, -12.3% | 0.40 → 0.40 | 288.8 → 251.9 (-12.8%) |
| Q10 · 0.1 · AA | 279.2 → 288.1 (+3.2%) | 277.5 → 286.9 | 127.7 → 185.8 (+45.4%) | +68.7%, +24.7% | 0.20 → 0.18 | 198.1 → 219.6 (+10.8%) |
| Q10 · 0.1 · F | 284.7 → 278.6 (-2.2%) | 283.4 → 277.3 | 138.1 → 150.8 (+9.2%) | -21.2%, +33.8% | 0.20 → 0.18 | 203.6 → 202.1 (-0.8%) |
| Q10 · 0.1 · R | 329.8 → 282.7 (-14.3%) | 328.2 → 281.0 | 171.2 → 120.0 (-29.9%) | -5.8%, -47.4% | 0.18 → 0.19 | 284.9 → 174.8 (-38.6%) |
| Q21 · 0.1 · AA | 331.7 → 372.1 (+12.2%) | 330.7 → 371.4 | 188.1 → 173.1 (-8.0%) | -1.6%, -14.0% | 0.10 → 0.10 | 284.4 → 209.5 (-26.3%) |
| Q21 · 0.1 · F | 340.3 → 350.8 (+3.1%) | 339.7 → 350.2 | 164.2 → 203.0 (+23.6%) | +39.6%, +8.7% | 0.09 → 0.09 | 241.4 → 266.9 (+10.6%) |
| Q21 · 0.1 · R | 391.6 → 387.9 (-0.9%) | 390.9 → 386.9 | 215.0 → 222.7 (+3.6%) | +12.1%, -4.0% | 0.10 → 0.11 | 263.6 → 269.4 (+2.2%) |
| Q9 · 0.25 · AA | 626.0 → 636.7 (+1.7%) | 624.9 → 635.6 | 533.8 → 467.4 (-12.4%) | -25.8%, -0.5% | 0.36 → 0.42 | 922.9 → 823.0 (-10.8%) |
| Q9 · 0.25 · F | 461.8 → 480.8 (+4.1%) | 460.8 → 479.6 | 510.9 → 513.4 (+0.5%) | -11.5%, +13.8% | 0.50 → 0.43 | 742.8 → 714.7 (-3.8%) |
| Q9 · 0.25 · R | 511.7 → 512.1 (+0.1%) | 510.6 → 511.2 | 447.5 → 444.1 (-0.8%) | -0.9%, -0.6% | 0.40 → 0.43 | 723.0 → 709.8 (-1.8%) |
| Q10 · 0.25 · AA | 1,122.3 → 941.5 (-16.1%) | 1,121.7 → 940.8 | 1,021.8 → 862.6 (-15.6%) | -30.6%, +5.5% | 0.18 → 0.17 | 960.6 → 868.6 (-9.6%) |
| Q10 · 0.25 · F | 819.8 → 749.0 (-8.6%) | 818.5 → 746.7 | 967.1 → 664.6 (-31.3%) | -35.6%, -26.1% | 0.17 → 0.22 | 765.0 → 853.6 (+11.6%) |
| Q10 · 0.25 · R | 817.0 → 656.5 (-19.6%) | 816.4 → 655.6 | 895.2 → 604.1 (-32.5%) | -15.3%, -44.9% | 0.20 → 0.18 | 650.5 → 951.9 (+46.3%) |
| Q21 · 0.25 · AA | 699.7 → 599.4 (-14.3%) | 699.1 → 598.3 | 645.4 → 518.5 (-19.7%) | -9.1%, -26.9% | 0.14 → 0.12 | 726.0 → 1,228.5 (+69.2%) |
| Q21 · 0.25 · F | 584.1 → 722.6 (+23.7%) | 583.0 → 721.9 | 483.1 → 478.0 (-1.1%) | -15.6%, +14.7% | 0.14 → 0.13 | 772.2 → 774.9 (+0.3%) |
| Q21 · 0.25 · R | 539.0 → 599.3 (+11.2%) | 538.5 → 598.2 | 441.6 → 455.5 (+3.1%) | +1.8%, +4.6% | 0.11 → 0.11 | 696.3 → 633.5 (-9.0%) |
| Q9 · 0.5 · AA | 1,297.0 → 1,334.8 (+2.9%) | 1,295.0 → 1,333.5 | 1,189.9 → 1,008.9 (-15.2%) | -19.4%, -11.3% | 0.44 → 0.39 | 1,427.4 → 1,854.2 (+29.9%) |
| Q9 · 0.5 · F | 1,267.1 → 1,241.4 (-2.0%) | 1,265.7 → 1,240.0 | 1,047.4 → 1,124.3 (+7.3%) | +4.8%, +10.8% | 0.39 → 0.46 | 1,377.1 → 1,655.3 (+20.2%) |
| Q9 · 0.5 · R | 1,069.2 → 1,122.7 (+5.0%) | 1,067.8 → 1,121.4 | 1,064.4 → 978.5 (-8.1%) | -11.5%, -5.0% | 0.37 → 0.38 | 1,398.8 → 1,415.3 (+1.2%) |
| Q10 · 0.5 · AA | 2,291.5 → 2,239.6 (-2.3%) | 2,290.2 → 2,238.6 | 1,318.2 → 1,410.0 (+7.0%) | +5.4%, +8.7% | 0.23 → 0.21 | 1,589.7 → 1,796.6 (+13.0%) |
| Q10 · 0.5 · F | 2,016.9 → 2,092.7 (+3.8%) | 2,015.8 → 2,091.3 | 1,331.0 → 1,269.8 (-4.6%) | -2.9%, -6.7% | 0.23 → 0.19 | 1,695.7 → 1,508.7 (-11.0%) |
| Q10 · 0.5 · R | 1,983.1 → 1,716.2 (-13.5%) | 1,982.3 → 1,714.8 | 1,477.9 → 1,386.6 (-6.2%) | -19.8%, +11.9% | 0.18 → 0.18 | 1,537.2 → 1,378.8 (-10.3%) |

## Memory and spill

| Run | Allocation MiB | State MiB | RSS MiB | GC ms | Gen 2 | JIT ms | Runs | Written bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 · 0.1 · F | 27.6 → 27.6 | 3.58 → 3.58 | 238.9 → 245.2 | 23.33 → 24.38 | 12.0 → 12.0 | 13.0 → 8.1 | 16 → 16 | 5,172,368 → 5,172,368 |
| Q9 · 0.1 · R | 27.6 → 27.6 | 3.58 → 3.58 | 243.9 → 248.3 | 24.35 → 24.84 | 13.0 → 12.5 | 29.9 → 2.9 | 16 → 16 | 5,172,368 → 5,172,368 |
| Q10 · 0.1 · F | 18.9 → 11.4 | 9.96 → 8.47 | 253.3 → 249.7 | 21.35 → 16.83 | 7.0 → 7.0 | 0.4 → 0.2 | 0 → 0 | 0 → 0 |
| Q10 · 0.1 · R | 18.9 → 11.4 | 9.96 → 8.47 | 257.0 → 251.6 | 22.50 → 18.55 | 7.0 → 7.0 | 26.7 → 0.0 | 0 → 0 | 0 → 0 |
| Q21 · 0.1 · F | 37.1 → 30.1 | 3.07 → 3.07 | 207.5 → 197.4 | 18.54 → 21.03 | 11.0 → 11.0 | 10.3 → 1.7 | 52 → 52 | 10,029,544 → 10,029,544 |
| Q21 · 0.1 · R | 37.1 → 30.1 | 3.07 → 3.07 | 193.7 → 198.5 | 20.30 → 19.47 | 11.0 → 11.0 | 14.9 → 10.0 | 52 → 52 | 10,029,544 → 10,029,544 |
| Q9 · 0.25 · F | 68.4 → 68.3 | 4.43 → 4.43 | 263.9 → 245.9 | 56.70 → 56.33 | 32.5 → 31.0 | 98.6 → 76.5 | 32 → 32 | 12,933,680 → 12,933,680 |
| Q9 · 0.25 · R | 68.3 → 68.4 | 4.43 → 4.43 | 248.1 → 268.3 | 58.91 → 56.69 | 30.5 → 32.8 | 105.5 → 108.5 | 32 → 32 | 12,933,680 → 12,933,680 |
| Q10 · 0.25 · F | 122.4 → 97.0 | 21.88 → 15.22 | 315.9 → 312.5 | 103.45 → 89.56 | 17.8 → 18.0 | 122.5 → 182.6 | 16 → 16 | 7,987,992 → 7,988,168 |
| Q10 · 0.25 · R | 122.3 → 97.1 | 21.88 → 15.22 | 320.0 → 318.3 | 88.53 → 87.16 | 15.2 → 16.5 | 66.7 → 165.4 | 16 → 16 | 7,987,992 → 7,988,168 |
| Q21 · 0.25 · F | 81.4 → 63.4 | 4.87 → 4.87 | 195.6 → 201.1 | 57.20 → 52.55 | 28.0 → 28.0 | 125.0 → 113.9 | 56 → 56 | 25,806,688 → 25,806,688 |
| Q21 · 0.25 · R | 81.4 → 63.4 | 4.87 → 4.87 | 199.9 → 196.2 | 53.62 → 50.58 | 27.8 → 28.0 | 93.1 → 77.4 | 56 → 56 | 25,806,688 → 25,806,688 |
| Q9 · 0.5 · F | 144.8 → 113.3 | 7.07 → 7.04 | 295.1 → 300.8 | 114.29 → 136.14 | 62.8 → 62.8 | 265.6 → 411.4 | 64 → 48 | 26,365,584 → 26,175,976 |
| Q9 · 0.5 · R | 144.8 → 113.4 | 7.07 → 7.04 | 294.4 → 291.3 | 106.97 → 110.38 | 64.5 → 64.2 | 356.5 → 374.3 | 64 → 48 | 26,365,584 → 26,175,976 |
| Q10 · 0.5 · F | 288.2 → 242.8 | 30.94 → 32.01 | 401.9 → 379.4 | 273.18 → 253.96 | 39.8 → 35.8 | 569.6 → 378.9 | 18 → 18 | 26,123,360 → 22,421,856 |
| Q10 · 0.5 · R | 288.0 → 242.8 | 30.94 → 32.01 | 399.4 → 371.9 | 227.47 → 214.97 | 39.8 → 38.8 | 450.0 → 331.2 | 18 → 18 | 26,123,360 → 22,421,856 |

### Operator breakdown

Time here excludes child operators. Allocation covers only the driving thread. The grouping, join and distinct-count columns sum matching stages. First pull includes earlier stages of the action. Cold schema measures the part of first pull up to Arrow schema arrival.

| Run | Cold schema ms | Warm first pull ms | Join ms / MiB | Group ms / MiB | Distinct ms / MiB | Scan ms | Peak live spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 · 0.1 · F | 99.9 → 115.6 | 182.6 → 182.1 | 103.2 → 115.9 / 23.2 → 23.2 | 22.9 → 19.1 / 3.0 → 3.0 | — | 50.9 → 34.7 | 4.93 → 4.93 |
| Q9 · 0.1 · R | 118.2 → 116.8 | 194.8 → 189.2 | 138.4 → 131.3 / 23.2 → 23.2 | 28.2 → 22.3 / 3.0 → 3.0 | — | 58.1 → 39.8 | 4.93 → 4.93 |
| Q10 · 0.1 · F | 106.7 → 102.4 | 137.6 → 150.3 | 50.2 → 84.6 / 4.0 → 4.1 | 63.4 → 40.8 / 13.5 → 5.9 | — | 32.7 → 29.8 | 0.00 → 0.00 |
| Q10 · 0.1 · R | 111.2 → 108.8 | 170.7 → 119.3 | 81.5 → 56.9 / 4.0 → 4.1 | 81.0 → 35.1 / 13.5 → 5.9 | — | 36.8 → 37.4 | 0.00 → 0.00 |
| Q21 · 0.1 · F | 81.5 → 83.7 | 163.8 → 202.5 | 72.5 → 81.0 / 17.0 → 17.0 | 0.1 → 0.1 / 0.0 → 0.0 | 63.7 → 76.7 / 12.1 → 5.1 | 68.6 → 68.8 | 3.55 → 3.55 |
| Q21 · 0.1 · R | 89.5 → 109.5 | 214.6 → 222.2 | 70.5 → 72.9 / 17.0 → 17.0 | 0.1 → 0.1 / 0.0 → 0.0 | 76.4 → 85.0 / 12.1 → 5.1 | 53.1 → 52.5 | 3.55 → 3.55 |
| Q9 · 0.25 · F | 95.5 → 104.3 | 510.1 → 512.7 | 367.1 → 350.6 / 57.8 → 57.7 | 67.2 → 76.5 / 7.3 → 7.3 | — | 44.1 → 40.4 | 12.33 → 12.33 |
| Q9 · 0.25 · R | 112.2 → 96.8 | 446.9 → 443.6 | 327.0 → 336.2 / 57.7 → 57.8 | 59.8 → 49.0 / 7.3 → 7.3 | — | 52.4 → 63.7 | 12.33 → 12.33 |
| Q10 · 0.25 · F | 105.1 → 112.9 | 966.6 → 664.1 | 266.2 → 391.0 / 74.8 → 74.6 | 168.0 → 132.4 / 44.6 → 19.4 | — | 162.4 → 139.8 | 7.62 → 7.62 |
| Q10 · 0.25 · R | 102.2 → 92.4 | 894.8 → 603.5 | 242.4 → 467.5 / 74.7 → 74.7 | 132.5 → 131.1 / 44.6 → 19.4 | — | 104.1 → 111.4 | 7.62 → 7.62 |
| Q21 · 0.25 · F | 86.8 → 90.2 | 482.7 → 477.4 | 245.6 → 235.4 / 36.0 → 36.0 | 0.1 → 0.1 / 0.1 → 0.1 | 164.0 → 172.8 / 26.1 → 8.1 | 117.2 → 200.3 | 8.02 → 8.02 |
| Q21 · 0.25 · R | 80.6 → 96.9 | 441.3 → 455.1 | 206.2 → 184.9 / 36.0 → 36.0 | 0.1 → 0.1 / 0.1 → 0.1 | 159.1 → 139.1 / 26.1 → 8.1 | 114.5 → 119.0 | 8.02 → 8.02 |
| Q9 · 0.5 · F | 118.3 → 118.7 | 1,046.7 → 1,123.3 | 549.0 → 689.6 / 122.9 → 91.8 | 113.1 → 110.7 / 14.7 → 14.7 | — | 243.8 → 196.8 | 25.14 → 24.96 |
| Q9 · 0.5 · R | 109.8 → 106.3 | 1,063.8 → 977.7 | 507.2 → 490.1 / 122.9 → 91.9 | 104.8 → 92.0 / 14.7 → 14.7 | — | 252.2 → 282.7 | 25.14 → 24.96 |
| Q10 · 0.5 · F | 95.0 → 119.0 | 1,330.3 → 1,269.2 | 438.6 → 425.7 / 128.4 → 128.2 | 422.3 → 355.3 / 154.0 → 108.8 | — | 281.0 → 250.1 | 15.22 → 15.22 |
| Q10 · 0.5 · R | 92.2 → 101.7 | 1,477.4 → 1,386.1 | 384.7 → 376.3 / 128.2 → 128.2 | 408.4 → 334.5 / 154.0 → 108.8 | — | 255.1 → 219.8 | 15.22 → 15.22 |

## Q21 worker startup

Each worker ran one first action and four warm actions. Prestarted workers did two parses first. Their setup column sums those calls outside the five actions. Fresh workers start within the first action. The runtime variant adds per-action diagnostics. CPU sums worker CPU deltas across the five actions. Allocation, GC and JIT cover the worker totals. RSS is the maximum observed process high-water mark. The worker identity stayed constant within each sequence.

| Mode | Setup ms | Cold ms | First pull ms | Warm ms | Five actions ms | CPU ms | Allocation MiB | GC ms | JIT ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fresh · AA | — | 355.6 → 354.4 (-0.3%) | 352.6 → 351.5 | 211.1 → 193.1 (-8.5%) | 1,336.0 → 1,142.9 | 1,550.0 → 1,455.0 | 188.1 → 188.2 | 75.4 → 76.2 | 87.3 → 165.3 | 162.1 → 175.1 |
| Prestarted · AA | 54.6 → 48.7 | 367.8 → 306.1 (-16.8%) | 364.3 → 303.2 | 219.2 → 213.4 (-2.6%) | 1,404.7 → 1,178.7 | 1,905.0 → 1,445.0 | 188.3 → 188.2 | 77.7 → 71.1 | 407.0 → 174.7 | 175.6 → 178.9 |
| Runtime · AA | 49.3 → 49.3 | 344.2 → 301.7 (-12.3%) | 341.1 → 297.6 | 241.9 → 185.5 (-23.3%) | 1,383.1 → 1,058.7 | 1,650.0 → 1,265.0 | 188.6 → 188.5 | 89.6 → 75.2 | 253.6 → 141.8 | 184.4 → 175.5 |
| Fresh · F | — | 391.1 → 368.0 (-5.9%) | 388.3 → 364.4 | 199.9 → 182.1 (-8.9%) | 1,200.3 → 1,096.7 | 1,410.0 → 1,300.0 | 188.1 → 153.2 | 73.0 → 76.5 | 148.6 → 120.6 | 171.3 → 169.5 |
| Prestarted · F | 51.9 → 51.6 | 320.5 → 323.5 (+0.9%) | 317.4 → 320.6 | 177.9 → 203.2 (+14.3%) | 1,055.9 → 1,185.2 | 1,225.0 → 1,455.0 | 188.2 → 153.3 | 70.5 → 76.1 | 136.4 → 226.0 | 175.3 → 177.8 |
| Runtime · F | 54.5 → 51.5 | 311.0 → 352.1 (+13.2%) | 307.3 → 348.7 | 191.4 → 230.4 (+20.4%) | 1,094.1 → 1,248.1 | 1,340.0 → 1,520.0 | 188.4 → 153.8 | 81.6 → 82.2 | 156.2 → 284.3 | 177.0 → 187.1 |
| Fresh · R | — | 404.2 → 424.2 (+5.0%) | 400.7 → 420.6 | 201.0 → 216.3 (+7.6%) | 1,209.4 → 1,317.0 | 1,475.0 → 1,490.0 | 188.2 → 153.4 | 75.0 → 75.2 | 211.8 → 188.7 | 170.2 → 180.8 |
| Prestarted · R | 58.5 → 53.0 | 336.4 → 345.9 (+2.8%) | 332.5 → 342.5 | 197.7 → 222.2 (+12.4%) | 1,170.4 → 1,231.8 | 1,345.0 → 1,505.0 | 188.2 → 153.4 | 70.4 → 73.8 | 155.8 → 216.2 | 170.7 → 177.8 |
| Runtime · R | 47.1 → 49.3 | 317.2 → 328.7 (+3.6%) | 313.9 → 324.6 | 207.5 → 182.6 (-12.0%) | 1,145.2 → 1,099.8 | 1,325.0 → 1,305.0 | 188.5 → 153.7 | 83.1 → 84.0 | 155.2 → 111.9 | 174.1 → 182.9 |

## Two simultaneous Q9 clients

The clients had separate four-CPU sets and synchronized starts. Each row measures one client. The figures do not estimate sustained throughput.

| Run | Cold ms | Cold first pull ms | Warm ms | Warm pairs | Warm Python ms | CPU ms |
| --- | --- | --- | --- | --- | --- | --- |
| AA · 1 | 1,079.0 → 1,618.6 (+50.0%) | 1,077.7 → 1,617.5 | 1,231.7 → 1,147.5 (-6.8%) | -22.3%, +22.9% | 0.38 → 0.36 | 1,228.0 → 1,866.2 (+52.0%) |
| AA · 2 | 1,043.7 → 1,788.6 (+71.4%) | 1,042.6 → 1,787.5 | 1,191.5 → 1,200.1 (+0.7%) | -20.8%, +42.0% | 0.36 → 0.43 | 1,473.7 → 2,214.5 (+50.3%) |
| F · 1 | 909.4 → 923.0 (+1.5%) | 908.5 → 922.1 | 879.2 → 858.1 (-2.4%) | -0.0%, -4.7% | 0.43 → 0.31 | 1,253.5 → 1,238.7 (-1.2%) |
| F · 2 | 953.3 → 1,027.8 (+7.8%) | 952.3 → 1,026.6 | 845.0 → 808.5 (-4.3%) | -1.3%, -6.9% | 0.41 → 0.43 | 1,595.5 → 1,198.2 (-24.9%) |
| R · 1 | 983.4 → 914.3 (-7.0%) | 982.3 → 913.5 | 873.3 → 925.1 (+5.9%) | +14.5%, -3.1% | 0.37 → 0.43 | 1,246.3 → 1,397.9 (+12.2%) |
| R · 2 | 937.3 → 963.0 (+2.7%) | 936.6 → 961.8 | 844.2 → 837.8 (-0.8%) | -14.4%, +14.9% | 0.38 → 0.35 | 1,452.2 → 1,148.7 (-20.9%) |

| Run | Allocation MiB | State MiB | RSS MiB | GC ms | Gen 2 | JIT ms | Runs | Written bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| F · 1 | 144.8 → 113.3 | 7.07 → 7.04 | 280.3 → 273.1 | 83.16 → 84.18 | 66.5 → 59.0 | 260.3 → 257.9 | 64 → 48 | 26,365,584 → 26,175,976 |
| F · 2 | 144.8 → 113.3 | 7.07 → 7.04 | 248.8 → 258.6 | 94.30 → 85.00 | 66.0 → 64.0 | 412.3 → 231.8 | 64 → 48 | 26,365,584 → 26,175,976 |
| R · 1 | 144.9 → 113.3 | 7.07 → 7.04 | 260.4 → 259.5 | 81.65 → 84.56 | 66.0 → 63.0 | 239.8 → 411.9 | 64 → 48 | 26,365,584 → 26,175,976 |
| R · 2 | 144.8 → 113.3 | 7.07 → 7.04 | 277.6 → 263.5 | 86.02 → 84.12 | 63.5 → 64.5 | 394.4 → 174.1 | 64 → 48 | 26,365,584 → 26,175,976 |

The four concurrent comparisons saved about 31.5 MiB in allocation per client. Warm changes ranged from −4.3% to +5.9%. RSS rose 9.8 MiB in one comparison and fell in three. The unchanged control had substantial CPU variation, and its host load differed from the final runs.

## All 22 queries

These are sums of per-query medians at SF 0.1. The serial run disables spill. The two modes have different memory limits. A total does not describe the latency of any individual query.

| Mode | Cold ms | Warm ms | Warm pairs | CPU ms | Allocation MiB | GC ms | Spill bytes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Bounded · AA | 6,586.9 → 5,536.5 (-15.9%) | 1,647.0 → 1,678.0 (+1.9%) | +5.5%, -1.6% | 2,040.5 → 2,182.6 | 213.2 → 213.2 | 170.3 → 182.6 | 22,162,480 → 22,162,480 |
| Bounded · F | 5,417.2 → 5,241.7 (-3.2%) | 1,716.4 → 1,505.1 (-12.3%) | -8.5%, -16.2% | 2,092.4 → 1,898.5 | 213.4 → 199.1 | 175.1 → 165.3 | 22,162,480 → 22,162,480 |
| Bounded · R | 6,099.4 → 5,390.3 (-11.6%) | 2,161.3 → 1,745.8 (-19.2%) | -14.4%, -24.0% | 2,212.7 → 2,082.1 | 213.1 → 198.5 | 168.2 → 161.7 | 22,162,480 → 22,162,480 |
| Serial · AA | 5,129.7 → 5,104.0 (-0.5%) | 1,098.3 → 1,067.2 (-2.8%) | -5.0%, -0.7% | 1,085.5 → 1,067.5 | 189.7 → 189.8 | 83.9 → 76.8 | 0 → 0 |
| Serial · F | 5,068.9 → 5,069.4 (+0.0%) | 1,045.8 → 1,057.4 (+1.1%) | +2.8%, -0.5% | 1,053.6 → 1,058.4 | 189.6 → 189.9 | 77.9 → 77.8 | 0 → 0 |
| Serial · R | 5,308.9 → 5,506.1 (+3.7%) | 1,203.8 → 1,172.4 (-2.6%) | +13.7%, -16.2% | 1,103.7 → 1,102.9 | 192.4 → 189.6 | 72.8 → 80.9 | 0 → 0 |

### Per-query changes

Positive numbers mean the second wheel took longer. Each triplet gives the unchanged comparison, forward and reverse, in that order.

| Query | Bounded warm | Bounded cold | Serial warm | Serial cold |
| --- | --- | --- | --- | --- |
| Q1 | -13.5%, +17.0%, +55.3% | -82.9%, +3.9%, +22.0% | -6.8%, +2.6%, +13.8% | -1.3%, -1.9%, -20.6% |
| Q2 | -0.2%, +1.7%, +169.2% | -4.0%, +1.4%, +6.8% | -7.5%, -4.3%, -47.2% | -0.8%, -2.4%, -11.8% |
| Q3 | +4.7%, +8.7%, -16.3% | -15.9%, -1.5%, -3.2% | -6.6%, -5.8%, -22.4% | -3.1%, -1.7%, +83.0% |
| Q4 | -21.3%, -13.2%, -13.7% | +2.5%, -5.2%, -6.0% | -1.1%, +15.4%, +3.5% | -2.1%, +14.1%, +10.4% |
| Q5 | -1.6%, -3.7%, -64.7% | -1.9%, -0.8%, -4.4% | -1.9%, -1.9%, +2.3% | +2.0%, -3.6%, +10.4% |
| Q6 | -1.8%, +2.9%, +4.5% | +0.4%, +1.8%, +6.9% | -7.9%, +2.4%, -55.8% | -2.1%, -2.8%, +16.8% |
| Q7 | -3.5%, -7.4%, -2.6% | -4.1%, -7.2%, -9.2% | +5.4%, +6.7%, +0.5% | -1.5%, +5.1%, +9.1% |
| Q8 | +0.5%, -0.0%, -69.0% | +5.4%, -5.7%, -43.5% | +3.9%, +5.7%, -1.2% | -0.5%, +6.7%, +14.4% |
| Q9 | -5.1%, -13.8%, -22.7% | +13.7%, -5.0%, -40.0% | -3.5%, -0.5%, +2.9% | -5.0%, +1.2%, +0.5% |
| Q10 | +22.1%, -33.3%, -32.1% | +4.0%, -18.1%, -41.7% | +0.9%, -0.5%, -44.8% | +3.8%, -3.5%, -0.4% |
| Q11 | -2.2%, -1.2%, -46.2% | +0.5%, -9.0%, -8.9% | +1.4%, +4.6%, +11.6% | +0.0%, +9.7%, -27.0% |
| Q12 | -16.0%, -19.3%, -61.3% | +2.3%, -13.6%, +2.7% | -1.8%, -0.9%, +0.6% | -0.1%, +0.9%, +7.5% |
| Q13 | +10.4%, -21.7%, -22.1% | -3.5%, +2.4%, -5.3% | -2.4%, +5.8%, +9.8% | +2.2%, -4.6%, +4.8% |
| Q14 | -0.6%, -16.1%, +4.1% | +2.1%, -11.2%, +0.9% | +3.5%, +6.5%, +8.8% | +5.0%, -2.3%, +2.1% |
| Q15 | +6.2%, +3.5%, -4.6% | +0.7%, -5.4%, -4.4% | +0.6%, -4.6%, +4.5% | +2.4%, -3.9%, +3.8% |
| Q16 | +1.5%, -8.4%, -2.3% | -1.6%, -0.2%, +0.2% | +2.0%, +2.2%, +2.4% | +3.7%, +3.0%, +2.2% |
| Q17 | +3.4%, -8.2%, -10.8% | -8.3%, -2.5%, +1.5% | -3.1%, -2.9%, +3.4% | +3.2%, -3.6%, +0.1% |
| Q18 | -5.6%, -31.9%, -6.3% | -4.1%, +0.3%, -29.2% | -1.2%, +5.5%, +31.6% | -2.6%, -3.6%, +21.3% |
| Q19 | +17.2%, -34.7%, +3.8% | +2.4%, -9.9%, -0.5% | -3.1%, -1.3%, +115.4% | -5.2%, -2.2%, -0.7% |
| Q20 | +9.2%, -8.9%, +8.5% | +3.6%, +10.0%, -2.0% | -13.4%, -3.4%, -31.0% | -4.5%, -1.3%, -7.6% |
| Q21 | +9.8%, -1.7%, -2.3% | +6.7%, +6.8%, +7.0% | -8.9%, +0.1%, -0.8% | +1.0%, -2.2%, +2.9% |
| Q22 | +17.0%, -6.7%, -11.6% | +10.5%, +4.4%, -6.7% | -2.8%, -2.4%, +4.5% | -3.0%, +1.0%, -18.6% |

### Remaining costs

The five largest warm gaps in each mode compare the candidate with DuckDB on the same inputs. Each cell averages the four candidate-leg medians and their matching reference medians. Setup and profiling are excluded.

| Mode | Query | Warm ms | DuckDB warm ms | Difference ms | Cold ms | DuckDB cold ms |
| --- | --- | --- | --- | --- | --- | --- |
| Bounded | Q21 | 161.8 | 28.8 | 133.0 | 365.9 | 31.9 |
| Bounded | Q9 | 148.9 | 30.1 | 118.8 | 318.4 | 34.0 |
| Bounded | Q2 | 117.1 | 15.0 | 102.1 | 257.4 | 15.2 |
| Bounded | Q17 | 109.8 | 16.6 | 93.2 | 279.7 | 17.5 |
| Bounded | Q10 | 104.8 | 24.0 | 80.8 | 262.0 | 26.7 |
| Serial | Q19 | 110.0 | 25.8 | 84.2 | 236.8 | 27.2 |
| Serial | Q1 | 81.4 | 28.9 | 52.5 | 218.2 | 33.2 |
| Serial | Q10 | 67.1 | 34.6 | 32.5 | 278.1 | 39.7 |
| Serial | Q17 | 61.5 | 29.4 | 32.2 | 255.1 | 34.1 |
| Serial | Q13 | 61.6 | 29.4 | 32.1 | 169.1 | 33.6 |

## Checks after the suite

We repeated queries with warm losses in both orders. Q21 also had two cold losses in the bounded suite. The later checks had fewer local jobs but still shared the host. Each triplet gives AA, forward and reverse.

| Mode | Query | Warm change | Cold change | CPU change | Allocation MiB F | Allocation MiB R |
| --- | --- | --- | --- | --- | --- | --- |
| Bounded | Q1 | +2.7%, +13.1%, +7.0% | -0.7%, -2.7%, -3.9% | -3.4%, +1.1%, -5.3% | 0.55 → 0.55 | 0.55 → 0.57 |
| Bounded | Q2 | +23.9%, -3.4%, +16.8% | -3.5%, -3.1%, +0.8% | -14.9%, -11.1%, +20.8% | 15.50 → 15.46 | 15.46 → 15.48 |
| Bounded | Q6 | +5.8%, +3.5%, -2.9% | +2.8%, +2.2%, -1.5% | +5.5%, +14.2%, -20.0% | 0.24 → 0.24 | 0.24 → 0.24 |
| Bounded | Q21 | +2.1%, -8.7%, -0.7% | -1.8%, +5.7%, +6.2% | +4.0%, +16.2%, -14.2% | 37.16 → 30.20 | 37.15 → 30.16 |
| Serial | Q1 | -6.8%, +3.7%, +2.3% | -6.0%, +9.2%, -1.7% | -6.6%, +3.5%, -15.5% | 0.46 → 0.46 | 0.46 → 0.46 |
| Serial | Q4 | -4.3%, +1.7%, -4.6% | -2.4%, -5.6%, +67.5% | -4.3%, +2.3%, -5.5% | 7.35 → 7.35 | 7.35 → 7.35 |
| Serial | Q7 | -3.8%, +1.1%, -1.3% | -6.9%, -1.0%, -9.8% | -3.5%, -1.5%, +1.9% | 12.71 → 12.83 | 12.71 → 12.71 |
| Serial | Q11 | -4.7%, -0.8%, -64.3% | -10.3%, +3.6%, -35.3% | -3.1%, -3.4%, -10.2% | 3.71 → 3.70 | 3.71 → 3.71 |
| Serial | Q13 | -13.7%, +0.6%, -46.2% | -10.7%, +7.1%, -37.7% | -4.7%, -2.3%, -9.7% | 9.39 → 9.39 | 9.39 → 9.39 |
| Serial | Q14 | -2.1%, -3.6%, -26.4% | -2.1%, -1.9%, -24.1% | +7.7%, -4.3%, -9.8% | 2.10 → 2.10 | 2.10 → 2.10 |
| Serial | Q16 | -1.3%, -3.3%, -34.7% | -1.5%, -1.5%, -38.8% | -1.6%, -3.4%, +8.3% | 2.89 → 2.89 | 2.89 → 2.89 |
| Serial | Q18 | -9.1%, +3.2%, -10.5% | +3.9%, -1.6%, -22.3% | +5.7%, -2.3%, -4.6% | 23.04 → 22.95 | 22.95 → 22.94 |

The bounded suite's warm total fell 12.3% and 19.2%. Serial totals changed by +1.1% and −2.6%. Several queries outside these paths moved by tens of percent, including a 169.2% warm increase for Q2 in the reverse bounded run. The subsequent Q2 comparison gave −3.4% and +16.8% against an unchanged difference of +23.9%. Q6 also moved in opposite directions. The data do not establish a general speedup.

In the later bounded checks Q1 took 13.1% and 7.0% longer warm. It kept four readers, 74 decoder batches, 600,572 input rows and 591,856 selected and reused rows in each profile. Profile reader wait fell from 21.6 to 17.7 ms and from 22.8 to 19.2 ms. CPU moved by +1.1% and −5.3%. Q21 cold time rose by 5.7% and 6.2%. The reverse serial check overlapped increased host memory pressure. Rerun its outliers before relying on their size.

### Q1 and Q21 after local jobs finished

Each leg had nine warm repeats and two profiles. Other jobs could still run on the host. AA used a second environment path to the same baseline installation. The decoder and queue wait columns show worker time for Parquet reading, summed across the scans. The cold schema time is included in first pull.

| Run | Warm ms | Warm pairs | Cold ms | Cold schema ms | Cold first pull ms | Decode ms | Wait ms | CPU ms | Allocation MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 · AA | 63.5 → 60.7 (-4.4%) | -0.1%, -8.0% | 201.2 → 203.2 (+1.0%) | 79.9 → 81.5 | 199.7 → 201.9 | 65.0 → 47.4 | 19.4 → 13.9 | 111.4 → 95.5 | 0.5 → 0.6 |
| Q21 · AA | 167.4 → 166.5 (-0.5%) | +4.3%, -5.4% | 326.0 → 327.8 (+0.5%) | 78.9 → 79.1 | 325.6 → 326.9 | 66.0 → 70.6 | 25.6 → 24.1 | 296.4 → 286.3 | 37.1 → 37.2 |
| Q1 · F | 67.4 → 70.5 (+4.7%) | +7.1%, +2.1% | 208.6 → 199.4 (-4.4%) | 93.4 → 81.3 | 207.2 → 198.1 | 58.6 → 58.7 | 21.7 → 24.9 | 110.2 → 103.3 | 0.5 → 0.5 |
| Q21 · F | 176.4 → 188.0 (+6.5%) | +2.3%, +10.5% | 325.4 → 319.2 (-1.9%) | 92.0 → 84.8 | 324.9 → 318.1 | 52.2 → 50.0 | 26.9 → 24.3 | 255.6 → 252.4 | 37.1 → 30.2 |
| Q1 · R | 65.2 → 64.4 (-1.2%) | -15.6%, +15.0% | 186.9 → 194.9 (+4.3%) | 102.2 → 83.7 | 185.7 → 194.2 | 52.7 → 59.4 | 21.3 → 24.7 | 92.0 → 107.2 | 0.5 → 0.5 |
| Q21 · R | 176.4 → 184.2 (+4.4%) | -6.3%, +17.5% | 326.4 → 332.7 (+1.9%) | 78.0 → 86.8 | 325.7 → 331.9 | 63.5 → 56.2 | 22.8 → 23.2 | 262.0 → 234.9 | 37.1 → 30.1 |

Q1 warm changes fell to +4.7% and −1.2%, against −4.4% for AA. The earlier Q1 losses did not repeat consistently. Q21 cold changes narrowed to −1.9% and +1.9%. Q21 warm time rose 6.5% and 4.4%, while allocation fell from 37.1 MiB to 30.1–30.2 MiB. The allocation reduction repeated across scales and worker modes. Keep the warm slowdown open and compare page clearing and pool use separately before extending this path.

## Earlier trial

The trial used the same group sampling rule, pooled both widths of clustered pairs and selected 24 partitions without extending index reuse. At SF 0.5 that saved about 3.7 MiB of Q9 allocation. The final code restricts pooling to the common pair of Int32 columns and allows a 32-way fallback. The 24-way layout alone did little for Q9 allocation. The trial combined changes, so its timings cannot isolate any single effect.

| Query · SF · order | Warm ms | Warm pairs | Cold ms | Allocation MiB | CPU ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q21 · 0.1 · F | 173.2 → 178.1 (+2.9%) | +3.0%, +2.8% | 440.2 → 357.0 | 37.2 → 30.2 | 215.8 → 244.3 | 175.5 → 191.7 |
| Q10 · 0.1 · F | 183.7 → 120.0 (-34.7%) | -7.5%, -57.6% | 316.2 → 273.6 | 19.0 → 11.3 | 240.9 → 163.9 | 245.4 → 236.7 |
| Q9 · 0.1 · F | 239.7 → 163.6 (-31.8%) | -45.5%, -15.2% | 303.9 → 337.0 | 27.6 → 27.6 | 431.9 → 253.3 | 233.2 → 249.7 |
| Q9 · 0.1 · R | 164.4 → 193.5 (+17.7%) | +8.4%, +27.0% | 315.8 → 347.6 | 27.7 → 27.6 | 246.7 → 283.8 | 238.9 → 229.9 |
| Q10 · 0.1 · R | 130.4 → 119.0 (-8.7%) | -16.9%, -0.1% | 305.4 → 276.2 | 18.9 → 11.4 | 187.8 → 167.8 | 244.0 → 248.7 |
| Q21 · 0.1 · R | 165.9 → 186.8 (+12.6%) | +29.0%, -3.9% | 365.0 → 347.4 | 37.1 → 30.2 | 212.8 → 248.1 | 188.4 → 199.7 |
| Q9 · 0.5 · F | 992.1 → 1,193.7 (+20.3%) | +20.0%, +20.6% | 1,228.5 → 1,159.7 | 144.8 → 141.1 | 1,720.1 → 1,513.0 | 267.4 → 290.0 |
| Q10 · 0.5 · F | 1,364.2 → 1,500.9 (+10.0%) | +10.1%, +10.0% | 2,015.3 → 1,915.0 | 288.3 → 242.8 | 1,562.8 → 1,558.2 | 402.8 → 358.0 |

## Validation and resource use

The installed wheels agreed on schemas and output digests for each query and scale. The matrix checked 3,412 timed actions against DuckDB and collected 1,084 separate profiles. No profile retained tracked state, spill or queued Parquet bytes. The separate 180 worker actions matched the reference and left no spill files. All 4,310 .NET Release tests and 2,783 installed-wheel Python tests passed. The Python count includes 495 benchmark tests. The installed native Iceberg smoke also passed.

- [Composite admission tests](../../tests/RePark.Tests/CompositeAggregateAdmissionTests.cs) cover the minimum sample length, repeated IDs with different strings, late updates on both paths, a distinct suffix, quota failure and retry. The reference paths disable adaptive aggregation or compact string grouping.
- [Clustered spill tests](../../tests/RePark.Tests/ClusteredPairSpillTests.cs) compare wide and narrowed writes with offset slices, nulls, reversed key positions, a late decrease and a failed write followed by a clean read.
- [Date lookup tests](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) cover the 761,856-row boundary, early and late skew, duplicate matches, sliced nullable dates, quota failure, cancellation and index reuse with four workers.

The resource supervisor sampled each command tree every 250 ms. Peak sampled RSS was 875.1 MiB for a single-client matrix, 1,718.5 MiB for a two-client matrix, 616.7 MiB for a worker diagnostic and 3,702.7 MiB for installed Python tests. These numbers include child processes and may count shared pages more than once. Short peaks can escape sampling.

Available RAM stayed above 96 GiB, with at least 58 GiB free on the RAM-backed filesystem and 110 GiB free on the source volume. Host swap use rose by about 665 MiB during mixed work. This figure includes other processes. The two-client AA control overlapped memory pressure. We held new runs, released installation and build directories and waited for swap activity to stop. The comparison ran separately from the other local checks. Physical device writes were not measured.

## Reproduction

Use the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and the [matrix and worker functions](short-scans-and-order-lookups.md#reproduction). Build and install A and C separately from the source revisions above. Set `A`, `AA` and `C` to the Python interpreters for A, a second installation of A and C. Set `cpus` to four available CPUs and `cores` to the same list separated by commas. Use a fresh output name for each call. For AA substitute `"$AA"` for `"$C"` in the forward calls, with two warm actions for the SF 0.5 single-client control. For reverse runs exchange the two interpreters and reverse the explicit query lists. Keep the default query order for both full suites.

```bash
bounded=(--mode parallel-spill --spill bounded)
measure focus "$A" "$C" .1 1 6 3 "${bounded[@]}" --queries 21,10,9 --schema-timings
measure big "$A" "$C" .25 1 3 2 "${bounded[@]}" --queries 21,10,9 --schema-timings
measure half "$A" "$C" .5 1 3 2 "${bounded[@]}" --queries 9,10 --schema-timings
worker_sessions workers21 "$A" "$C" 21 4
measure full "$A" "$C" .1 1 2 1 "${bounded[@]}"
measure serial "$A" "$C" .1 1 2 1 --mode serial
measure follow "$A" "$C" .1 1 7 2 "${bounded[@]}" --queries 1,2,6,21 --schema-timings
measure quiet "$A" "$C" .1 1 9 2 "${bounded[@]}" --queries 1,21 --schema-timings
measure scheck "$A" "$C" .1 1 4 1 --mode serial --queries 1,4,7,11,13,14,16,18 --schema-timings
# Choose eight available CPUs for the two clients.
measure dual "$A" "$C" .5 1 2 1 "${bounded[@]}" --clients 2 --synchronize-clients \
    --queries 9 --schema-timings
```
