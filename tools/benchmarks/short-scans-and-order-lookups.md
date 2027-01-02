# Short Parquet scans and bounded join lookups

December 30, 2026. Local Linux x64 Release wheels built with .NET SDK 11.0.100 and locked dependencies. Python 3.12 drove the installed packages. DuckDB 2.0.0 and its matching TPC-H extension generated the local Parquet inputs and the reference results. Use these shared-host measurements for engineering decisions. Release latency and throughput still need controlled hardware.

## Decisions

- **Q6** — Keep the open reader for short, wide filtered scans. Mixed-load warm medians fell 41.3% and 31.5% at SF 0.1, and driver wait on queued batches fell to zero. After our other local checks finished, warm time changed by −25.6% and −18.6%. The matching AA difference was −3.7%. Larger scans still use parallel readers. The short-scan result does not establish a gain at SF 0.25.
- **Q9** — Keep the extra partitions to reduce peak state. At SF 0.5 tracked peak state fell 51.8% and allocation fell about 100 MiB per query. Warm time fell 29.0% and 17.2% for one client. The unchanged single-client control varied 39.0%. Across two simultaneous clients warm time fell 33.3–40.8% and worker peak RSS fell in all four comparisons. Profile CPU rose 7.8–11.6% in the forward concurrent run and fell 13.9–15.1% in reverse. Spill grew from 16 to 64 runs and by 567,160 bytes per query, about 2.2%.
- **Q21** — Keep the smaller replay selection. Allocation fell about 5.8 MiB per query at SF 0.1 and 14.4 MiB at SF 0.25. Fresh first-action time fell 8.9% in one order and rose 8.2% in the other. With prestarted workers the first action took 7.3% and 2.5% less time, excluding startup. Five-action fresh worker CPU fell 13.5% and 7.4%. Startup remains open. Tiering, worker lifetime and pair replay rules are unchanged.
- **Q10** — Keep bitset filtering for the measured allocation reduction. At SF 0.5 the first scan emitted 57,494 of 739,563 selected rows. Allocation fell about 28 MiB. Warm time rose 1.0% and 4.2%. Aggregate overflow remained at 51,099 rows and spill volume was unchanged. A later SF 0.1 repeat measured warm changes of −2.1% and −15.0% for Q10 and +1.7% and +1.1% for Q21. The corresponding AA differences were +9.8% and +3.7%.
- **Suite** — Bounded worker allocation fell 10.6% and 10.3%. Bounded warm totals rose 3.9% and fell 4.5% against an unchanged difference of 7.7%. Serial warm totals fell 10.4% and 2.5% against a 14.6% control difference. Neither suite supports a general latency claim.

## Reading the measurements

A is the previous PR head. E includes the changes in `8f2c54d`, `83565cf` and `7ee66bc`. B through D were temporary experiments. A second installation of A supplied unchanged controls. The quota test added in `2e69502` does not change packaged code. All wheels used the same package version, `0.100.0`.

| Wheel | Source | SHA-256 |
| --- | --- | --- |
| A | `dcc12b8` | `6df8cb6547a38e4bc9c3f2cfa40968179f4f46d31c455f1f4d97fcfa14f00c04` |
| B | Spill, dictionary and decoder trial | `1429d8eee86aba16faec8478900bc4999e66b0d01cc55958570209aeda3a7676` |
| C | Spill, bitset and mask trial | `43d7ec53782b60db52eb8be8767247a0d9a8a370299fd532123c50e9179f2d87` |
| D | Extra queue slot trial | `6392e49c8ea9ffa9682b1e3874e86b209c4f80081fa183bb19cac45dc54cb5ca` |
| E | `7ee66bc` | `b1157023e5a3df2022f6f808a761dacc068d5400e0a15a4d81a08e8f6e218790` |

Each forward matrix ran A, E, E, A and the reverse matrix ran E, A, A, E. We swapped interpreter arguments and reversed the focused query list. Tables always show A → E, including the reverse runs. The matrix tables average the two leg medians for each wheel. The separate worker study averages two session observations per wheel. Percentage changes use unrounded values. The two adjacent changes compare leg 1 with 2 and leg 4 with 3, normalized to A in both orders. Experimental comparisons substitute their trial wheel for E. The two AA installations are independent.

The focused scale factors 0.1, 0.25 and 0.5 used 600,572, 1,499,579 and 2,999,671 line items and 150,000, 375,000 and 750,000 orders. Each client used four pinned CPUs, up to four readers, a batch size of 8,192, 32,768 state rows, 64 MiB of tracked state and a 1 GiB spill quota. The serial control used one CPU, one reader, one million state rows, 256 MiB of tracked state and no spill. Worker tiering stayed at its default.

| Workload | SF | Sessions per leg | Warm per session | Profiles per leg |
| --- | --- | --- | --- | --- |
| Q6, Q21, Q10, Q9 | 0.1 | 2 | 6 | 3 |
| Q9, Q10, Q21, Q6 | 0.25 | 1 | 4 | 2 |
| Q9, Q10 | 0.5 | 1 | 3 | 2 |
| Two Q9 clients | 0.5 | 1 each | 2 | 1 |
| Q6 mixed, D queue and later | 0.1 | 1 | 25 | 5 |
| Q6 reader sweep | 0.1 | 1 | 16 | 4 |
| Q21, Q10 repeat | 0.1 | 1 | 9 | 3 |
| All 22 in each mode | 0.1 | 1 | 2 | 1 |

## Q6 scan latency

The [scheduling rule](../../docs/architecture.md#short-filtered-parquet-scans) reused the open file reader on SF 0.1. At SF 0.1 both wheels read 19 row groups and decoded 600,572 rows in 74 batches. E removed 74 queue handoffs. SF 0.25 exceeded the 64 MiB projected size threshold. A reader count is a per-scan maximum. Decode time sums work across readers and wait measures the driver waiting for their queues.

The mixed runs overlapped local verification or other matrices on separate CPU sets. The last three runs used the same placement after those jobs finished. Other users of the machine could still run.

| Trial | Warm ms | Adjacent changes | Cold ms | Warm first pull ms | CPU ms | Readers | Decode ms | Wait ms | Peak queue bytes | Allocation MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Mixed AA | 46.9 → 45.9 (−2.2%) | −2.2%, −2.2% | 318.8 → 354.8 | 46.5 → 45.4 | 54.0 → 59.4 | 4 → 4 | 21.7 → 25.0 | 8.4 → 10.8 | 1,703,936 → 1,703,936 | 0.299 → 0.296 |
| Mixed forward | 58.8 → 34.5 (−41.3%) | −41.5%, −41.1% | 204.0 → 180.2 | 58.3 → 34.0 | 59.3 → 36.2 | 4 → 1 | 26.8 → 17.3 | 14.7 → 0.0 | 1,703,936 → 0 | 0.298 → 0.242 |
| Mixed reverse | 60.3 → 41.3 (−31.5%) | −30.7%, −32.1% | 257.2 → 179.1 | 59.8 → 40.8 | 65.6 → 35.6 | 4 → 1 | 31.0 → 17.0 | 14.0 → 0.0 | 1,703,936 → 0 | 0.298 → 0.242 |
| Later AA | 43.7 → 42.1 (−3.7%) | −0.8%, −6.4% | 186.5 → 174.8 | 43.4 → 41.7 | 54.6 → 59.6 | 4 → 4 | 26.5 → 28.7 | 13.5 → 12.1 | 1,703,936 → 1,703,936 | 0.297 → 0.297 |
| Later forward | 43.3 → 32.2 (−25.6%) | −31.5%, −19.1% | 176.5 → 165.6 | 43.0 → 31.9 | 54.6 → 33.2 | 4 → 1 | 25.0 → 16.2 | 13.0 → 0.0 | 1,703,936 → 0 | 0.298 → 0.242 |
| Later reverse | 43.1 → 35.1 (−18.6%) | −13.2%, −23.8% | 172.9 → 161.5 | 42.9 → 34.8 | 52.3 → 35.5 | 4 → 1 | 21.9 → 16.6 | 9.2 → 0.0 | 1,703,936 → 0 | 0.299 → 0.242 |
| SF 0.25 forward | 100.8 → 87.0 (−13.6%) | +3.0%, −31.5% | 274.9 → 250.5 | 100.3 → 86.7 | 145.4 → 150.0 | 4 → 4 | 70.7 → 75.0 | 32.2 → 42.4 | 1,703,936 → 1,703,936 | 0.660 → 0.649 |
| SF 0.25 reverse | 106.8 → 93.9 (−12.1%) | −6.0%, −18.0% | 270.3 → 297.3 | 106.0 → 93.5 | 137.5 → 152.9 | 4 → 4 | 60.1 → 71.5 | 26.6 → 35.8 | 1,703,936 → 1,703,936 | 0.656 → 0.663 |

### Alternatives

First we varied only the allowed reader count on A, then tested two experimental changes separately against A. The reader sweep was sequential and can include host drift. A larger decoder batch in B still returned 8,192-row logical batches. D allowed one more queue slot per reader for wide fixed-width batches under the same read-ahead budget. Neither experiment was retained.

| Trial | Warm ms | CPU ms | Decoded batches | Peak queue bytes | Allocation MiB |
| --- | --- | --- | --- | --- | --- |
| AA one reader | 35.0 → 36.0 (+3.0%) | 36.1 → 33.9 (−6.3%) | 74 → 74 | 0 → 0 | 0.242 → 0.241 |
| AA two readers | 54.8 → 53.1 (−3.2%) | 57.3 → 58.1 (+1.5%) | 74 → 74 | 851,968 → 851,968 | 0.297 → 0.297 |
| AA four readers | 52.1 → 52.9 (+1.5%) | 61.9 → 64.1 (+3.6%) | 74 → 74 | 1,703,936 → 1,703,936 | 0.299 → 0.299 |
| B decoder forward | 39.3 → 57.3 (+46.1%) | 53.7 → 63.5 (+18.3%) | 74 → 37 | 1,703,936 → 3,407,872 | 0.296 → 0.312 |
| B decoder reverse | 46.2 → 46.6 (+0.9%) | 57.5 → 67.3 (+17.0%) | 74 → 37 | 1,703,936 → 3,407,872 | 0.320 → 0.311 |
| D queue forward | 48.7 → 51.5 (+5.8%) | 60.3 → 61.8 (+2.6%) | 74 → 74 | 1,703,936 → 3,407,872 | 0.299 → 0.286 |
| D queue reverse | 48.4 → 51.2 (+5.7%) | 60.3 → 65.1 (+8.0%) | 74 → 74 | 1,703,936 → 3,407,872 | 0.296 → 0.286 |

## Focused results

Cold measures the first action in a new session. Warm is the median of later calls in each leg. First pull includes execution through the first result batch. The final column measures warm Python conversion. Durations are milliseconds.

| Trial | Query | Cold | Cold first pull | Warm | Adjacent warm changes | CPU | Python |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 AA | Q6 | 306.8 → 188.1 | 305.6 → 187.1 | 43.2 → 36.6 (−15.4%) | −27.1%, +0.2% | 55.1 → 54.8 (−0.4%) | 0.061 → 0.060 |
| 0.1 AA | Q9 | 321.3 → 319.4 | 320.5 → 318.5 | 181.2 → 174.5 (−3.7%) | −17.7%, +13.4% | 284.0 → 285.6 (+0.5%) | 0.411 → 0.444 |
| 0.1 AA | Q10 | 376.7 → 339.3 | 375.4 → 338.5 | 197.8 → 162.4 (−17.9%) | −29.1%, −5.6% | 263.3 → 201.8 (−23.4%) | 0.232 → 0.178 |
| 0.1 AA | Q21 | 622.0 → 345.9 | 621.2 → 345.3 | 205.8 → 191.1 (−7.1%) | −27.8%, +19.5% | 325.1 → 297.9 (−8.4%) | 0.099 → 0.089 |
| 0.1 forward | Q6 | 190.5 → 211.8 | 189.2 → 210.3 | 49.2 → 42.6 (−13.5%) | −27.4%, +1.2% | 63.9 → 45.7 (−28.4%) | 0.075 → 0.080 |
| 0.1 forward | Q9 | 333.1 → 632.0 | 332.0 → 630.8 | 179.0 → 256.3 (+43.2%) | +17.7%, +70.9% | 232.8 → 261.1 (+12.2%) | 0.440 → 0.489 |
| 0.1 forward | Q10 | 349.7 → 326.9 | 348.0 → 325.5 | 171.0 → 213.8 (+25.1%) | −18.7%, +65.4% | 223.5 → 321.0 (+43.6%) | 0.193 → 0.199 |
| 0.1 forward | Q21 | 400.2 → 393.1 | 399.6 → 392.5 | 194.6 → 216.5 (+11.3%) | +21.5%, +1.7% | 346.8 → 285.3 (−17.7%) | 0.102 → 0.098 |
| 0.1 reverse | Q6 | 199.7 → 189.9 | 198.4 → 188.5 | 47.0 → 38.1 (−18.9%) | −18.4%, −19.4% | 60.3 → 41.1 (−31.7%) | 0.072 → 0.081 |
| 0.1 reverse | Q9 | 350.3 → 346.0 | 348.9 → 344.8 | 193.3 → 165.1 (−14.6%) | −11.5%, −17.6% | 259.9 → 258.1 (−0.7%) | 0.443 → 0.442 |
| 0.1 reverse | Q10 | 322.7 → 319.4 | 321.2 → 318.0 | 167.7 → 169.0 (+0.7%) | −4.2%, +7.0% | 278.4 → 282.4 (+1.4%) | 0.201 → 0.196 |
| 0.1 reverse | Q21 | 396.0 → 395.3 | 395.3 → 394.6 | 200.9 → 208.0 (+3.6%) | +2.5%, +4.7% | 263.7 → 316.7 (+20.1%) | 0.107 → 0.105 |
| 0.25 AA | Q6 | 252.1 → 216.8 | 250.9 → 215.6 | 115.6 → 81.1 (−29.8%) | −28.1%, −31.7% | 114.4 → 112.8 (−1.4%) | 0.058 → 0.062 |
| 0.25 AA | Q9 | 506.2 → 539.2 | 504.9 → 537.9 | 500.5 → 427.8 (−14.5%) | −32.8%, +14.2% | 623.5 → 641.2 (+2.8%) | 0.402 → 0.361 |
| 0.25 AA | Q10 | 1,400.3 → 836.6 | 1,399.6 → 835.6 | 784.4 → 725.2 (−7.6%) | −18.0%, +5.5% | 841.6 → 647.2 (−23.1%) | 0.229 → 0.221 |
| 0.25 AA | Q21 | 581.9 → 543.1 | 580.9 → 542.9 | 468.0 → 452.5 (−3.3%) | +5.3%, −10.4% | 774.5 → 761.3 (−1.7%) | 0.116 → 0.126 |
| 0.25 forward | Q6 | 274.9 → 250.5 | 273.1 → 249.1 | 100.8 → 87.0 (−13.6%) | +3.0%, −31.5% | 145.4 → 150.0 (+3.2%) | 0.086 → 0.074 |
| 0.25 forward | Q9 | 886.1 → 634.2 | 885.3 → 632.6 | 632.1 → 583.7 (−7.7%) | −22.1%, +11.8% | 1,106.1 → 1,008.2 (−8.9%) | 0.464 → 0.451 |
| 0.25 forward | Q10 | 1,096.2 → 1,067.2 | 1,095.2 → 1,065.6 | 856.7 → 908.0 (+6.0%) | +4.8%, +7.2% | 1,012.0 → 981.6 (−3.0%) | 0.212 → 0.224 |
| 0.25 forward | Q21 | 750.6 → 823.5 | 749.5 → 822.9 | 611.2 → 611.3 (+0.0%) | −15.2%, +18.0% | 1,202.5 → 1,005.4 (−16.4%) | 0.156 → 0.128 |
| 0.25 reverse | Q6 | 270.3 → 297.3 | 268.9 → 296.1 | 106.8 → 93.9 (−12.1%) | −6.0%, −18.0% | 137.5 → 152.9 (+11.2%) | 0.071 → 0.075 |
| 0.25 reverse | Q9 | 725.5 → 711.9 | 724.1 → 711.1 | 588.0 → 645.7 (+9.8%) | +25.9%, −3.8% | 955.8 → 918.3 (−3.9%) | 0.514 → 0.466 |
| 0.25 reverse | Q10 | 1,113.2 → 1,047.8 | 1,112.2 → 1,046.9 | 798.9 → 793.2 (−0.7%) | +0.6%, −1.7% | 958.6 → 945.7 (−1.3%) | 0.195 → 0.203 |
| 0.25 reverse | Q21 | 674.1 → 725.7 | 673.4 → 724.5 | 609.2 → 504.7 (−17.2%) | −31.0%, −0.9% | 943.3 → 964.2 (+2.2%) | 0.143 → 0.134 |
| 0.5 AA | Q9 | 2,416.7 → 2,301.8 | 2,415.3 → 2,299.4 | 1,451.2 → 2,017.0 (+39.0%) | +42.3%, +35.6% | 1,843.7 → 2,219.3 (+20.4%) | 0.469 → 0.468 |
| 0.5 AA | Q10 | 2,252.7 → 2,437.5 | 2,252.0 → 2,436.2 | 1,781.6 → 1,571.5 (−11.8%) | −23.3%, −0.6% | 1,796.1 → 1,811.0 (+0.8%) | 0.184 → 0.209 |
| 0.5 forward | Q9 | 1,972.0 → 1,256.3 | 1,970.3 → 1,254.9 | 1,666.9 → 1,183.8 (−29.0%) | −35.3%, −21.4% | 1,898.7 → 1,484.6 (−21.8%) | 0.422 → 0.466 |
| 0.5 forward | Q10 | 2,300.1 → 2,251.7 | 2,299.1 → 2,250.6 | 1,329.4 → 1,342.6 (+1.0%) | +12.5%, −10.6% | 1,714.1 → 1,723.1 (+0.5%) | 0.177 → 0.234 |
| 0.5 reverse | Q9 | 2,010.8 → 1,308.7 | 2,009.6 → 1,307.5 | 1,416.6 → 1,172.8 (−17.2%) | −18.3%, −16.0% | 1,850.8 → 1,586.1 (−14.3%) | 0.464 → 0.423 |
| 0.5 reverse | Q10 | 2,174.2 → 2,233.9 | 2,173.3 → 2,233.1 | 1,280.6 → 1,334.6 (+4.2%) | +1.3%, +7.3% | 1,522.1 → 1,894.6 (+24.5%) | 0.198 → 0.210 |

### Worker and spill costs

Each row uses profiles collected separately from the timed calls. Allocation, GC pause, generation 2 collections and CPU cover the worker. RSS is the worker lifetime peak in MiB. State and spill figures are bytes per action. The peak live spill can be smaller than cumulative writes.

| Trial | Query | Allocation MiB | GC ms | Gen 2 | RSS MiB | Peak state | Peak spill | Runs | Written |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 forward | Q6 | 0.30 → 0.24 | 7.3 → 6.4 | 7.0 → 7.0 | 164.4 → 130.6 | 33,088 → 33,088 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.1 forward | Q9 | 27.61 → 27.61 | 23.9 → 26.1 | 12.0 → 12.5 | 243.3 → 235.1 | 3,757,936 → 3,757,936 | 5,172,368 → 5,172,368 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.1 forward | Q10 | 24.60 → 18.92 | 28.0 → 21.1 | 7.0 → 7.0 | 252.1 → 233.0 | 10,441,333 → 10,441,333 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.1 forward | Q21 | 42.93 → 37.13 | 21.7 → 21.9 | 11.0 → 11.0 | 195.4 → 201.7 | 3,221,176 → 3,221,176 | 3,721,504 → 3,721,504 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.1 reverse | Q6 | 0.30 → 0.24 | 7.5 → 5.4 | 7.0 → 7.0 | 168.3 → 121.7 | 33,088 → 33,088 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.1 reverse | Q9 | 27.60 → 27.61 | 25.1 → 24.4 | 12.0 → 13.0 | 260.7 → 241.0 | 3,757,936 → 3,757,936 | 5,172,368 → 5,172,368 | 16 → 16 | 5,172,368 → 5,172,368 |
| 0.1 reverse | Q10 | 24.60 → 18.92 | 24.6 → 21.3 | 7.0 → 7.0 | 261.6 → 255.2 | 10,441,333 → 10,441,333 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.1 reverse | Q21 | 42.94 → 37.14 | 20.8 → 23.2 | 11.0 → 11.0 | 193.3 → 201.7 | 3,221,176 → 3,221,176 | 3,721,504 → 3,721,504 | 52 → 52 | 10,029,544 → 10,029,544 |
| 0.25 forward | Q6 | 0.66 → 0.65 | 16.9 → 17.5 | 16.8 → 16.5 | 198.6 → 186.8 | 33,088 → 33,088 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.25 forward | Q9 | 68.28 → 68.30 | 67.5 → 71.6 | 32.0 → 31.5 | 262.0 → 262.3 | 4,646,878 → 4,646,878 | 12,933,680 → 12,933,680 | 32 → 32 | 12,933,680 → 12,933,680 |
| 0.25 forward | Q10 | 136.33 → 122.41 | 158.4 → 157.4 | 18.5 → 15.8 | 336.3 → 328.4 | 22,945,127 → 22,945,127 | 7,987,992 → 7,987,992 | 16 → 16 | 7,987,992 → 7,987,992 |
| 0.25 forward | Q21 | 95.87 → 81.44 | 72.5 → 64.7 | 28.0 → 28.0 | 213.1 → 206.6 | 5,102,544 → 5,102,544 | 8,409,400 → 8,409,400 | 56 → 56 | 25,806,688 → 25,806,688 |
| 0.25 reverse | Q6 | 0.66 → 0.66 | 13.3 → 16.5 | 17.2 → 16.0 | 181.2 → 198.6 | 33,088 → 33,088 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.25 reverse | Q9 | 68.28 → 68.27 | 66.5 → 67.9 | 32.8 → 32.5 | 261.2 → 262.1 | 4,646,878 → 4,646,878 | 12,933,680 → 12,933,680 | 32 → 32 | 12,933,680 → 12,933,680 |
| 0.25 reverse | Q10 | 136.31 → 122.42 | 150.1 → 156.0 | 10.8 → 15.0 | 335.9 → 326.6 | 22,945,127 → 22,945,127 | 7,987,992 → 7,987,992 | 16 → 16 | 7,987,992 → 7,987,992 |
| 0.25 reverse | Q21 | 95.85 → 81.44 | 58.9 → 66.2 | 28.0 → 28.0 | 195.7 → 215.7 | 5,102,544 → 5,102,544 | 8,409,400 → 8,409,400 | 56 → 56 | 25,806,688 → 25,806,688 |
| 0.5 forward | Q9 | 244.63 → 144.87 | 286.8 → 120.4 | 59.8 → 61.2 | 340.2 → 290.7 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 16 → 64 | 25,798,424 → 26,365,584 |
| 0.5 forward | Q10 | 316.29 → 288.04 | 284.1 → 262.6 | 35.5 → 39.5 | 413.5 → 399.1 | 32,447,861 → 32,447,861 | 15,956,480 → 15,956,480 | 18 → 18 | 26,123,360 → 26,123,360 |
| 0.5 reverse | Q9 | 244.60 → 144.85 | 294.2 → 127.5 | 51.5 → 63.2 | 337.7 → 303.6 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 16 → 64 | 25,798,424 → 26,365,584 |
| 0.5 reverse | Q10 | 316.43 → 288.20 | 240.1 → 311.3 | 35.0 → 35.8 | 394.9 → 396.7 | 32,447,861 → 32,447,861 | 15,956,480 → 15,956,480 | 18 → 18 | 26,123,360 → 26,123,360 |

## Q10 execution and Q21 replay

The [scan filter](../../docs/join-planning.md) borrows the complete resident membership index. Q10 can use the filtered order bitset. Q21 can narrow a private replay of the late line item mask with a sparse supplier index. The producer continues to record every qualifying row. The final join still expands duplicates. Counts below are rows emitted by the first scan pipeline, total rows rejected by chain filters and rows left for aggregate overflow. Times are sums of operator self times from separate profiles. They exclude work attributed to children.

| Trial | Query | First scan rows | Rejected | Overflow | Scan ms | Joins ms | Grouping ms | Distinct count ms | Limit ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 forward | Q10 | 148,301 → 11,439 | 0 → 136,862 | 4,666 → 4,666 | 47.7 → 65.5 | 48.9 → 92.5 | 70.6 → 102.1 | 0.0 → 0.0 | 2.1 → 4.0 |
| 0.1 forward | Q21 | 379,809 → 17,752 | 953 → 363,010 | 0 → 0 | 101.7 → 54.9 | 84.3 → 87.4 | 0.1 → 0.1 | 85.0 → 69.2 | 0.1 → 0.1 |
| 0.1 reverse | Q10 | 148,301 → 11,439 | 0 → 136,862 | 4,666 → 4,666 | 29.5 → 50.9 | 83.7 → 70.2 | 85.3 → 87.4 | 0.0 → 0.0 | 2.5 → 3.1 |
| 0.1 reverse | Q21 | 379,809 → 17,752 | 953 → 363,010 | 0 → 0 | 92.0 → 68.8 | 69.5 → 99.2 | 0.1 → 0.1 | 62.3 → 80.9 | 0.1 → 0.1 |
| 0.25 forward | Q10 | 369,766 → 28,712 | 0 → 341,054 | 22,340 → 22,340 | 172.3 → 154.4 | 300.6 → 319.1 | 203.0 → 178.7 | 0.0 → 0.0 | 2.3 → 1.9 |
| 0.25 forward | Q21 | 948,463 → 42,471 | 2,389 → 908,381 | 0 → 0 | 196.1 → 208.8 | 324.6 → 283.0 | 0.3 → 0.2 | 311.4 → 273.1 | 0.3 → 0.2 |
| 0.25 reverse | Q10 | 369,766 → 28,712 | 0 → 341,054 | 22,340 → 22,340 | 161.5 → 153.6 | 316.0 → 282.2 | 203.9 → 202.5 | 0.0 → 0.0 | 2.3 → 1.9 |
| 0.25 reverse | Q21 | 948,463 → 42,471 | 2,389 → 908,381 | 0 → 0 | 238.0 → 153.8 | 270.1 → 285.3 | 0.2 → 0.3 | 247.9 → 189.9 | 0.2 → 0.2 |
| 0.5 forward | Q10 | 739,563 → 57,494 | 0 → 682,069 | 51,099 → 51,099 | 227.0 → 288.6 | 479.1 → 435.6 | 428.8 → 430.0 | 0.0 → 0.0 | 2.6 → 3.5 |
| 0.5 reverse | Q10 | 739,563 → 57,494 | 0 → 682,069 | 51,099 → 51,099 | 206.4 → 302.0 | 411.8 → 475.2 | 390.0 → 471.5 | 0.0 → 0.0 | 2.4 → 2.8 |

### Repeat with fewer local jobs

After the suite and the other matrices finished, we ran the two joins together at SF 0.1. Each leg used one cold call, nine warm calls and three profiles. The warm repeat column compares the two A legs and the two E legs within the same run. The unchanged run used A for both.

| Trial | Query | Cold ms | Warm ms | Adjacent warm changes | Warm repeats | CPU ms | Allocation MiB | GC ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| AA | Q10 | 276.4 → 264.3 | 147.1 → 161.5 (+9.8%) | +4.8%, +16.0% | −19.5%, −10.9% | 290.3 → 271.5 (−6.5%) | 24.73 → 24.60 | 21.4 → 22.4 |
| AA | Q21 | 317.6 → 319.5 | 165.4 → 171.5 (+3.7%) | +9.6%, −2.3% | −2.3%, −12.9% | 273.2 → 250.4 (−8.3%) | 42.92 → 42.92 | 21.2 → 18.2 |
| AE forward | Q10 | 271.5 → 286.0 | 178.7 → 175.0 (−2.1%) | −12.6%, +9.1% | −6.3%, +16.9% | 210.6 → 190.9 (−9.4%) | 24.61 → 19.06 | 16.5 → 17.9 |
| AE forward | Q21 | 332.8 → 332.2 | 171.8 → 174.7 (+1.7%) | −2.1%, +5.7% | −7.2%, +0.2% | 250.4 → 284.1 (+13.5%) | 42.94 → 37.13 | 19.1 → 19.4 |
| AE reverse | Q10 | 285.3 → 276.8 | 170.8 → 145.1 (−15.0%) | −37.8%, +15.9% | −26.5%, +37.0% | 262.0 → 174.2 (−33.5%) | 24.61 → 18.92 | 20.4 → 16.2 |
| AE reverse | Q21 | 328.6 → 319.6 | 169.8 → 171.6 (+1.1%) | +0.3%, +1.8% | +2.9%, +4.4% | 210.6 → 248.8 (+18.1%) | 42.92 → 37.14 | 16.8 → 17.7 |

### Schema and execution

The worker sends the schema before pulling the first batch. For these blocking queries the result usually arrives near the end of execution. Times are milliseconds from action start except for Python conversion, which starts after the Arrow result has arrived. Separate medians do not add up exactly.

| Trial | Query | First parse probe | Cold schema | Cold first pull | Warm schema | Warm first pull | Warm Python |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 forward | Q6 | 56.5 → 55.1 | 121.2 → 146.7 | 189.2 → 210.3 | 10.4 → 10.8 | 48.8 → 42.0 | 0.075 → 0.080 |
| 0.1 forward | Q9 | 50.3 → 54.7 | 109.4 → 113.2 | 332.0 → 630.8 | 13.2 → 13.5 | 178.3 → 255.4 | 0.440 → 0.489 |
| 0.1 forward | Q10 | 52.4 → 55.5 | 108.3 → 100.4 | 348.0 → 325.5 | 3.5 → 4.3 | 170.1 → 213.2 | 0.193 → 0.199 |
| 0.1 forward | Q21 | 61.7 → 68.9 | 100.0 → 90.2 | 399.6 → 392.5 | 4.4 → 4.3 | 194.2 → 216.1 | 0.102 → 0.098 |
| 0.1 reverse | Q6 | 52.8 → 53.9 | 127.2 → 134.4 | 198.4 → 188.5 | 9.0 → 9.3 | 46.5 → 37.6 | 0.072 → 0.081 |
| 0.1 reverse | Q9 | 54.5 → 52.2 | 112.8 → 120.9 | 348.9 → 344.8 | 13.7 → 13.1 | 192.5 → 164.2 | 0.443 → 0.442 |
| 0.1 reverse | Q10 | 47.5 → 50.6 | 101.3 → 104.9 | 321.2 → 318.0 | 3.4 → 3.3 | 167.2 → 168.3 | 0.201 → 0.196 |
| 0.1 reverse | Q21 | 49.9 → 53.5 | 106.1 → 99.8 | 395.3 → 394.6 | 3.9 → 3.7 | 200.5 → 207.5 | 0.107 → 0.105 |
| 0.25 forward | Q6 | 64.2 → 56.2 | 142.9 → 129.8 | 273.1 → 249.1 | 14.9 → 13.7 | 100.3 → 86.7 | 0.086 → 0.074 |
| 0.25 forward | Q9 | 57.0 → 61.1 | 146.6 → 124.3 | 885.3 → 632.6 | 19.9 → 17.5 | 631.3 → 582.9 | 0.464 → 0.451 |
| 0.25 forward | Q10 | 53.9 → 62.7 | 156.9 → 113.9 | 1,095.2 → 1,065.6 | 5.5 → 5.5 | 856.2 → 907.6 | 0.212 → 0.224 |
| 0.25 forward | Q21 | 61.9 → 60.3 | 121.7 → 124.4 | 749.5 → 822.9 | 7.9 → 6.9 | 610.7 → 610.9 | 0.156 → 0.128 |
| 0.25 reverse | Q6 | 59.7 → 69.2 | 150.6 → 152.5 | 268.9 → 296.1 | 12.5 → 12.2 | 106.0 → 93.5 | 0.071 → 0.075 |
| 0.25 reverse | Q9 | 64.6 → 62.6 | 131.8 → 135.4 | 724.1 → 711.1 | 18.1 → 18.0 | 587.2 → 644.8 | 0.514 → 0.466 |
| 0.25 reverse | Q10 | 63.3 → 61.1 | 110.1 → 109.3 | 1,112.2 → 1,046.9 | 4.5 → 6.0 | 798.5 → 792.6 | 0.195 → 0.203 |
| 0.25 reverse | Q21 | 59.1 → 59.5 | 109.7 → 125.0 | 673.4 → 724.5 | 7.8 → 5.2 | 608.7 → 504.3 | 0.143 → 0.134 |
| 0.5 forward | Q9 | 55.6 → 61.0 | 131.1 → 123.8 | 1,970.3 → 1,254.9 | 16.0 → 19.8 | 1,666.0 → 1,183.0 | 0.422 → 0.466 |
| 0.5 forward | Q10 | 55.3 → 61.4 | 105.4 → 119.4 | 2,299.1 → 2,250.6 | 5.9 → 7.8 | 1,328.9 → 1,342.1 | 0.177 → 0.234 |
| 0.5 reverse | Q9 | 59.0 → 64.6 | 125.1 → 144.5 | 2,009.6 → 1,307.5 | 18.7 → 19.5 | 1,415.7 → 1,171.9 | 0.464 → 0.423 |
| 0.5 reverse | Q10 | 55.0 → 62.7 | 102.8 → 114.0 | 2,173.3 → 2,233.1 | 6.4 → 5.8 | 1,279.9 → 1,334.0 | 0.198 → 0.210 |

### Where time and allocation remain

Worker allocation above includes work on other threads. The operator figures below measure self time and self allocation on the driver thread only. The two stages shown are the operators with the largest average self time across the four candidate legs. Per leg we take the median over the separate profiles. Each entry lists milliseconds and MiB. Repeated operator names are summed within each profile.

| Scale | Query | Highest self time | Second highest self time |
| --- | --- | --- | --- |
| 0.1 | Q6 | scanSource 23.2 ms, 0.21 MiB | scanPipeline 10.6 ms, 0.01 MiB |
| 0.1 | Q9 | joinChain 103.7 ms, 23.25 MiB | scanPipeline 66.2 ms, 0.29 MiB |
| 0.1 | Q10 | aggregate 94.7 ms, 13.51 MiB | joinChain 81.4 ms, 4.02 MiB |
| 0.1 | Q21 | joinChain 93.3 ms, 16.96 MiB | filteredDistinctCount 75.1 ms, 12.08 MiB |
| 0.25 | Q6 | scanSource 63.8 ms, 0.15 MiB | scanPipeline 33.6 ms, 0.04 MiB |
| 0.25 | Q9 | joinChain 376.7 ms, 57.66 MiB | scanPipeline 106.3 ms, 0.56 MiB |
| 0.25 | Q10 | joinChain 300.7 ms, 74.81 MiB | aggregate 190.6 ms, 44.57 MiB |
| 0.25 | Q21 | joinChain 284.1 ms, 36.02 MiB | filteredDistinctCount 231.5 ms, 26.13 MiB |
| 0.5 | Q9 | joinChain 600.7 ms, 122.96 MiB | scanPipeline 204.1 ms, 1.00 MiB |
| 0.5 | Q10 | joinChain 455.4 ms, 128.29 MiB | aggregate 450.8 ms, 154.04 MiB |

## Q9 order lookup

A single integer key with a Date32 payload [can use 32 partitions](../../docs/join-planning.md) when sixteen would exceed the state row limit. Admission still checks the sample and the memory budget. Neither the estimate nor the sample relaxes actual partition checks. At SF 0.5 the 750,000 order rows average 93,750 per bucket at eight and 23,438 at thirty-two. More partitions allow indexed lookup under the same 32,768-row cap. Additional Arrow frames cost spill space and file handles.

The simultaneous clients each used four distinct cores and an independent state and spill budget. The driver required overlapping action windows from both clients for every synchronized call. Each client appears separately.

| Trial | Warm ms | CPU ms | Max partitions | Indexed rows | Runs | Peak state bytes | Written bytes | Allocation MiB | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 forward | 179.0 → 256.3 (+43.2%) | 232.8 → 261.1 (+12.2%) | 8 → 8 | 150,000 → 150,000 | 16 → 16 | 3,757,936 → 3,757,936 | 5,172,368 → 5,172,368 | 27.61 → 27.61 | 243.3 → 235.1 |
| 0.1 reverse | 193.3 → 165.1 (−14.6%) | 259.9 → 258.1 (−0.7%) | 8 → 8 | 150,000 → 150,000 | 16 → 16 | 3,757,936 → 3,757,936 | 5,172,368 → 5,172,368 | 27.60 → 27.61 | 260.7 → 241.0 |
| 0.25 forward | 632.1 → 583.7 (−7.7%) | 1,106.1 → 1,008.2 (−8.9%) | 16 → 16 | 375,000 → 375,000 | 32 → 32 | 4,646,878 → 4,646,878 | 12,933,680 → 12,933,680 | 68.28 → 68.30 | 262.0 → 262.3 |
| 0.25 reverse | 588.0 → 645.7 (+9.8%) | 955.8 → 918.3 (−3.9%) | 16 → 16 | 375,000 → 375,000 | 32 → 32 | 4,646,878 → 4,646,878 | 12,933,680 → 12,933,680 | 68.28 → 68.27 | 261.2 → 262.1 |
| 0.5 B forward | 1,714.5 → 1,106.5 (−35.5%) | 1,839.4 → 1,693.0 (−8.0%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.59 → 144.80 | 304.0 → 286.9 |
| 0.5 B reverse | 1,874.8 → 1,111.6 (−40.7%) | 2,080.6 → 1,693.4 (−18.6%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.64 → 144.84 | 333.8 → 293.5 |
| 0.5 forward | 1,666.9 → 1,183.8 (−29.0%) | 1,898.7 → 1,484.6 (−21.8%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.63 → 144.87 | 340.2 → 290.7 |
| 0.5 reverse | 1,416.6 → 1,172.8 (−17.2%) | 1,850.8 → 1,586.1 (−14.3%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.60 → 144.85 | 337.7 → 303.6 |
| 0.5 dual AA 1 | 1,597.3 → 1,902.0 (+19.1%) | 1,447.1 → 1,923.4 (+32.9%) | 8 → 8 | 0 → 0 | 16 → 16 | 15,377,640 → 15,377,640 | 25,798,424 → 25,798,424 | 244.64 → 244.62 | 308.0 → 317.4 |
| 0.5 dual AA 2 | 1,659.4 → 2,058.1 (+24.0%) | 1,940.6 → 2,413.6 (+24.4%) | 8 → 8 | 0 → 0 | 16 → 16 | 15,377,640 → 15,377,640 | 25,798,424 → 25,798,424 | 244.67 → 244.61 | 314.4 → 300.2 |
| 0.5 dual forward 1 | 1,560.2 → 1,001.0 (−35.8%) | 1,371.7 → 1,530.5 (+11.6%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.58 → 144.81 | 312.5 → 269.9 |
| 0.5 dual forward 2 | 1,705.3 → 1,086.8 (−36.3%) | 1,500.0 → 1,617.1 (+7.8%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.69 → 144.83 | 305.8 → 267.9 |
| 0.5 dual reverse 1 | 1,624.4 → 961.3 (−40.8%) | 1,498.7 → 1,289.9 (−13.9%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.62 → 144.78 | 327.9 → 288.7 |
| 0.5 dual reverse 2 | 1,674.5 → 1,117.5 (−33.3%) | 1,536.1 → 1,304.8 (−15.1%) | 8 → 32 | 0 → 750,000 | 16 → 64 | 15,377,640 → 7,411,079 | 25,798,424 → 26,365,584 | 244.63 → 144.81 | 296.2 → 280.1 |

Maximum partition count across the spill decisions for one query. The run count includes both sides.

## First action and worker reuse

Each leg used a fresh worker, a prestarted worker and a separate prestarted worker with per-action runtime diagnostics. Each mode ran one cold action followed by four warm Q21 or twelve warm Q6 calls. We verified worker identity and process start time throughout each session. Startup sums the first and second parse probes before the prestarted sessions. Session time sums the actions only. The diagnostic calls have additional overhead. CPU uses 10 ms ticks. Fresh actions include startup. Prestarted actions exclude parse probes. Worker process totals include startup and any parse probes. The timing includes the first-pull snapshot. The host did not expose usable runnable wait totals. Involuntary context switches are a lower bound from observed worker threads.

All times are milliseconds. JIT and GC are process totals. Allocation and peak RSS are in MiB.

| Trial | Mode | Startup | First pull | Cold | Warm | Session | CPU | Switches | JIT | GC | Allocation | RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 AA | fresh | 0.0 → 0.0 | 428.1 → 406.3 | 432.5 → 409.8 (−5.3%) | 220.5 → 205.0 (−7.0%) | 1,361.3 → 1,243.4 (−8.7%) | 1,610.0 → 1,410.0 | 1,518 → 1,878 | 126.9 → 120.6 | 91.9 → 85.5 | 217.15 → 217.09 | 170.0 → 171.2 |
| Q21 AA | prestarted | 68.9 → 71.2 | 440.1 → 444.0 | 443.5 → 447.9 (+1.0%) | 241.3 → 250.4 (+3.7%) | 1,400.7 → 1,450.8 (+3.6%) | 1,750.0 → 1,665.0 | 2,097 → 2,596 | 289.5 → 214.3 | 89.4 → 96.7 | 217.23 → 217.11 | 180.3 → 181.1 |
| Q21 AA | prestarted with diagnostics | 64.1 → 66.5 | 367.0 → 388.1 | 371.1 → 393.3 (+6.0%) | 230.7 → 240.8 (+4.4%) | 1,295.5 → 1,372.4 (+5.9%) | 1,485.0 → 1,655.0 | 1,392 → 2,044 | 152.8 → 273.8 | 97.3 → 99.1 | 217.50 → 217.49 | 182.8 → 183.9 |
| Q21 forward | fresh | 0.0 → 0.0 | 484.8 → 440.8 | 489.0 → 445.6 (−8.9%) | 245.2 → 233.9 (−4.6%) | 1,487.5 → 1,384.2 (−6.9%) | 1,740.0 → 1,505.0 | 2,066 → 4,480 | 226.0 → 173.6 | 89.2 → 77.6 | 217.17 → 188.34 | 176.9 → 175.0 |
| Q21 forward | prestarted | 57.5 → 59.1 | 383.8 → 354.3 | 386.9 → 358.6 (−7.3%) | 224.9 → 202.0 (−10.2%) | 1,341.4 → 1,186.1 (−11.6%) | 1,580.0 → 1,460.0 | 1,982 → 1,338 | 167.8 → 179.8 | 84.9 → 87.7 | 217.33 → 188.13 | 179.3 → 170.2 |
| Q21 forward | prestarted with diagnostics | 63.7 → 63.9 | 378.0 → 418.3 | 383.5 → 422.4 (+10.1%) | 256.5 → 258.5 (+0.8%) | 1,422.2 → 1,452.1 (+2.1%) | 1,775.0 → 1,685.0 | 2,528 → 2,473 | 358.6 → 258.0 | 95.6 → 99.9 | 217.46 → 188.53 | 193.1 → 169.5 |
| Q21 reverse | fresh | 0.0 → 0.0 | 414.9 → 450.0 | 418.7 → 453.2 (+8.2%) | 248.0 → 239.4 (−3.5%) | 1,432.8 → 1,410.7 (−1.5%) | 1,680.0 → 1,555.0 | 2,328 → 3,360 | 229.8 → 171.7 | 81.9 → 83.9 | 217.18 → 188.27 | 167.6 → 170.2 |
| Q21 reverse | prestarted | 60.1 → 73.5 | 391.3 → 380.5 | 395.5 → 385.7 (−2.5%) | 210.0 → 226.2 (+7.7%) | 1,255.9 → 1,290.1 (+2.7%) | 1,575.0 → 1,555.0 | 1,818 → 1,644 | 223.2 → 177.3 | 86.1 → 87.5 | 217.14 → 188.10 | 173.6 → 177.8 |
| Q21 reverse | prestarted with diagnostics | 62.1 → 66.7 | 374.4 → 352.5 | 379.2 → 356.5 (−6.0%) | 224.1 → 226.4 (+1.0%) | 1,277.7 → 1,250.9 (−2.1%) | 1,510.0 → 1,535.0 | 1,668 → 2,848 | 141.8 → 261.4 | 96.8 → 88.0 | 217.39 → 188.62 | 180.2 → 176.8 |
| Q6 AA | fresh | 0.0 → 0.0 | 236.6 → 259.6 | 239.6 → 263.7 (+10.1%) | 59.1 → 65.6 (+11.0%) | 1,112.7 → 1,055.0 (−5.2%) | 1,325.0 → 1,290.0 | 1,875 → 1,821 | 226.5 → 239.6 | 73.0 → 82.1 | 6.02 → 6.11 | 170.7 → 175.8 |
| Q6 AA | prestarted | 69.7 → 66.2 | 234.6 → 170.2 | 237.5 → 173.6 (−26.9%) | 58.0 → 65.3 (+12.5%) | 956.4 → 991.3 (+3.6%) | 1,165.0 → 1,145.0 | 2,316 → 2,736 | 193.7 → 200.8 | 73.1 → 78.5 | 6.07 → 6.07 | 170.2 → 173.4 |
| Q6 AA | prestarted with diagnostics | 66.6 → 71.6 | 178.8 → 177.9 | 182.2 → 182.0 (−0.1%) | 57.3 → 55.3 (−3.5%) | 1,004.6 → 874.2 (−13.0%) | 1,165.0 → 1,050.0 | 1,827 → 1,972 | 190.0 → 211.2 | 80.3 → 82.3 | 6.56 → 6.61 | 179.3 → 184.7 |
| Q6 forward | fresh | 0.0 → 0.0 | 217.2 → 213.7 | 220.8 → 216.8 (−1.8%) | 56.3 → 41.7 (−25.9%) | 913.4 → 734.0 (−19.6%) | 1,070.0 → 715.0 | 1,739 → 80 | 208.9 → 175.5 | 66.5 → 49.2 | 6.02 → 5.25 | 177.0 → 125.0 |
| Q6 forward | prestarted | 60.5 → 57.7 | 177.7 → 137.6 | 181.2 → 140.3 (−22.6%) | 63.2 → 41.9 (−33.7%) | 950.1 → 657.9 (−30.8%) | 1,095.0 → 650.0 | 2,181 → 74 | 227.2 → 175.4 | 71.3 → 48.3 | 6.07 → 5.35 | 184.0 → 126.8 |
| Q6 forward | prestarted with diagnostics | 65.1 → 60.6 | 175.9 → 145.6 | 179.2 → 149.8 (−16.4%) | 57.6 → 45.7 (−20.5%) | 884.7 → 707.1 (−20.1%) | 1,025.0 → 690.0 | 1,952 → 90 | 179.8 → 201.8 | 83.6 → 61.8 | 6.59 → 5.79 | 179.1 → 138.7 |
| Q6 reverse | fresh | 0.0 → 0.0 | 210.8 → 193.6 | 214.4 → 197.1 (−8.0%) | 52.2 → 41.7 (−20.1%) | 833.3 → 720.8 (−13.5%) | 995.0 → 700.0 | 1,985 → 88 | 176.4 → 172.7 | 58.2 → 49.6 | 6.00 → 5.25 | 174.5 → 123.6 |
| Q6 reverse | prestarted | 63.9 → 55.4 | 159.5 → 140.7 | 162.4 → 143.6 (−11.6%) | 49.1 → 38.1 (−22.3%) | 749.5 → 621.7 (−17.1%) | 1,000.0 → 610.0 | 1,940 → 60 | 237.9 → 161.4 | 58.5 → 42.7 | 6.09 → 5.29 | 175.6 → 120.7 |
| Q6 reverse | prestarted with diagnostics | 64.8 → 59.0 | 141.1 → 135.5 | 144.1 → 138.6 (−3.9%) | 50.4 → 46.5 (−7.8%) | 744.3 → 699.0 (−6.1%) | 910.0 → 690.0 | 1,830 → 72 | 165.5 → 190.1 | 64.3 → 64.3 | 6.59 → 5.77 | 183.9 → 132.6 |

| Diagnostic session | First CPU ms | First JIT ms | Warm JIT ms | First allocation MiB | First Python ms |
| --- | --- | --- | --- | --- | --- |
| Q21 AA | 400.0 → 415.0 | 71.7 → 70.2 | 7.9 → 39.0 | 44.22 → 44.23 | 0.080 → 0.101 |
| Q21 forward | 425.0 → 445.0 | 75.7 → 80.1 | 64.4 → 45.3 | 44.23 → 38.45 | 0.086 → 0.090 |
| Q21 reverse | 415.0 → 390.0 | 72.3 → 70.7 | 6.2 → 36.5 | 44.23 → 38.44 | 0.083 → 0.070 |
| Q6 AA | 185.0 → 170.0 | 31.5 → 31.2 | 8.7 → 8.9 | 0.83 → 0.82 | 0.071 → 0.076 |
| Q6 forward | 185.0 → 125.0 | 32.0 → 27.9 | 9.0 → 8.6 | 0.83 → 0.76 | 0.073 → 0.089 |
| Q6 reverse | 135.0 → 120.0 | 24.2 → 27.2 | 6.5 → 9.4 | 0.81 → 0.75 | 0.061 → 0.066 |

## All 22 queries

The totals below sum per-query medians. They do not represent the wall time of the suite. The individual columns are percentage changes. A plus sign means a higher cost. Controls used separate installations of the same wheel. The serial runs did not enable spill or the new join selection paths.

| Mode | Warm ms | Adjacent warm changes | Cold ms | CPU ms | Allocation MiB | GC ms | Written bytes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial AA | 1,356.5 → 1,157.8 (−14.6%) | −19.9%, −8.0% | 6,374.1 → 6,032.5 (−5.4%) | 1,114.4 → 1,104.9 (−0.9%) | 191.7 → 189.7 (−1.1%) | 83.6 → 74.6 | 0 → 0 |
| Serial forward | 1,335.1 → 1,196.5 (−10.4%) | −21.1%, +4.5% | 6,391.2 → 5,556.9 (−13.1%) | 1,220.5 → 1,211.8 (−0.7%) | 189.5 → 189.6 (+0.0%) | 86.7 → 96.4 | 0 → 0 |
| Serial reverse | 1,093.8 → 1,066.2 (−2.5%) | −2.5%, −2.5% | 5,210.7 → 5,152.2 (−1.1%) | 1,074.2 → 1,073.5 (−0.1%) | 189.7 → 192.3 (+1.4%) | 83.0 → 78.7 | 0 → 0 |
| Bounded AA | 1,770.5 → 1,906.1 (+7.7%) | +19.4%, −4.3% | 5,855.1 → 5,776.7 (−1.3%) | 2,220.3 → 2,258.8 (+1.7%) | 237.9 → 237.7 (−0.1%) | 189.7 → 199.7 | 22,162,480 → 22,162,480 |
| Bounded forward | 1,649.7 → 1,714.7 (+3.9%) | +1.8%, +6.1% | 5,509.6 → 5,631.3 (+2.2%) | 2,108.9 → 2,115.1 (+0.3%) | 238.1 → 212.8 (−10.6%) | 181.3 → 171.1 | 22,162,480 → 22,162,480 |
| Bounded reverse | 1,656.4 → 1,582.6 (−4.5%) | −10.0%, +1.8% | 5,393.9 → 5,386.9 (−0.1%) | 2,187.7 → 2,048.0 (−6.4%) | 238.0 → 213.6 (−10.3%) | 175.1 → 166.5 | 22,162,480 → 22,162,480 |

| Query | Serial AA warm | Serial warm F / R | Serial cold F / R | Serial CPU F / R | Bounded AA warm | Bounded warm F / R | Bounded cold F / R | Bounded CPU F / R |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | −4.2% | +6.8% / −0.7% | −46.5% / −2.9% | −15.5% / −2.5% | +2.7% | −10.0% / −23.3% | +16.0% / −13.3% | −0.8% / −18.6% |
| Q2 | −66.0% | +0.7% / +0.5% | −15.9% / +3.4% | +17.9% / −5.7% | +146.8% | +7.9% / +5.1% | +16.6% / +7.5% | +8.7% / +24.8% |
| Q3 | −8.0% | −50.3% / −0.3% | −16.6% / +1.1% | −53.0% / −1.1% | +6.5% | −11.8% / −22.6% | +0.2% / −8.5% | −22.4% / −25.7% |
| Q4 | −4.0% | −33.0% / −3.0% | −14.3% / +0.9% | +18.2% / −7.2% | +5.2% | −23.4% / +6.0% | −1.4% / +2.3% | −11.2% / +14.7% |
| Q5 | +19.7% | +0.9% / +1.7% | −6.8% / −11.1% | −2.3% / −2.3% | +75.2% | −11.7% / +0.6% | −8.1% / −6.7% | −8.5% / −4.2% |
| Q6 | −2.0% | −17.7% / −8.9% | −11.2% / −6.4% | −20.5% / −6.6% | +10.9% | −18.8% / −11.6% | −9.6% / −3.8% | −34.8% / −31.3% |
| Q7 | −12.7% | −47.2% / −10.1% | −22.9% / −1.7% | −3.6% / −11.7% | +3.4% | −4.5% / +2.6% | +1.8% / −2.6% | −26.3% / −4.9% |
| Q8 | +3.7% | −27.6% / +2.0% | −8.6% / +4.0% | −0.6% / +5.1% | −7.8% | −8.0% / −4.2% | +1.5% / +4.7% | −8.3% / +1.9% |
| Q9 | −44.7% | −43.1% / −0.4% | −57.8% / −6.7% | +4.7% / +6.0% | −5.6% | +3.4% / −3.7% | −0.7% / −4.2% | −22.4% / −5.5% |
| Q10 | −66.0% | +6.9% / −3.4% | −2.4% / +1.4% | +20.6% / −0.7% | −7.1% | +4.2% / −17.3% | −5.3% / +5.5% | +15.8% / −25.0% |
| Q11 | −16.7% | −0.1% / −0.8% | +1.2% / −2.2% | +6.7% / +1.5% | −8.9% | +9.3% / +0.3% | +7.8% / −1.1% | +4.0% / +6.1% |
| Q12 | +0.4% | +4.0% / −4.2% | +4.4% / −0.6% | +5.3% / +1.0% | +3.2% | +16.3% / +24.8% | +4.3% / +13.3% | +3.8% / +10.0% |
| Q13 | −1.9% | +33.0% / +2.8% | +35.1% / +1.5% | +8.7% / +7.4% | +4.4% | −7.1% / −8.9% | −0.3% / +7.8% | +29.2% / −10.2% |
| Q14 | +4.1% | +23.0% / −7.2% | +8.2% / −0.1% | +16.0% / +0.2% | −8.2% | +5.8% / −14.0% | +2.8% / −8.4% | +2.0% / −13.8% |
| Q15 | −6.2% | −6.4% / −4.2% | −2.3% / +3.3% | +4.9% / −5.1% | −3.0% | +27.5% / −14.9% | +8.6% / +3.4% | −1.9% / −6.5% |
| Q16 | +72.1% | −2.4% / −0.4% | −7.0% / −2.8% | +1.1% / −3.6% | −7.0% | +1.7% / +10.7% | −1.9% / +8.3% | +22.2% / −23.5% |
| Q17 | +14.9% | +4.4% / +0.5% | +4.0% / −1.2% | −0.1% / +1.6% | +0.9% | +26.1% / −13.4% | +3.8% / −3.3% | −1.2% / −17.8% |
| Q18 | +41.7% | −0.9% / −0.8% | −1.8% / +1.5% | +15.8% / +15.1% | +15.6% | +39.2% / −5.2% | +8.9% / −2.5% | +21.7% / +32.6% |
| Q19 | +18.8% | +9.9% / −3.9% | −6.7% / −5.0% | +10.2% / −5.6% | −10.5% | +19.0% / +11.0% | −5.0% / −4.0% | +36.6% / −4.4% |
| Q20 | +17.7% | +28.4% / −6.2% | +20.3% / +4.7% | +28.9% / +6.1% | −22.5% | −10.7% / −0.5% | +4.5% / +1.7% | −27.6% / −16.1% |
| Q21 | −4.6% | −1.5% / −7.4% | −1.6% / −1.7% | +3.3% / −6.0% | +9.5% | +5.4% / +0.2% | +7.3% / +0.2% | +6.7% / −2.0% |
| Q22 | +8.1% | +1.5% / −0.3% | −4.8% / −2.1% | +3.0% / +5.4% | −19.0% | +3.4% / +8.4% | −2.1% / +4.8% | +9.5% / +3.7% |

### Checks after the suite

Q2, Q11, Q12, Q16, Q19, Q21 and Q22 took longer warm in both bounded suite orders. We repeated the six non-Q21 queries in a focused matrix with one cold, six warm and two profiles per leg. Q21 appears in the separate join and worker checks. The unchanged control uses the same placement and repeat counts.

| Query | AA warm | Forward warm ms | Reverse warm ms | Forward CPU | Reverse CPU | Forward allocation MiB | Reverse allocation MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q2 | −8.1% | 61.7 → 64.4 (+4.5%) | 67.8 → 64.1 (−5.5%) | −8.0% | −36.3% | 15.48 → 15.48 | 15.46 → 15.46 |
| Q11 | −6.2% | 38.1 → 38.9 (+2.0%) | 36.4 → 34.9 (−4.1%) | −3.0% | +17.1% | 4.25 → 4.26 | 4.24 → 4.23 |
| Q12 | +6.9% | 81.2 → 67.9 (−16.4%) | 64.9 → 66.9 (+3.1%) | −19.7% | −10.4% | 1.27 → 1.22 | 1.22 → 1.27 |
| Q16 | −0.0% | 68.2 → 54.8 (−19.7%) | 53.0 → 58.0 (+9.5%) | −41.2% | −16.9% | 8.27 → 8.32 | 8.27 → 8.27 |
| Q19 | −9.4% | 95.7 → 90.1 (−5.9%) | 87.9 → 91.2 (+3.7%) | −7.7% | +8.7% | 2.65 → 2.61 | 2.59 → 2.59 |
| Q22 | −4.4% | 42.9 → 37.9 (−11.6%) | 39.6 → 40.2 (+1.6%) | −18.9% | +7.0% | 7.05 → 7.04 | 7.03 → 7.03 |

None of the six repeated queries stayed slower in both orders. Serial Q2, Q5, Q13 and Q17 had higher warm medians in both short suites. Those four serial changes were not isolated in longer tests.

Q3 and Q20 also took changed execution paths. Q3 borrowed a selective lookup. Q20 reported a lower maximum reader count. These results come from the bounded suite.

| Trial | Query | Warm ms | Cold ms | Worker CPU ms | Allocation MiB | Readers | Chain tests | Rejections |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bounded forward | Q3 | 63.0 → 55.6 (−11.8%) | 244.7 → 245.2 | 89.6 → 69.5 | 17.98 → 5.53 | 4 → 4 | 72,678 → 397,000 | 57,454 → 378,455 |
| Bounded forward | Q20 | 61.0 → 54.5 (−10.7%) | 254.7 → 266.3 | 83.6 → 60.6 | 9.78 → 9.06 | 4 → 3 | 134,539 → 134,539 | 133,256 → 133,256 |
| Bounded reverse | Q3 | 62.5 → 48.4 (−22.6%) | 255.7 → 234.0 | 82.1 → 61.0 | 17.97 → 5.53 | 4 → 4 | 72,678 → 397,000 | 57,454 → 378,455 |
| Bounded reverse | Q20 | 58.1 → 57.8 (−0.5%) | 242.5 → 246.7 | 71.8 → 60.3 | 9.45 → 9.06 | 4 → 3 | 134,539 → 134,539 | 133,256 → 133,256 |

### Largest gaps to DuckDB

For each mode we averaged the four candidate legs across the two orders. Each leg contributes a median for each engine. The table ranks queries by additional milliseconds per call on the same generated files. Startup models, execution settings and memory limits differ. These are priorities for investigation.

| Mode | Phase | Query | E ms | DuckDB ms | Extra ms |
| --- | --- | --- | --- | --- | --- |
| Bounded | warm | Q21 | 166.3 | 30.8 | 135.5 |
| Bounded | warm | Q9 | 149.7 | 26.7 | 123.0 |
| Bounded | warm | Q10 | 132.5 | 26.0 | 106.5 |
| Bounded | warm | Q18 | 118.0 | 24.3 | 93.7 |
| Bounded | cold | Q21 | 363.9 | 36.2 | 327.7 |
| Bounded | cold | Q9 | 316.5 | 30.2 | 286.2 |
| Bounded | cold | Q10 | 312.1 | 27.7 | 284.3 |
| Bounded | cold | Q17 | 285.1 | 20.7 | 264.4 |
| Serial | warm | Q1 | 81.8 | 30.0 | 51.8 |
| Serial | warm | Q19 | 76.7 | 27.9 | 48.8 |
| Serial | warm | Q13 | 74.6 | 35.1 | 39.4 |
| Serial | warm | Q10 | 72.1 | 35.7 | 36.4 |
| Serial | cold | Q8 | 293.7 | 39.1 | 254.6 |
| Serial | cold | Q9 | 301.8 | 57.6 | 244.3 |
| Serial | cold | Q10 | 285.6 | 41.6 | 244.0 |
| Serial | cold | Q20 | 274.3 | 32.0 | 242.3 |

## Other trial evidence

B combined the 32-way spill layout with a larger Q6 decoder and a dictionary probe experiment. The probe experiment left Q10 and Q21 scan output counts unchanged. C isolated the corrected membership and replay paths with the spill layout. At SF 0.1 the B and C legs used one cold action, five and four warm calls respectively and three and two profiles. C at SF 0.25 used one cold, three warm and two profiles. B at SF 0.5 used one cold, two warm and two profiles. The Q6 decoder and Q9 large-trial results appear above.

| Trial | Query | Warm ms | CPU ms | Scan rows | Worker allocation MiB |
| --- | --- | --- | --- | --- | --- |
| 0.1 B forward | Q10 | 172.7 → 135.0 (−21.9%) | 274.0 → 291.2 (+6.3%) | 148,301 → 148,301 | 24.59 → 24.74 |
| 0.1 B forward | Q21 | 211.6 → 208.5 (−1.4%) | 261.2 → 294.6 (+12.8%) | 379,809 → 379,809 | 42.92 → 42.93 |
| 0.1 B reverse | Q10 | 200.1 → 208.0 (+3.9%) | 262.5 → 298.6 (+13.7%) | 148,301 → 148,301 | 24.73 → 24.59 |
| 0.1 B reverse | Q21 | 189.9 → 213.4 (+12.4%) | 315.7 → 291.9 (−7.6%) | 379,809 → 379,809 | 42.96 → 42.96 |
| 0.1 C forward | Q10 | 196.1 → 185.3 (−5.5%) | 315.9 → 223.9 (−29.1%) | 148,301 → 11,439 | 24.67 → 19.06 |
| 0.1 C forward | Q21 | 189.7 → 194.7 (+2.6%) | 231.0 → 270.1 (+16.9%) | 379,809 → 17,752 | 42.96 → 37.17 |
| 0.1 C reverse | Q10 | 197.8 → 129.6 (−34.5%) | 231.5 → 232.5 (+0.4%) | 148,301 → 11,439 | 24.67 → 18.91 |
| 0.1 C reverse | Q21 | 208.5 → 202.3 (−3.0%) | 265.3 → 230.6 (−13.1%) | 379,809 → 17,752 | 42.96 → 37.15 |
| 0.25 C | Q10 | 827.4 → 991.6 (+19.8%) | 923.3 → 1,019.6 (+10.4%) | 369,766 → 28,712 | 136.43 → 122.21 |
| 0.25 C | Q21 | 556.3 → 580.8 (+4.4%) | 1,012.4 → 859.5 (−15.1%) | 948,463 → 42,471 | 95.88 → 81.41 |

## Validation and resource use

The matrix driver verified results against DuckDB. We also checked input fingerprints, typed output schemas and per-query result hashes across comparable runs. Across controls, trials and final checks we verified 438 paired query comparisons, 4,772 timed RePark calls, 1,424 profiles and 648 worker diagnostic and ordinary session actions. Every matrix profile returned tracked state, live spill and queued Arrow bytes to zero.

The resource supervisor sampled at 250 ms with 40 GiB of RAM and 18 GiB of free space reserved. The minimum effective available RAM was 94.2 GiB. Scratch retained at least 57.0 GiB free and the checkout filesystem retained at least 151.0 GiB free. The shared host recorded about 327 MiB of swap-outs during initial work. We reduced concurrency and observed no additional swap-outs during the final measurements. Swap counters cover the whole host. These checks cannot establish zero physical writes or predict SSD latency.

The table shows maximum sampled process-tree RSS across the supervisor runs in each group. Short spikes between samples may be missed. The process tree includes the driver, data generation and the DuckDB reference. It differs from worker RSS and state accounting.

| Workload | Peak sampled tree RSS MiB |
| --- | --- |
| Build and install | 3,557.5 |
| Final correctness | 3,025.0 |
| SF 0.1 focused | 639.8 |
| SF 0.25 focused | 769.3 |
| SF 0.5 focused | 873.2 |
| SF 0.5 simultaneous | 1,722.8 |
| Q6 sweep and repeats | 638.1 |
| Worker sessions | 599.4 |
| Serial suite | 634.2 |
| Bounded suite | 636.2 |

Release verification passed 4,295 .NET tests and 2,783 installed-wheel Python tests. The separate benchmark checks passed 495 tests, also included in the Python suite. The native Iceberg installation check passed. All test tables, catalogs, inputs, logs, scratch builds and spills used disposable RAM-backed storage with loopback isolation for data tests. No production tables or credentials were used.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Use the pinned SDK, a locked Release restore and `python scripts/build_wheel.py --no-isolation` in each clean RAM-backed source tree. Install each wheel in a separate environment using the [locked runtime](../../scripts/runtime-linux-py312.lock) and matching DuckDB generator. Set `A` and `E` to the absolute interpreter paths. Use `AA` for another installation of A. Use four physical cores for each client and supply eight for the dual runs. Verify the recorded placements. Run the data checks on loopback only.

The commands below show the forward runs. For the other two runs use new output names. Replace E with AA for the unchanged run. For the reverse run swap the interpreters and reverse explicit query lists. Run the separate Q6 matrix again when other verification work has finished. The reader sweep uses the same matrix with A and AA, 16 warm calls, four profiles and `--parquet-parallelism` set to 1, 2 and 4 respectively.

```bash
measure() {
    local name=$1 left=$2 right=$3 scale=$4 sessions=$5 warm=$6 profiles=$7
    shift 7
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$sessions" --warm-repeats "$warm" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
bounded=(--mode parallel-spill --spill bounded)
measure focus "$A" "$E" .1 2 6 3 "${bounded[@]}" --queries 6,21,10,9 --schema-timings
measure scan "$A" "$E" .1 1 25 5 "${bounded[@]}" --queries 6 --schema-timings
measure big "$A" "$E" .25 1 4 2 "${bounded[@]}" --queries 9,10,21,6 --schema-timings
measure half "$A" "$E" .5 1 3 2 "${bounded[@]}" --queries 9,10 --schema-timings
measure repeat "$A" "$E" .1 1 9 3 "${bounded[@]}" --queries 21,10 --schema-timings
measure full "$A" "$E" .1 1 2 1 "${bounded[@]}"
measure serial "$A" "$E" .1 1 2 1 --mode serial
measure follow "$A" "$E" .1 1 6 2 "${bounded[@]}" --queries 12,19,2,11,16,22 --schema-timings
# Set cpus to eight available cores for this call.
measure dual "$A" "$E" .5 1 2 1 "${bounded[@]}" --queries 9 --schema-timings \
    --clients 2 --synchronize-clients
```

For separate worker diagnostics set `cores` to a comma-separated list of four available cores and run the following function in both orders and with the unchanged wheel control.

```bash
worker_sessions() {
    local name=$1 left=$2 right=$3 query=$4 warm=$5 leg=0 interpreter
    for interpreter in "$left" "$right" "$right" "$left"; do
        leg=$((leg+1))
        run_checked "$name-$leg" taskset -c "$cores" "$interpreter" \
            -m tools.benchmarks.tpch_cold_actions --query "$query" --scale-factor .1 \
            --runs 1 --warm-repeats "$warm" --batch-size 8192 \
            --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824 \
            --execution-parallelism 4 --parquet-parallelism 4 --worker-totals --worker-residency \
            --worker-runtime-deltas --thread-scheduler --output "$scratch/$name-$leg.json"
    done
}
worker_sessions workers21 "$A" "$E" 21 4
worker_sessions workers6 "$A" "$E" 6 12
```

For the correctness checks run `dotnet test RePark.slnx -c Release --no-restore` through the same wrapper. Install the candidate wheel with the test dependencies, including PySpark 4.3.0 and Java 21. Run `scripts/iceberg/check_install.py` with that interpreter and then `python -m pytest -q -n 4 --dist loadfile --max-worker-restart=0 tests`. Direct caches to scratch and limit the JVM and .NET to one processor per test worker. Keep these comparisons local and leave timing thresholds out of hosted CI.
