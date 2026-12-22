# Q21 integer keys and Parquet reader counts

The [exact bitmap](#dense-unique-builds) saved 9.0 MiB of managed allocation per Q21 execution at SF 0.25 and 35.7 MiB at SF 1. Warm time was flat at the smaller scale. At SF 1, warm time fell 19.7% but profiled worker CPU rose 12.0%. Forced-spill timings reversed in longer sessions. The [22-query comparison](#all-22-queries) found several regressions to investigate.

In the [eight-core sweep](#fixed-eight-core-sweep), a single Parquet reader reduced Q17 warm time by 15.9% and worker CPU by 30.7% relative to four readers. Q9’s warm results depended on pass order. No reader, execution or runtime defaults changed.

## Method

We ran the [local TPC-H-derived queries](tpch.md) on fresh generated Parquet files on a shared AMD Threadripper 3970X. SF 0.25 has 1,499,579 line items and SF 1 has 6,001,215. The [three installed wheels](#builds-and-checks) are P before large Q9 index reuse, B with reuse and C with both reuse and the Q21 change. The reader sweep uses B throughout.

Each invocation starts a fresh session for each query, runs one cold action and takes the median of the subsequent warm actions. Slashes separate invocations for the same configuration. Arrows follow column order. Percentages use arithmetic means of invocation medians. Times are milliseconds. First pull and through Arrow are cumulative warm phases. Python conversion follows Arrow. Setup and input generation are outside the action timers.

Profiles ran outside the timers. We average every profile for CPU, managed allocation, JIT compilation and GC. Spill totals in MiB use means. Exact byte counts refer to individual profiles. These counters cover the .NET worker. Scan, distinct count and join chain times sum exclusive operator wall times including waits. Join allocation covers the driving thread. State, live spill and sampled process-tree RSS are maxima. RSS includes Python and native memory. We pinned physical cores without exclusive access. Other host activity varied, including builds and tests on separate cores during part of the reader sweep.

The standard setup here uses four physical cores, four execution lanes, four Parquet readers and four DuckDB threads. We kept 8,192 rows per logical batch, adaptive page admission, default .NET tiering, 256 MiB tracked memory, one million state rows, 1 GiB of spill space and a 512 MB DuckDB setting unless specified.

## Rechecking the earlier Q21 slowdown

The [earlier follow-up](spill-reuse-and-scaling.md#repeating-the-slower-queries) found warm increases of 11.4% and 12.0% on resident Q21. We reran those same P and B wheels for four pairs at SF 0.25. Each invocation had 15 warm repeats and three separate profiles.

| Series | Baseline warm | Comparison warm | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- |
| resident | 404.9 / 396.3 / 533.7 / 476.5 | 386.8 / 410.1 / 435.8 / 463.2 | -6.4% | 640.4 → 620.0 | 60.2 → 57.7 |

| Series | CPU ms | JIT ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 492.8 → 483.9 | 97.3 → 98.7 | 164.25 → 164.25 | 41.9 → 37.3 | 4.3 → 4.3 | 51.6 → 51.6 | 0.0 → 0.0 | 0.0 → 0.0 | 596.7 → 608.3 |

| Series | Scans ms | Distinct counts ms | Join chain ms | Join thread MiB | First pull ms | Through Arrow ms | Python ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 124.2 → 130.8 | 92.7 → 94.2 | 103.5 → 101.9 | 43.2 → 43.2 | 445.6 → 423.4 | 452.7 → 423.9 | 0.135 → 0.129 |

The four changes were −4.5%, +3.5%, −18.3% and −2.8%. The earlier slowdown did not recur consistently. No invocation entered large partition replay. Worker allocation averaged 164.25 MiB on each wheel. We cannot attribute the earlier result to spill reuse.

## Fixed eight-core sweep

We kept the same eight physical cores, eight visible .NET processors and eight DuckDB threads in all ten invocations. Each used wheel B at SF 1, running Q17 then Q9 with three warm repeats. We changed only readers or only execution lanes relative to 4/4. The reversed second pass pairs each configuration with its counterpart in the first pass. Readers show the observed maximum opened per scan. Lanes are a configured limit.

| Query | Lanes | Readers | Warm | Change vs 4/4 | Cold | DuckDB warm | CPU ms | Allocated MiB | GC pause ms | State MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 4 | 1 | 816.3 / 889.8 | -15.9% | 1,210.3 | 69.1 | 1,136.1 | 72.6 | 42.4 | 35.4 | 430.8 |
| Q17 | 4 | 4 | 1,063.2 / 965.8 | +0.0% | 1,279.0 | 69.6 | 1,639.4 | 73.7 | 55.9 | 35.4 | 524.0 |
| Q17 | 4 | 8 | 1,183.1 / 1,141.8 | +14.6% | 1,393.3 | 76.8 | 1,717.7 | 73.7 | 59.9 | 35.4 | 596.7 |
| Q17 | 1 | 4 | 1,240.4 / 1,048.5 | +12.8% | 1,022.2 | 64.5 | 1,582.2 | 73.7 | 52.8 | 35.4 | 530.5 |
| Q17 | 8 | 4 | 1,538.8 / 1,147.0 | +32.4% | 1,364.8 | 82.5 | 1,610.7 | 73.8 | 57.4 | 35.4 | 545.8 |
| Q9 | 4 | 1 | 1,861.9 / 1,600.7 | -14.1% | 2,767.5 | 141.3 | 2,068.5 | 373.4 | 114.0 | 24.2 | 411.2 |
| Q9 | 4 | 4 | 1,801.6 / 2,228.0 | +0.0% | 2,460.4 | 152.6 | 2,521.2 | 374.0 | 110.8 | 24.2 | 588.8 |
| Q9 | 4 | 8 | 1,866.2 / 1,698.1 | -11.5% | 2,964.1 | 174.0 | 2,855.0 | 374.4 | 130.4 | 24.2 | 679.6 |
| Q9 | 1 | 4 | 1,869.2 / 1,682.2 | -11.9% | 3,986.4 | 155.9 | 2,905.3 | 374.5 | 119.8 | 24.2 | 580.2 |
| Q9 | 8 | 4 | 1,842.9 / 1,969.2 | -5.4% | 2,831.2 | 181.7 | 2,618.6 | 374.5 | 117.5 | 24.2 | 609.1 |

| Query | Lanes | Readers | Scans ms | Join chain ms | First pull ms | Through Arrow ms | Python ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 4 | 1 | 621.4 | 162.3 | 850.9 | 853.0 | 0.061 |
| Q17 | 4 | 4 | 733.5 | 234.8 | 1,014.1 | 1,014.4 | 0.064 |
| Q17 | 4 | 8 | 717.2 | 194.7 | 1,162.0 | 1,162.4 | 0.070 |
| Q17 | 1 | 4 | 614.4 | 169.5 | 1,143.9 | 1,144.4 | 0.072 |
| Q17 | 8 | 4 | 739.8 | 193.8 | 1,342.4 | 1,342.8 | 0.072 |
| Q9 | 4 | 1 | 539.8 | 979.6 | 1,730.4 | 1,730.7 | 0.501 |
| Q9 | 4 | 4 | 186.9 | 1,301.5 | 2,014.0 | 2,014.4 | 0.440 |
| Q9 | 4 | 8 | 451.9 | 1,344.5 | 1,781.3 | 1,781.6 | 0.429 |
| Q9 | 1 | 4 | 181.9 | 1,382.0 | 1,774.9 | 1,775.3 | 0.453 |
| Q9 | 8 | 4 | 282.1 | 1,202.1 | 1,905.2 | 1,905.7 | 0.396 |

Q17 with one reader averaged 853.1 ms against 1,014.5 ms with four. It took 23.2% and 7.9% less warm time in the two passes and used 30.7% less worker CPU on average. Eight readers took 11.3% and 18.2% longer than four. Every profile still read 941 column chunks. Peak tree RSS rose from 430.8 to 524.0 to 596.7 MiB as the reader window grew. Peak tracked state held at 35.4 MiB.

Q9 with one reader used 18.0% less worker CPU than four and peak RSS fell from 588.8 to 411.2 MiB. Warm time changed by +3.3% and −28.2%. With eight readers it changed by +3.6% and −23.8%. The four-reader comparison varied by more than 400 ms. Every Q9 profile read 1,289 chunks, indexed 2,300,000 rows, reused over two million and wrote about 100.6 MiB of spill. Q17 did not spill.

Neither query recorded aggregate workers, parallel join probe rows or join probe workers. The lane settings therefore cannot establish the scalability of those operators. The reader counts agreed with the requested windows. These counts do not measure simultaneous decoding. Keep the defaults. Measure decoder activity and native memory before deciding how many readers to admit for a given scan. Include a workload with demonstrated parallel aggregation or probing.

## Dense unique builds

The two Q21 distinct counts at SF 0.25 consume 2,448,042 pairs and emit 719,005 group rows. Their filters leave 321,122 and 84,540 order keys. Both joins only need exact membership. Repeated hash growth was a candidate for reducing allocation. Our target was at least 5 MiB less managed allocation per resident execution, no higher tracked peak and no consistent warm regression.

Wheel C enables an [exact bitmap](../../docs/join-planning.md#unique-integer-keys) only for a proven unique integer inner build with no payload. The [set](../../src/QEngine/Operators/Joins/CompactJoinKeySet.cs) checks the observed range at the first expansion past 1,024 hash slots. It accounts for both arrays during transitions. A late outlier can return the set to hashing. If the replacement cannot fit, the build can still enumerate the old representation for ordinary spill. Semi and anti joins and compact replay use the original hash representation.

The following series compare B → C. The resident `bitmap` series uses SF 0.25 with 11 warm repeats and three profiles per invocation. The `pressure` series lowers the row limit to 65,536 with five warm repeats. The `big` series uses SF 1 with the usual limits and three warm repeats. The `pressure` and `big` series use one profile per invocation. After the initial pressure comparison, we repeated it on the same four cores with the order reversed, 11 warm repeats and three profiles per invocation (`recheck`).

| Series | Baseline warm | Comparison warm | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- |
| bitmap | 480.7 / 513.0 | 504.5 / 491.6 | +0.2% | 595.1 → 553.9 | 58.7 → 60.8 |
| pressure | 932.8 / 802.7 | 1,024.7 / 835.6 | +7.2% | 855.2 → 1,037.0 | 59.5 → 63.2 |
| recheck | 669.2 / 799.3 | 652.7 / 731.6 | -5.7% | 831.8 → 728.7 | 54.5 → 53.9 |
| big | 2,424.9 / 2,709.9 | 1,903.6 / 2,218.4 | -19.7% | 2,678.7 → 2,230.3 | 218.9 → 204.3 |

| Series | CPU ms | JIT ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| bitmap | 553.6 → 529.3 | 157.5 → 98.2 | 164.26 → 155.29 | 39.1 → 43.3 | 4.5 → 4.3 | 51.6 → 49.9 | 0.0 → 0.0 | 0.0 → 0.0 | 586.6 → 573.3 |
| pressure | 1,259.9 → 1,084.2 | 248.1 → 190.8 | 129.00 → 125.65 | 37.5 → 36.3 | 25.0 → 24.5 | 8.5 → 8.5 | 23.4 → 23.4 | 6.6 → 6.6 | 493.9 → 493.1 |
| recheck | 855.1 → 629.6 | 252.1 → 147.1 | 128.94 → 125.60 | 32.0 → 28.7 | 23.2 → 23.3 | 8.5 → 8.5 | 23.4 → 23.4 | 6.6 → 6.6 | 521.1 → 510.7 |
| big | 2,300.6 → 2,576.8 | 240.6 → 626.2 | 471.77 → 436.08 | 70.9 → 70.7 | 49.0 → 60.0 | 51.6 → 36.7 | 21.8 → 21.8 | 19.2 → 19.2 | 548.6 → 480.9 |

| Series | Scans ms | Distinct counts ms | Join chain ms | Join thread MiB | First pull ms | Through Arrow ms | Python ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| bitmap | 188.2 → 156.0 | 101.4 → 95.6 | 116.7 → 95.4 | 43.2 → 34.2 | 494.7 → 490.4 | 496.7 → 497.9 | 0.114 → 0.125 |
| pressure | 168.4 → 185.1 | 408.0 → 375.8 | 283.2 → 304.7 | 53.7 → 50.3 | 867.1 → 929.5 | 867.6 → 930.1 | 0.122 → 0.110 |
| recheck | 149.3 → 177.4 | 212.9 → 131.6 | 146.5 → 113.2 | 53.7 → 50.3 | 733.6 → 691.6 | 734.1 → 692.0 | 0.125 → 0.116 |
| big | 832.1 → 940.8 | 273.3 → 285.8 | 628.5 → 447.6 | 198.2 → 162.2 | 2,567.0 → 2,060.6 | 2,567.3 → 2,060.9 | 0.101 → 0.117 |

| Series | Wheel | Resident keys | Bitmap keys | Replayed keys | Replayed distinct pairs | Spill bytes written |
| --- | --- | --- | --- | --- | --- | --- |
| bitmap | B | 405,662 | — | 0 | 0 | 0 |
| bitmap | C | 405,662 | 405,662 | 0 | 0 | 0 |
| pressure | B | 0 | — | 405,662 | 2,228,135 | 24,500,464 |
| pressure | C | 0 | 0 | 405,662 | 2,228,135 | 24,500,464 |
| recheck | B | 0 | — | 405,662 | 2,228,135 | 24,500,464 |
| recheck | C | 0 | 0 | 405,662 | 2,228,135 | 24,500,464 |
| big | B | 337,654 | — | 1,285,803 | 0 | 22,911,096 |
| big | C | 337,654 | 337,654 | 1,285,803 | 0 | 22,911,096 |

All six resident C profiles finished with 405,662 keys in bitmaps. Wheel B predates the bitmap counter. Worker allocation fell from 164.26 to 155.29 MiB. Even the highest C profile used 8.9 MiB less than the lowest B profile. Join allocation on the driving thread fell from 43.15 to 34.17 MiB. State peaked at 49.9 MiB against 51.6 MiB previously. Warm time changed by +4.9% and −4.2%, averaging +0.2%. First actions fell 6.9%. GC pauses rose from 39.1 to 43.3 ms and JIT compilation varied across sessions. Keep this as a memory improvement. The measurements do not establish a latency gain.

At SF 1, one compact set remained resident and another exceeded the one-million-row limit. The smaller set used a bitmap for 337,654 keys. Both wheels replayed 1,285,803 keys from the larger build. The bitmap counter covers only completed resident builds. Partial sets can save allocation before falling back to partitions.

Worker allocation fell by 35.7 MiB and peak state by 14.9 MiB. Warm times fell 21.5% and 18.1% and first actions fell 16.7% on average. The two candidate profiles used more CPU than either baseline profile. Average JIT compilation rose from 241 to 626 ms and generation 2 collections rose from 49 to 60. These separate profiles cannot explain elapsed time in the timed runs. Repeat longer sessions on dedicated cores before extrapolating the timing result.

### Forced spill

At 65,536 state rows both sets spilled. Each wheel replayed all 405,662 keys, wrote 24,500,464 bytes and returned the same ordered rows. In the five-repeat comparison, warm time rose 9.9% and 4.1%, first actions averaged 21.3% longer and worker CPU fell 13.9%. We repeated the same limits and input identities with 11 warm repeats, three profiles and the opposite order.

The longer pairs went in the other direction. Warm time fell 2.5% and 8.5%, with first actions down 12.4% on average. The busiest sibling reached 76% on the last baseline. Session length, invocation order and host load all changed. The initial slowdown is unresolved. In both series worker allocation fell about 3.3 MiB, peak tracked state stayed at 8.5 MiB and spill volume was unchanged.

## All 22 queries

At SF 0.25 each wheel ran twice with three warm repeats per query, in C B B C order. Totals sum separate per-query measurements. State and RSS use the maximum across queries. Compare each pair within its column position.

| Metric | B | C | Change |
| --- | --- | --- | --- |
| Warm medians, ms | 4,731.6 / 4,317.8 | 4,995.1 / 4,790.6 | +8.1% |
| First actions, ms | 7,978.8 / 7,717.4 | 8,218.6 / 8,170.9 | +4.4% |
| DuckDB warm medians, ms | 719.9 / 661.9 | 753.9 / 743.1 | +8.3% |
| Worker CPU, ms | 7,170.6 / 6,847.2 | 7,257.2 / 7,172.6 | +2.9% |
| Worker allocation, MiB | 744.0 / 743.9 | 735.0 / 735.1 | -1.2% |
| GC pauses, ms | 476.6 / 444.5 | 501.3 / 486.0 | +7.2% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tracked state, MiB | 83.5 / 83.5 | 83.5 / 83.5 | +0.0% |
| Peak tree RSS, MiB | 554.1 / 604.1 | 579.3 / 581.8 | -3.7% |

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 134.2 / 183.4 | 157.3 / 139.1 | -10.6 | -6.7% | 318.7 → 329.5 | 29.3 → 37.7 |
| Q2 | 189.2 / 158.6 | 177.5 / 163.7 | -3.3 | -1.9% | 363.0 → 366.4 | 20.2 → 24.0 |
| Q3 | 156.2 / 109.0 | 190.4 / 132.9 | +29.0 | +21.9% | 305.8 → 391.9 | 40.4 → 42.7 |
| Q4 | 87.1 / 104.2 | 174.7 / 195.7 | +89.5 | +93.6% | 291.4 → 292.4 | 20.3 → 20.5 |
| Q5 | 292.0 / 214.3 | 332.9 / 326.5 | +76.5 | +30.2% | 382.0 → 431.9 | 28.2 → 35.3 |
| Q6 | 72.4 / 88.4 | 66.2 / 79.9 | -7.4 | -9.2% | 238.0 → 251.0 | 15.7 → 16.6 |
| Q7 | 140.5 / 126.7 | 129.1 / 175.2 | +18.6 | +13.9% | 332.2 → 363.4 | 30.6 → 40.8 |
| Q8 | 243.1 / 172.9 | 247.7 / 233.3 | +32.5 | +15.6% | 396.2 → 417.7 | 36.5 → 39.2 |
| Q9 | 399.8 / 424.5 | 505.3 / 478.6 | +79.8 | +19.4% | 473.7 → 488.6 | 61.7 → 61.2 |
| Q10 | 626.6 / 459.0 | 677.9 / 611.9 | +102.1 | +18.8% | 551.8 → 540.4 | 50.3 → 46.0 |
| Q11 | 65.7 / 51.9 | 70.1 / 57.9 | +5.2 | +8.8% | 241.2 → 279.0 | 22.6 → 26.4 |
| Q12 | 124.1 / 122.5 | 104.5 / 135.9 | -3.1 | -2.5% | 299.3 → 288.5 | 24.8 → 26.2 |
| Q13 | 358.5 / 322.3 | 313.5 / 299.2 | -34.1 | -10.0% | 386.2 → 355.5 | 35.3 → 39.9 |
| Q14 | 117.8 / 121.6 | 127.3 / 120.5 | +4.2 | +3.5% | 290.8 → 292.1 | 23.9 → 23.9 |
| Q15 | 76.8 / 71.9 | 86.7 / 63.5 | +0.7 | +1.0% | 262.8 → 254.0 | 19.1 → 23.2 |
| Q16 | 181.1 / 232.1 | 198.2 / 223.1 | +4.1 | +2.0% | 347.4 → 395.8 | 19.4 → 24.3 |
| Q17 | 280.5 / 243.0 | 235.5 / 229.3 | -29.3 | -11.2% | 382.8 → 468.9 | 32.6 → 34.5 |
| Q18 | 316.7 / 339.4 | 305.2 / 299.8 | -25.6 | -7.8% | 492.3 → 465.1 | 42.4 → 44.7 |
| Q19 | 153.2 / 125.4 | 165.7 / 127.1 | +7.1 | +5.1% | 311.7 → 376.3 | 33.8 → 33.5 |
| Q20 | 198.7 / 219.6 | 224.2 / 252.5 | +29.1 | +13.9% | 398.2 → 390.0 | 27.6 → 28.5 |
| Q21 | 418.3 / 345.5 | 412.8 / 342.0 | -4.5 | -1.2% | 505.3 → 476.6 | 53.8 → 55.4 |
| Q22 | 99.0 / 81.7 | 92.6 / 103.1 | +7.5 | +8.3% | 277.5 → 279.8 | 22.6 → 24.2 |

| Query | B compact keys | C compact keys | C bitmap keys | Worker MiB | CPU ms | GC pause ms | State MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q4 | 344,005 | 344,005 | 0 | 16.89 → 16.86 | 208.3 → 277.9 | 7.3 → 9.2 | 6.0 → 6.0 | 452.9 → 448.3 |
| Q16 | 1 | 1 | 0 | 21.83 → 21.83 | 412.4 → 448.9 | 17.4 → 20.1 | 9.9 → 9.9 | 455.8 → 443.2 |
| Q18 | 13 | 13 | 0 | 39.49 → 39.50 | 477.2 → 469.3 | 13.9 → 16.9 | 37.1 → 37.1 | 550.7 → 536.1 |
| Q20 | 1,065 | 1,065 | 0 | 69.06 → 69.10 | 255.7 → 303.4 | 6.6 → 8.3 | 31.3 → 31.3 | 530.5 → 537.7 |
| Q21 | 405,662 | 405,662 | 405,662 | 164.32 → 155.29 | 557.3 → 448.0 | 35.8 → 38.0 | 51.6 → 49.9 | 604.1 → 548.9 |
| Q22 | 24,998 | 24,998 | 0 | 17.95 → 17.95 | 92.0 → 111.7 | 4.6 → 5.6 | 1.2 → 1.2 | 454.3 → 452.2 |

Only Q21 finished a build in bitmap form. Its warm times fell 1.3% and 1.0% in the two suite pairs. Q4, Q16, Q18, Q20 and Q22 all retained keys using the shared compact set without the bitmap. No query spilled. Q13 was the only query to report parallel aggregation, with four workers in all four profiles. None recorded parallel join probes.

The warm total rose 8.1% and first actions rose 4.4%. DuckDB’s warm total rose 8.3% over the same comparison. This is evidence of variation on the shared host. It does not explain individual regressions. Q3, Q4, Q5, Q8, Q9, Q10, Q11, Q19 and Q20 took longer in both pairs. The largest increases by average elapsed time were Q10 (+102.1 ms), Q4 (+89.5 ms), Q9 (+79.8 ms) and Q5 (+76.5 ms). Recheck these independently before any release performance claim.

### Q4 semi join

The first suite pair showed the largest percentage increase on Q4. This left semi join accepts repeated build keys and the bitmap is disabled. It still shares the set’s insertion and probe code. We repeated Q4 alone on the same cores with 15 warm repeats, three profiles and the opposite order.

The suite showed increases of 100.5% and 87.8%. The isolated 15-repeat pairs changed by +0.1% and +39.3%, despite lower profiled CPU on average. Both wheels had slow intervals at different points. The last five actions of the second baseline had a median of 203 ms versus 100 ms for the paired candidate. We added a 41-repeat comparison with three profiles in C B B C order on the same cores.

**15 warm repeats**

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q4 | 95.4 / 111.5 | 95.5 / 155.4 | +22.0 | +21.3% | 286.7 → 257.9 | 19.0 → 18.6 |

| Wheel | Keys | Probe rows | CPU ms | Allocated MiB | GC pause ms | State MiB | Tree RSS MiB | First pull ms | Through Arrow ms | Python ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| B | 344,005 | 14,076 | 226.01 | 16.86 | 8.27 | 6.02 | 470.50 | 102.96 | 103.39 | 0.056 |
| C | 344,005 | 14,076 | 148.40 | 16.87 | 6.87 | 6.02 | 484.88 | 125.06 | 125.40 | 0.055 |

**41 warm repeats**

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q4 | 112.1 / 113.9 | 97.9 / 104.7 | -11.7 | -10.3% | 255.0 → 259.2 | 17.7 → 16.6 |

| Wheel | Keys | Probe rows | CPU ms | Allocated MiB | GC pause ms | State MiB | Tree RSS MiB | First pull ms | Through Arrow ms | Python ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| B | 344,005 | 14,076 | 134.02 | 16.84 | 7.26 | 6.02 | 492.88 | 112.18 | 112.96 | 0.056 |
| C | 344,005 | 14,076 | 156.49 | 16.85 | 7.67 | 6.02 | 519.77 | 100.90 | 101.27 | 0.057 |

| Invocation | Wheel | First three median | Warm median | Last five median | Minimum | Maximum |
| --- | --- | --- | --- | --- | --- | --- |
| semi0b | B | 122.2 | 95.4 | 91.8 | 75.6 | 212.5 |
| semi1t | C | 86.8 | 95.5 | 98.6 | 78.9 | 170.5 |
| semi2t | C | 106.8 | 155.4 | 100.0 | 85.3 | 229.0 |
| semi3b | B | 91.8 | 111.5 | 203.4 | 85.0 | 218.3 |
| extended0t | C | 115.5 | 97.9 | 100.2 | 79.2 | 170.9 |
| extended1b | B | 86.1 | 112.1 | 88.2 | 78.6 | 186.1 |
| extended2b | B | 128.6 | 113.9 | 83.2 | 80.0 | 257.6 |
| extended3t | C | 154.3 | 104.7 | 89.8 | 81.8 | 225.0 |

With 41 warm repeats the full medians fell 12.6% and 8.1%. Profiled CPU rose 16.8%. A retrospective check of the last 20 actions points the other way. The medians were 89.1 and 87.9 ms for B versus 100.5 and 100.3 ms for C. This window is exploratory. Neither the short-run slowdown nor the longer full-session improvement is a stable estimate of the hash path’s cost. Retain Q4 as a release check. On dedicated cores, measure insertion, probing, compilation, GC and CPU over the same intervals as the actions and set the measurement window in advance.

## Builds and checks

All wheels are self-contained Release builds for Linux x64, package 0.90.0. We used .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching TPC-H extension. All series used the [driver](tpch.py) from revision `444ca08`.

| Wheel | Engine commit | SHA-256 |
| --- | --- | --- |
| P | 7a69a46 | `a0f8f91ba11e4860860d6fcc6bae7903b3444b8edeb959587f68d6506787771b` |
| B | a88840c | `3efea9cf5900ea1152b8bc030f4a28ae99f6ddf5f8fcab8047f1a7c416e450fa` |
| C | a98f0b8 | `2ba019b150b796d70d7976bc22839247f6b3acab9dda61ae38935db2727272da` |

All 46 study reports passed. Across 140 query comparisons covering 25 query and scale combinations, QEngine agreed with DuckDB on the ordered results. We verified SQL, columns, output rows, input identities and settings across invocations. Each engine ran 928 timed actions. All 188 QEngine profiles finished with zero tracked memory and zero live spill and stayed within the byte limits.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 100 ms with floors of 18 GiB available RAM and 20 GiB free disk. The lowest readings across supervised work were 86.6 GiB and 589.0 GiB respectively. All data tests ran in [loopback isolation](../../scripts/iceberg/offline.sh) with disposable inputs.

All 2,619 native tests passed, including [dense keys, signed extremes, gaps, late outliers, memory refusal, retry and cancellation](../../tests/QEngine.Tests/CompactJoinKeySetTests.cs). The installed wheel passed 845 selected Python tests including the local PySpark join oracle and [retained output through spill](../../tests/joins/test_compact_keys.py). Ruff and both mypy profiles passed.

An additional local differential check ran 48 generated joins with Int32 and Int64 keys, nulls, duplicates, gaps, both signed extremes and a 257-row batch size. We varied the row limit between 1,024 and 65,536 and toggled `compact_key_join`. We closed an iterator after its first batch, read the entire join again, verified the retained batch and checked all 269,816 matches against exact membership. The exercise covered 24 ordinary joins, 12 compact spills, eight bitmap builds and four resident hash builds. The spill directories were empty after close.

## Reproduction

Start with the [locked setup and supervisor](baseline-2026-12-21.md#reproduction) and the [trial function](scale-2026-12-22.md#reproduction). Use a fresh `OUT` directory. Assign the absolute Python executables for wheels P, B and C to shell variables `P`, `A` and `B` respectively. The trial helper uses `b` for the baseline and `t` for the candidate. Adjust the physical core lists to your host.

In the trial loop, insert `if [[ $tag == sweep ]]; then lanes=8; fi` immediately before the `case` statement so the CPU mask, .NET processor count and DuckDB thread count stay fixed. Add the following branches before the catch-all.

```bash
r) py=$A; readers=1 ;;
w) py=$A; readers=8 ;;
s) py=$A; workers=1 ;;
y) py=$A; workers=8 ;;
```

Keep .NET tiering overrides unset. Use the commands below in order.

```bash
trial resident 13,12,22,6 0.25 pbbpbppb 15 21 --profile-repeats 3
trial sweep 30,27,31,20,28,24,9,25 1.0 rbwyssywbr 3 17,9
trial bitmap 19,14,21,10 0.25 bttb 11 21 --profile-repeats 3
trial pressure 11,21,5,24 0.25 tbbt 5 21 --max-state-rows 65536
trial big 6,20,11,31 1.0 bttb 3 21
trial suite 7,16,5,12 0.25 tbbt 3 all
trial recheck 11,21,5,24 0.25 bttb 11 21 --max-state-rows 65536 --profile-repeats 3
trial semi 7,16,5,12 0.25 bttb 15 4 --profile-repeats 3
trial extended 7,16,5,12 0.25 tbbt 41 4 --profile-repeats 3
```

For [report comparison](compare-tpch.md), permit only `execution_parallelism` and `parquet_parallelism` to vary in `sweep`. Compare each remaining series with no control allowances. For host contention, sample per-CPU counters from `/proc/stat` before and after each invocation. Subtract idle and I/O wait from elapsed ticks on each pinned core’s hardware sibling and report the largest busy percentage. The sibling offset here was 32.

| Series | Busiest sibling in invocation order |
| --- | --- |
| resident | 7% / 12% / 49% / 33% / 54% / 47% / 36% / 58% |
| sweep | 30% / 38% / 47% / 48% / 54% / 30% / 54% / 40% / 38% / 44% |
| bitmap | 22% / 33% / 24% / 52% |
| pressure | 39% / 39% / 56% / 41% |
| big | 28% / 22% / 49% / 41% |
| suite | 27% / 22% / 8% / 46% |
| recheck | 10% / 16% / 24% / 76% |
| semi | 32% / 14% / 20% / 12% |
| extended | 6% / 7% / 20% / 50% |
