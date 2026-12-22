# Ordered spill replay and selective filters

The [final suite](#final-suite) used four local cores and 1.5 million line items. Against the starting build, total warm time fell 6.3% in one order and 1.1% in the other. Q9 and Q17 finished sooner in both. Q8, Q12 and Q16 took longer in both. Only Q12 also slowed in both [longer repeats](#checking-the-q12-slowdown), averaging 23.2% slower. First actions and individual queries varied substantially on this shared host.

The clearest work reduction came from [Q21 under pressure](#q21-with-an-ordered-tail). At a 65,536-row limit the first candidate avoided writing and replaying 219,907 pairs. The [six-million-row tests](#six-million-line-items) also used that build. The final build changed only the minimum batch size for the new join check. We measured it at standard limits at SF 0.25. These results support keeping the bounded optimizations and current runtime settings. Larger workloads and dedicated hardware still need separate measurements.

## How to read the results

The [previous study](replay-and-reduction.md) found slower Q21 at 65,536 state rows and four queries that slowed in both full-suite comparisons. We repeated those workloads before changing the engine. We looked for less allocation, fewer spill bytes or fewer individual comparisons with identical results, unchanged limits and correct cleanup. Reduced work did not always translate to lower latency.

P is the earlier baseline. A is the starting wheel for this study. D is a diagnostic build of A with only staging reuse disabled. B includes all three new C# changes. C is the final wheel, which [reserves the vector check for full batches](#skipping-short-batches). Measurements labeled B describe that intermediate build. See [build identities and checks](#build-identities-and-checks).

Unless specified, each comparison used scale factor 0.25 (1,499,579 line items) on four cores. Times are milliseconds. Each warm value is the median of one session. A slash separates sessions in run order within a build. An arrow compares the two builds in column order. Percentage changes compare the means of session medians. Cold is the first action in a fresh session. DuckDB warm times came from the same invocations.

Each QEngine profile ran separately after the timed actions. CPU, managed allocation, GC pause and Gen 2 collection counts cover the worker. Operator self time excludes descendants. Operator allocation covers the driving thread alone. State, live spill and process tree RSS are maxima. The other profile measures are means. RSS was sampled every 100 ms during the query phase, includes Python and can miss short peaks. First pull and Arrow times start at action submission. Python conversion is incremental.

## Isolating staging reuse

[Q21 previously took 22.1% and 128.8% longer](replay-and-reduction.md#limits-and-controls) in comparisons that bundled several changes. D and A differ only in whether the reducer can take and return an idle array. At 65,536 rows we used D, A, A, D with seven warm actions each. The other limits used one pair with five warm actions each.

| Limit | D warm | A warm | Change | CPU | Allocated MiB | Written MiB | State MiB | Live spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 65,536 rows | 732.5 / 642.6 | 658.5 / 739.6 | +1.7% | 995.7 → 1,029.3 | 177.7 → 148.7 | 25.0 → 25.0 | 8.5 → 8.5 | 6.6 → 6.6 |
| 32,768 rows | 647.4 | 731.5 | +13.0% | 1,101.2 → 1,063.6 | 161.4 → 132.3 | 25.4 → 25.4 | 4.7 → 4.7 | 6.6 → 6.6 |
| 64 MiB | 359.5 | 453.8 | +26.2% | 558.0 → 838.5 | 204.1 → 172.4 | 2.3 → 2.3 | 38.0 → 38.0 | 2.3 → 2.3 |
| Standard | 401.3 | 328.1 | -18.3% | 503.2 → 529.0 | 195.9 → 164.2 | 0.0 → 0.0 | 51.6 → 51.6 | 0.0 → 0.0 |

| Query | Operator | Self ms | Driving thread MiB |
| --- | --- | --- | --- |
| Q21 | distinctCount | 353.8 → 336.9 | 84.3 → 55.3 |
| Q21 | joinChain | 242.2 → 222.4 | 53.7 → 53.7 |

At 65,536 rows, reuse cut allocation by 29 MiB in both sessions. The warm change was −10.1% in the first pair and +15.1% in the second. Even the two consecutive runs of A differed by 81 ms. The isolated result does not explain the earlier losses. Keep the bounded staging slots for their allocation savings. Timings at 32,768 rows and 64 MiB warrant further checks.

Both state-row limits sent all 2,448,042 distinct input rows through verified sequential replay. There was no multi-way pair merge to time. The distinct self time includes sorting, IPC and reduction. At the standard and 64 MiB limits the pair sorter processed all rows directly. The 2.3 MiB written with 64 MiB includes spill outside the pair sorter.

## Repeating the earlier regressions

We ran P, A, A, P with seven warm actions per query. This repeats comparisons between unchanged builds, including two consecutive runs of A on the same cores. Q1, Q4 and Q17 were controls.

| Query | P warm | A warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q3 | 148.2 / 139.1 | 147.7 / 111.8 | -13.9 | -9.7% | 318.9 → 310.3 | 30.5 → 34.1 |
| Q11 | 55.7 / 56.6 | 54.6 / 49.0 | -4.4 | -7.8% | 245.9 → 252.5 | 21.3 → 19.7 |
| Q16 | 238.8 / 237.3 | 224.8 / 278.4 | +13.6 | +5.7% | 308.7 → 317.4 | 19.1 → 20.1 |
| Q19 | 155.0 / 126.2 | 127.5 / 181.5 | +13.9 | +9.9% | 304.2 → 315.4 | 31.1 → 31.1 |
| Q1 | 138.1 / 139.6 | 135.4 / 127.0 | -7.6 | -5.5% | 310.0 → 270.4 | 27.8 → 30.1 |
| Q4 | 98.0 / 87.7 | 90.3 / 140.7 | +22.7 | +24.4% | 248.8 → 279.0 | 19.3 → 20.2 |
| Q17 | 196.8 / 235.6 | 181.2 / 225.2 | -13.0 | -6.0% | 357.6 → 404.0 | 29.7 → 30.4 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q3 | 242.7 → 249.6 | 48.1 → 48.1 | 27.8 → 28.2 | 11.0 → 12.0 | 7.7 → 7.7 | 0.0 → 0.0 | 0.0 → 0.0 | 496.6 → 503.4 |
| Q11 | 66.7 → 62.4 | 12.4 → 12.4 | 3.0 → 2.3 | 2.0 → 1.0 | 25.7 → 25.7 | 0.0 → 0.0 | 0.0 → 0.0 | 447.7 → 447.1 |
| Q16 | 261.3 → 248.0 | 21.8 → 21.8 | 19.1 → 13.9 | 2.0 → 2.0 | 9.9 → 9.9 | 0.0 → 0.0 | 0.0 → 0.0 | 459.9 → 459.1 |
| Q19 | 276.6 → 286.9 | 6.5 → 6.5 | 22.1 → 22.1 | 27.0 → 24.0 | 0.1 → 0.1 | 0.0 → 0.0 | 0.0 → 0.0 | 509.4 → 539.3 |
| Q1 | 506.1 → 284.5 | 1.2 → 1.2 | 20.3 → 17.0 | 26.0 → 25.0 | 0.0 → 0.0 | 0.0 → 0.0 | 0.0 → 0.0 | 534.9 → 496.0 |
| Q4 | 183.0 → 182.5 | 16.9 → 16.9 | 5.6 → 6.6 | 6.5 → 7.5 | 6.0 → 6.0 | 0.0 → 0.0 | 0.0 → 0.0 | 460.0 → 471.7 |
| Q17 | 350.2 → 379.0 | 39.4 → 39.4 | 9.1 → 7.9 | 7.5 → 7.0 | 29.9 → 29.9 | 0.0 → 0.0 | 0.0 → 0.0 | 537.5 → 537.9 |

Q3 and Q11 were faster in both pairs. The previous losses for Q16 and Q19 changed direction. Q4 moved from 90.3 to 140.7 ms between unchanged runs of A. Q19 moved from 127.5 to 181.5 ms on that same wheel. These controls show why single comparisons can mislead on this host.

## Q21 with an ordered tail

The [sorter](../../src/QEngine/Operators/Distinct/IntegerPairSort.cs) already keeps the last key group when it writes a spill prefix. After checking the entire range, it can replay that prefix and [count the final groups directly](../../docs/adaptive-aggregation.md#reading-clustered-pairs-from-a-single-spill) from the charged buffer. Keeping the array also lets the next range reuse it. A late key decrease still requires merging the whole input. The [tests](../../tests/QEngine.Tests/ClusteredPairSpillTests.cs) include extreme values, nulls, duplicate aliases, memory pressure, late disorder, cancellation and retained output.

At 65,536 rows we ran A, B, B, A with seven warm actions per query. At 32,768 rows we ran in both orders with five warm actions each. The 64 MiB comparison used B then A with five warm actions.

| Limit | A warm | B warm | Change | CPU | Allocated MiB | Written MiB | State MiB | Live spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 65,536 rows | 756.1 / 815.5 | 772.4 / 635.4 | -10.4% | 854.6 → 879.8 | 148.6 → 129.0 | 25.0 → 23.4 | 8.5 → 8.5 | 6.6 → 6.6 |
| 32,768 rows AB | 608.1 | 862.8 | +41.9% | 1,021.2 → 1,075.6 | 132.3 → 122.7 | 25.4 → 24.7 | 4.7 → 4.7 | 6.6 → 6.6 |
| 32,768 rows BA | 948.9 | 714.7 | -24.7% | 1,025.0 → 1,662.8 | 132.3 → 122.8 | 25.4 → 24.7 | 4.7 → 4.7 | 6.6 → 6.6 |
| 64 MiB | 394.1 | 381.9 | -3.1% | 760.1 → 664.0 | 172.5 → 172.3 | 2.3 → 2.3 | 38.0 → 38.0 | 2.3 → 2.3 |

| Limit | Replayed rows | Direct rows | Unique pairs |
| --- | --- | --- | --- |
| 65,536 rows | 2,448,042 → 2,228,135 | 0 → 219,907 | 2,446,366 → 2,446,366 |
| 32,768 rows AB | 2,448,042 → 2,359,106 | 0 → 88,936 | 2,446,366 → 2,446,366 |
| 32,768 rows BA | 2,448,042 → 2,359,106 | 0 → 88,936 | 2,446,366 → 2,446,366 |
| 64 MiB | 0 → 0 | 2,448,042 → 2,448,042 | 2,446,366 → 2,446,366 |

| Query | Operator | Self ms | Driving thread MiB |
| --- | --- | --- | --- |
| Q21 | distinctCount | 315.6 → 301.1 | 55.3 → 35.6 |
| Q21 | joinChain | 187.7 → 198.0 | 53.7 → 53.7 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 | 854.6 → 879.8 | 148.6 → 129.0 | 26.9 → 27.0 | 25.0 → 24.0 | 8.5 → 8.5 | 25.0 → 23.4 | 6.6 → 6.6 | 490.5 → 504.8 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q21 | 785.3 → 703.6 | 785.7 → 703.8 | 0.105 → 0.090 |

The two B profiles wrote 24,500,464 bytes each, down from 26,265,664. The 219,907 rows kept out of replay reduced allocation by about 20 MiB. Peak live spill changed by only 352 bytes. The cold action, mean CPU and highest tree RSS rose. Warm time rose 2.2% in the first pair and fell 22.1% in the reverse pair. The work reduction is clearer than the latency change.

At 32,768 rows the new path processed 88,936 pairs directly. B was 41.9% slower when it ran second and 24.7% faster when it ran first. Both B profiles used more CPU. Keep the allocation and spill reductions separate from these inconsistent timings.

At 64 MiB the pair sorter was already resident on both builds. The 2.3 MiB of spill on this query therefore offers no opportunity for the ordered tail path.

## Q17 and Q19

We ran B, A, A, B with seven warm actions per query. Q3 and Q11 exercise selective early filters. Q9 checks a smaller dense index at this scale. We also repeated Q16 after its earlier losses. Q1 and Q4 check the variation on unrelated paths.

| Query | A warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q17 | 224.1 / 184.0 | 180.2 / 181.5 | -23.2 | -11.4% | 374.8 → 356.8 | 31.8 → 30.0 |
| Q19 | 160.2 / 181.0 | 140.4 / 144.6 | -28.1 | -16.5% | 316.8 → 313.0 | 31.0 → 32.1 |
| Q9 | 383.7 / 390.1 | 462.6 / 486.2 | +87.5 | +22.6% | 451.7 → 460.7 | 52.1 → 52.9 |
| Q3 | 123.7 / 146.1 | 152.5 / 121.1 | +2.0 | +1.5% | 319.4 → 299.7 | 30.7 → 30.5 |
| Q11 | 55.9 / 56.0 | 67.5 / 71.6 | +13.6 | +24.3% | 241.8 → 239.7 | 19.6 → 19.9 |
| Q16 | 258.2 / 274.7 | 222.4 / 216.2 | -47.2 | -17.7% | 318.9 → 317.6 | 19.2 → 18.9 |
| Q1 | 127.6 / 134.4 | 133.1 / 135.3 | +3.2 | +2.4% | 282.9 → 304.6 | 26.6 → 27.8 |
| Q4 | 101.0 / 111.1 | 96.6 / 129.8 | +7.1 | +6.7% | 294.4 → 269.0 | 18.5 → 20.0 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 369.0 → 346.8 | 39.5 → 39.3 | 7.4 → 5.4 | 7.0 → 6.5 | 29.9 → 29.9 | 0.0 → 0.0 | 0.0 → 0.0 | 533.4 → 533.4 |
| Q19 | 290.3 → 267.9 | 6.5 → 6.5 | 23.1 → 22.2 | 24.0 → 26.5 | 0.1 → 0.1 | 0.0 → 0.0 | 0.0 → 0.0 | 501.3 → 521.2 |
| Q9 | 641.9 → 521.9 | 55.3 → 55.3 | 12.5 → 10.0 | 10.0 → 7.5 | 83.5 → 83.5 | 0.0 → 0.0 | 0.0 → 0.0 | 590.2 → 595.6 |
| Q3 | 221.2 → 247.8 | 48.1 → 48.1 | 25.0 → 27.0 | 10.5 → 12.0 | 7.7 → 7.7 | 0.0 → 0.0 | 0.0 → 0.0 | 505.4 → 495.0 |
| Q11 | 68.5 → 74.7 | 12.4 → 12.4 | 2.4 → 2.1 | 1.5 → 1.5 | 25.7 → 25.7 | 0.0 → 0.0 | 0.0 → 0.0 | 443.8 → 458.8 |
| Q16 | 306.7 → 310.0 | 21.8 → 21.8 | 19.6 → 15.5 | 2.0 → 2.0 | 9.9 → 9.9 | 0.0 → 0.0 | 0.0 → 0.0 | 461.9 → 470.9 |
| Q1 | 262.4 → 246.9 | 1.2 → 1.2 | 17.7 → 14.5 | 26.0 → 25.0 | 0.0 → 0.0 | 0.0 → 0.0 | 0.0 → 0.0 | 515.6 → 494.5 |
| Q4 | 156.1 → 118.3 | 16.9 → 16.9 | 6.6 → 4.2 | 7.0 → 6.5 | 6.0 → 6.0 | 0.0 → 0.0 | 0.0 → 0.0 | 470.5 → 475.8 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q17 | 203.5 → 180.5 | 204.0 → 180.8 | 0.064 → 0.060 |
| Q19 | 170.2 → 142.2 | 170.5 → 142.5 | 0.061 → 0.058 |
| Q9 | 386.1 → 473.6 | 386.4 → 474.0 | 0.364 → 0.412 |

| Query | Operator | Self ms | Driving thread MiB |
| --- | --- | --- | --- |
| Q17 | joinChain | 124.3 → 94.9 | 8.1 → 8.0 |
| Q17 | scanPipeline | 93.9 → 92.0 | 9.4 → 9.4 |
| Q19 | scanPipeline | 141.1 → 121.3 | 3.4 → 3.4 |
| Q19 | filteredJoin | 17.5 → 17.4 | 2.4 → 2.3 |
| Q9 | joinChain | 208.8 → 160.4 | 44.8 → 44.8 |

### Whole batches in a join chain

The [chain filter](../../src/QEngine/Execution/JoinChainFilter.cs) borrows an existing downstream index. If every slot in the integer range is occupied, the [probe](../../src/QEngine/Operators/Joins/JoinBatchProbe.cs) can prove membership by checking signed bounds. It checks vector blocks and then the scalar tail. Each null-free batch that passes avoids a row selection array and per-key lookups. Nulls, holes, sparse indexes or a miss still require ordinary selection. [Tests](../../tests/QEngine.Tests/RuntimeJoinFilterTests.cs) cover both integer widths, signed limits and late misses.

The vector counter includes other join probes as well as these checks. The rejection count is exact even if a proof fails partway through a batch.

| Scale | Query | Early checks | Early rejections | Vector checks |
| --- | --- | --- | --- | --- |
| 0.25 | Q17 | 1,499,579 → 1,499,579 | 0 → 0 | 0 → 1,499,576 |
| 0.25 | Q9 | 2,500 → 2,500 | 0 → 0 | 0 → 2,496 |
| 0.25 | Q3 | 181,709 → 181,709 | 144,549 → 144,549 | 0 → 0 |
| 0.25 | Q11 | 5,000 → 5,000 | 4,780 → 4,780 | 0 → 16 |
| 1 | Q17 | 6,001,215 → 6,001,215 | 0 → 0 | 0 → 6,001,212 |

At SF 0.25 Q17 passed every row. The vector check covered 1,499,576 of 1,499,579 positions. Average join chain self time fell from 124.3 to 94.9 ms. Both Q17 pairs finished sooner, though the 40.1 ms gap between the two A sessions exceeds the mean difference of 23.2 ms.

### String predicates

For a typed `AND` with a string literal equality or inequality on the right, the [string kernel](../../src/QEngine/Expressions/FilterKernel.String.cs) restricts individual comparisons to positions where the left condition is true or unknown. The [mask tests](../../tests/QEngine.Tests/StringPredicateTests.cs) compare scalar evaluation with masks, including negation, reversed equality, offset changes and null operands.

We measured Q19 selectivity on regenerated lineitem files with matching SHA-256 digests. The first condition is `l_shipmode IN ('AIR', 'AIR REG')`. The second compares the shipping instruction with `'DELIVER IN PERSON'`. All ship modes were non-null. These counts describe rows eligible for the second comparison. The kernel can still check offsets or whole runs of bytes. All projected Parquet chunks still need decoding.

| Scale | Input | First condition passed | First condition rejected | Both passed |
| --- | --- | --- | --- | --- |
| 0.25 | 1,499,579 | 214,665 | 1,284,914 | 53,351 |
| 1 | 6,001,215 | 858,104 | 5,143,111 | 214,377 |

At SF 0.25 the Q19 scan pipelines took 141.1 ms of self time with A and 121.3 ms with B. The filtered join changed by only 0.1 ms. Q19 improved in both orders, by 12.3% and 20.1%. These measurements compare a bundle of changes, so they cannot attribute the entire difference to the string kernel.

## Six million line items

At scale factor 1 (6,001,215 line items) we ran A, B, B, A with five warm actions per query and standard limits.

| Query | A warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q17 | 817.7 / 1,031.2 | 877.3 / 976.6 | +2.5 | +0.3% | 1,045.8 → 1,195.3 | 80.0 → 84.8 |
| Q19 | 522.1 / 591.1 | 484.9 / 482.5 | -72.9 | -13.1% | 655.4 → 656.2 | 71.3 → 80.3 |
| Q21 | 1,566.1 / 1,682.8 | 1,633.8 / 1,558.2 | -28.5 | -1.8% | 1,855.4 → 1,882.8 | 189.1 → 170.2 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 1,357.3 → 1,355.8 | 74.5 → 73.7 | 51.1 → 46.7 | 51.5 → 41.5 | 35.4 → 35.4 | 0.0 → 0.0 | 0.0 → 0.0 | 562.1 → 573.0 |
| Q19 | 1,178.0 → 1,620.8 | 25.8 → 25.8 | 87.6 → 134.7 | 92.0 → 90.0 | 0.2 → 0.2 | 0.0 → 0.0 | 0.0 → 0.0 | 505.9 → 517.7 |
| Q21 | 1,970.3 → 2,091.8 | 471.8 → 471.8 | 57.4 → 58.5 | 50.5 → 49.0 | 51.6 → 51.6 | 21.8 → 21.8 | 19.2 → 19.2 | 551.4 → 555.4 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q17 | 924.0 → 803.3 | 924.4 → 926.9 | 0.058 → 0.075 |
| Q19 | 546.0 → 483.3 | 556.5 → 483.6 | 0.064 → 0.060 |
| Q21 | 1,624.0 → 1,595.6 | 1,624.3 → 1,595.9 | 0.106 → 0.115 |

| Query | Operator | Self ms | Driving thread MiB |
| --- | --- | --- | --- |
| Q17 | joinChain | 203.5 → 169.2 | 34.1 → 33.5 |
| Q17 | scanPipeline | 468.8 → 531.8 | 36.8 → 36.8 |
| Q19 | scanPipeline | 411.0 → 665.0 | 13.5 → 13.5 |
| Q19 | filteredJoin | 40.9 → 97.3 | 9.4 → 9.4 |
| Q21 | distinctCount | 254.3 → 269.6 | 116.9 → 116.9 |
| Q21 | joinChain | 539.0 → 534.1 | 198.2 → 198.2 |

Q19 warm time fell 7.1% and 18.4%. In the separate profiles, Q19 worker CPU rose 11.6% and 61.2%. The second B profile recorded 1,990 ms of CPU and 179 ms of GC pauses. The corresponding A profile recorded 1,235 ms and 87 ms. Both builds read 1,132 column chunks. Check scan CPU and GC on dedicated cores before expanding the string specialization.

Q17 reduced join chain self time by 34.3 ms on average, but scan self time increased by 63.0 ms. Warm time changed by +7.3% and −5.3%. Its cold time increased by 149.5 ms on average. The vector proof reduced lookup work without establishing a large-scale latency win.

All 9,794,511 Q21 distinct input rows went through direct reduction on both builds. The standard SF 1 case does not exercise the new spill path. Its time changed in opposite directions across the two pairs.

## Checking Q9 and Q11

The first SF 0.25 series showed 22.6% higher warm time for Q9 and 24.3% for Q11. Q9 worker CPU fell despite the higher latency. Q11 tested only 16 positions with the vector proof before reverting to individual lookups. We reran both queries followed by Q17 and Q19 on another set of four cores with nine warm actions, this time in A, B, B, A order.

| Query | A warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 | 360.3 / 302.0 | 362.4 / 388.7 | +44.4 | +13.4% | 425.9 → 410.4 | 45.1 → 45.7 |
| Q11 | 59.1 / 58.2 | 64.0 / 62.2 | +4.5 | +7.6% | 225.8 → 300.8 | 18.6 → 28.6 |
| Q17 | 191.5 / 264.8 | 183.9 / 212.8 | -29.8 | -13.1% | 328.7 → 323.2 | 27.2 → 26.8 |
| Q19 | 130.6 / 142.1 | 99.6 / 143.3 | -14.9 | -10.9% | 275.1 → 288.9 | 24.1 → 25.3 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | 495.0 → 535.1 | 55.3 → 55.3 | 10.7 → 11.7 | 6.5 → 9.5 | 83.5 → 83.5 | 0.0 → 0.0 | 0.0 → 0.0 | 581.4 → 613.8 |
| Q11 | 83.0 → 94.2 | 12.4 → 12.4 | 3.8 → 4.0 | 1.5 → 1.0 | 25.7 → 25.7 | 0.0 → 0.0 | 0.0 → 0.0 | 447.9 → 453.6 |
| Q17 | 399.5 → 353.2 | 39.4 → 39.3 | 7.8 → 9.6 | 7.5 → 6.5 | 29.9 → 29.9 | 0.0 → 0.0 | 0.0 → 0.0 | 539.3 → 538.4 |
| Q19 | 322.4 → 283.5 | 6.5 → 6.5 | 23.4 → 22.8 | 25.5 → 27.0 | 0.1 → 0.1 | 0.0 → 0.0 | 0.0 → 0.0 | 511.6 → 521.7 |

We then held the wheel fixed at B and changed only `vectorized_join_probe`. The run order was on, off, off, on with seven warm actions per query. This control disables other vector join probes as well as the early membership proof.

| Query | Off warm | On warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 | 387.3 / 425.8 | 462.3 / 436.5 | +42.9 | +10.5% | 449.2 → 419.5 | 74.6 → 43.5 |
| Q11 | 52.5 / 54.2 | 51.1 / 53.4 | -1.1 | -2.0% | 241.7 → 233.1 | 19.3 → 19.6 |
| Q17 | 187.3 / 185.0 | 158.5 / 214.3 | +0.2 | +0.1% | 356.7 → 378.1 | 26.5 → 26.0 |

| Query | CPU | Worker MiB | Vector positions | Chain filter rejections |
| --- | --- | --- | --- | --- |
| Q9 | 612.4 → 514.3 | 55.3 → 55.3 | 0 → 2,496 | 0 → 0 |
| Q11 | 63.2 → 76.5 | 12.4 → 12.4 | 0 → 16 | 4,780 → 4,780 |
| Q17 | 318.0 → 339.5 | 39.5 → 39.3 | 0 → 1,499,576 | 0 → 0 |

The longer run still showed 13.4% higher warm time for Q9 and 7.6% higher time for Q11. With B alone, enabling vector probes raised the mean of Q9 medians by 10.5%. Q11 was 2.0% faster. The busiest hardware sibling was active for 14%, 44%, 19% and 49% of those four invocations. Q9 worker CPU fell while its wall time rose. This motivated a separate test on short inputs.

## All 22 queries with the first candidate

At SF 0.25 we ran A then B, then repeated the suite in reverse order on a different set of cores. Each query had a fresh session, one cold action and three warm actions. Totals sum the per-query values. Changes compare the means of both totals or, for peak metrics, the maximum over both invocations. Generation and profiling time are excluded from the timed actions.

| Metric | A | B | Change |
| --- | --- | --- | --- |
| First actions, ms | 7,777.5 / 7,840.4 | 8,934.1 / 8,152.8 | +9.4% |
| Warm medians, ms | 4,589.1 / 4,687.4 | 4,287.0 / 4,760.2 | -2.5% |
| DuckDB warm medians, ms | 662.9 / 657.4 | 672.8 / 721.5 | +5.6% |
| Worker CPU, ms | 6,617.3 / 7,500.5 | 6,861.6 / 6,606.9 | -4.6% |
| GC pauses, ms | 443.4 / 454.8 | 446.1 / 481.6 | +3.3% |
| Worker allocation, MiB | 746.1 / 746.2 | 746.2 / 746.1 | <0.1% decrease |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak state, MiB | 83.5 / 83.5 | 83.5 / 83.5 | 0.0% |
| Peak live spill, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tree RSS, MiB | 582.9 / 575.4 | 575.0 / 573.4 | -1.4% |

| Query | A warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 125.0 / 151.4 | 129.2 / 144.6 | -1.3 | -0.9% | 287.6 → 328.4 | 30.8 → 29.5 |
| Q2 | 198.7 / 206.5 | 177.9 / 159.7 | -33.8 | -16.7% | 378.5 → 354.9 | 17.7 → 17.9 |
| Q3 | 119.8 / 118.1 | 111.2 / 168.7 | +21.1 | +17.7% | 348.3 → 323.1 | 37.7 → 32.0 |
| Q4 | 111.7 / 109.8 | 100.0 / 131.4 | +5.0 | +4.5% | 272.5 → 269.7 | 21.4 → 19.1 |
| Q5 | 342.7 / 296.3 | 235.1 / 222.2 | -90.8 | -28.4% | 387.1 → 399.1 | 31.5 → 32.2 |
| Q6 | 82.9 / 74.0 | 62.6 / 95.9 | +0.8 | +1.0% | 223.3 → 237.8 | 15.9 → 15.9 |
| Q7 | 144.1 / 132.5 | 120.6 / 148.8 | -3.6 | -2.6% | 349.7 → 320.0 | 32.5 → 35.4 |
| Q8 | 198.0 / 191.8 | 209.7 / 204.4 | +12.1 | +6.2% | 370.7 → 400.7 | 33.6 → 38.5 |
| Q9 | 463.3 / 802.9 | 345.6 / 496.0 | -212.3 | -33.5% | 473.9 → 493.6 | 50.9 → 50.5 |
| Q10 | 490.8 / 561.3 | 636.2 / 585.0 | +84.6 | +16.1% | 530.6 → 555.4 | 41.6 → 45.9 |
| Q11 | 64.9 / 56.5 | 56.9 / 61.8 | -1.4 | -2.2% | 245.4 → 244.6 | 21.2 → 21.8 |
| Q12 | 155.5 / 113.4 | 110.6 / 145.5 | -6.4 | -4.7% | 326.4 → 304.0 | 27.2 → 30.0 |
| Q13 | 272.9 / 262.5 | 273.4 / 338.7 | +38.3 | +14.3% | 337.1 → 370.7 | 34.2 → 45.2 |
| Q14 | 129.7 / 118.6 | 119.9 / 151.2 | +11.4 | +9.2% | 289.2 → 349.0 | 22.9 → 26.9 |
| Q15 | 66.2 / 88.0 | 69.9 / 103.3 | +9.5 | +12.3% | 252.8 → 283.2 | 18.5 → 20.8 |
| Q16 | 217.2 / 151.7 | 249.3 / 229.6 | +55.0 | +29.8% | 327.7 → 334.8 | 18.5 → 19.7 |
| Q17 | 185.3 / 185.9 | 170.2 / 169.9 | -15.6 | -8.4% | 374.8 → 375.8 | 33.3 → 31.1 |
| Q18 | 421.7 / 292.5 | 303.5 / 376.2 | -17.2 | -4.8% | 520.9 → 430.9 | 40.2 → 45.5 |
| Q19 | 123.8 / 127.2 | 105.1 / 131.2 | -7.3 | -5.8% | 333.6 → 316.1 | 30.8 → 35.4 |
| Q20 | 190.9 / 193.5 | 197.1 / 207.1 | +9.9 | +5.2% | 393.2 → 389.0 | 26.1 → 26.5 |
| Q21 | 388.1 / 358.5 | 410.9 / 406.8 | +35.6 | +9.5% | 499.9 → 1,198.0 | 53.0 → 59.1 |
| Q22 | 95.8 / 94.7 | 91.9 / 81.8 | -8.4 | -8.8% | 285.8 → 264.6 | 20.7 → 18.2 |

The warm total fell 6.6% in the first pair and rose 1.6% in the reverse pair. Q8, Q10, Q13, Q15, Q16, Q20 and Q21 slowed in both. Q10 showed the largest mean loss at 84.6 ms. Q9 ran faster in both full suites despite its losses in the shorter series. These results do not isolate a cause.

The first Q21 action took 464 ms on A and 1,903 ms on B. In the reverse run those times were 536 and 493 ms. Both builds kept the distinct pairs resident and wrote no spill. The outlier stays in the totals. It accounts for much of the 9.4% increase in the mean cold total.

## Skipping short batches

C attempts the optional membership check only when the input contains at least `batch_size` rows. The default batch size is 8,192. Short inputs use ordinary membership checks. The [regression test](../../tests/QEngine.Tests/RuntimeJoinFilterTests.cs) uses identical dense keys with two batch sizes. The [chain filter](../../src/QEngine/Execution/JoinChainFilter.cs) still checks every full batch independently.

We ran A, B, C, C, B, A on a common set of cores with nine warm actions per query. The first percentage compares C with A. The second compares C with B. Only the batch size condition differs between them.

| Query | A warm | B warm | C warm | C vs A | C vs B | B → C vector positions |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 | 444.7 / 408.2 | 364.8 / 342.7 | 347.2 / 416.6 | -10.4% | +8.0% | 2,496 → 0 |
| Q11 | 73.4 / 61.7 | 64.8 / 51.4 | 79.3 / 58.5 | +2.0% | +18.5% | 16 → 0 |
| Q17 | 334.4 / 213.6 | 258.4 / 207.2 | 242.1 / 181.9 | -22.6% | -8.9% | 1,499,576 → 1,499,136 |
| Q19 | 190.8 / 158.9 | 152.9 / 131.4 | 128.7 / 145.1 | -21.7% | -3.7% | 0 → 0 |

Arrows in the following tables compare A with C.

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | 462.8 → 520.4 | 55.3 → 55.3 | 12.5 → 14.1 | 10.0 → 11.0 | 83.5 → 83.5 | 0.0 → 0.0 | 0.0 → 0.0 | 615.5 → 603.6 |
| Q11 | 75.1 → 68.9 | 12.4 → 12.4 | 3.0 → 3.9 | 1.0 → 1.5 | 25.7 → 25.7 | 0.0 → 0.0 | 0.0 → 0.0 | 459.6 → 454.4 |
| Q17 | 435.6 → 411.7 | 39.5 → 39.3 | 12.2 → 10.4 | 9.0 → 7.0 | 29.9 → 29.9 | 0.0 → 0.0 | 0.0 → 0.0 | 539.1 → 559.7 |
| Q19 | 278.4 → 279.2 | 6.5 → 6.5 | 22.4 → 22.5 | 22.0 → 24.5 | 0.1 → 0.1 | 0.0 → 0.0 | 0.0 → 0.0 | 531.7 → 520.0 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q9 | 425.6 → 381.1 | 426.0 → 381.5 | 0.446 → 0.391 |
| Q11 | 61.1 → 55.1 | 61.5 → 62.2 | 5.263 → 6.759 |
| Q17 | 273.6 → 211.6 | 273.9 → 212.0 | 0.069 → 0.065 |
| Q19 | 174.4 → 136.5 | 174.8 → 136.8 | 0.060 → 0.059 |

| Query | Cold | DuckDB warm | B → C worker CPU |
| --- | --- | --- | --- |
| Q9 | 462.3 → 512.4 | 49.0 → 50.9 | 751.1 → 520.4 |
| Q11 | 244.3 → 254.6 | 20.2 → 22.1 | 64.2 → 68.9 |
| Q17 | 427.5 → 405.8 | 28.2 → 25.5 | 482.3 → 411.7 |
| Q19 | 355.5 → 312.4 | 39.4 → 25.9 | 276.2 → 279.2 |

C skipped the vector check for Q9 and Q11 and retained it for 1,499,136 of 1,499,579 positions on Q17. This leaves 443 Q17 rows for ordinary selection. Both Q17 and Q19 sessions finished sooner than their A counterparts. Q9 changed direction across the two pairs. Q11 averaged 2.0% slower than A.

Against B, C spent less worker CPU on Q9 but averaged higher warm latency on both short inputs. On the same B wheel, Q9 varied by 22 ms and Q11 by 13 ms. We kept the condition to limit speculative work to full batches. It does not establish a latency benefit on short inputs.

### Final suite

We ran C then A at SF 0.25 with three warm actions per query. We repeated the suite in the opposite order on a second set of cores. All arrows and changes here compare A with C. As in the [first comparison](#all-22-queries-with-the-first-candidate), totals sum the per-query values except for peak metrics.

| Metric | A | C | Change |
| --- | --- | --- | --- |
| First actions, ms | 8,538.9 / 8,661.3 | 7,294.5 / 9,148.7 | -4.4% |
| Warm medians, ms | 4,922.1 / 5,175.8 | 4,611.4 / 5,116.9 | -3.7% |
| DuckDB warm medians, ms | 635.2 / 728.0 | 626.9 / 739.0 | +0.2% |
| Worker CPU, ms | 6,842.1 / 7,727.9 | 6,886.4 / 6,957.0 | -5.0% |
| GC pauses, ms | 509.1 / 576.5 | 474.7 / 468.3 | -13.1% |
| Worker allocation, MiB | 746.3 / 746.2 | 746.2 / 746.1 | <0.1% decrease |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tracked state, MiB | 83.5 / 83.5 | 83.5 / 83.5 | 0.0% |
| Peak live spill, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tree RSS, MiB | 582.9 / 579.9 | 576.8 / 582.7 | <0.1% decrease |

| Query | A warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 147.3 / 138.6 | 123.4 / 188.0 | +12.7 | +8.9% | 310.2 → 352.0 | 28.4 → 26.2 |
| Q2 | 228.4 / 141.0 | 139.5 / 159.5 | -35.2 | -19.0% | 398.7 → 322.4 | 23.0 → 20.3 |
| Q3 | 209.8 / 159.8 | 111.7 / 142.0 | -57.9 | -31.3% | 373.2 → 349.3 | 35.2 → 35.1 |
| Q4 | 100.4 / 139.0 | 98.4 / 123.5 | -8.8 | -7.3% | 277.3 → 378.9 | 20.0 → 18.7 |
| Q5 | 257.7 / 306.1 | 219.6 / 433.6 | +44.7 | +15.8% | 391.7 → 440.1 | 34.1 → 31.4 |
| Q6 | 56.1 / 66.8 | 54.1 / 61.3 | -3.7 | -6.1% | 246.5 → 215.9 | 17.2 → 16.1 |
| Q7 | 123.7 / 133.8 | 122.9 / 134.4 | -0.1 | -0.1% | 340.3 → 331.9 | 34.0 → 31.1 |
| Q8 | 180.3 / 195.0 | 188.2 / 258.9 | +35.9 | +19.1% | 382.1 → 447.6 | 36.8 → 32.2 |
| Q9 | 497.3 / 486.6 | 321.9 / 401.3 | -130.3 | -26.5% | 516.7 → 487.1 | 51.8 → 58.5 |
| Q10 | 491.3 / 555.1 | 428.9 / 682.2 | +32.4 | +6.2% | 566.6 → 659.6 | 43.8 → 50.0 |
| Q11 | 55.7 / 54.9 | 49.8 / 94.4 | +16.8 | +30.4% | 244.0 → 247.6 | 20.5 → 20.9 |
| Q12 | 220.0 / 147.5 | 757.2 / 159.1 | +274.4 | +149.3% | 318.8 → 287.4 | 21.4 → 21.2 |
| Q13 | 298.1 / 445.2 | 295.4 / 260.1 | -93.9 | -25.3% | 345.8 → 362.5 | 33.5 → 51.2 |
| Q14 | 117.8 / 178.3 | 130.6 / 158.7 | -3.4 | -2.3% | 337.9 → 296.6 | 28.6 → 28.5 |
| Q15 | 96.0 / 93.4 | 56.5 / 95.5 | -18.7 | -19.7% | 398.1 → 286.1 | 22.1 → 17.3 |
| Q16 | 185.2 / 164.3 | 195.5 / 408.3 | +127.1 | +72.7% | 375.7 → 323.9 | 22.9 → 21.4 |
| Q17 | 218.4 / 248.8 | 189.2 / 233.8 | -22.1 | -9.5% | 499.1 → 378.7 | 35.3 → 30.5 |
| Q18 | 282.0 / 472.1 | 349.4 / 373.1 | -15.8 | -4.2% | 499.1 → 474.9 | 39.0 → 46.0 |
| Q19 | 137.4 / 121.8 | 115.3 / 124.0 | -9.9 | -7.7% | 322.7 → 320.7 | 31.5 → 29.5 |
| Q20 | 221.1 / 226.8 | 224.2 / 196.1 | -13.8 | -6.2% | 404.1 → 393.5 | 31.3 → 26.5 |
| Q21 | 712.5 / 581.6 | 345.0 / 329.6 | -309.7 | -47.9% | 672.7 → 580.1 | 48.6 → 51.5 |
| Q22 | 85.6 / 119.3 | 94.7 / 99.4 | -5.4 | -5.3% | 378.7 → 284.8 | 22.7 → 18.9 |

The mean of the two warm totals fell from 5,049 to 4,864 ms. The individual changes were −6.3% and −1.1%. First actions changed by −14.6% and +5.6%. The measured average improvement in first actions therefore depends on run order. Worker allocation and peak tracked state barely changed.

Q3, Q4, Q6, Q9, Q13, Q17 and Q21 were faster in both pairs. All Q21 pairs stayed in memory, so its large improvement cannot be credited to the new spill path. Q8, Q12 and Q16 were slower in both pairs. Q12 added 537 ms in the first pair. Q16 added 244 ms in the reverse pair. The other 12 queries changed direction. We retained all measurements.

### Checking the Q12 slowdown

The first C run recorded 129.0, 796.6 and 757.2 ms for warm Q12. The first A run recorded 200.7, 234.9 and 220.0 ms. We kept all samples and repeated Q12 first in a shorter series, along with four other queries that slowed in that comparison. We ran A, C, C, A with seven warm actions each.

| Query | A warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q12 | 146.0 / 149.6 | 204.0 / 160.3 | +34.3 | +23.2% | 394.8 → 354.9 | 29.8 → 23.8 |
| Q8 | 277.0 / 277.8 | 308.5 / 244.8 | -0.7 | -0.2% | 467.9 → 475.4 | 44.1 → 37.1 |
| Q16 | 315.9 / 244.3 | 290.8 / 315.5 | +23.1 | +8.2% | 355.7 → 495.3 | 20.1 → 23.2 |
| Q18 | 251.4 / 429.5 | 409.0 / 350.4 | +39.2 | +11.5% | 662.1 → 557.6 | 48.9 → 48.9 |
| Q20 | 363.7 / 303.1 | 516.6 / 263.3 | +56.6 | +17.0% | 489.8 → 857.1 | 32.6 → 41.3 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q12 | 262.0 → 277.3 | 5.0 → 5.0 | 23.9 → 25.3 | 11.0 → 11.0 | 3.1 → 3.1 | 0.0 → 0.0 | 0.0 → 0.0 | 485.5 → 477.8 |
| Q8 | 325.1 → 467.6 | 17.5 → 17.4 | 42.9 → 53.2 | 20.0 → 19.5 | 26.0 → 26.0 | 0.0 → 0.0 | 0.0 → 0.0 | 516.9 → 517.9 |
| Q16 | 404.7 → 481.3 | 21.8 → 21.9 | 29.5 → 33.1 | 2.0 → 2.0 | 9.9 → 9.9 | 0.0 → 0.0 | 0.0 → 0.0 | 459.5 → 462.1 |
| Q18 | 469.6 → 467.9 | 39.5 → 39.5 | 15.2 → 14.6 | 7.5 → 7.0 | 37.1 → 37.1 | 0.0 → 0.0 | 0.0 → 0.0 | 566.8 → 569.3 |
| Q20 | 406.8 → 317.5 | 69.1 → 69.1 | 10.8 → 9.9 | 8.5 → 8.5 | 31.3 → 31.3 | 0.0 → 0.0 | 0.0 → 0.0 | 558.7 → 556.7 |

| Q12 comparison | A scan self ms | C scan self ms | A worker CPU ms | C worker CPU ms |
| --- | --- | --- | --- | --- |
| C then A | 88.4 | 229.3 | 262.2 | 506.2 |
| A then C | 86.0 | 117.4 | 270.9 | 270.1 |
| A, C, C, A | 110.1 | 99.4 | 262.0 | 277.3 |

Q12 slowed in all four comparisons with C. In the longer series the increases were 57.9 ms and 10.8 ms, averaging 23.2% relative to A. The first C session included a 554.1 ms action. The second peaked at 199.7 ms. Q8, Q16, Q18 and Q20 changed direction between the two longer pairs.

Q12 used no join chain filter and did no pair replay. The first profile showed a large increase in scan time. In the longer series the mean scan time fell while end-to-end latency rose. The busiest hardware sibling was active for 40%, 43%, 16% and 24% of the four runs. Neither these separate profiles nor the reference timings explain the slowdown. Repeat unchanged wheels on dedicated cores and isolate the string predicate change before expanding that path.

## Build identities and checks

The five self-contained Linux x64 Release wheels used the pinned .NET SDK 11.0.100 with CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its packaged TPC-H extension 2.0.0. A and P are the same installations as B and A respectively in the [previous comparison](replay-and-reduction.md#protocol-and-checks). D was built in a temporary export of `c438c46` by replacing the entire `int slot = …` assignment in [IntegerDistinctCountReducer.Complete](../../src/QEngine/Operators/Distinct/DistinctCount.Integer.cs) with `int slot = -1;`. This preserves the full staging charge and forces fresh arrays. No runtime switch was added.

| Wheel 0.90.0 | Runtime source | SHA-256 |
| --- | --- | --- |
| P | `00318f3`, unchanged at `e476789` | `32e0535111c792ddf38db46951d4d189249e914d9d2d47830299a5c77a5ac38a` |
| A | `72ca50f`, unchanged at `c438c46` | `479419c11a922a9b1513889014f4043e8eb62c0655e648487e65307397d7486a` |
| D | `c438c46` with the diagnostic edit above | `1b6f05aab39dc39f9cbe438c496f1213ff63e19f65f31a14ca7c20bf229c6688` |
| B | `099e3f6`, including `71e5696` and `6c4c902` | `8e86451aab487d412dd45a9b35da9cc653a2e32030499271bfa66fd5d19b8217` |
| C | `2562465` | `9295cb63c1a7b8b78ecac77fbc6d2d7051a65ab47e27a3bac1fd4e1372906516` |

These [TPC-H-derived workloads](tpch.md) ran on a shared AMD Ryzen Threadripper 3970X. Each invocation pinned the process to four physical cores, with four execution lanes, four Parquet readers and four DuckDB threads. All execution was local. No distributed cluster or dedicated hardware was involved. We did not flush filesystem caches. These timings carry no audited TPC-H score.

Each invocation regenerated the tables with one generation thread and 32,768-row Snappy Parquet groups. The lineitem digests match the [scaling study](scale-2026-12-22.md#protocol-and-checks). Unless specified, QEngine allowed 256 MiB of tracked operator memory, one million state rows and 1 GiB of spill. DuckDB had a 512 MB memory limit with a different accounting scope. We used [loopback isolation](../../scripts/iceberg/offline.sh) with generated local data and no production tables or live catalogs.

Across 58 reports we verified 340 query results against DuckDB and compared 25 distinct combinations of scale and query. Each engine ran 2,048 timed actions. The separate profiles are excluded from that count. We checked input digests, SQL, columns, rows and execution settings. Every QEngine profile ended with zero tracked state and zero live spill. All stayed within their configured byte limits.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 100 ms. The lowest observed effective available RAM was 83.0 GiB and the least free disk space was 480.4 GiB. The respective floors were 18 GiB and 20 GiB.

The final source passed 2,599 .NET tests. The installed wheel passed 839 selected Python tests for joins, aggregates, SQL, execution and Parquet, including the [partitioned join comparison with local PySpark 4.3.0](../../tests/joins/test_partitioned_join.py). Ruff lint, format checks and both mypy profiles passed.

## Reproduction

Use the [locked setup and supervised `run` helper](baseline-2026-12-21.md#reproduction) and the [`trial` function](scale-2026-12-22.md#reproduction). Set `P`, `A`, `D`, `B` and `C` to the absolute Python executable paths of independent installations. Use a fresh `OUT` directory and adjust CPU numbers to your topology. Code `p` selects P, `b` selects A and `t` selects B. The temporary assignment `B="$D"` selects the diagnostic build for `t` during that invocation. Before the catch-all in the `trial` function, add `g) py=$C ;;` for C and `v) flags+=(--no-vectorized-join-probe) ;;` for B with vector probes off. Read the codes left to right.

```bash
B="$D" trial isolated 6,14,23,12 0.25 tbbt 7 21 --max-state-rows 65536
trial regress 4,21,27,6 0.25 pbbp 7 3,11,16,19,1,4,17
B="$D" trial small 9,8,19,27 0.25 bt 5 21 --max-state-rows 32768
B="$D" trial normal 19,14,5,16 0.25 tb 5 21
B="$D" trial limited 13,7,8,9 0.25 bt 5 21 --max-memory-bytes 67108864
trial tail 9,15,13,27 0.25 bttb 7 21 --max-state-rows 65536
trial point 18,12,10,17 0.25 tbbt 7 17,19,9,3,11,16,1,4
trial low 25,6,28,17 0.25 bt 5 21 --max-state-rows 32768
trial byte 30,28,22,19 0.25 tb 5 21 --max-memory-bytes 67108864
trial large 19,15,16,18 1 bttb 5 17,19,21
trial suite 5,4,9,15 0.25 bt 3 all
trial controls 21,23,20,12 0.25 bttb 9 9,11,17,19
trial vectors 31,16,30,17 0.25 tvvt 7 9,11,17
trial lowcheck 18,13,10,31 0.25 tb 5 21 --max-state-rows 32768
trial reverse 1,4,22,2 0.25 tb 3 all
trial proof 3,19,2,25 0.25 btggtb 9 9,11,17,19
trial finish 11,2,6,9 0.25 gb 3 all
trial swap 0,8,4,5 0.25 bg 3 all
trial outlier 6,10,14,8 0.25 bggb 7 12,8,16,18,20
```

Use the [artifact comparator](compare-tpch.md) within each series, allowing only `no_vectorized_join_probe` for the explicit on/off comparison. Check input digests, SQL, types and ordered answers for common queries at each scale. Keep raw reports local.
