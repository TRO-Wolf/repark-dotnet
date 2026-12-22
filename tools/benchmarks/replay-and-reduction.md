# Left join replay, distinct counts and ordered sums

On six million line items, Q13 finished in less than half the time in both comparisons. Its join allocated 293 MiB less on the driving thread. Q21 and Q18 each allocated less in the worker but used more CPU in the profiles. We kept those two changes for the repeatable savings in allocation and, for Q18, spill. Larger sampled process peaks and variable latency limit the claim. No worker, spill or memory defaults changed. These shared-host measurements are exploratory and carry no audited TPC-H score.

## Six million line items

The [preceding study](scale-2026-12-22.md#scale-factor-1) put Q13, Q21 and Q18 at the top of the warm latency list. Our goals were to remove scalar left join replay for fitting Q13 partitions, reduce allocation in both Q21 distinct counts and reduce Q18 spill overhead. We required matching results, bounded memory and a repeated reduction in work or elapsed time. Q1, Q9 and Q17 were controls.

The following tables compare A (baseline) with B (final). Each warm time is the median of three actions in one session. The two numbers separated by a slash came from different sets of four cores. A ran first in one comparison and B first in the other. Changes use the mean of the two medians per build. Times are in milliseconds. Arrows run from A to B unless indicated. Each DuckDB column compares reference timings in those same invocations. B bundles all three changes, so the timings cannot isolate the effect of one change.

| Query | A warm | B warm | Delta ms | B/A | Change | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q13 | 3,466.1 / 3,646.7 | 1,713.7 / 1,574.5 | -1,912.3 | 0.462 | -53.8% | 156.5 → 130.2 |
| Q21 | 2,027.8 / 3,808.9 | 1,514.9 / 2,231.7 | -1,045.0 | 0.642 | -35.8% | 227.7 → 216.4 |
| Q18 | 1,112.0 / 1,805.2 | 1,164.6 / 1,457.4 | -147.6 | 0.899 | -10.1% | 116.5 → 129.8 |
| Q1 | 602.3 / 767.5 | 651.1 / 830.2 | +55.7 | 1.081 | +8.1% | 86.7 → 96.0 |
| Q9 | 2,265.8 / 3,712.8 | 2,277.3 / 3,306.0 | -197.6 | 0.934 | -6.6% | 177.7 → 165.7 |
| Q17 | 1,370.2 / 869.4 | 1,086.2 / 1,477.1 | +161.8 | 1.145 | +14.5% | 80.7 → 78.3 |

| Query | Cold | Warm first pull | Through Arrow | Python conversion | Worker CPU | Worker MiB | GC pause | Gen 2 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q13 | 4,594.3 → 1,634.4 | 3,555.5 → 1,505.4 | 3,556.3 → 1,644.0 | 0.084 → 0.081 | 3,651.2 → 1,641.8 | 532.8 → 239.9 | 1,248.3 → 190.7 | 15.0 → 12.5 |
| Q21 | 3,071.6 → 3,489.2 | 2,917.9 → 1,872.8 | 2,918.3 → 1,873.2 | 0.101 → 0.121 | 2,163.0 → 2,207.7 | 602.1 → 471.9 | 54.0 → 60.4 | 47.5 → 52.5 |
| Q18 | 2,278.6 → 2,109.6 | 1,438.9 → 1,310.3 | 1,458.1 → 1,310.7 | 0.419 → 0.335 | 1,489.3 → 1,578.9 | 79.4 → 61.6 | 82.3 → 80.7 | 59.5 → 58.5 |
| Q1 | 862.7 → 890.8 | 671.6 → 740.0 | 684.7 → 740.5 | 0.145 → 0.142 | 1,402.4 → 1,246.3 | 4.5 → 4.5 | 63.4 → 62.4 | 107.0 → 105.5 |
| Q9 | 3,540.5 → 3,009.9 | 2,988.5 → 2,790.7 | 2,988.8 → 2,791.3 | 0.476 → 0.389 | 2,380.3 → 2,372.0 | 459.2 → 459.2 | 99.4 → 103.3 | 116.5 → 109.0 |
| Q17 | 1,335.3 → 1,572.3 | 1,119.3 → 1,281.2 | 1,119.7 → 1,281.6 | 0.064 → 0.063 | 1,283.6 → 1,354.1 | 74.6 → 74.5 | 37.6 → 34.5 | 46.0 → 43.5 |

| Query | Tracked state MiB | Live spill MiB | Written MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- |
| Q13 | 65.1 → 60.3 | 24.1 → 24.1 | 24.1 → 24.1 | 528.3 → 521.1 |
| Q21 | 51.6 → 51.6 | 19.2 → 19.2 | 21.8 → 21.8 | 516.8 → 542.2 |
| Q18 | 53.7 → 51.2 | 35.3 → 34.4 | 35.3 → 34.4 | 543.5 → 601.1 |
| Q1 | 0.0 → 0.0 | 0.0 → 0.0 | 0.0 → 0.0 | 443.4 → 481.0 |
| Q9 | 24.2 → 24.2 | 72.8 → 72.7 | 100.6 → 100.6 | 515.5 → 568.3 |
| Q17 | 35.4 → 35.4 | 0.0 → 0.0 | 0.0 → 0.0 | 493.5 → 497.2 |

Cold is the first action in a fresh session. First pull and Arrow are cumulative from action start. Python conversion is incremental. Worker CPU, managed allocations and GC come from a separate profile after the timed actions. Gen 2 counts full collections. State, live spill and RSS are maxima. Other profile values are means. Tree RSS includes Python and its worker in the QEngine phase, sampled every 100 ms. It includes memory outside the operator allowance and can miss short peaks. Operator self time excludes descendants. Operator allocation measures only the driving thread. Worker allocation counts managed bytes allocated during enumeration. It does not measure peak memory or idle arrays carried across requests.

Q13 improved by 50.6% and 56.8%, well beyond the 5.2% spread between A medians. Q1 slowed by 8.1% and 8.2% even as its profile used less CPU. Q9 moved by +0.5% and −11.0%. Q17 moved by −20.7% and +69.9%. The busiest sibling of a pinned core was active for 24.7% and 23.3% of the two A runs and 7.9% and 15.2% of the B runs. This indicates potential contention over each invocation, without isolating individual queries. See the [longer controls](#longer-controls) for Q1 and Q17.

## Which work changed

The operator table sums matching operators within each profile. Q18 includes every scan pipeline, including those outside the grouped SUM.

| Query | Operator | Self ms | Driving thread MiB |
| --- | --- | --- | --- |
| Q13 | join | 2,826.5 → 569.5 | 440.0 → 147.1 |
| Q21 | distinctCount | 265.9 → 262.1 | 247.2 → 116.9 |
| Q21 | joinChain | 945.5 → 706.0 | 198.2 → 198.2 |
| Q18 | scanPipeline | 958.4 → 697.3 | 55.3 → 40.7 |

### Q13

The baseline indexed zero build rows at SF 1. B indexed 1,483,918. The [left join](../../src/QEngine/Operators/Joins/LeftJoinReplay.cs) stores a tail per key and a page, row and next position per match. Following the links after the tail visits duplicates in build order without growing a separate list for each key. Only actual partitions of 512 to 262,144 rows can qualify. Eligibility requires a single integer key and a single integer payload. The row limit and one-third replay budget still apply. The partition must first fit ordinary replay and the index and retained pages must fit before probing. A refused page leaves the original runs available.

[Replay tests](../../tests/QEngine.Tests/LeftJoinReplayTests.cs) compare misses, nulls and duplicate order across frame boundaries against ordinary replay. The tests cover a single overfull partition, row and memory refusal, retained output, cancellation and disk quota errors. At 262,144 rows, 256 MiB forces fallback on the test shape while 512 MiB admits it. At 262,145 rows the index declines even with 512 MiB.

### Q21

Both typed distinct stages together process 9,794,511 rows. The [reducer](../../src/QEngine/Operators/Distinct/DistinctCount.Integer.cs) can reuse a single idle staging array at each of four exact capacities per worker process. Idle storage is bounded by 600 KiB plus four array headers. Each active reader still reserves its full buffer before acquiring it. Staging returns before yielding independently owned Arrow buffers. [Tests](../../tests/QEngine.Tests/TypedDistinctCountTests.cs) keep older batches alive across refills and cancellation.

The 130 MiB allocation saving is visible both in the distinct operators and across the worker. The final warm medians fell by 25.3% and 41.4%, within the large baseline spread. Cold time rose by 418 ms. The [earlier experiment](#earlier-experiment) used the same distinct code and saw higher warm times in both orders. The next experiment should test whether an earlier membership check saves work on 3,793,296 sparse probes with 3,636,557 misses. Include a high hit rate as a control.

### Q18

Both builds route 5,984,822 overflow rows into the ordered reducer, producing 1,495,904 exact partials. The [combiner](../../src/QEngine/Operators/Aggregates/PartialAggregate.cs) normally packs up to 256 groups into one Arrow page. A single decimal SUM can now pack up to 2,048 within the original byte, batch and state allowances. Each individual partial still covers at most 65,536 rows. The engine checks every key for late disorder. [Tests](../../tests/QEngine.Tests/PartialAggregationTests.cs) compare small and larger pages on Int32 and Int64 keys, nonzero array offsets, nulls, exact totals, a late ordering change and disk refusal.

In both comparisons Q18 wrote 36,042,248 bytes with B and 37,023,944 with A. Peak tracked state fell 2.5 MiB. Mean worker CPU rose by 6.0% and the largest sampled process tree grew by 57.6 MiB. The first pair took 4.7% longer warm and the reverse pair took 19.3% less. The change saves allocations and spill without establishing a latency improvement.

### Earlier experiment

The prototype T combined the Q13 and Q21 changes with a separate one-pass Decimal128 reducer for Q18, keeping the original 256-group pages. It used the same first baseline as B and had its own reverse comparison. The busiest sibling averaged 37.8% activity in the second T invocation. The A and T controls make this noise visible. The specialized reducer did not consistently improve Q18 and added about 130 lines. We dropped that reducer and changed page sizing in the existing accumulator.

| Query | A warm | T warm | Change | A → T worker MiB | A → T CPU | A → T written MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q13 | 3,466.1 / 4,487.0 | 1,581.9 / 1,552.6 | -60.6% | 532.7 → 239.9 | 3,695.6 → 1,292.4 | 24.1 → 24.1 |
| Q21 | 2,027.8 / 2,144.2 | 2,342.2 / 2,870.2 | +24.9% | 602.1 → 471.8 | 2,156.2 → 2,152.0 | 21.8 → 21.8 |
| Q18 | 1,112.0 / 1,479.2 | 1,156.4 / 1,194.9 | -9.3% | 79.4 → 79.7 | 1,488.6 → 1,546.3 | 35.3 → 35.3 |
| Q1 | 602.3 / 680.5 | 752.7 / 943.8 | +32.2% | 4.5 → 4.5 | 1,381.0 → 1,450.4 | 0.0 → 0.0 |
| Q9 | 2,265.8 / 3,566.8 | 2,015.8 / 5,411.2 | +27.3% | 459.0 → 459.1 | 2,441.4 → 3,274.1 | 100.6 → 100.6 |
| Q17 | 1,370.2 / 1,139.3 | 1,648.5 / 1,334.0 | +18.9% | 74.4 → 74.5 | 1,416.6 → 1,486.6 | 0.0 → 0.0 |

## Limits and controls

At SF 0.25 (1,499,579 line items) we tested the final build against A on four cores. We changed either the state-row limit or the operator byte budget. Each row reports one pair with three warm actions per query. We repeated the two settings where all three targets slowed down, swapping the build order. Before building B we also compared T with A at each state limit. The table below uses B throughout.

| Cap | Run order | Query | Warm | Change | Worker CPU | Indexed rows each | Worker MiB | State MiB | Live spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 32,768 rows | AB | Q13 | 883.4 → 1,016.6 | +15.1% | 899.0 → 737.8 | 0 | 117.3 → 117.4 | 9.1 → 9.1 | 7.6 → 7.6 |
| 32,768 rows | AB | Q21 | 1,166.3 → 1,077.3 | -7.6% | 1,293.8 → 1,215.2 | 0 | 161.3 → 132.3 | 4.7 → 4.7 | 6.6 → 6.6 |
| 32,768 rows | AB | Q18 | 486.2 → 537.6 | +10.6% | 782.3 → 501.0 | 0 | 36.4 → 31.9 | 8.8 → 8.8 | 9.9 → 9.7 |
| 65,536 rows | BA | Q13 | 476.4 → 560.1 | +17.6% | 589.6 → 622.6 | 370,919 | 79.4 → 64.5 | 15.0 → 15.0 | 6.0 → 6.0 |
| 65,536 rows | BA | Q21 | 566.0 → 1,295.1 | +128.8% | 850.0 → 1,057.7 | 0 | 177.7 → 148.7 | 8.5 → 8.5 | 6.6 → 6.6 |
| 65,536 rows | BA | Q18 | 447.7 → 847.6 | +89.3% | 477.9 → 477.9 | 0 | 24.2 → 19.8 | 9.3 → 9.8 | 8.8 → 8.5 |
| 65,536 rows | AB | Q13 | 432.6 → 382.7 | -11.5% | 702.2 → 315.1 | 370,919 | 79.4 → 64.5 | 15.0 → 15.0 | 6.0 → 6.0 |
| 65,536 rows | AB | Q21 | 560.2 → 683.9 | +22.1% | 880.9 → 1,174.1 | 0 | 177.7 → 148.7 | 8.5 → 8.5 | 6.6 → 6.6 |
| 65,536 rows | AB | Q18 | 392.1 → 321.5 | -18.0% | 537.0 → 728.8 | 0 | 24.2 → 19.9 | 9.3 → 9.8 | 8.8 → 8.5 |
| 64 MiB | AB | Q13 | 359.9 → 496.3 | +37.9% | 516.3 → 560.5 | 370,919 | 78.2 → 63.3 | 15.8 → 15.8 | 6.0 → 6.0 |
| 64 MiB | AB | Q21 | 379.8 → 392.5 | +3.3% | 531.6 → 619.7 | 0 | 204.0 → 172.4 | 38.0 → 38.0 | 2.3 → 2.3 |
| 64 MiB | AB | Q18 | 293.2 → 386.2 | +31.7% | 417.0 → 726.9 | 0 | 23.0 → 19.7 | 17.5 → 17.0 | 0.0 → 0.0 |
| 64 MiB | BA | Q13 | 447.8 → 357.7 | -20.1% | 603.0 → 526.6 | 370,919 | 78.2 → 63.3 | 15.8 → 15.8 | 6.0 → 6.0 |
| 64 MiB | BA | Q21 | 332.5 → 309.3 | -7.0% | 617.5 → 523.2 | 0 | 204.1 → 172.4 | 38.0 → 38.0 | 2.3 → 2.3 |
| 64 MiB | BA | Q18 | 435.7 → 286.9 | -34.2% | 917.2 → 353.8 | 0 | 23.0 → 19.7 | 17.5 → 17.0 | 0.0 → 0.0 |

At 32,768 rows Q13 fell back to ordinary replay on both wheels. At 65,536 rows and at 64 MiB both builds indexed all 370,919 rows. B saved about 15 MiB of worker allocation each time the index ran. The first 65,536-row pair had the largest losses. All three warm Q21 actions took over a second on B, compared with 534–567 ms on A. Q21 profile CPU rose about 24%. Q18 profile CPU was unchanged to one decimal place despite an 89.3% increase in elapsed time. The first 64 MiB pair also showed an increase in Q18 CPU.

At 65,536 rows the reverse run put Q13 and Q18 ahead, while Q21 remained 22.1% slower. Q21 saved 29 MiB of allocation in each pair but used more worker CPU in both. Distinct self time rose from 282 to 375 ms and from 178 to 283 ms. Join chain self time also rose, from 206 to 455 ms and from 239 to 484 ms. The busiest sibling in the reverse B run averaged 32% activity. At 64 MiB all three queries changed direction in the reverse pair.

Before expanding buffer reuse, isolate Q21 at 65,536 rows with an unchanged wheel and with staging reuse alone toggled in a test build. Separate spill merge, distinct reduction and join work. Compare against the 32,768-row and byte-limited cases. The measured loss at 65,536 rows remains open.

### Longer controls

Q1 and Q17 each ran in a fresh session with nine warm actions at SF 1 on the same four cores in A, B, B, A order. Neither query used the changed distinct or replay paths, and both had zero partial input rows. We checked the timed medians and all 18 warm observations per build.

| Query | A warm | B warm | Delta ms | B/A | Change | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 713.5 / 583.7 | 694.8 / 632.0 | +14.8 | 1.023 | +2.3% | 80.3 → 85.9 |
| Q17 | 1,237.0 / 796.7 | 1,204.2 / 788.7 | -20.4 | 0.980 | -2.0% | 83.8 → 91.9 |

| Query | A warm range | B warm range | CPU | Worker MiB | GC pause | Gen 2 |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 552.7–1,292.5 | 599.8–1,381.4 | 1,307.2 → 1,377.4 | 4.5 → 4.4 | 68.7 → 86.7 | 107.0 → 105.0 |
| Q17 | 618.4–2,198.1 | 662.9–3,119.5 | 1,372.6 → 1,483.5 | 74.4 → 74.5 | 34.4 → 40.1 | 39.5 → 44.5 |

Q1 moved by −2.6% and +8.3% in the two pairs. Q17 moved by −2.7% and −1.0%. Between the two baseline runs, Q1 shifted by 130 ms and Q17 by 440 ms. Both shifts exceeded the mean differences between builds. The busiest sibling of a pinned core averaged 32.1%, 36.3%, 15.5% and 9.4% activity in run order. Repeat on dedicated cores to distinguish query costs from host variation.

### Single worker

At SF 0.1 (600,572 line items) both engines ran on the same single core with one reader and one worker. We ran A, B, B, A with five warm actions per query in each invocation. Each column lists the two session medians in time order.

| Query | A warm | B warm | Delta ms | B/A | Change | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q13 | 78.7 / 92.4 | 88.5 / 101.3 | +9.3 | 1.109 | +10.9% | 29.5 → 30.9 |
| Q21 | 121.1 / 140.2 | 166.3 / 127.8 | +16.4 | 1.126 | +12.6% | 44.5 → 46.1 |
| Q18 | 155.0 / 131.5 | 98.5 / 108.7 | -39.7 | 0.723 | -27.7% | 32.2 → 31.1 |
| Q1 | 105.3 / 85.5 | 111.4 / 138.7 | +29.7 | 1.311 | +31.1% | 29.1 → 29.4 |
| Q9 | 150.1 / 144.1 | 135.9 / 144.6 | -6.9 | 0.953 | -4.7% | 44.0 → 46.5 |
| Q17 | 103.7 / 73.3 | 408.4 / 128.5 | +180.0 | 3.035 | +203.5% | 29.6 → 29.2 |

All six queries ran without spilling at this scale. The Q13 index did not run. Q21 allocation fell from 83.2 to 70.1 MiB and Q18 from 22.7 to 21.5 MiB. Q17 had the largest slowdown. In the first B session, its five warm times ranged from 65 to 1,123 ms. Both B profiles used about 69 ms of CPU and 21.6 MiB of worker allocation. Q1 and Q18 each had a warm action above two seconds. These outliers remain in the results.

We repeated Q1 and Q17 with 11 warm actions each on one core in B, A, A, B order.

| Query | A warm | B warm | Delta ms | B/A | Change | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 91.1 / 84.9 | 80.9 / 87.1 | -4.0 | 0.955 | -4.5% | 30.6 → 27.9 |
| Q17 | 72.3 / 80.2 | 71.7 / 75.4 | -2.7 | 0.964 | -3.6% | 27.9 → 29.7 |

The initial slowdowns did not recur in the longer single-core comparison. All four Q17 medians were between 71 and 81 ms. Q1 still had an individual 637 ms action in the last B invocation. Use the repeated controls alongside the original outliers before drawing conclusions from this host.

## All 22 queries

At SF 0.25 we ran B then A and repeated in the opposite order on another set of four cores. Each query had one first action and three warm actions. The columns list each run in pair order. Changes compare the mean totals across pairs or, for peak metrics, the maximum across both pairs. The timing totals exclude fixture generation and profiling.

| Metric | A | B | Change |
| --- | --- | --- | --- |
| First actions, ms | 11,229.8 / 8,095.5 | 9,979.5 / 8,057.1 | -6.7% |
| Warm medians, ms | 5,468.8 / 4,869.2 | 5,843.3 / 4,629.5 | +1.3% |
| DuckDB warm medians, ms | 752.1 / 698.5 | 695.5 / 693.1 | -4.3% |
| Worker CPU, ms | 7,206.0 / 6,986.1 | 7,828.2 / 7,038.1 | +4.8% |
| GC pauses, ms | 468.9 / 480.0 | 472.0 / 464.6 | -1.3% |
| Worker allocation, MiB | 781.2 / 781.1 | 746.2 / 746.2 | -4.5% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tracked state, MiB | 83.5 / 83.5 | 83.5 / 83.5 | +0.0% |
| Peak live spill, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tree RSS, MiB | 579.0 / 630.0 | 544.8 / 593.9 | -5.7% |

| Query | A warm | B warm | Delta ms | B/A | Change | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 153.9 / 141.7 | 268.6 / 136.2 | +54.6 | 1.370 | +37.0% | 30.1 → 37.1 |
| Q2 | 169.2 / 153.2 | 211.5 / 150.2 | +19.7 | 1.122 | +12.2% | 17.6 → 20.4 |
| Q3 | 203.3 / 129.8 | 347.9 / 143.1 | +78.9 | 1.474 | +47.4% | 33.7 → 37.6 |
| Q4 | 104.2 / 102.0 | 361.8 / 95.9 | +125.8 | 2.220 | +122.0% | 22.2 → 24.9 |
| Q5 | 334.1 / 234.9 | 310.9 / 275.2 | +8.5 | 1.030 | +3.0% | 33.4 → 34.2 |
| Q6 | 104.4 / 82.9 | 88.2 / 73.7 | -12.7 | 0.864 | -13.6% | 18.7 → 19.0 |
| Q7 | 159.4 / 205.8 | 175.7 / 129.7 | -29.9 | 0.836 | -16.4% | 35.1 → 34.4 |
| Q8 | 220.9 / 236.0 | 299.7 / 202.6 | +22.6 | 1.099 | +9.9% | 42.4 → 36.9 |
| Q9 | 510.9 / 554.1 | 459.5 / 459.6 | -73.0 | 0.863 | -13.7% | 60.9 → 52.0 |
| Q10 | 734.7 / 561.8 | 700.2 / 562.3 | -17.0 | 0.974 | -2.6% | 52.6 → 46.5 |
| Q11 | 58.5 / 54.3 | 82.4 / 55.3 | +12.4 | 1.221 | +22.1% | 20.9 → 20.8 |
| Q12 | 188.9 / 145.8 | 193.1 / 133.8 | -3.9 | 0.977 | -2.3% | 35.5 → 23.2 |
| Q13 | 308.7 / 285.4 | 279.3 / 315.9 | +0.6 | 1.002 | +0.2% | 37.0 → 36.6 |
| Q14 | 148.7 / 126.5 | 122.8 / 119.7 | -16.4 | 0.881 | -11.9% | 25.9 → 24.1 |
| Q15 | 116.3 / 85.2 | 101.7 / 80.5 | -9.6 | 0.904 | -9.6% | 19.9 → 24.8 |
| Q16 | 263.0 / 212.2 | 281.7 / 267.7 | +37.0 | 1.156 | +15.6% | 20.7 → 19.9 |
| Q17 | 247.9 / 257.4 | 191.1 / 222.3 | -45.9 | 0.818 | -18.2% | 30.8 → 34.3 |
| Q18 | 399.8 / 315.4 | 367.8 / 379.0 | +15.8 | 1.044 | +4.4% | 39.9 → 34.6 |
| Q19 | 188.1 / 129.3 | 222.0 / 170.8 | +37.7 | 1.238 | +23.8% | 32.0 → 30.7 |
| Q20 | 250.9 / 287.4 | 258.9 / 216.3 | -31.6 | 0.883 | -11.7% | 35.2 → 26.8 |
| Q21 | 464.8 / 471.1 | 420.4 / 351.5 | -82.0 | 0.825 | -17.5% | 59.7 → 55.2 |
| Q22 | 138.1 / 97.0 | 98.3 / 88.2 | -24.3 | 0.793 | -20.7% | 21.2 → 20.2 |

The warm total rose by 6.8% in the first pair and fell by 4.9% in the reverse pair. First actions improved by 11.1% and 0.5%. Eleven queries had higher mean warm times. Q4 had the largest increase, with a median of 361.8 ms in the first B session and 95.9 ms in the second. The three observations behind the high median were 361.8, 473.6 and 92.5 ms.

Q3, Q11, Q16 and Q19 were slower in both orders. None of their profiles recorded indexed join build rows, typed distinct inputs or partial aggregation inputs. Q3 and Q19 also had higher worker CPU in both comparisons. Prioritize the Q3 join chain and Q19 scan on dedicated cores. Repeat the comparison and include two runs of the same wheel before attributing the losses to an operator.

With the standard limits at SF 0.25, Q13 never spilled and the new left join index stayed idle. Q21 and Q18 accounted for nearly all the 35 MiB allocation saving per suite. Q21 was faster in both orders. Q18 had mixed elapsed times and used more CPU in both profiles. These runs do not establish a suite-wide speedup.

## Protocol and checks

These [TPC-H-derived queries](tpch.md) use fixed parameters. All comparisons ran on a shared AMD Ryzen Threadripper 3970X host. Each four-core run pinned one session at a time to four physical cores with execution and Parquet parallelism set to four, and DuckDB limited to four threads. The serial comparison used one of each. These limits describe local execution inside a single QEngine worker process. We did not measure distributed execution.

We installed self-contained Linux x64 Release wheels with independent Python environments. The versions were .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and the packaged TPC-H extension 2.0.0. Each invocation regenerated all tables locally with one generator thread and 32,768-row Snappy Parquet groups. The SF 0.1 lineitem digest was `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. The SF 0.25 and SF 1 lineitem hashes match the [earlier study](scale-2026-12-22.md#protocol-and-checks). Each query used a fresh session and consumed results in Python. File caches were left warm between invocations. DuckDB had a 512 MB memory limit. QEngine allowed 256 MiB of tracked state, one million state rows and 1 GiB of spill unless indicated. The two engines account for different memory scopes.

| Wheel 0.90.0 | Runtime source | SHA-256 |
| --- | --- | --- |
| A | `00318f3`, unchanged at `e476789` | `32e0535111c792ddf38db46951d4d189249e914d9d2d47830299a5c77a5ac38a` |
| B | `72ca50f`, including `c2a48fc` and `ab2ca77` | `479419c11a922a9b1513889014f4043e8eb62c0655e648487e65307397d7486a` |
| T | `ab2ca77` plus discarded local reducer | `6f5c626b04c071c10db926642743c661cd6cf716cedea3aa389d1a7318aa93aa` |

All data tests used [loopback isolation](../../scripts/iceberg/offline.sh) and disposable files. No production tables or live catalogs were used. The [resource supervisor](../../scripts/ci/watch_resources.py) checked every 100 ms against floors of 18 GiB of available RAM and 20 GiB of disk space. The lowest effective readings were 71.6 GiB of RAM and 494.6 GiB of free disk.

The retained comparison used 15 reports per wheel. Each wheel ran 91 queries including repeats across conditions, with 444 timed actions and separate profiles. Including the earlier prototype experiment and its additional baselines, 37 reports covered 212 query comparisons across 34 combinations of query and scale. Each engine completed 1,008 timed actions. The checks matched input digests, SQL, typed results and execution controls within pairs, and checked common results and inputs across runs. All profiles stayed within their quotas and ended with zero tracked state and live spill.

The final build passed 2,587 native Release tests and 839 selected installed-wheel Python tests covering aggregates, joins, execution and Parquet. The partitioned join test compared inner and left joins against local PySpark 4.3.0. Ruff lint and format checks and both mypy checks passed.

## Reproduction

Use the [locked setup and supervised `run` helper](baseline-2026-12-21.md#reproduction) and the [`trial` function](scale-2026-12-22.md#reproduction). Set `A` and `B` to absolute interpreter paths containing the respective installed wheels, set `OUT` to a fresh directory and substitute suitable physical cores. Codes `b` and `t` select A and B on four cores. Codes `a` and `u` select the same builds on one core. Each call runs its codes from left to right. The first SF 1 A measurement preceded the prototype trials and final build. The second comparison ran B and A consecutively. The discarded local prototype cannot be rebuilt from the commit alone. The commands below cover the retained changes.

```bash
trial initial 11,13,29,24 1 b 3 13,21,18,1,9,17
trial repeat 11,13,29,24 1 t 3 13,21,18,1,9,17
trial final 4,22,21,19 1 tb 3 13,21,18,1,9,17
trial serial 22 0.1 auua 5 13,21,18,1,9,17
trial full 1,30,13,23 0.25 tb 3 all
trial caps 23,25,21,30 0.25 bt 3 13,21,18 --max-memory-bytes 67108864
trial longer 22,21,30,17 1 bttb 9 1,17
trial single 25 0.1 uaau 11 1,17
trial rowlow 1,17,28,13 0.25 bt 3 13,21,18 --max-state-rows 32768
trial rowhigh 15,2,27,10 0.25 tb 3 13,21,18 --max-state-rows 65536
trial reverse 27,30,9,17 0.25 bt 3 all
trial highcheck 11,21,15,1 0.25 bt 3 13,21,18 --max-state-rows 65536
trial capcheck 9,30,8,10 0.25 tb 3 13,21,18 --max-memory-bytes 67108864
```

Use [artifact comparison](compare-tpch.md) on each pair with no control differences allowed. Check common inputs and normalized answers by scale across all reports. Keep raw machine diagnostics local.
