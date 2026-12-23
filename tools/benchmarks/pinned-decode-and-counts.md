# Pinned Parquet reads and filtering completed counts

**Keep the two C# changes for the work they avoid.** At SF 1 Q17 delivered the same rows in 36.8% fewer physical batches. Q21 allocated about 57 MiB less managed memory per profiled execution. Both findings repeated on the final wheel. At SF 0.25 the 22-query warm total fell 17.4% while profiled CPU rose 2.1% and the peak process tree grew 19.1 MiB. Timing variation on this host rules out a release speed claim. Keep reader counts, logical batch size, cache settings and spill limits unchanged.

The [previous study](composite-admission-and-decoder.md) found more Q10 memory use outside tracked state and repeated physical pulls on Q17. The [Q21 study](bitmap-and-readers.md#dense-unique-builds) found that almost half the counts were immediately discarded. We tested three questions on generated TPC-H data. These are exploratory measurements on shared hardware.

- **Q17.** Can larger physical batches reduce native pulls without changing decoded rows, logical batch size or admission of reusable pages? Check serial and adaptive-cache controls.
- **Q21.** Can a key-only filter avoid building rejected groups while retaining exact counts, nulls and spill behavior? Compare allocations and rejected groups at two scales and under a lower state limit.
- **Q10.** Does the earlier 44.51 MiB increase in sampled process-tree peak at SF 1 repeat with one and four Parquet readers?

See the separate [Iceberg projection study](iceberg-remote-cache.md#projection-results-under-pressure) for measured cold-read amplification and requests under cache pressure.

## How to read the measurements

Each query runs in a fresh session. Warm columns show each session median in execution order. We compare the arithmetic means of those medians. A paired change compares the corresponding baseline and candidate sessions. Where available, the control is the larger absolute change in the two baseline versus identical-wheel pairs. A timing flag requires both candidate changes to exceed that control in the same direction. A dash means no independent control for that configuration. Use these flags for investigation only.

Arrows run from baseline to candidate. First action includes startup. First pull and Arrow completion are cumulative warm phase medians. Python conversion is separate. DuckDB warm time is the reference run alongside each wheel. Separate profile executions supply process CPU, managed allocation across threads, GC pauses, generation 2 collections, compilation time and spill bytes written. Resource columns show means except for peak tracked state, live spill, worker lifetime peak working set and sampled process-tree RSS, which show maxima. The tree includes Python and the worker. Neither RSS measure is a bound on memory requirements. Profiles cannot explain a particular timed action.

## Focused comparisons

B is the pushed engine. T adds both C# changes. The smaller study used seven warm actions and two separate profiles per session. At SF 1 the study used three warm actions and one profile. The pressure control used SF 0.25, 65,536 state rows, five warm actions and two profiles. The serial control used SF 1 with one Parquet reader and four execution lanes. Q9 used four readers and serves as an unaffected spill control.

| Case | Baseline warm ms | Candidate warm ms | Δ ms | Mean Δ | Paired changes | Control | Flag | First action ms | DuckDB warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 SF 0.25 | 459.2 / 442.5 | 352.6 / 381.2 | -84.0 | -18.6% | -23.2% / -13.8% | 20.1% | mixed | 643.1 → 489.1 | 51.2 → 61.0 |
| Q17 SF 0.25 | 224.9 / 270.5 | 188.8 / 222.7 | -42.0 | -17.0% | -16.1% / -17.7% | 27.3% | mixed | 923.2 → 399.8 | 35.0 → 28.6 |
| Q21 SF 1 | 1,634.7 / 1,719.7 | 1,615.4 / 3,025.7 | +643.4 | +38.4% | -1.2% / +75.9% | — | — | 3,050.0 → 3,869.6 | 178.1 → 267.4 |
| Q17 SF 1 | 1,293.6 / 1,237.7 | 1,237.2 / 1,688.8 | +197.4 | +15.6% | -4.4% / +36.4% | — | — | 1,567.0 → 1,751.2 | 105.8 → 113.6 |
| Q9 SF 1 | 2,586.9 / 1,628.0 | 1,773.2 / 2,179.9 | -130.9 | -6.2% | -31.5% / +33.9% | — | — | 2,956.1 → 5,122.6 | 175.5 → 188.4 |
| Q21 limited | 749.5 / 686.5 | 854.5 / 994.6 | +206.5 | +28.8% | +14.0% / +44.9% | — | — | 888.4 → 931.9 | 68.3 → 67.2 |
| Q17 serial | 1,222.2 / 1,334.0 | 1,359.7 / 956.4 | -120.1 | -9.4% | +11.3% / -28.3% | — | — | 1,646.8 → 1,960.4 | 111.5 → 116.0 |

| Case | CPU ms | Alloc MiB | GC ms | Gen 2 | JIT ms | State MiB | Spill peak MiB | Written MiB | Worker MiB | Tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 SF 0.25 | 693.2 → 580.2 | 155.32 → 140.99 | 44.0 → 35.8 | 4.8 → 4.5 | 135.1 → 90.1 | 49.90 → 49.90 | 0.00 → 0.00 | 0.00 → 0.00 | 308.7 → 338.2 | 565.8 → 597.3 |
| Q17 SF 0.25 | 261.0 → 300.9 | 39.27 → 39.27 | 7.4 → 8.1 | 6.8 → 6.8 | 4.8 → 21.7 | 29.89 → 29.89 | 0.00 → 0.00 | 0.00 → 0.00 | 291.8 → 283.1 | 548.0 → 538.6 |
| Q21 SF 1 | 2,085.3 → 1,976.8 | 435.98 → 379.32 | 71.0 → 60.9 | 62.0 → 61.0 | 226.0 → 186.6 | 36.68 → 36.68 | 19.21 → 19.21 | 21.85 → 21.84 | 306.2 → 290.8 | 519.3 → 500.3 |
| Q17 SF 1 | 1,445.2 → 1,350.6 | 73.79 → 73.77 | 49.2 → 48.2 | 43.5 → 37.0 | 229.3 → 198.6 | 35.42 → 35.42 | 0.00 → 0.00 | 0.00 → 0.00 | 327.1 → 303.9 | 530.5 → 518.5 |
| Q9 SF 1 | 2,425.0 → 2,644.9 | 374.74 → 374.42 | 129.7 → 129.4 | 115.5 → 111.0 | 320.1 → 285.0 | 24.23 → 24.21 | 72.81 → 72.80 | 100.63 → 100.63 | 369.4 → 350.1 | 578.6 → 570.2 |
| Q21 limited | 1,389.0 → 1,215.3 | 125.58 → 111.68 | 40.2 → 33.1 | 24.2 → 23.8 | 347.7 → 341.5 | 8.53 → 8.53 | 6.60 → 6.62 | 23.37 → 23.35 | 249.4 → 241.9 | 506.3 → 498.9 |
| Q17 serial | 1,486.5 → 1,432.1 | 72.65 → 72.66 | 48.9 → 50.2 | 33.0 → 35.5 | 330.0 → 285.5 | 35.42 → 35.42 | 0.00 → 0.00 | 0.00 → 0.00 | 213.0 → 199.0 | 425.4 → 405.4 |

| Case | First pull ms | Arrow ms | Python ms |
| --- | --- | --- | --- |
| Q21 SF 0.25 | 393.3 → 366.4 | 450.7 → 366.7 | 0.125 → 0.119 |
| Q17 SF 0.25 | 239.2 → 205.3 | 247.7 → 205.7 | 0.080 → 0.064 |
| Q21 SF 1 | 1,676.5 → 2,318.5 | 1,677.1 → 2,319.1 | 0.102 → 0.125 |
| Q17 SF 1 | 1,264.9 → 1,130.8 | 1,265.6 → 1,462.9 | 0.061 → 0.063 |
| Q9 SF 1 | 2,106.7 → 1,975.7 | 2,107.0 → 1,976.1 | 0.440 → 0.468 |
| Q21 limited | 716.9 → 924.1 | 717.8 → 924.4 | 0.178 → 0.144 |
| Q17 serial | 1,107.7 → 1,157.6 | 1,278.0 → 1,158.0 | 0.072 → 0.062 |

| Q17 | Pulls | Data batches | Largest batch | Pull ms | Wait ms |
| --- | --- | --- | --- | --- | --- |
| Q17 SF 0.25 | 469 → 469 | 375 → 375 | 8,192 → 8,192 | 90.6 → 96.2 | 57.8 → 51.9 |
| Q17 SF 1 | 1,774 → 1,225 | 1,491 → 942 | 8,192 → 32,768 | 456.8 → 501.9 | 285.7 → 234.0 |
| Q17 serial | 1,688 → 1,688 | 1,491 → 1,491 | 8,192 → 8,192 | 399.8 → 400.0 | 0.0 → 0.0 |

| Q21 | Input rows | Distinct tuples | Groups | Rejected | Emitted |
| --- | --- | --- | --- | --- | --- |
| Q21 SF 0.25 | 2,448,042 | 2,446,366 | 719,005 | 313,343 | 405,662 |
| Q21 SF 1 | 9,794,511 | 9,792,800 | 2,875,365 | 1,251,908 | 1,623,457 |
| Q21 limited | 2,448,042 | 2,446,366 | 719,005 | 313,343 | 405,662 |

### Q17

The [pinned range reader](../../src/QEngine/Storage/Parquet/ParquetKeyRanges.cs) can increase physical pull size for narrow, exhaustive, predicate-free scans under the [headroom check](../../docs/operations.md#measure-parquet-pulls-and-waits). Consumers still see at most 8,192 rows per logical batch. Pinned file identity, selection offsets and Arrow ownership remain intact. Short retained slices keep their parent buffers alive.

At SF 1 both builds read 941 column chunks and decoded 12,202,430 rows. In both orders the four-reader candidate used 549 fewer payload batches (36.8%) and native calls fell 30.9%. The decoder returned up to 32,768 rows at a time. Profiled reader wait fell from 285.7 to 234.0 ms while the sum of pull durations increased from 456.8 to 501.9 ms. Pulls can overlap each other and driver work. Worker allocation was flat, tracked state stayed at 35.42 MiB and the worker peak fell in this comparison. Warm time changed by −4.4% and +36.4% in the two orders.

At SF 0.25 both builds reused 917,504 rows and decoded 3,049,158 rows across 180 chunks, retaining 8,192-row pulls. The one-reader SF 1 control also kept the original physical batches. Its two timing changes ran in opposite directions. Neither control measures a benefit from larger pulls.

### Q21

The [count predicate](../../src/QEngine/Operators/Distinct/DistinctCount.Selection.cs) is applied after each group is complete when the caller needs only keys. This avoids building a count column and filtering a batch of keys downstream. The [eligibility rules](../../docs/adaptive-aggregation.md#filtering-complete-groups) leave the original path available for projected counts and partial or unsupported predicates. The optimizer does not remove any input tuples before counting.

Worker allocation fell 14.33 MiB at SF 0.25 and 56.66 MiB at SF 1. At the smaller scale the peak tree grew 31.5 MiB. At SF 1 the tree peak fell by 19.0 MiB. The two SF 1 warm changes were −1.2% and +75.9%. The reference engine took longer in the first candidate invocation, while the large Q21 increase occurred in the last. Aggregate reference variation cannot explain that outlier.

At 65,536 state rows the candidate saved 13.90 MiB of allocation. The candidate still wrote about 23.4 MiB of spill and both orders slowed down. The Q9 control moved −31.5% and +33.9% at SF 1 while the spill volume held at 100.63 MiB. These observations motivated a second controlled study.

## Q10 memory repeat at SF 1

Here P precedes the [composite admission change](composite-admission-and-decoder.md#q10-at-sf-1). B includes it. Each comparison held the reader count fixed and ran three warm actions and a separate profile in each session.

| Case | Baseline warm ms | Candidate warm ms | Δ ms | Mean Δ | Paired changes | Control | Flag | First action ms | DuckDB warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 readers | 1,508.8 / 1,384.6 | 1,156.3 / 1,523.5 | -106.8 | -7.4% | -23.4% / +10.0% | — | — | 3,200.2 → 3,043.0 | 101.8 → 93.8 |
| 1 reader | 1,551.8 / 1,526.2 | 1,525.5 / 1,471.5 | -40.4 | -2.6% | -1.7% / -3.6% | — | — | 2,912.7 → 2,651.2 | 105.5 → 107.2 |

| Case | CPU ms | Alloc MiB | GC ms | Gen 2 | JIT ms | State MiB | Spill peak MiB | Written MiB | Worker MiB | Tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 readers | 1,751.0 → 1,858.9 | 363.28 → 333.23 | 153.9 → 156.7 | 11.0 → 12.0 | 211.6 → 206.9 | 118.76 → 110.30 | 0.00 → 0.00 | 0.00 → 0.00 | 443.4 → 453.6 | 654.9 → 660.6 |
| 1 reader | 1,740.3 → 1,574.8 | 362.74 → 332.74 | 169.6 → 157.1 | 12.5 → 13.0 | 170.1 → 181.8 | 118.76 → 110.30 | 0.00 → 0.00 | 0.00 → 0.00 | 318.8 → 304.8 | 536.3 → 520.1 |

| Case | First pull ms | Arrow ms | Python ms |
| --- | --- | --- | --- |
| 4 readers | 1,446.3 → 1,339.4 | 1,446.6 → 1,339.7 | 0.159 → 0.179 |
| 1 reader | 1,538.0 → 1,497.7 | 1,538.7 → 1,498.4 | 0.190 → 0.199 |

Both reader settings admitted 10,435 groups instead of 4,096 and reduced overflow from 99,803 to 78,049 rows. The allocation saving stayed near 30 MiB and tracked state fell 8.46 MiB. The four-reader maximum tree RSS rose by 5.7 MiB. The paired peaks moved in opposite directions, from 606.6 to 660.6 MiB and from 654.9 to 631.8 MiB. With one reader the maximum fell 16.2 MiB. The earlier 44.51 MiB increase did not repeat at that magnitude. Measure simultaneous clients before choosing a reader count for a memory-constrained deployment.

## Rechecking the slower cases

U is the final wheel, which also shares key views when the same physical column appears under multiple aliases. C is a second installation of B. We repeated the 65,536-row spill control and the SF 1 queries on the final wheel with separate baseline installations. We kept the same mask, limits and session lengths. The smaller spill control still used two profile actions.

| Case | Baseline warm ms | Candidate warm ms | Δ ms | Mean Δ | Paired changes | Control | Flag | First action ms | DuckDB warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 limited | 1,139.0 / 657.6 | 895.3 / 949.5 | +24.1 | +2.7% | -21.4% / +44.4% | 106.2% | mixed | 2,280.2 → 899.5 | 94.5 → 69.4 |
| Q17 SF 1 | 2,134.5 / 1,352.3 | 1,512.6 / 1,345.2 | -314.5 | -18.0% | -29.1% / -0.5% | 35.7% | mixed | 2,039.8 → 2,006.2 | 98.6 → 156.1 |
| Q21 SF 1 | 2,884.8 / 1,980.2 | 2,675.6 / 1,958.9 | -115.3 | -4.7% | -7.3% / -1.1% | 28.4% | mixed | 3,553.4 → 7,630.9 | 294.0 → 260.2 |

| Case | CPU ms | Alloc MiB | GC ms | Gen 2 | JIT ms | State MiB | Spill peak MiB | Written MiB | Worker MiB | Tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 limited | 894.0 → 1,249.3 | 125.58 → 111.66 | 39.2 → 45.2 | 23.5 → 23.8 | 311.6 → 320.1 | 8.53 → 8.53 | 6.60 → 6.62 | 23.37 → 23.35 | 248.2 → 258.3 | 505.1 → 521.0 |
| Q17 SF 1 | 1,979.5 → 1,865.0 | 73.72 → 73.75 | 59.9 → 68.0 | 40.5 → 37.5 | 286.3 → 298.5 | 35.42 → 35.42 | 0.00 → 0.00 | 0.00 → 0.00 | 315.7 → 314.7 | 530.4 → 528.7 |
| Q21 SF 1 | 2,697.5 → 2,528.0 | 435.96 → 379.31 | 92.0 → 81.4 | 61.5 → 61.5 | 245.2 → 251.3 | 36.68 → 36.68 | 19.21 → 19.21 | 21.85 → 21.84 | 311.0 → 289.8 | 513.5 → 493.8 |

| Case | First pull ms | Arrow ms | Python ms |
| --- | --- | --- | --- |
| Q21 limited | 897.8 → 921.8 | 898.2 → 922.3 | 0.138 → 0.157 |
| Q17 SF 1 | 1,740.3 → 1,414.8 | 1,743.3 → 1,428.8 | 0.102 → 0.083 |
| Q21 SF 1 | 2,431.9 → 2,315.9 | 2,432.3 → 2,316.5 | 0.198 → 0.204 |

| Q17 | Pulls | Data batches | Largest batch | Pull ms | Wait ms |
| --- | --- | --- | --- | --- | --- |
| Q17 SF 1 | 1,774 → 1,225 | 1,491 → 942 | 8,192 → 32,768 | 674.7 → 530.5 | 461.9 → 263.7 |

| Q21 | Input rows | Distinct tuples | Groups | Rejected | Emitted |
| --- | --- | --- | --- | --- | --- |
| Q21 limited | 2,448,042 | 2,446,366 | 719,005 | 313,343 | 405,662 |
| Q21 SF 1 | 9,794,511 | 9,792,800 | 2,875,365 | 1,251,908 | 1,623,457 |

At 65,536 rows Q21 moved −21.4% and +44.4%. The two installations of the unchanged wheel differed by as much as 106.2%. The final wheel saved 13.92 MiB in allocation, but worker CPU rose 39.7% and peak tree RSS grew 15.9 MiB. The CPU direction reversed from the first comparison. Keep the pressure case open.

At SF 1 the final wheel preserved the reduction in Q17 calls and saved 56.65 MiB of Q21 allocation. Both warm comparisons favored U on each query. Neither exceeded the variation of B versus C in both orders. The Q17 worker CPU and reader wait means fell in both studies, while summed pull duration changed direction. The Q21 first actions on U took 2,246.1 and 13,015.7 ms compared with 3,676.2 and 3,430.6 ms on B. The longer candidate action spent 13,014.5 ms reaching the first pull. That includes worker startup. The later profiles cannot isolate its cause. Keep this sample and separate startup, scheduling and execution in the next cold-start investigation.

## Full suite at SF 0.25

The suite used three warm actions and one profile per session.

| Sum | B sessions | C sessions | U sessions | B mean | U mean | U / B | Change |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Warm ms | 6,838.4 / 5,504.4 | 5,473.1 / 6,465.0 | 5,022.8 / 5,176.7 | 6,171.4 | 5,099.8 | 0.826× | -17.4% |
| First action ms | 11,567.9 / 9,550.4 | 10,257.6 / 14,629.3 | 8,881.0 / 8,971.4 | 10,559.1 | 8,926.2 | 0.845× | -15.5% |
| DuckDB warm ms | 848.9 / 781.9 | 941.3 / 799.5 | 815.0 / 868.2 | 815.4 | 841.6 | 1.032× | +3.2% |
| Worker CPU ms | 6,895.4 / 7,703.2 | 8,345.8 / 7,037.5 | 7,210.0 / 7,692.2 | 7,299.3 | 7,451.1 | 1.021× | +2.1% |
| Allocation MiB | 712.8 / 713.2 | 713.0 / 712.9 | 698.9 / 698.5 | 713.0 | 698.7 | 0.980× | -2.0% |
| GC pause ms | 615.7 / 550.9 | 594.5 / 486.7 | 542.7 / 546.9 | 583.3 | 544.8 | 0.934× | -6.6% |
| Spill written MiB | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 | 0.0 | — | — |

| Maximum | B | C | U |
| --- | --- | --- | --- |
| Worker MiB | 306.76 | 301.79 | 324.79 |
| Tree MiB | 571.06 | 568.27 | 590.15 |
| Tracked state MiB | 83.51 | 83.51 | 83.51 |
| Live spill MiB | 0.00 | 0.00 | 0.00 |

| Case | Baseline warm ms | Candidate warm ms | Δ ms | Mean Δ | Paired changes | Control | Flag | First action ms | DuckDB warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | 173.5 / 132.2 | 170.5 / 144.9 | +4.8 | +3.1% | -1.7% / +9.6% | 548.0% | mixed | 411.3 → 338.8 | 38.9 → 43.4 |
| Q2 | 199.6 / 222.3 | 235.6 / 279.7 | +46.7 | +22.1% | +18.0% / +25.8% | 44.3% | mixed | 450.4 → 433.3 | 22.9 → 23.0 |
| Q3 | 184.4 / 191.3 | 192.0 / 179.1 | -2.3 | -1.2% | +4.1% / -6.3% | 70.1% | mixed | 462.7 → 403.5 | 38.1 → 53.6 |
| Q4 | 114.0 / 101.7 | 161.0 / 104.2 | +24.8 | +23.0% | +41.3% / +2.4% | 22.3% | mixed | 333.1 → 320.7 | 24.5 → 26.8 |
| Q5 | 226.0 / 208.5 | 284.9 / 375.0 | +112.7 | +51.9% | +26.0% / +79.9% | 192.0% | mixed | 407.0 → 434.4 | 39.3 → 40.9 |
| Q6 | 143.3 / 86.1 | 86.2 / 86.0 | -28.6 | -25.0% | -39.9% / -0.1% | 22.9% | mixed | 389.3 → 297.3 | 20.6 → 25.1 |
| Q7 | 148.2 / 279.2 | 186.5 / 162.6 | -39.2 | -18.3% | +25.9% / -41.8% | 52.5% | mixed | 398.4 → 392.4 | 33.3 → 38.4 |
| Q8 | 274.5 / 231.3 | 222.8 / 195.5 | -43.8 | -17.3% | -18.8% / -15.5% | 8.0% | gain | 502.5 → 428.5 | 54.0 → 51.3 |
| Q9 | 734.8 / 573.2 | 481.2 / 528.7 | -149.0 | -22.8% | -34.5% / -7.8% | 16.6% | mixed | 528.1 → 565.3 | 78.6 → 79.5 |
| Q10 | 1,188.8 / 528.5 | 365.3 / 548.7 | -401.6 | -46.8% | -69.3% / +3.8% | 51.6% | mixed | 1,102.9 → 559.8 | 59.0 → 47.4 |
| Q11 | 59.0 / 88.3 | 56.2 / 82.7 | -4.2 | -5.7% | -4.7% / -6.3% | 319.9% | mixed | 337.6 → 287.1 | 27.9 → 22.8 |
| Q12 | 192.2 / 189.7 | 183.2 / 126.9 | -35.9 | -18.8% | -4.7% / -33.1% | 30.2% | mixed | 410.3 → 382.7 | 28.1 → 27.0 |
| Q13 | 488.3 / 355.6 | 410.2 / 509.6 | +37.9 | +9.0% | -16.0% / +43.3% | 25.8% | mixed | 467.1 → 473.8 | 42.0 → 45.8 |
| Q14 | 324.6 / 174.6 | 153.0 / 160.5 | -92.9 | -37.2% | -52.9% / -8.1% | 58.0% | mixed | 799.7 → 339.4 | 30.8 → 29.7 |
| Q15 | 86.5 / 100.4 | 73.6 / 80.8 | -16.3 | -17.4% | -14.9% / -19.6% | 26.8% | mixed | 319.8 → 305.5 | 21.9 → 21.8 |
| Q16 | 274.0 / 276.4 | 317.8 / 200.3 | -16.2 | -5.9% | +16.0% / -27.5% | 15.2% | mixed | 476.5 → 380.2 | 24.8 → 22.8 |
| Q17 | 278.1 / 330.6 | 269.3 / 224.7 | -57.4 | -18.8% | -3.2% / -32.0% | 28.0% | mixed | 440.0 → 424.3 | 31.3 → 35.7 |
| Q18 | 797.9 / 372.2 | 334.0 / 312.9 | -261.6 | -44.7% | -58.1% / -15.9% | 50.7% | mixed | 552.7 → 494.9 | 44.6 → 51.1 |
| Q19 | 175.1 / 135.7 | 179.3 / 166.2 | +17.3 | +11.2% | +2.3% / +22.5% | 23.1% | mixed | 411.3 → 381.6 | 33.5 → 41.5 |
| Q20 | 222.3 / 328.5 | 245.9 / 189.8 | -57.5 | -20.9% | +10.6% / -42.2% | 28.4% | mixed | 434.2 → 423.5 | 32.5 → 33.8 |
| Q21 | 454.6 / 491.9 | 323.4 / 405.0 | -109.1 | -23.0% | -28.9% / -17.7% | 22.0% | mixed | 600.2 → 555.5 | 64.7 → 59.3 |
| Q22 | 98.6 / 106.3 | 91.0 / 113.0 | -0.5 | -0.4% | -7.7% / +6.3% | 12.2% | mixed | 324.2 → 304.0 | 24.2 → 20.9 |

The sum of 22 warm medians fell by 1,071.6 ms (17.4%). It fell 26.6% in one order and 6.0% in the other. The unchanged control reached 20.0%. CPU rose 2.1%, peak process-tree RSS rose 19.1 MiB and allocation fell 14.3 MiB. The final wheel still took 6.1 times the DuckDB warm total on the same runs. This is a local comparison of the repository workload.

Q5 had the largest warm increase at 112.7 ms (+51.9%). Q2, Q4 and Q19 also rose in both orders. Q1 and Q13 rose on average with opposing paired results. No slowdown exceeded its own unchanged control in both orders. Q8 cleared the screen in the faster direction but used neither new path. Q10 had the largest reduction by elapsed time and reversed direction in one order.

Only Q18 changed its physical batch count at this scale. It went from 315 batches to 177 (372 to 234 pulls), with 2,559,690 rows in both cases. Only Q21 used count filtering. Its allocation fell from 155.33 to 141.00 MiB. These changes explain work avoided, while the full-suite elapsed difference remains unqualified.

### Resource and phase checks

| Case | CPU ms | Alloc MiB | GC ms | Gen 2 | JIT ms | State MiB | Spill peak MiB | Written MiB | Worker MiB | Tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | 301.0 → 332.0 | 1.21 → 1.20 | 23.4 → 23.5 | 24.0 → 26.0 | 0.0 → 0.0 | 0.04 → 0.04 | 0.00 → 0.00 | 0.00 → 0.00 | 203.4 → 209.2 | 464.3 → 469.9 |
| Q2 | 178.7 → 305.8 | 40.19 → 40.15 | 27.4 → 36.5 | 1.0 → 1.0 | 0.0 → 42.0 | 19.64 → 19.64 | 0.00 → 0.00 | 0.00 → 0.00 | 200.8 → 210.8 | 452.7 → 469.8 |
| Q3 | 278.7 → 346.1 | 48.13 → 48.11 | 30.6 → 39.9 | 9.5 → 10.0 | 6.7 → 8.1 | 7.72 → 7.72 | 0.00 → 0.00 | 0.00 → 0.00 | 225.4 → 237.3 | 489.1 → 498.6 |
| Q4 | 190.9 → 189.9 | 16.91 → 16.91 | 8.9 → 10.7 | 7.5 → 6.5 | 0.0 → 0.0 | 6.02 → 6.02 | 0.00 → 0.00 | 0.00 → 0.00 | 179.4 → 184.9 | 441.2 → 447.0 |
| Q5 | 311.7 → 486.0 | 16.73 → 16.78 | 40.9 → 63.8 | 13.5 → 17.5 | 22.2 → 31.5 | 4.40 → 4.40 | 0.00 → 0.00 | 0.00 → 0.00 | 207.9 → 225.8 | 472.0 → 488.5 |
| Q6 | 172.8 → 144.8 | 0.63 → 0.61 | 14.4 → 11.9 | 16.0 → 16.0 | 0.0 → 0.0 | 0.03 → 0.03 | 0.00 → 0.00 | 0.00 → 0.00 | 203.6 → 208.6 | 467.0 → 468.2 |
| Q7 | 299.2 → 288.4 | 35.49 → 35.47 | 35.8 → 35.1 | 13.5 → 14.5 | 14.7 → 3.5 | 5.02 → 5.02 | 0.00 → 0.00 | 0.00 → 0.00 | 215.4 → 239.5 | 479.9 → 503.5 |
| Q8 | 307.8 → 353.4 | 17.45 → 17.45 | 45.2 → 47.2 | 17.0 → 18.0 | 10.1 → 32.6 | 26.05 → 26.05 | 0.00 → 0.00 | 0.00 → 0.00 | 230.3 → 222.8 | 493.8 → 486.8 |
| Q9 | 638.1 → 913.8 | 55.26 → 55.29 | 23.2 → 14.6 | 6.0 → 7.0 | 120.3 → 255.4 | 83.51 → 83.51 | 0.00 → 0.00 | 0.00 → 0.00 | 299.6 → 324.8 | 566.1 → 590.1 |
| Q10 | 649.4 → 718.3 | 56.67 → 56.72 | 39.0 → 39.7 | 9.5 → 9.5 | 156.1 → 106.8 | 21.17 → 21.17 | 0.00 → 0.00 | 0.00 → 0.00 | 306.8 → 291.0 | 571.1 → 553.1 |
| Q11 | 86.8 → 78.8 | 12.46 → 12.43 | 3.6 → 4.1 | 1.5 → 1.5 | 0.0 → 0.0 | 25.69 → 25.69 | 0.00 → 0.00 | 0.00 → 0.00 | 176.2 → 181.5 | 446.5 → 451.7 |
| Q12 | 258.4 → 216.7 | 3.14 → 3.14 | 17.8 → 14.5 | 11.0 → 11.0 | 0.0 → 0.0 | 1.33 → 1.33 | 0.00 → 0.00 | 0.00 → 0.00 | 178.9 → 198.9 | 452.2 → 470.7 |
| Q13 | 603.1 → 535.1 | 36.12 → 36.17 | 105.4 → 58.3 | 2.0 → 2.0 | 38.1 → 79.2 | 24.07 → 24.07 | 0.00 → 0.00 | 0.00 → 0.00 | 227.3 → 239.5 | 499.5 → 510.5 |
| Q14 | 175.8 → 139.4 | 14.88 → 14.88 | 6.5 → 7.5 | 3.0 → 3.0 | 0.0 → 0.0 | 9.07 → 9.07 | 0.00 → 0.00 | 0.00 → 0.00 | 150.1 → 159.9 | 421.9 → 432.1 |
| Q15 | 133.4 → 112.2 | 8.20 → 8.18 | 19.3 → 15.8 | 11.5 → 11.0 | 0.0 → 0.0 | 19.55 → 19.55 | 0.00 → 0.00 | 0.00 → 0.00 | 205.4 → 200.8 | 477.9 → 470.4 |
| Q16 | 307.5 → 227.2 | 21.89 → 21.86 | 23.7 → 14.4 | 2.0 → 2.0 | 31.7 → 3.6 | 9.88 → 9.88 | 0.00 → 0.00 | 0.00 → 0.00 | 172.2 → 172.9 | 448.4 → 450.0 |
| Q17 | 343.5 → 366.5 | 39.27 → 39.34 | 7.2 → 10.0 | 7.0 → 9.0 | 0.0 → 4.0 | 29.89 → 29.89 | 0.00 → 0.00 | 0.00 → 0.00 | 243.2 → 237.1 | 548.1 → 505.7 |
| Q18 | 465.8 → 442.7 | 39.53 → 39.55 | 15.6 → 14.8 | 6.0 → 7.5 | 43.6 → 57.8 | 37.06 → 37.06 | 0.00 → 0.00 | 0.00 → 0.00 | 275.4 → 265.1 | 553.1 → 541.8 |
| Q19 | 333.8 → 306.5 | 6.43 → 6.44 | 26.4 → 26.7 | 23.5 → 25.0 | 11.5 → 0.0 | 0.03 → 0.03 | 0.00 → 0.00 | 0.00 → 0.00 | 221.8 → 223.7 | 497.9 → 548.8 |
| Q20 | 482.0 → 319.5 | 69.12 → 69.09 | 13.4 → 8.5 | 7.5 → 5.5 | 19.9 → 3.4 | 31.27 → 31.27 | 0.00 → 0.00 | 0.00 → 0.00 | 259.9 → 277.4 | 527.8 → 542.2 |
| Q21 | 663.4 → 485.9 | 155.33 → 141.00 | 50.4 → 40.7 | 4.5 → 4.5 | 34.3 → 34.8 | 49.90 → 49.90 | 0.00 → 0.00 | 0.00 → 0.00 | 288.3 → 273.1 | 554.1 → 544.8 |
| Q22 | 117.7 → 142.1 | 17.95 → 17.95 | 5.2 → 6.5 | 2.0 → 2.0 | 1.2 → 1.4 | 1.19 → 1.19 | 0.00 → 0.00 | 0.00 → 0.00 | 164.6 → 176.4 | 441.2 → 453.1 |

| Case | First pull ms | Arrow ms | Python ms |
| --- | --- | --- | --- |
| Q1 | 152.1 → 156.7 | 152.7 → 157.4 | 0.207 → 0.221 |
| Q2 | 209.9 → 256.4 | 210.5 → 257.1 | 0.447 → 0.600 |
| Q3 | 187.1 → 185.1 | 187.7 → 185.4 | 0.185 → 0.147 |
| Q4 | 106.8 → 132.0 | 107.8 → 132.5 | 0.089 → 0.071 |
| Q5 | 216.7 → 311.5 | 217.2 → 329.9 | 0.096 → 0.089 |
| Q6 | 108.3 → 85.5 | 114.6 → 86.0 | 0.102 → 0.100 |
| Q7 | 185.2 → 174.2 | 213.5 → 174.4 | 0.147 → 0.091 |
| Q8 | 252.4 → 208.6 | 252.8 → 209.0 | 0.103 → 0.135 |
| Q9 | 645.8 → 503.0 | 653.5 → 504.3 | 0.468 → 0.675 |
| Q10 | 568.1 → 456.1 | 858.2 → 456.8 | 0.231 → 0.215 |
| Q11 | 68.4 → 62.5 | 68.9 → 62.8 | 4.694 → 6.023 |
| Q12 | 190.4 → 154.3 | 190.8 → 154.9 | 0.116 → 0.077 |
| Q13 | 421.5 → 459.4 | 421.9 → 459.8 | 0.091 → 0.094 |
| Q14 | 224.4 → 126.5 | 249.5 → 156.6 | 0.135 → 0.102 |
| Q15 | 90.2 → 76.5 | 93.3 → 77.1 | 0.129 → 0.106 |
| Q16 | 260.4 → 247.0 | 271.1 → 255.8 | 4.223 → 3.243 |
| Q17 | 260.7 → 199.0 | 304.3 → 246.9 | 0.089 → 0.088 |
| Q18 | 345.3 → 322.9 | 584.8 → 323.2 | 0.210 → 0.223 |
| Q19 | 148.0 → 172.2 | 155.3 → 172.7 | 0.062 → 0.086 |
| Q20 | 211.7 → 215.2 | 275.3 → 217.7 | 0.092 → 0.099 |
| Q21 | 407.3 → 363.5 | 473.1 → 364.1 | 0.142 → 0.144 |
| Q22 | 99.9 → 101.1 | 102.3 → 101.8 | 0.090 → 0.149 |

## Longer sessions for the slower queries

We repeated the four queries that slowed in both orders, plus Q18 as a consumer of the new decoder sizing. Each session used nine warm actions and two profiles.

| Case | Baseline warm ms | Candidate warm ms | Δ ms | Mean Δ | Paired changes | Control | Flag | First action ms | DuckDB warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 339.4 / 277.6 | 250.2 / 383.6 | +8.4 | +2.7% | -26.3% / +38.2% | 26.2% | mixed | 489.1 → 435.1 | 36.7 → 31.5 |
| Q2 | 255.2 / 139.9 | 124.1 / 225.3 | -22.8 | -11.6% | -51.4% / +61.1% | 61.3% | mixed | 700.5 → 389.4 | 19.9 → 18.9 |
| Q4 | 118.2 / 108.9 | 103.6 / 121.7 | -0.9 | -0.8% | -12.4% / +11.8% | 24.5% | mixed | 307.4 → 285.7 | 23.6 → 18.9 |
| Q19 | 155.1 / 160.6 | 138.9 / 170.5 | -3.1 | -2.0% | -10.4% / +6.2% | 5.5% | mixed | 312.5 → 910.0 | 30.5 → 35.5 |
| Q18 | 314.8 / 348.4 | 318.6 / 237.4 | -53.6 | -16.2% | +1.2% / -31.9% | 9.5% | mixed | 520.2 → 483.1 | 41.0 → 38.8 |

| Case | CPU ms | Alloc MiB | GC ms | Gen 2 | JIT ms | State MiB | Spill peak MiB | Written MiB | Worker MiB | Tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 360.0 → 327.9 | 16.75 → 16.74 | 50.6 → 35.6 | 16.0 → 12.0 | 39.5 → 36.6 | 4.40 → 4.40 | 0.00 → 0.00 | 0.00 → 0.00 | 256.2 → 261.1 | 515.9 → 519.2 |
| Q2 | 245.9 → 197.8 | 40.14 → 40.15 | 48.4 → 44.8 | 1.8 → 1.5 | 54.6 → 38.9 | 19.64 → 19.64 | 0.00 → 0.00 | 0.00 → 0.00 | 237.1 → 230.2 | 496.3 → 486.9 |
| Q4 | 175.9 → 230.6 | 16.86 → 16.87 | 8.5 → 9.4 | 6.0 → 7.2 | 0.0 → 14.6 | 6.02 → 6.02 | 0.00 → 0.00 | 0.00 → 0.00 | 231.6 → 232.8 | 485.0 → 494.5 |
| Q19 | 296.7 → 327.3 | 6.42 → 6.43 | 27.9 → 31.7 | 23.0 → 21.8 | 3.4 → 2.2 | 0.03 → 0.03 | 0.00 → 0.00 | 0.00 → 0.00 | 279.4 → 289.3 | 541.8 → 552.8 |
| Q18 | 482.8 → 341.8 | 39.50 → 39.49 | 18.0 → 14.0 | 7.0 → 7.2 | 90.4 → 36.6 | 37.06 → 37.06 | 0.00 → 0.00 | 0.00 → 0.00 | 294.8 → 332.2 | 559.3 → 591.5 |

| Case | First pull ms | Arrow ms | Python ms |
| --- | --- | --- | --- |
| Q5 | 308.0 → 278.7 | 308.4 → 316.8 | 0.097 → 0.092 |
| Q2 | 178.5 → 169.5 | 197.1 → 174.3 | 0.487 → 0.447 |
| Q4 | 109.0 → 112.2 | 113.4 → 112.6 | 0.070 → 0.076 |
| Q19 | 149.4 → 153.1 | 157.8 → 154.6 | 0.063 → 0.066 |
| Q18 | 330.8 → 265.4 | 331.4 → 277.8 | 0.216 → 0.190 |

Q2, Q4, Q5 and Q19 changed direction between pairs here. Q5's average increase shrank from 112.7 to 8.4 ms and its CPU change reversed. None of the four used larger pulls or filtered counts. Q19 first-action time rose from 312.5 to 910.0 ms and needs a cold-worker check.

On Q18 every profile again showed 315 versus 177 data batches for 2,559,690 rows. CPU fell on average, with higher peak worker and tree RSS in this repeat. Check Q18 alongside Q17 under concurrent demand before recommending larger physical reads for other workloads.

## Reproduction

Use separate installed Release wheels and the [locked setup](paired-pr-controls.md#reproduction). The driver and comparator match `6b02c65`. The shared Linux x86-64 host used a Threadripper 3970X, .NET SDK 11.0.100, runtime 11.0.0, CPython 3.12.3, PyArrow 26.0.1 and DuckDB and dbgen extension 2.0.0. The package version was `0.90.0` throughout.

| Build | Engine revision | Wheel SHA-256 |
| --- | --- | --- |
| P | `130e8f3` | `1f01585f2a8728b5576e94ca166c128a5e4f934b40103676a8661e92db0211f5` |
| B, C | `7f3f181` | `3eb724daebeeaed50fa374973f68029cf9b2fceb78451c35fde29653c61891d1` |
| T | `86a76d5` | `b4693c826f19587cb21dce4c559b61c68c4b7e520e8edd3c342faf5c87976d41` |
| U | `bfc8762` | `6211312ad35d283dc61cb34c0bacd4c4ea01437d220236357017a0da0f0ad67a` |

The SF 0.25 lineitem file contained 1,499,579 rows and 51,748,978 bytes with SHA-256 `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda`. SF 1 contained 6,001,215 rows and 220,918,699 bytes with SHA-256 `43371cb98a443f06c3dc9eabd5e8167f7421ae2422795440d92f9b218e175017`. File sizes are compressed input sizes. Actual compressed bytes transferred by each scan were not instrumented.

Use the [trial helper](scale-2026-12-22.md#reproduction) with `P`, `B`, `C`, `T` and `U` set to the absolute Python executable paths in the respective installations. Replace its case statement with the following. Use distinct physical cores, the same four CPUs throughout, four DuckDB threads, default .NET tiering, 8,192-row batches, 256 MiB tracked memory, one million state rows and 1 GiB spill except as overridden below.

```bash
case "$step" in
  p) py=$P ;;
  b) py=$B ;;
  c) py=$C ;;
  t) py=$T ;;
  u) py=$U ;;
  j) py=$P readers=1 ;;
  k) py=$B readers=1 ;;
  l) py=$T readers=1 ;;
  *) return 1 ;;
esac
```

```bash
mask=9,25,1,8
trial retained "$mask" 1 pbbp 3 10
trial single "$mask" 1 kjjk 3 10
trial focus "$mask" 0.25 bcttcb 7 21,17 --profile-repeats 2
trial big "$mask" 1 tbbt 3 17,21,9
trial pressure "$mask" 0.25 bttb 5 21 --profile-repeats 2 --max-state-rows 65536
trial solo "$mask" 1 kllk 3 17
trial bounded "$mask" 0.25 bcuucb 5 21 --profile-repeats 2 --max-state-rows 65536
trial repeat "$mask" 1 bcuucb 3 17,21
trial suite "$mask" 0.25 bcuucb 3 all
trial recheck "$mask" 0.25 bcuucb 9 5,2,4,19,18 --profile-repeats 2
```

Use the [comparator](compare-tpch.md) within each matching configuration. Require verified values, ordering and structural Arrow schemas including names, types, nullability and decimal precision and scale. Verify input hashes and the executed SQL independently across configurations. The table gives the busiest sibling hardware thread in each invocation using the [control method](paired-pr-controls.md#reproduction).

| Study | Busiest sibling |
| --- | --- |
| retained | 17% / 14% / 20% / 20% |
| single | 19% / 37% / 26% / 19% |
| focus | 27% / 10% / 15% / 13% / 16% / 23% |
| big | 22% / 16% / 16% / 23% |
| pressure | 50% / 63% / 41% / 28% |
| solo | 49% / 49% / 61% / 55% |
| bounded | 35% / 23% / 49% / 50% / 57% / 37% |
| repeat | 42% / 45% / 51% / 40% / 46% / 38% |
| suite | 52% / 70% / 45% / 55% / 36% / 37% |
| recheck | 48% / 25% / 14% / 24% / 35% / 73% |

## Verification

Across 50 reports, all 220 comparisons passed at 26 query and scale combinations. Each engine ran 1,128 timed actions. All 272 QEngine profiles finished with zero outstanding tracked memory and spill. Each comparison used matched SQL, generated input hashes and resource settings. The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 100 ms. Across 73 successful supervised jobs, available RAM stayed at or above 77.6 GiB and free disk at or above 368.7 GiB. Floors were 18 GiB and 20 GiB respectively. The runs measured a single client with local execution lanes. Multi-client throughput and dedicated hardware confirmation remain open.

The final Release build passed 2,699 native tests without skips. The installed wheel passed 852 Python tests covering aggregates, joins, SQL, execution and Parquet, including the [count predicate tests](../../tests/aggregates/test_distinct_count_predicate.py). The [native count cases](../../tests/QEngine.Tests/FilteredDistinctCountTests.cs) exercise whole-tuple counting, repeated aliases, nulls, arithmetic errors, fallback, forced spill, quota refusal, retained views, cancellation and retry. A first proposal needed extra staging even for a single key. The final clustered path matches the baseline 448-byte tracked peak on both acceptance and rejection. The 128-alias SQL check peaked at 1,296 bytes resident and 1,104 bytes with spill enabled. The [pinned scan cases](../../tests/QEngine.Tests/ParquetPinnedDecodeTests.cs) cover physical and logical sizes, low headroom, offsets, partial reads, retained buffers, cancellation and file replacement. Ruff formatting, lint and both mypy profiles passed. The [Iceberg checks](iceberg-remote-cache.md#projection-results-under-pressure) used the same native storage code and a disposable loopback catalog. All data runs used generated inputs and isolated networking.
