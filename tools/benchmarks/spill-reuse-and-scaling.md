# Q9 spill buffers, Q5 runtime variation and Q17 scans

At six million line items the [Q9 join](#six-million-line-items) allocated 85.2 MiB less managed memory per profile. Warm time barely changed. First actions took 6.0% longer and GC pauses rose 11.3%. The [smaller suite](#all-22-queries) never entered spill replay, so its 6.2% lower warm total does not measure the benefit of this change.

In the [worker sweep](#worker-scaling), Q9 took about half as long with four cores as with one. Q17 improved on eight cores at higher CPU and RSS. Keep [adaptive page admission](#q17-cache-admission) and the current runtime defaults. The earlier [Q5 CPU increase](#q5-and-q12-controls) did not recur consistently.

## Reading the comparisons

P is the engine before the [Q12 buffer change](left-build-and-batches.md). B includes it and is the starting point here. C adds reuse across large spill partitions. The [wheel table](#builds-and-checks) identifies all three.

These are local TPC-H-derived measurements on one shared Threadripper 3970X. Each run generated new Parquet files and compared the typed ordered output with DuckDB. SF 0.25 contains 1,499,579 line items and SF 1 contains 6,001,215. The default comparison here uses four physical cores, four execution lanes, four readers, four DuckDB threads and 8,192 rows per logical batch. Limits were 256 MiB tracked memory, 1,000,000 state rows and 1 GiB of spill unless specified. DuckDB used a separate 512 MB setting.

Times are milliseconds. First or cold means the initial action in a fresh session. Warm means the median of subsequent actions in that session. Slashes separate invocations in order for that configuration. Changes compare arithmetic means of session medians. Arrows follow the timing table order. Each profile ran separately. CPU, allocation and GC pauses cover the .NET worker. Operator times exclude children and include waits. Join allocation covers the driving thread only. We report maxima for peak tracked state, live spill and sampled process tree RSS, which includes Python. Sibling load is the highest busy fraction on a hardware sibling of the pinned cores during an invocation. Other host work varied throughout. These timings cannot establish a release speedup or distributed throughput.

## Replaying large Q9 partitions

Earlier [four-worker comparisons](join-index-buffers.md#single-worker-policy) found slower execution on smaller partitions in three of four comparisons. The [six-million-row profile](left-build-and-batches.md#batch-size-experiment) showed a different case. Two large builds created 16 payload indexes and reused none. Our target was to save at least 50 MiB of worker allocation and reuse more than 1.9 million indexed rows while keeping the state and spill budgets, output order and cleanup intact.

The [join reader](../../src/QEngine/Operators/Joins/JoinSpill.cs) allows reuse with multiple workers only when every build partition exceeds the usual 65,536-row index ceiling. The existing [larger limits](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) apply to one integer key with Date32 or two integer keys with Decimal128. The partitions replay one at a time. Each must still fit both memory and row limits, and buffer capacity can exceed its row count by at most 25%. Each new partition clears the dictionary, values and validity and rebuilds the duplicate links. Output owns its gathered values.

### Six million line items

We used B, C, C, B, B, C with five warm actions. The adjacent C and B repeats help gauge variation on unchanged installations.

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 | 1,683.8 / 1,690.3 / 1,717.4 | 1,744.8 / 1,674.8 / 1,659.6 | -4.1 | -0.2% | 2,867.7 → 3,040.5 | 177.9 → 175.4 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | 2,314.6 → 2,305.0 | 459.5 → 374.3 | 101.8 → 113.3 | 113.7 → 117.7 | 24.2 → 24.2 | 100.6 → 100.6 | 72.8 → 72.8 | 590.5 → 604.9 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q9 | 1,696.4 → 1,692.2 | 1,696.8 → 1,692.6 | 0.391 → 0.461 |

| Wheel | Indexed rows | Reused rows | Worker MiB | Join MiB | Join ms | Bytes written | Sibling |
| --- | --- | --- | --- | --- | --- | --- | --- |
| B | 2,300,000 | 0 | 459.6 | 417.8 | 1062.8 | 105,520,704 | 17% |
| C | 2,300,000 | 2,012,357 | 374.4 | 332.5 | 1106.4 | 105,520,768 | 9% |
| C | 2,300,000 | 2,012,320 | 374.5 | 332.7 | 1139.5 | 105,520,656 | 17% |
| B | 2,300,000 | 0 | 459.4 | 417.5 | 1192.0 | 105,520,712 | 18% |
| B | 2,300,000 | 0 | 459.6 | 417.8 | 1084.7 | 105,525,056 | 31% |
| C | 2,300,000 | 2,012,550 | 374.1 | 332.4 | 1238.8 | 105,520,776 | 40% |

C saved 85.2 MiB of worker allocation per profiled query (18.5%). Join allocation on the driving thread fell from 417.7 to 332.5 MiB. All six profiles indexed 800,000 partsupp and 1,500,000 orders rows across eight partitions each. The three C profiles reused storage for over 2.01 million rows. Peak tracked state stayed near 24.2 MiB and peak live spill near 72.8 MiB. Every partition still needed its Arrow frames.

Warm time changed by +3.6%, −0.9% and −3.4% across the three pairs. The mean fell 0.2%. Worker CPU fell 0.4%. First actions rose 6.0%, GC pauses rose 11.3% and peak sampled RSS rose 2.4%. The first actions ranged from 2,473 to 3,131 ms for B and 2,753 to 3,329 ms for C. We kept this path for its lower managed allocation. Its effect on latency remains uncertain.

### Smaller spill partitions

We repeated C, B, B, C at SF 0.25 with 64 MiB, 32,768 state rows and three warm actions. The row limit alone precludes large-partition reuse.

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q9 | 797.1 / 899.9 | 756.4 / 1,214.8 | +137.1 | +16.2% | 860.5 → 939.7 | 70.4 → 71.9 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | 1,198.1 → 1,158.3 | 119.2 → 119.2 | 64.8 → 65.7 | 37.5 → 38.5 | 5.2 → 5.2 | 25.3 → 25.3 | 18.1 → 18.1 | 522.3 → 533.7 |

| Wheel | Indexed rows | Reused rows | Worker MiB | Join MiB | Join ms | Bytes written | Sibling |
| --- | --- | --- | --- | --- | --- | --- | --- |
| C | 575,000 | 0 | 119.2 | 108.5 | 531.0 | 26,514,104 | 39% |
| B | 575,000 | 0 | 119.2 | 108.5 | 532.3 | 26,514,064 | 31% |
| B | 575,000 | 0 | 119.1 | 108.4 | 852.6 | 26,514,152 | 51% |
| C | 575,000 | 0 | 119.2 | 108.4 | 735.2 | 26,514,080 | 63% |

All four runs indexed the same 575,000 build rows. None reused storage. Allocation was within 0.2 MiB across the runs and worker CPU averaged 3.3% lower. Warm time fell 5.1% in the first pair and rose 35.0% in the second. Hardware siblings reached 51% and 63% busy in the second pair. Recheck this control on a quieter host before drawing a latency conclusion.

## Q5 and Q12 controls

The [previous longer comparison](left-build-and-batches.md#repeating-the-slower-queries) measured 30.6% more Q5 worker CPU on B. We retested P and B before changing replay. Q5 retained the same 19,176 Arrow rows. Q12 was a positive control because it switched from staging to buffering all 7,765 rows. Both finish without spilling.

We ran P, B, B, P, B, P, P, B with 11 warm actions under default runtime settings. In a separate diagnostic we disabled tiered compilation on **both** installations and ran B, P, P, B with nine warm actions. CPU and compilation are process-wide deltas on a separate profile. Compilation can overlap execution. The scan column sums exclusive scan times. The join chain includes building and probing.

| Build | Tiering | Warm | First | CPU | Compilation | Scans | Join chain | GC pauses | Sibling |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P | default | 329.1 | 480.0 | 647.9 | 222.8 | 40.5 | 296.4 | 48.4 | 20% |
| B | default | 316.8 | 1,842.0 | 528.9 | 141.7 | 31.0 | 291.3 | 46.2 | 18% |
| B | default | 269.5 | 394.7 | 375.2 | 0.0 | 54.7 | 205.9 | 46.5 | 25% |
| P | default | 344.1 | 408.9 | 443.9 | 50.5 | 63.6 | 218.0 | 48.9 | 23% |
| B | default | 258.1 | 372.9 | 337.5 | 54.0 | 64.0 | 154.1 | 34.6 | 14% |
| P | default | 270.2 | 373.9 | 294.1 | 26.9 | 42.4 | 103.0 | 27.9 | 11% |
| P | default | 287.6 | 387.0 | 355.7 | 12.1 | 48.7 | 164.5 | 45.2 | 16% |
| B | default | 338.7 | 378.3 | 413.7 | 39.9 | 40.8 | 252.5 | 37.2 | 15% |
| B | off | 167.1 | 406.7 | 272.1 | 0.0 | 29.4 | 126.2 | 35.6 | 12% |
| P | off | 173.2 | 383.1 | 295.6 | 0.0 | 42.5 | 125.0 | 34.6 | 15% |
| P | off | 201.8 | 457.7 | 294.1 | 0.0 | 28.5 | 130.8 | 37.5 | 12% |
| B | off | 195.0 | 430.8 | 296.6 | 0.0 | 39.4 | 123.1 | 35.5 | 52% |

| Query | P warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q5 | 329.1 / 344.1 / 270.2 / 287.6 | 316.8 / 269.5 / 258.1 / 338.7 | -12.0 | -3.9% | 412.5 → 747.0 | 31.6 → 28.9 |
| Q12 | 166.8 / 165.5 / 167.8 / 124.9 | 168.0 / 121.0 / 125.3 / 115.9 | -23.7 | -15.2% | 305.1 → 321.7 | 20.1 → 21.2 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 435.4 → 413.8 | 16.7 → 16.7 | 42.6 → 41.1 | 16.0 → 17.5 | 4.4 → 4.4 | 0.0 → 0.0 | 0.0 → 0.0 | 510.2 → 517.4 |
| Q12 | 254.2 → 211.1 | 5.0 → 3.1 | 20.1 → 7.9 | 10.8 → 8.2 | 3.1 → 1.3 | 0.0 → 0.0 | 0.0 → 0.0 | 502.2 → 495.7 |

With defaults, Q5 averaged 3.9% faster and used 5.0% less CPU on B. Warm differences were −3.8%, −21.7%, −4.5% and +17.7%. A first action of 1,842 ms raised B's first-action mean by 81.1%. All observations are included. Even on P, compilation ranged from 12.1 to 222.8 ms. On B, Q12 reduced worker allocation by 37.8% and mean warm time by 15.2%.

With tiered compilation disabled on both wheels we observed the following.

| Query | P warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q5 | 173.2 / 201.8 | 167.1 / 195.0 | -6.4 | -3.4% | 420.4 → 418.8 | 32.2 → 31.8 |
| Q12 | 109.9 / 116.6 | 119.4 / 131.5 | +12.2 | +10.8% | 313.7 → 308.7 | 25.3 → 24.2 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 294.8 → 284.4 | 16.7 → 16.7 | 36.0 → 35.5 | 11.5 → 12.0 | 4.4 → 4.4 | 0.0 → 0.0 | 0.0 → 0.0 | 496.6 → 492.2 |
| Q12 | 209.5 → 190.6 | 5.0 → 3.1 | 20.4 → 12.4 | 10.5 → 11.5 | 3.1 → 1.3 | 0.0 → 0.0 | 0.0 → 0.0 | 485.1 → 476.7 |

Q5 used 3.5% less CPU and was faster in both orders. Q12 took 8.7% and 12.8% longer when warm, even with lower allocation. These results leave the original Q5 CPU increase and Q12 latency unresolved.

### Changing only tiering

On B we used default, off, off, default and 11 warm actions with a separate scheduling sampler. We read Linux thread `schedstat` every 25 ms for the worker PID from each profile. The table sums the last observed cumulative execution and runnable queue times per thread for the entire worker lifetime, including startup and profiling. Thread times can overlap. Short-lived threads and work after the last sample can be missed. These are approximate totals and cannot be subtracted from the elapsed time of one query.

| Query | Default warm | Off warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q5 | 332.5 / 362.6 | 249.0 / 213.5 | -116.3 | -33.5% | 472.1 → 498.2 | 33.4 → 34.9 |
| Q12 | 159.9 / 196.4 | 120.9 / 164.0 | -35.7 | -20.0% | 352.3 → 297.0 | 22.7 → 23.0 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 271.4 → 336.8 | 16.7 → 16.7 | 41.9 → 46.4 | 16.0 → 15.0 | 4.4 → 4.4 | 0.0 → 0.0 | 0.0 → 0.0 | 523.8 → 516.3 |
| Q12 | 238.9 → 187.6 | 3.1 → 3.1 | 13.2 → 12.0 | 11.5 → 11.0 | 1.3 → 1.3 | 0.0 → 0.0 | 0.0 → 0.0 | 505.1 → 493.2 |

| Tiering | Q5 running | Q5 queued | Q12 running | Q12 queued | Sibling |
| --- | --- | --- | --- | --- | --- |
| Default | 6,529.4 | 1,563.6 | 3,380.5 | 1,737.6 | 37% |
| Off | 4,761.6 | 830.5 | 2,834.9 | 1,047.6 | 34% |
| Off | 3,850.0 | 1,935.8 | 2,496.1 | 2,372.1 | 58% |
| Default | 5,802.8 | 3,938.4 | 3,381.8 | 3,289.2 | 6% |

Q5 warm time fell 33.5% with tiering off, while its separate CPU profile rose 24.1%. Q12 warm time fell 20.0%. Queue times varied even on unchanged installations. This suggests a longer runtime comparison with an idle host and separate first-action measurements. We left the runtime defaults intact.

## Q17 cache admission

The two scans share `l_partkey` and `l_quantity`. [Adaptive admission](../../src/QEngine/Storage/Parquet/ParquetScanCache.cs) normally declines this unfiltered cache when the expected number of reused rows is below one third of the input. With a single replay and a one-million-row limit, the threshold cannot cover 6,001,215 rows. We ran default, forced, forced, default on B with three warm actions. Forced means disabling adaptive admission while retaining byte, row and complete-group checks.

| Query | Default warm | Forced warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q17 | 1,074.5 / 1,276.7 | 1,388.4 / 1,310.5 | +173.9 | +14.8% | 1,280.4 → 1,368.5 | 96.2 → 92.4 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 1,547.6 → 1,663.6 | 73.8 → 94.6 | 51.4 → 46.5 | 48.0 → 23.0 | 35.4 → 55.9 | 0.0 → 0.0 | 0.0 → 0.0 | 528.6 → 560.0 |

Forced admission reused 884,736 rows in 27 whole groups and reduced decoded chunks from 941 to 887. For the [same file and projection](left-build-and-batches.md#compressed-column-sizes), the first 27 groups of the two shared columns represent 4,828,418 compressed bytes. This lowers the estimated compressed payload from 97,551,870 to 92,723,452 bytes. These figures exclude read-ahead and cache effects.

The extra retained pages raised peak tracked state from 35.4 to 55.9 MiB. Managed allocation rose 28.2% and CPU rose 7.5%. Warm time rose 29.2% and 2.7%. Keep adaptive admission. Further experiments should measure decoder work while holding logical batch size and operator memory fixed.

## All 22 queries

We ran B, C, C, B at SF 0.25 with three warm actions per query.

| Metric | B | C | Change |
| --- | --- | --- | --- |
| Warm medians, ms | 5,408.0 / 5,656.4 | 5,420.6 / 4,961.8 | -6.2% |
| First actions, ms | 8,770.8 / 8,924.0 | 9,497.1 / 8,737.3 | +3.0% |
| DuckDB warm medians, ms | 744.1 / 753.8 | 788.4 / 753.6 | +2.9% |
| Worker CPU, ms | 8,479.8 / 8,866.9 | 8,166.8 / 8,124.6 | -6.1% |
| Worker allocation, MiB | 743.8 / 743.9 | 744.1 / 743.8 | 0.0% |
| GC pauses, ms | 550.0 / 539.2 | 564.9 / 541.1 | +1.5% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tracked state, MiB | 83.5 / 83.5 | 83.5 / 83.5 | 0.0% |
| Peak tree RSS, MiB | 556.8 / 579.6 | 594.0 / 575.9 | +2.5% |

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 167.4 / 174.1 | 150.7 / 156.9 | -17.0 | -9.9% | 385.9 → 377.6 | 33.9 → 32.7 |
| Q2 | 247.0 / 313.8 | 217.2 / 266.4 | -38.7 | -13.8% | 426.6 → 396.7 | 23.4 → 20.1 |
| Q3 | 122.8 / 118.3 | 155.9 / 156.9 | +35.8 | +29.7% | 368.2 → 356.5 | 42.2 → 48.7 |
| Q4 | 127.1 / 118.6 | 112.1 / 121.1 | -6.3 | -5.1% | 283.8 → 307.0 | 22.5 → 25.5 |
| Q5 | 220.1 / 362.9 | 351.3 / 238.3 | +3.3 | +1.1% | 454.2 → 460.0 | 36.0 → 34.4 |
| Q6 | 79.5 / 85.0 | 80.9 / 120.3 | +18.4 | +22.3% | 259.0 → 259.3 | 16.9 → 15.9 |
| Q7 | 120.6 / 139.6 | 167.5 / 139.2 | +23.3 | +17.9% | 358.9 → 380.9 | 36.3 → 33.5 |
| Q8 | 197.9 / 236.3 | 263.6 / 254.7 | +42.1 | +19.4% | 437.4 → 455.8 | 38.1 → 37.8 |
| Q9 | 523.6 / 580.4 | 529.8 / 419.0 | -77.6 | -14.1% | 613.2 → 630.6 | 65.4 → 78.9 |
| Q10 | 693.0 / 563.4 | 566.2 / 600.0 | -45.1 | -7.2% | 564.5 → 571.2 | 47.8 → 46.4 |
| Q11 | 65.0 / 62.1 | 70.4 / 62.5 | +2.9 | +4.6% | 277.9 → 293.3 | 25.3 → 23.2 |
| Q12 | 128.9 / 116.8 | 133.4 / 130.4 | +9.0 | +7.4% | 339.9 → 345.2 | 27.6 → 24.1 |
| Q13 | 566.1 / 506.0 | 412.6 / 366.2 | -146.6 | -27.4% | 402.9 → 435.2 | 40.4 → 47.5 |
| Q14 | 131.1 / 139.8 | 135.7 / 138.6 | +1.7 | +1.2% | 355.1 → 355.1 | 23.4 → 29.7 |
| Q15 | 76.3 / 113.2 | 84.1 / 94.1 | -5.7 | -6.0% | 302.4 → 322.4 | 19.3 → 27.2 |
| Q16 | 197.3 / 388.5 | 341.7 / 195.1 | -24.5 | -8.4% | 370.0 → 398.5 | 22.5 → 23.3 |
| Q17 | 304.7 / 327.2 | 244.2 / 257.3 | -65.2 | -20.6% | 473.8 → 477.0 | 37.9 → 33.8 |
| Q18 | 449.8 / 426.2 | 409.7 / 315.6 | -75.4 | -17.2% | 489.4 → 576.9 | 40.6 → 43.3 |
| Q19 | 151.8 / 146.8 | 170.1 / 160.2 | +15.8 | +10.6% | 338.7 → 354.8 | 33.9 → 32.1 |
| Q20 | 259.6 / 229.0 | 230.1 / 276.9 | +9.2 | +3.8% | 480.9 → 471.1 | 32.1 → 29.1 |
| Q21 | 477.6 / 385.1 | 500.9 / 394.3 | +16.2 | +3.8% | 568.7 → 580.7 | 58.4 → 61.4 |
| Q22 | 100.6 / 123.2 | 92.6 / 97.8 | -16.7 | -14.9% | 296.0 → 311.6 | 25.0 → 22.5 |

C averaged 6.2% faster when warm. The pairs moved in opposite directions (+0.2% and −12.3%). First actions rose 3.0% and profiled CPU fell 6.1%. All 88 profiles wrote zero spill bytes and reused zero index rows. The new replay path therefore cannot explain this variation.

Q3, Q6, Q8, Q11, Q12, Q19 and Q21 took longer in both pairs. The largest mean additions among them were Q8 at 42.1 ms and Q3 at 35.8 ms. Q5 changed by +59.6% and −34.3% across orders. Q13, Q17 and Q18 saved 146.6, 65.2 and 75.4 ms on average.

### Repeating the slower queries

We reran all seven in the order C, B, B, C with seven warm actions each.

| Query | B warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q3 | 146.7 / 186.8 | 139.7 / 160.1 | -16.8 | -10.1% | 324.0 → 343.9 | 36.8 → 37.3 |
| Q6 | 109.6 / 103.6 | 89.4 / 77.6 | -23.1 | -21.7% | 281.4 → 254.2 | 21.3 → 17.6 |
| Q8 | 266.7 / 267.0 | 231.9 / 245.9 | -27.9 | -10.5% | 400.2 → 416.7 | 41.9 → 34.8 |
| Q11 | 51.9 / 59.0 | 67.3 / 57.6 | +7.0 | +12.7% | 253.9 → 237.3 | 21.4 → 23.3 |
| Q12 | 192.8 / 149.7 | 148.9 / 173.9 | -9.8 | -5.7% | 321.4 → 321.3 | 27.2 → 28.1 |
| Q19 | 209.7 / 178.7 | 145.4 / 191.9 | -25.6 | -13.2% | 331.1 → 355.7 | 38.5 → 30.1 |
| Q21 | 409.0 / 415.6 | 455.8 / 465.3 | +48.2 | +11.7% | 509.5 → 543.7 | 59.3 → 63.5 |

| Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q3 | 226.7 → 271.1 | 48.1 → 48.1 | 25.2 → 30.4 | 10.0 → 12.0 | 7.7 → 7.7 | 0.0 → 0.0 | 0.0 → 0.0 | 498.5 → 512.3 |
| Q6 | 133.9 → 126.3 | 0.6 → 0.6 | 9.0 → 9.0 | 17.0 → 17.5 | 0.0 → 0.0 | 0.0 → 0.0 | 0.0 → 0.0 | 472.7 → 471.6 |
| Q8 | 332.3 → 347.6 | 17.4 → 17.4 | 41.8 → 38.9 | 21.0 → 21.0 | 26.0 → 26.0 | 0.0 → 0.0 | 0.0 → 0.0 | 504.4 → 499.3 |
| Q11 | 60.8 → 73.2 | 12.4 → 12.4 | 2.2 → 3.8 | 1.5 → 2.0 | 25.7 → 25.7 | 0.0 → 0.0 | 0.0 → 0.0 | 468.6 → 453.4 |
| Q12 | 207.9 → 203.8 | 3.1 → 3.1 | 10.7 → 12.0 | 11.0 → 11.5 | 1.3 → 1.3 | 0.0 → 0.0 | 0.0 → 0.0 | 457.6 → 496.9 |
| Q19 | 271.6 → 296.8 | 6.4 → 6.4 | 20.6 → 23.1 | 25.0 → 26.0 | 0.0 → 0.0 | 0.0 → 0.0 | 0.0 → 0.0 | 523.2 → 511.7 |
| Q21 | 585.0 → 584.6 | 164.3 → 164.2 | 43.5 → 28.8 | 4.0 → 5.0 | 51.6 → 51.6 | 0.0 → 0.0 | 0.0 → 0.0 | 557.5 → 575.1 |

Q21 alone remained slower in both pairs (+11.4% and +12.0%). It averaged 48.2 ms longer when warm. Worker CPU was almost unchanged at 585.0 versus 584.6 ms, GC pauses fell 33.9% and DuckDB warm time rose 7.1%. In separate profiles the join chain rose from 161.1 to 169.5 ms while the sum of exclusive scan times fell from 179.5 to 131.1 ms. These samples cannot account for the warm difference. Neither wheel spilled. Recheck Q21 separately with unchanged-wheel pairs, identical tiering and dedicated cores.

Q3, Q6 and Q8 were faster in both longer comparisons. Q11, Q12 and Q19 changed direction. Q11 still averaged 12.7% slower with 20.3% higher worker CPU. Keep Q11 and Q19 as CPU controls.

## Worker scaling

C ran Q17 and Q9 at SF 1 with three warm actions in the order 1, 4, 8, 8, 4, 1. Each configuration changed CPU affinity, .NET processor count, execution lanes, Parquet readers and DuckDB threads together. These settings describe the available parallelism. The reader column records actual peak readers for a scan.

| Query | Cores | Warm ms | First ms | DuckDB ms | CPU ms | GC ms | Worker MiB | State MiB | RSS MiB | Writes MiB | Readers | Index rows reused |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 1 | 1,334.3 / 1,551.9 | 1,564.3 | 274.2 | 1,578.9 | 42.8 | 72.6 | 35.4 | 387.0 | 0.0 | 1 | 0 |
| Q17 | 4 | 1,464.8 / 1,338.2 | 1,383.3 | 94.4 | 1,535.6 | 51.7 | 73.7 | 35.4 | 517.0 | 0.0 | 4 | 0 |
| Q17 | 8 | 1,272.3 / 890.5 | 1,248.4 | 58.6 | 1,875.8 | 61.2 | 73.8 | 35.4 | 613.7 | 0.0 | 8 | 0 |
| Q9 | 1 | 4,325.8 / 4,914.5 | 3,459.5 | 619.5 | 4,385.5 | 114.7 | 373.4 | 24.2 | 357.5 | 100.6 | 1 | 2,012,605 / 2,012,701 |
| Q9 | 4 | 2,158.2 / 2,536.5 | 2,792.8 | 213.1 | 2,843.8 | 129.5 | 374.5 | 24.2 | 618.2 | 100.6 | 4 | 2,012,550 / 2,012,456 |
| Q9 | 8 | 2,709.4 / 1,896.0 | 2,802.2 | 149.5 | 2,772.4 | 127.5 | 374.5 | 24.2 | 701.3 | 100.6 | 8 | 2,012,601 / 2,013,192 |

The next table preserves the three warm actions in order. The scan column sums exclusive scan pipeline and source time, including work fused with the scan. Join time is exclusive to the chain. The compilation counter includes concurrent runtime activity and can overlap these operators.

| Cores | Query | Warm 1 | Warm 2 | Warm 3 | Scans | Join | Compilation | Parallel probe rows | Aggregate workers |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Q17 | 1,292.3 | 1,539.1 | 1,334.3 | 973.2 | 448.5 | 0.0 | 0 | 0 |
| 1 | Q9 | 2,841.9 | 4,325.8 | 4,683.6 | 682.8 | 3,794.9 | 321.0 | 0 | 0 |
| 4 | Q17 | 1,785.3 | 1,464.8 | 1,124.1 | 882.4 | 206.2 | 316.2 | 0 | 0 |
| 4 | Q9 | 2,600.9 | 2,158.2 | 1,747.5 | 490.3 | 1,316.2 | 380.8 | 0 | 0 |
| 8 | Q17 | 1,272.3 | 1,173.5 | 1,477.0 | 723.3 | 201.8 | 153.5 | 0 | 0 |
| 8 | Q9 | 3,164.0 | 2,709.4 | 1,593.5 | 341.4 | 2,042.7 | 324.0 | 0 | 0 |
| 8 | Q17 | 839.2 | 890.5 | 1,550.0 | 928.2 | 181.1 | 411.5 | 0 | 0 |
| 8 | Q9 | 2,638.4 | 1,423.9 | 1,896.0 | 315.8 | 1,643.6 | 220.9 | 0 | 0 |
| 4 | Q17 | 1,338.2 | 1,456.7 | 879.1 | 614.3 | 208.3 | 251.0 | 0 | 0 |
| 4 | Q9 | 3,334.2 | 1,774.5 | 2,536.5 | 606.9 | 1,562.9 | 309.1 | 0 | 0 |
| 1 | Q17 | 1,514.2 | 1,704.4 | 1,551.9 | 1,309.8 | 384.2 | 0.0 | 0 | 0 |
| 1 | Q9 | 4,424.3 | 4,953.0 | 4,914.5 | 636.3 | 2,997.2 | 400.5 | 0 | 0 |

Q9 improved in both directions from one to four cores (50.1% and 48.4% less warm time). The one-core sessions used the same physical core both times. From four to eight cores Q9 changed by +25.5% and −25.2%, averaging 1.9% faster at 13.5% higher peak RSS. Across all six runs it decoded 1,289 chunks, indexed 2.3 million rows, reused storage for more than 2.01 million and wrote about 100.6 MiB. Four cores are a useful starting point for another Q9 comparison.

For Q17, four cores cut warm time only 2.9% on average compared with one. Eight cores improved on four in both passes, averaging 22.8% faster with 22.2% more CPU and 18.7% higher peak RSS. It still decoded 941 chunks each time. Both queries used the configured reader count. Neither activated parallel join probes or parallel aggregate workers. The sweep cannot isolate reader count from available CPU and scheduling. Keep the current defaults and vary readers independently in the next trial.

## Builds and checks

We used installed self-contained Release wheels for Linux x64, package version 0.90.0, .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with the matching TPC-H extension.

| Wheel | Engine commit | SHA-256 |
| --- | --- | --- |
| P | 2562465 | `9295cb63c1a7b8b78ecac77fbc6d2d7051a65ab47e27a3bac1fd4e1372906516` |
| B | 7a69a46 | `a0f8f91ba11e4860860d6fcc6bae7903b3444b8edeb959587f68d6506787771b` |
| C | a88840c | `3efea9cf5900ea1152b8bc030f4a28ae99f6ddf5f8fcab8047f1a7c416e450fa` |

All 44 study reports passed. Across 174 query comparisons covering 24 query and scale combinations, both engines returned the same ordered results. Each engine ran 1,060 timed actions. We verified input identities, SQL, settings and results across sessions. Each profile respected the state and spill limits and ended with zero tracked memory and zero live spill.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled at 100 ms with floors of 18 GiB available RAM and 20 GiB free disk. Across supervised tests and benchmarks, minima were 87.5 GiB RAM and 629.9 GiB disk. We used disposable inputs under [loopback isolation](../../scripts/iceberg/offline.sh) and no production tables. The shared host also ran builds and tests during some diagnostics. See the sibling measurements for each series.

All 2,612 native tests passed, including [large partitions](../../tests/QEngine.Tests/ArrowJoinSpillTests.cs) at 65,536 and 65,537 rows, shifted nulls, duplicate order, held output and cancellation after reuse. The installed wheel passed 841 selected Python tests including the local PySpark join oracle. An additional generated two-key Decimal128 join verified 6,406 ordered matches on a 640,000-row build. It reused 560,708 indexed rows and released its runs. The 204 benchmark tests, Ruff and both mypy profiles passed.

### Invocation details

Use the [locked setup and supervisor](baseline-2026-12-21.md#reproduction) with the [trial function](scale-2026-12-22.md#reproduction). Set shell variables `P`, `A` and `B` to the absolute Python executable paths for wheels P, B and C, respectively. The trial function uses `b` for the starting wheel and `t` for its candidate. Use a fresh `OUT` and replace the core lists with physical cores on your host.

We used driver `0a6cf27` through the SF 1 replay comparison. The remaining series used `444ca08`. This [updated driver](tpch.py) records tiering overrides. Two additional SF 0.001 smoke reports verified a deliberate mismatch and the [explicit comparison allowance](compare-tpch.md). The earlier reports relied on recorded launch commands for tiering. The following commands can all use the updated driver.

In the trial function, initialize `local -a extra=()` inside its loop, before `case`. Add these branches before the catch-all.

```bash
j) py=$A; flags+=(--no-adaptive-parquet-pages) ;;
k) py=$A; extra+=(DOTNET_TieredCompilation=0) ;;
```

In the supervisor's `run` helper, insert `"${extra[@]}"` after `env`. For the `stable` series also set `extra=(DOTNET_TieredCompilation=0)` for every step after `esac`. Keep all trial steps inside the isolated environment. For scheduling observations in `schedule`, sample `/proc/<workerPid>/task/<tid>/schedstat` from a parent wrapper immediately inside the offline launcher. Retain the last observed first and second columns for each thread under the profile's worker PID. Sum each column across threads and divide nanoseconds by one million. The optional sampler can affect timings.

```bash
trial qfive 22,21,19,13 0.25 pbbpbppb 11 5,12
trial stable 6,7,30,31 0.25 bppb 9 5,12
trial cache 7,29,30,26 1.0 bjjb 3 17
trial schedule 7,6,30,26 0.25 bkkb 11 5,12
trial replay 8,11,25,13 1.0 bttbbt 5 9
trial tight 15,6,22,28 0.25 tbbt 3 9 --max-memory-bytes 67108864 --max-state-rows 32768
trial allq 6,17,11,7 0.25 bttb 3 all
trial scale 6,27,18,30,7,8,20,28 1.0 uteetu 3 17,9
trial slower 16,6,21,10 0.25 tbbt 7 3,6,8,11,12,19,21
```

| Series | Busiest sibling by invocation |
| --- | --- |
| qfive | 20% / 18% / 25% / 23% / 14% / 11% / 16% / 15% |
| stable | 12% / 15% / 12% / 52% |
| cache | 27% / 32% / 45% / 15% |
| schedule | 37% / 34% / 58% / 6% |
| replay | 17% / 9% / 17% / 18% / 31% / 40% |
| tight | 39% / 31% / 51% / 63% |
| allq | 40% / 37% / 33% / 41% |
| scale | 7% / 43% / 21% / 18% / 17% / 53% |
| slower | 18% / 72% / 32% / 6% |

Compare within series. For the updated driver allow `dotnet_tiering` only for `schedule`, `no_adaptive_parquet_pages` for `cache` and the three parallelism controls (`execution_parallelism`, `parquet_parallelism`, `duckdb_threads`) for `scale`. Use the [compressed column method](left-build-and-batches.md#compressed-column-sizes) on the identical lineitem file for Q17.
