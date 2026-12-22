# Q12 join memory and Arrow batch sizes

The [Q12 join](#keeping-the-smaller-build-in-arrow) now keeps the filtered build in Arrow even when the last batch contains just one matching row. At 1.5 million line items, peak tracked state fell 57.0%, worker allocation fell 37.4% and focused warm time fell 16.5%. At [six million](#larger-inputs-and-forced-spill), peak tracked state fell 60.0% and timing varied by run order. The cause of the earlier Q12 slowdown remains open.

The [full suites](#all-22-queries) took 2.5% longer overall when warm. None of the five individual slowdowns held in both [longer repeats](#repeating-the-slower-queries). Q5 still used more CPU. Keep the 8,192-row default. At six million rows, [larger batches](#batch-size-experiment) helped Q17 warm time at higher CPU cost and slowed Q9.

## What changed

The [previous Q12 result](range-replay-and-filters.md#checking-the-q12-slowdown) was 23.2% slower in two longer comparisons. We first tried removing only the string change. We then tested whether changing how the smaller input is stored could remove allocations at the join. The goal was to retain the complete small build in Arrow, reduce tracked memory and allocations, and preserve the results and resource limits. The [batch size experiment](#batch-size-experiment) asks a different question about Q9 and Q17.

P predates the regression. A is the starting engine, D removes the string change from A, B adds left-side buffering to A and C adjusts the buffer allowance in B. The [build table](#builds-and-verification) identifies each installed Release wheel.

Unless specified, the scale factor is 0.25 with 1,499,579 line items. SF 1 has 6,001,215. Each invocation used four physical cores on one shared host. Warm times are session medians in milliseconds. A slash separates sessions for the same build. Changes compare means of the session medians. Cold means the first action of each fresh session. Arrows follow the order of the table columns. DuckDB ran alongside each comparison as a separate reference step.

Profiles ran separately from the timed actions. CPU, managed allocation and GC pauses cover the .NET worker. Operator self times exclude children and include waits. Operator allocation covers only the driving thread. Tracked state, live spill and sampled process tree RSS use maxima. Other profile comparisons use means. The 100 ms RSS samples include Python and can miss short peaks.

## Isolating the string change

We repeated P, A, A, P with eleven warm actions per query. Q12 averages describe the whole difference between the two wheels.

| Query | P warm | A warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q12 | 127.3 / 132.7 | 150.7 / 144.1 | +17.4 | +13.4% | 294.3 → 303.2 | 22.4 → 22.0 |
| Q19 | 149.6 / 131.6 | 132.8 / 133.4 | -7.5 | -5.3% | 310.7 → 300.8 | 27.3 → 29.9 |

We then compared A, D, D, A with nine warm actions each. Interpreting the change as the cost of removing the string optimization gives a positive value when D took longer.

| Query | A warm | D warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q12 | 134.5 / 166.6 | 172.4 / 161.5 | +16.4 | +10.9% | 312.9 → 323.0 | 20.5 → 22.3 |
| Q8 | 244.8 / 212.0 | 197.3 / 227.5 | -16.0 | -7.0% | 406.4 → 419.2 | 31.0 → 33.5 |
| Q16 | 275.5 / 225.6 | 309.2 / 206.8 | +7.5 | +3.0% | 319.7 → 331.2 | 20.4 → 19.1 |
| Q19 | 136.1 / 140.6 | 149.6 / 165.6 | +19.3 | +14.0% | 305.5 → 314.4 | 26.8 → 28.5 |

| Series | Build | Filtered rows | Buffered rows | Lineitem ms | Orders ms | Join ms | Aggregate ms | Join MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| before | P | 7,765 | 0 | 45.2 | 8.7 | 40.8 | 10.9 | 3.30 |
| before | A | 7,765 | 0 | 111.8 | 26.1 | 45.5 | 9.5 | 3.30 |
| before | A | 7,765 | 0 | 60.5 | 6.5 | 44.5 | 11.4 | 3.30 |
| before | P | 7,765 | 0 | 67.3 | 3.2 | 41.7 | 5.5 | 3.30 |
| isolate | A | 7,765 | 0 | 54.1 | 7.8 | 45.6 | 10.7 | 3.30 |
| isolate | D | 7,765 | 0 | 86.9 | 3.6 | 65.1 | 15.5 | 3.30 |
| isolate | D | 7,765 | 0 | 71.5 | 4.9 | 30.5 | 4.0 | 3.30 |
| isolate | A | 7,765 | 0 | 71.0 | 6.0 | 60.8 | 8.5 | 3.30 |

A averaged 13.4% slower than P on Q12 and lost both pairs. Removing the string optimization from A made Q12 slower by 37.9 ms in one pair and faster by 5.1 ms in the other. Q19 took longer in both. Keep the existing Q19 specialization.

Q12 tests shipping mode with a pair of string equalities joined by `OR`. The following conditions compare dates. The [specialized conjunction](../../src/QEngine/Expressions/FilterKernel.cs) requires a string literal comparison on the right of `AND`. The order-priority tests are inside aggregate `CASE` expressions. The new conjunction does not execute on Q12's scan. Neither these comparisons nor the profiles establish a cause for the earlier loss.

## Keeping the smaller build in Arrow

A builds on the filtered left input, staging each matching row as managed values even when the build stays resident. [B](../../src/QEngine/Operators/Joins/SpillInnerJoin.cs) allows eligible single-integer-key left builds to use the existing Arrow reader. The physical build includes the original left key. Both readers retain logical column order after swapping sides.

B alone still buffered zero Q12 rows. We regenerated the identical lineitem file and evaluated the Q12 filter by 8,192-row input batch. The first 183 batches retained at least 22 rows each. The last batch retained one row from 443. That slice still owns its parent and exceeded the per-batch allowance. The reader replayed its entire prefix into ordinary staging.

[C](../../src/QEngine/Operators/Joins/BufferedJoin.cs) checks all owners retained so far against the allowance for the rows already received. This applies to resident inner builds without a direct spill writer. Each batch still needs a full charge, enough room for the worst-case index and compliance with the row limit. A null build key, excessive charge or malformed UTF-8 still sends the prefix and remaining reader to staging. The [tests](../../tests/QEngine.Tests/BufferedDimensionJoinTests.cs) exercise both physical orientations, duplicate order, spills, retained slices and cleanup. The [Python test](../../tests/joins/test_buffered_dimensions.py) compares the two paths under a one-row change in the limit.

For each candidate we ran A, candidate, candidate, A with nine warm actions. Q2 and Q18 also chose a left build in the previous suite. Q8 and Q16 were controls. B is included to show the failed first attempt.

| Query | A warm | B warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q12 | 170.1 / 187.1 | 167.6 / 141.6 | -24.0 | -13.4% | 342.4 → 300.7 | 21.5 → 20.7 |
| Q2 | 146.9 / 134.5 | 138.9 / 184.0 | +20.8 | +14.8% | 718.0 → 331.8 | 23.4 → 16.5 |
| Q18 | 344.0 / 262.3 | 359.4 / 332.3 | +42.7 | +14.1% | 487.7 → 469.2 | 32.4 → 32.4 |
| Q8 | 213.3 / 230.6 | 214.7 / 224.4 | -2.4 | -1.1% | 543.1 → 409.9 | 42.9 → 31.7 |
| Q16 | 248.2 / 210.8 | 207.7 / 266.1 | +7.4 | +3.2% | 322.9 → 308.9 | 19.7 → 19.8 |

| Query | A warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q12 | 161.1 / 147.2 | 121.4 / 136.0 | -25.4 | -16.5% | 318.7 → 499.1 | 22.9 → 27.2 |
| Q2 | 188.2 / 151.1 | 183.4 / 138.8 | -8.5 | -5.0% | 388.6 → 330.4 | 23.0 → 17.3 |
| Q18 | 358.5 / 339.1 | 384.1 / 330.2 | +8.3 | +2.4% | 498.2 → 432.8 | 34.0 → 40.4 |
| Q8 | 178.2 / 229.0 | 201.3 / 258.7 | +26.4 | +13.0% | 427.8 → 399.1 | 35.2 → 34.7 |
| Q16 | 278.9 / 256.1 | 278.4 / 289.7 | +16.6 | +6.2% | 330.2 → 348.3 | 19.0 → 20.1 |

| Query | Arrow build rows | Worker CPU ms | Worker MiB | GC pause ms | State MiB | Written MiB | Peak live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q12 | 0 → 7,765 | 193.6 → 222.3 | 5.01 → 3.14 | 19.3 → 13.4 | 3.09 → 1.33 | 0.0 → 0.0 | 0.0 → 0.0 | 482.6 → 464.9 |
| Q2 | 957 → 1,148 | 186.4 → 224.4 | 40.20 → 40.20 | 48.1 → 34.2 | 19.64 → 19.64 | 0.0 → 0.0 | 0.0 → 0.0 | 488.8 → 481.4 |
| Q18 | 37,500 → 37,500 | 387.0 → 446.2 | 39.51 → 39.50 | 16.4 → 10.9 | 37.06 → 37.06 | 0.0 → 0.0 | 0.0 → 0.0 | 568.7 → 562.0 |
| Q8 | 33,119 → 33,119 | 345.3 → 360.0 | 17.41 → 17.48 | 40.9 → 42.2 | 26.05 → 26.05 | 0.0 → 0.0 | 0.0 → 0.0 | 521.9 → 520.0 |
| Q16 | 7,359 → 7,359 | 316.6 → 357.9 | 21.86 → 21.84 | 14.8 → 20.7 | 9.88 → 9.88 | 0.0 → 0.0 | 0.0 → 0.0 | 461.7 → 469.2 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q12 | 143.1 → 128.2 | 154.1 → 128.7 | 0.063 → 0.057 |
| Q2 | 168.8 → 160.4 | 169.2 → 160.7 | 0.478 → 0.401 |
| Q18 | 347.2 → 356.6 | 348.6 → 357.0 | 0.202 → 0.169 |
| Q8 | 201.9 → 229.7 | 203.5 → 230.0 | 0.078 → 0.073 |
| Q16 | 242.2 → 265.1 | 264.3 → 281.4 | 3.558 → 3.257 |

| Series | Build | Filtered rows | Buffered rows | Lineitem ms | Orders ms | Join ms | Aggregate ms | Join MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| focus | A | 7,765 | 0 | 83.5 | 7.5 | 51.0 | 8.9 | 3.30 |
| focus | B | 7,765 | 0 | 83.6 | 4.3 | 48.6 | 11.4 | 3.39 |
| focus | B | 7,765 | 0 | 109.3 | 10.4 | 31.7 | 13.1 | 3.39 |
| focus | A | 7,765 | 0 | 92.4 | 28.7 | 51.1 | 6.3 | 3.30 |
| final | A | 7,765 | 0 | 102.7 | 12.1 | 20.7 | 2.1 | 3.29 |
| final | C | 7,765 | 7,765 | 70.0 | 5.3 | 23.1 | 6.0 | 1.40 |
| final | C | 7,765 | 7,765 | 78.9 | 20.3 | 48.2 | 11.7 | 1.40 |
| final | A | 7,765 | 0 | 77.3 | 12.5 | 38.3 | 5.0 | 3.30 |

The two C profiles buffered all 7,765 Q12 rows. Peak tracked state fell from 3,239,448 to 1,391,640 bytes (57.0%). Worker allocation fell 37.4%. Q12's warm median fell 24.6% in the first pair and 7.6% in the reverse pair. However, B also finished sooner without buffering any Q12 rows. Use the repeatable work and memory reductions to judge admission.

The C profiles used 14.8% more Q12 worker CPU on average. C's first actions took 671.4 and 326.9 ms against 333.2 and 304.1 ms on A. These observations warrant separate cold-start and CPU checks. All four Q12 profiles still evaluated 1,499,579 predicate rows and decoded 254 chunks.

Q2 buffered 191 additional rows. Q18, Q8 and Q16 retained their previous counts. Q8 took longer in both comparisons with C. Q16 and Q18 changed direction between orders. The busiest hardware sibling was active for 14%, 18%, 18% and 45% of the four runs. These are shared-host measurements.

### Larger inputs and forced spill

The SF 1 run used C, A, A, C with five warm actions per query. The separate 4,096-row limit used C, A at SF 0.25 with five warm actions. The lower cap forces the partitioned fallback.

| Case | A warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| SF 1 | 596.4 / 603.9 | 616.7 / 553.9 | -14.8 | -2.5% | 682.4 → 651.2 | 60.4 → 81.4 |
| 4,096 rows | 216.9 | 185.0 | -31.9 | -14.7% | 382.3 → 337.5 | 29.7 → 21.8 |

| Series | Build | Filtered rows | Buffered rows | Lineitem ms | Orders ms | Join ms | Aggregate ms | Join MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| large | C | 30,988 | 30,988 | 439.7 | 53.0 | 86.6 | 14.6 | 5.63 |
| large | A | 30,988 | 0 | 486.0 | 46.3 | 99.0 | 8.4 | 13.14 |
| large | A | 30,988 | 0 | 333.3 | 18.9 | 169.4 | 21.9 | 13.13 |
| large | C | 30,988 | 30,988 | 259.5 | 18.0 | 211.8 | 23.4 | 5.63 |
| cap | C | 7,765 | 0 | 82.6 | 12.5 | 81.1 | 11.1 | 8.05 |
| cap | A | 7,765 | 0 | 63.3 | 5.4 | 90.0 | 12.0 | 8.00 |

| Case | CPU ms | Worker MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Peak live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| SF 1 | 1,053.9 → 1,069.8 | 19.6 → 12.0 | 58.6 → 78.4 | 26.5 → 44.5 | 11.9 → 4.8 | 0.0 → 0.0 | 0.0 → 0.0 | 506.1 → 494.2 |
| 4,096 rows | 299.5 → 310.0 | 10.7 → 10.7 | 15.8 → 18.2 | 10.0 → 10.0 | 1.1 → 1.1 | 0.5 → 0.5 | 0.5 → 0.5 | 467.6 → 464.5 |

At SF 1, all 30,988 qualifying rows fit. Peak tracked state fell 60.0%, worker allocation fell 38.6% and the join allocated about 7.5 MiB less on the driving thread. Warm time rose 3.4% in one pair and fell 8.3% in the other. Worker CPU rose 1.5% on average and GC pauses increased. Keep the change for the measured memory savings. These timings leave the latency question open.

At 4,096 rows both wheels staged the same 7,765 rows, used eight partitions and wrote 508,600 bytes. Live spill and tracked reservations returned to zero. The busiest hardware sibling was active for 64% and 97% of the two invocations, so the timing difference in this fallback control carries little weight.

## All 22 queries

The two suites used opposite orders on separate sets of cores, first A then C and then C followed by A. We used one cold action and three warm actions per query. Totals sum per-query values, except for peak metrics.

| Metric | A | C | Change |
| --- | --- | --- | --- |
| Warm medians, ms | 4,681.6 / 4,638.2 | 4,804.4 / 4,751.6 | +2.5% |
| First actions, ms | 8,069.2 / 8,109.9 | 8,373.6 / 8,064.5 | +1.6% |
| DuckDB warm medians, ms | 690.1 / 658.2 | 737.7 / 666.1 | +4.1% |
| Worker CPU, ms | 7,073.8 / 7,531.2 | 7,113.6 / 7,104.5 | -2.6% |
| Worker allocation, MiB | 746.1 / 746.2 | 744.1 / 743.9 | -0.3% |
| GC pauses, ms | 467.8 / 475.0 | 487.6 / 461.6 | +0.7% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tracked state, MiB | 83.5 / 83.5 | 83.5 / 83.5 | 0.0% |
| Peak live spill, MiB | 0.0 / 0.0 | 0.0 / 0.0 | — |
| Peak tree RSS, MiB | 556.6 / 592.1 | 570.8 / 552.7 | -3.6% |

| Query | A warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 178.7 / 132.8 | 162.0 / 142.9 | -3.3 | -2.1% | 310.9 → 362.4 | 32.7 → 34.3 |
| Q2 | 155.9 / 170.3 | 162.9 / 199.0 | +17.9 | +11.0% | 362.4 → 345.5 | 18.9 → 17.7 |
| Q3 | 138.5 / 134.5 | 160.5 / 117.0 | +2.3 | +1.7% | 317.2 → 332.6 | 33.6 → 37.1 |
| Q4 | 117.9 / 108.4 | 97.8 / 103.9 | -12.3 | -10.9% | 294.3 → 273.1 | 25.9 → 19.7 |
| Q5 | 251.1 / 253.1 | 340.9 / 320.6 | +78.7 | +31.2% | 398.5 → 394.3 | 30.7 → 36.5 |
| Q6 | 75.8 / 74.9 | 115.8 / 69.1 | +17.1 | +22.7% | 235.6 → 240.5 | 18.5 → 17.4 |
| Q7 | 169.6 / 110.0 | 159.8 / 129.6 | +4.9 | +3.5% | 351.5 → 344.7 | 31.7 → 31.8 |
| Q8 | 250.1 / 174.7 | 228.3 / 178.5 | -9.0 | -4.2% | 415.0 → 377.9 | 35.6 → 39.4 |
| Q9 | 430.5 / 458.5 | 356.5 / 502.7 | -14.9 | -3.4% | 507.7 → 485.2 | 52.9 → 56.5 |
| Q10 | 543.4 / 542.4 | 571.5 / 567.1 | +26.4 | +4.9% | 604.0 → 550.3 | 44.0 → 45.8 |
| Q11 | 60.6 / 54.4 | 56.9 / 58.4 | +0.1 | +0.3% | 247.9 → 270.7 | 20.5 → 20.9 |
| Q12 | 161.2 / 172.4 | 122.6 / 105.8 | -52.6 | -31.5% | 305.7 → 309.1 | 26.7 → 25.3 |
| Q13 | 329.1 / 321.3 | 293.4 / 362.2 | +2.6 | +0.8% | 376.3 → 393.4 | 36.9 → 40.6 |
| Q14 | 133.8 / 124.5 | 126.9 / 148.0 | +8.3 | +6.4% | 303.5 → 332.2 | 22.0 → 23.3 |
| Q15 | 81.9 / 66.2 | 90.7 / 74.2 | +8.3 | +11.3% | 263.6 → 280.1 | 21.2 → 20.0 |
| Q16 | 193.2 / 195.2 | 156.8 / 207.8 | -11.9 | -6.1% | 335.8 → 374.9 | 20.0 → 20.6 |
| Q17 | 234.9 / 237.4 | 237.5 / 201.3 | -16.8 | -7.1% | 392.4 → 419.7 | 32.4 → 31.5 |
| Q18 | 254.1 / 482.9 | 478.3 / 399.4 | +70.3 | +19.1% | 472.2 → 531.8 | 35.8 → 41.4 |
| Q19 | 171.6 / 138.6 | 157.0 / 124.2 | -14.5 | -9.3% | 345.9 → 331.0 | 30.9 → 36.1 |
| Q20 | 191.2 / 202.4 | 229.0 / 270.6 | +53.0 | +26.9% | 418.4 → 442.8 | 26.4 → 29.0 |
| Q21 | 460.1 / 365.9 | 409.3 / 377.8 | -19.5 | -4.7% | 548.3 → 556.0 | 56.7 → 56.9 |
| Q22 | 98.6 / 117.4 | 90.0 / 91.5 | -17.2 | -16.0% | 282.4 → 270.9 | 20.1 → 20.1 |

Across the two pairs, Q12 was 23.9% and 38.6% faster when warm. Both comparisons use A as the baseline. C's mean warm total for all 22 queries rose 2.5% (2.6% and 2.4% separately). The first-action total rose 1.6% on average. Worker CPU fell 2.6% and DuckDB's warm total rose 4.1%. These figures do not establish an overall speedup.

Q2, Q5, Q10, Q15 and Q20 took longer in both pairs. Q5 added 78.7 ms and Q20 added 53.0 ms on average. Their worker CPU rose from 381 to 485 ms and from 258 to 352 ms, respectively. Both kept the same buffered row counts. Q18's 224 ms loss in the first pair reversed to an 84 ms improvement. Q8 and Q16 also changed direction. No timings were dropped.

### Repeating the slower queries

We reran all five queries that lost in both suites, with Q12 as a control. We used C, A, A, C and seven warm actions each.

| Query | A warm | C warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q5 | 284.9 / 172.7 | 156.3 / 271.7 | -14.8 | -6.5% | 328.8 → 346.2 | 26.7 → 26.9 |
| Q20 | 227.2 / 216.7 | 190.3 / 238.1 | -7.7 | -3.5% | 389.1 → 376.0 | 23.2 → 23.8 |
| Q10 | 488.3 / 487.0 | 532.5 / 419.1 | -11.8 | -2.4% | 492.6 → 467.7 | 38.0 → 39.7 |
| Q15 | 65.6 / 59.3 | 60.0 / 54.1 | -5.4 | -8.6% | 225.1 → 250.8 | 16.5 → 15.5 |
| Q2 | 122.8 / 182.4 | 146.7 / 129.1 | -14.7 | -9.6% | 316.8 → 342.6 | 15.0 → 15.8 |
| Q12 | 138.2 / 116.6 | 118.0 / 107.3 | -14.7 | -11.6% | 278.2 → 277.1 | 20.2 → 20.3 |

| Query | Arrow build rows | Worker CPU ms | Worker MiB | GC pause ms | State MiB | Written MiB | Peak live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 19,176 → 19,176 | 375.2 → 490.0 | 16.72 → 16.75 | 40.4 → 48.6 | 4.40 → 4.40 | 0.0 → 0.0 | 0.0 → 0.0 | 487.1 → 490.6 |
| Q20 | 136,486 → 136,486 | 361.2 → 326.4 | 69.11 → 69.11 | 9.7 → 8.8 | 31.27 → 31.27 | 0.0 → 0.0 | 0.0 → 0.0 | 535.6 → 538.8 |
| Q10 | 51,742 → 51,742 | 526.2 → 536.9 | 78.86 → 78.85 | 39.9 → 38.2 | 26.06 → 26.06 | 0.0 → 0.0 | 0.0 → 0.0 | 609.6 → 604.5 |
| Q15 | 2,500 → 2,500 | 103.0 → 99.4 | 8.17 → 8.17 | 11.8 → 12.7 | 19.55 → 19.55 | 0.0 → 0.0 | 0.0 → 0.0 | 465.2 → 480.1 |
| Q2 | 957 → 1,148 | 159.8 → 146.0 | 40.23 → 40.17 | 33.1 → 25.4 | 19.64 → 19.64 | 0.0 → 0.0 | 0.0 → 0.0 | 481.1 → 522.0 |
| Q12 | 0 → 7,765 | 205.6 → 213.3 | 5.05 → 3.11 | 15.1 → 11.8 | 3.09 → 1.33 | 0.0 → 0.0 | 0.0 → 0.0 | 470.6 → 459.9 |

All five queries averaged lower warm times on C in the longer runs. Only Q15 and the Q12 control were faster in both orders. Q12 averaged 11.6% faster. Q2, Q5, Q10 and Q20 changed direction. Q5 ranged from 45.1% faster to 57.3% slower, and its worker CPU rose 30.6% on average. Q5 had the same count of buffered rows and nearly identical allocation.

Repeat the full suites and Q5 on dedicated cores with identical-wheel controls. Separate scan, probe, GC and scheduling time before attributing the extra CPU to a change in the join.

## Batch size experiment

The [driver](tpch.md#setup) and [matrix runner](run_tpch_matrix.py) now both accept `--batch-size`. Each report records the value. The [comparator](compare-tpch.md) requires a match unless the caller allows `batch_size`. We kept C fixed and changed only that control. We used 8,192, 32,768, 32,768, 8,192 at SF 1 with three warm actions. The smaller scale used the opposite order with five warm actions. Q12 joined the smaller series to check the effect of changing the filter's input boundaries.

The larger logical batch can enable [parallel probes](../../src/QEngine/Operators/Joins/ParallelJoinProbe.cs) if the physical batch still has at least 32,768 rows, the integer lookup has enough keys and scratch fits. Filtering can reduce actual batch sizes. Other operators also use the setting, so a change in elapsed time alone cannot show that parallel probing ran.

| SF | Query | 8,192 warm | 32,768 warm | Delta ms | Change | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Q17 | 1,389.0 / 1,152.8 | 967.9 / 820.1 | -376.9 | -29.7% | 1,279.7 → 854.8 | 83.4 → 81.7 |
| 1 | Q9 | 1,582.1 / 1,771.8 | 1,619.3 / 1,994.5 | +129.9 | +7.7% | 2,690.9 → 2,407.6 | 179.1 → 172.7 |
| 0.25 | Q17 | 219.5 / 183.7 | 183.9 / 139.6 | -39.9 | -19.8% | 375.9 → 372.8 | 34.5 → 29.5 |
| 0.25 | Q9 | 480.7 / 500.4 | 380.7 / 316.1 | -142.2 | -29.0% | 503.5 → 410.1 | 56.0 → 62.0 |
| 0.25 | Q12 | 131.8 / 131.0 | 139.2 / 165.3 | +20.8 | +15.9% | 299.2 → 307.4 | 31.8 → 26.6 |

| SF | Query | CPU ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Written MiB | Live spill MiB | Tree RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Q17 | 1,366.6 → 1,864.5 | 73.8 → 70.9 | 42.6 → 46.8 | 42.0 → 38.5 | 35.4 → 35.4 | 0.0 → 0.0 | 0.0 → 0.0 | 496.8 → 563.5 |
| 1 | Q9 | 2,385.6 → 2,315.0 | 459.3 → 442.7 | 99.4 → 79.8 | 106.5 → 70.0 | 24.2 → 24.2 | 100.6 → 100.5 | 72.8 → 72.7 | 577.7 → 616.8 |
| 0.25 | Q17 | 310.1 → 262.4 | 39.2 → 39.5 | 4.7 → 6.0 | 6.0 → 6.5 | 29.9 → 29.9 | 0.0 → 0.0 | 0.0 → 0.0 | 526.3 → 546.1 |
| 0.25 | Q9 | 691.9 → 609.2 | 55.3 → 52.6 | 15.5 → 13.8 | 10.0 → 8.0 | 83.5 → 83.5 | 0.0 → 0.0 | 0.0 → 0.0 | 547.1 → 595.7 |
| 0.25 | Q12 | 204.4 → 204.9 | 3.1 → 2.4 | 10.9 → 11.0 | 11.5 → 11.0 | 1.3 → 1.6 | 0.0 → 0.0 | 0.0 → 0.0 | 466.3 → 505.3 |

| SF | Query | Parallel positions | Peak probe workers | Buffered inner rows | Indexed replay rows | Reused index rows | Reused page rows |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Q17 | 0 → 0 | 0 → 0 | 200,000 → 200,000 | 0 → 0 | 0 → 0 | 0 → 0 |
| 1 | Q9 | 0 → 0 | 0 → 0 | 20,689 → 20,689 | 2,300,000 → 2,300,000 | 0 → 0 | 0 → 0 |
| 0.25 | Q17 | 0 → 0 | 0 → 0 | 50,000 → 50,055 | 0 → 0 | 0 → 0 | 917,504 → 917,504 |
| 0.25 | Q9 | 0 → 0 | 0 → 0 | 580,178 → 580,178 | 0 → 0 | 0 → 0 | 0 → 0 |
| 0.25 | Q12 | 0 → 0 | 0 → 0 | 7,765 → 7,765 | 0 → 0 | 0 → 0 | 0 → 0 |

At SF 1 larger batches lowered Q17 warm time in both orders (30.3% and 28.9%) but increased worker CPU 36.4% on average. Q9 took 2.4% and 12.6% longer. Peak RSS rose on both queries. On the busiest sibling of a pinned core, activity reached 32%, 99.7%, 100% and 100% across the series. The shared cores limit conclusions about latency.

Neither size activated parallel probes. At SF 1, Q9 spilled the 800,000-row partsupp and 1,500,000-row orders builds into eight partitions each. The three resident builds had at most 10,664 rows, below the 16,384-key threshold. The wider batches cut allocated memory by 16.6 MiB but saved only about 0.14 MiB of spill writes. The existing replay indexes still covered all 2.3 million build rows. The [parallel configuration](../../src/QEngine/Operators/Joins/JoinSpill.cs) does not reuse index buffers between partitions.

On the smaller input, larger batches helped Q17 and Q9 in both orders. Both had lower worker CPU on average. Q12 took 15.9% longer despite allocating 22.6% less, and peak state rose 20.0%. Keep 8,192 as the default. Separate the cost of changing batch boundaries from the eligibility of a particular join before tuning the probe threshold.

### Compressed column sizes

We regenerated the Parquet inputs, matched each file's SHA-256 and summed `total_compressed_size` from the footer for every projected column chunk. Each repeated column contributes once per decode. For Q17 we excluded the shared columns in complete groups covered by `parquetPageReuseRows`. We checked the resulting chunk counts against `parquetColumnChunksRead` in each profile. This estimates the compressed payload represented by the decoded chunks. It excludes file headers, footer work, read-ahead and filesystem cache effects. It cannot establish actual bytes fetched from storage.

| SF | Query | Chunks | Compressed bytes | Complete groups with shared columns | Compressed bytes avoided |
| --- | --- | --- | --- | --- | --- |
| 1 | Q17 | 941 → 941 | 97,551,870 → 97,551,870 | 0 → 0 | 0 → 0 |
| 1 | Q9 | 1,289 → 1,289 | 118,922,507 → 118,922,507 | 0 → 0 | 0 → 0 |
| 0.25 | Q17 | 180 → 180 | 18,315,769 → 18,315,769 | 28 → 28 | 4,562,612 → 4,562,612 |
| 0.25 | Q9 | 329 → 329 | 25,633,365 → 25,633,365 | 0 → 0 | 0 → 0 |
| 0.25 | Q12 | 254 → 254 | 12,698,806 → 12,698,806 | 0 → 0 | 0 → 0 |

At SF 0.25 both sizes reused 917,504 Q17 rows. The prefix covered 28 whole groups, avoided 56 chunk decodes and removed 4,562,612 bytes from a projected total of 22,878,381 (19.9%). The other projected columns still required decoding. At SF 1 both profiles bypassed page reuse. The 941 chunks represent 97,551,870 compressed bytes. Of those, one extra read of the two shared columns accounts for 32,750,825 bytes. Use this as an upper bound for a follow-up, taking retained Arrow memory and CPU into account.

Q9 had no repeated projections to subtract. Its compressed input and the separate spill volume measure different work. Q12 also read the same columns at both batch sizes.

## Builds and verification

All packages were version `0.90.0` on Linux x64. The installed self-contained wheels used .NET SDK 11.0.100 and CPython 3.12.3 with PyArrow 26.0.1, DuckDB 2.0.0 and its packaged TPC-H extension 2.0.0. P and A are the installations labeled A and C in the [previous study](range-replay-and-filters.md#build-identities-and-checks). D was built from a temporary source export of `32bbfad` with only `FilterKernel.cs` and `FilterKernel.String.cs` restored from `6c4c902`.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| P | `72ca50f` | `479419c11a922a9b1513889014f4043e8eb62c0655e648487e65307397d7486a` |
| A | `2562465` | `9295cb63c1a7b8b78ecac77fbc6d2d7051a65ab47e27a3bac1fd4e1372906516` |
| D | `32bbfad (diagnostic)` | `becd3984f70b1e892ea7b47cdde594c377b3d9ca0e070114d43a8d122c14b968` |
| B | `3918278` | `b0d0df3df687634cc4c93be173ed9b784cff25ad534c87e72d47bcbbc721b7db` |
| C | `7a69a46` | `a0f8f91ba11e4860860d6fcc6bae7903b3444b8edeb959587f68d6506787771b` |

All 38 installed-wheel reports passed. We compared 202 query results across 25 combinations of query and scale. Each engine ran 1,340 timed actions. Within each series we checked input identities, query text, settings and typed ordered results using the [artifact comparator](compare-tpch.md). Each query agreed with DuckDB. No profile exceeded the configured state or spill byte limits. All returned to zero live spill and zero tracked memory.

All data tests ran with [loopback-only networking](../../scripts/iceberg/offline.sh), disposable inputs and no production tables. We used a shared AMD Ryzen Threadripper 3970X with four execution lanes, four Parquet readers and four DuckDB threads. This was a single machine with warm filesystem caches possible. The measurements are TPC-H-derived and carry no audited score. The usual QEngine limits were 256 MiB of tracked memory, 1,000,000 state rows and 1 GiB of spill. DuckDB used a 512 MB memory setting with a different accounting scope.

The [supervisor](../../scripts/ci/watch_resources.py) used 100 ms sampling and floors of 18 GiB available RAM and 20 GiB free disk. The lowest samples across supervised runs were 86.2 GiB and 455.3 GiB respectively. The revised engine passed 2,609 native tests, 841 selected installed-wheel tests including the local PySpark join oracle, 195 benchmark tests, Ruff lint and format checks and both mypy profiles.

## Reproduction

Follow the [locked setup and supervised run helper](baseline-2026-12-21.md#reproduction) and the [trial function](scale-2026-12-22.md#reproduction) using the driver at `0a6cf27`. Use a new `OUT` and set `P`, `A`, `D`, `B` and `C` to the absolute paths of the Python executables of the five installations. Replace the core IDs with physical cores available on your host.

The helper uses `p` for P, `b` for A and `t` for the shell variable `B`. A temporary assignment changes the candidate only for one invocation. Add `j) flags+=(--batch-size 32768) ;;` before the catch-all in the helper's `case` statement. For `j`, the helper already initializes `py` to `$B`. Read the codes in order. Compare reports within a series, allowing only `batch_size` for `sizing` and `resident`.

```bash
B="$D" trial isolate 27,6,24,12 0.25 bttb 9 12,8,16,19
trial before 20,12,15,6 0.25 pbbp 11 12,19
trial focus 10,16,30,7 0.25 bttb 9 12,2,18,8,16
B="$C" trial final 1,19,26,0 0.25 bttb 9 12,2,18,8,16
B="$C" trial cap 3,1,10,4 0.25 tb 5 12 --max-state-rows 4096
B="$C" trial large 0,23,22,19 1.0 tbbt 5 12
B="$C" trial suite 13,22,18,1 0.25 bt 3 all
B="$C" trial reverse 21,3,18,1 0.25 tb 3 all
B="$C" trial sizing 25,11,27,29 1.0 tjjt 3 17,9
B="$C" trial resident 17,15,8,24 0.25 jttj 5 17,9,12
B="$C" trial confirm 30,31,28,26 0.25 tbbt 7 5,20,10,15,2,12
```

The [driver](tpch.py) uses one generation thread, 32,768-row Snappy groups and identical SQL within each series. For Q12's batch distribution, run the lineitem filter from the recorded SQL against `read_parquet('lineitem.parquet', file_row_number=true)`. Group the retained rows by `file_row_number // 8192`. The full row groups are exact multiples of that batch size.

For the compressed sizes, use `pyarrow.parquet.read_metadata` on each regenerated file. Count every occurrence of a projected field, including columns used only by filters. Q9 reads six lineitem, two part, three partsupp, two orders, two supplier and two nation columns. Q12 reads five lineitem and two orders columns. Q17 reads three part columns, `l_extendedprice` once, and `l_partkey` and `l_quantity` twice except for the shared prefix. Subtract shared columns only for consecutive groups whose row counts sum to the reuse counter. Do not subtract the price column.
