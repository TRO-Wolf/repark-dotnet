# Separating the PR comparison from the Q21 change

**Keep the Q21 bitmap and leave the hash path, reader defaults and runtime settings alone.** In the full suite the follow-up PR cut the sum of warm medians by 13.1% at SF 0.25. The bitmap alone moved it by +0.5%. None of the suspected Q10, Q4, Q9 or Q5 timing losses cleared the unchanged-wheel range in both orders of the focused run. The Q10 memory experiment addresses a separate, repeatable cost.

All 376 query comparisons against DuckDB passed in 36 historical reports, covering 44 query and scale combinations. We checked 2,476 timed actions per engine and 512 separate QEngine profile executions. Tracked memory and spill returned to zero. The [new structural schema comparison](compare-tpch.md) applies to the subsequent [candidate measurements](composite-admission-and-decoder.md). The historical reports do not contain that evidence.

## How to read the results

We compared the query engines in [#75](https://github.com/TRO-Wolf/repark-dotnet/pull/75) and [#76](https://github.com/TRO-Wolf/repark-dotnet/pull/76) separately from the [previous bitmap comparison](bitmap-and-readers.md). Both PRs then targeted `main`. The 30-commit follow-up includes many earlier changes to Parquet, joins, grouping and sorting.

| Label | Engine in the installed Release wheel | Revision being evaluated |
| --- | --- | --- |
| A and D | `b142f44` | #75 at `50b4660` |
| B and E | `a88840c` | Immediately before the bitmap change |
| C | `a98f0b8` | #76 at `32fdc82` |

D and E are independent installations of the corresponding A and B wheels. We checked the runtime trees against the PR heads. Their intervening commits changed only tests and documentation. The package version alone cannot identify the builds.

At SF 0.25, each ten-invocation series ran in A B D E C C E D B A order. This gives two pairs in opposite orders for A versus C, B versus C, A versus D and B versus E. The two comparisons share the C measurements. They do not provide independent replications. Each invocation regenerated its inputs and started a fresh session for each query.

Warm time is the median per session. Changes compare the arithmetic means of those medians. Slashes separate sessions or individual pair changes. Arrows follow the wheel order in the timing table. Cold is the initial action, excluding setup. First pull and through Arrow are cumulative warm timings. Python conversion follows Arrow. Times are milliseconds.

The control column is the larger absolute percentage difference in the two unchanged-wheel pairs for that query. A signal requires both comparison pairs to exceed that difference in the same direction. Mixed results include small or reversed changes. This is a screening rule on a shared host. It does not provide statistical confidence. Check the longer sessions before investigating a loss.

The usual profiles run after the timed actions. CPU, JIT compilation, GC pauses and managed allocation are process-wide means across profiles. State and sampled process-tree RSS are maxima. RSS includes Python. Spill is mean MiB written. Operator self time excludes children but includes waits. Operator allocation covers only the driving thread.

## Serial comparison

At SF 0.1 we ran all 22 queries on one physical core without spill. Each query had three warm actions and one separate profile. The order was A C C A. We did not estimate the unchanged-wheel range for this smoke test.

| Metric | A | C | Delta | Change |
| --- | --- | --- | --- | --- |
| Warm medians, ms | 1,497.7 / 1,469.0 | 1,557.6 / 1,509.0 | +49.9 | +3.4% |
| First actions, ms | 5,635.0 / 5,390.0 | 5,728.7 / 5,417.9 | +60.7 | +1.1% |
| DuckDB warm medians, ms | 612.5 / 603.6 | 625.1 / 608.7 | +8.9 | +1.5% |
| Worker CPU, ms | 1,531.6 / 1,494.7 | 1,594.6 / 1,487.0 | +27.6 | +1.8% |
| Worker allocation, MiB | 291.8 / 291.9 | 308.1 / 308.2 | +16.3 | +5.6% |
| GC pauses, ms | 188.1 / 165.9 | 203.0 / 178.0 | +13.5 | +7.6% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | +0.0 | — |

Q11 allocated 2.45 MiB more and Q17 allocated 13.78 MiB more. The additional cached projection work coincided with fewer column chunks read, from 25 to 16 on Q11 and 98 to 60 on Q17. Q17 reported 600,572 reused rows on C and zero on A. Compare these observations with the four-core, spill-enabled results below.

## Full suite at SF 0.25

Here and in the focused series we pinned four physical cores, allowed four execution lanes and four Parquet readers, and used four DuckDB threads. Logical batches were 8,192 rows. The engine allowed 256 MiB of tracked state, one million state rows and 1 GiB of spill. DuckDB used 512 MB. There were three warm actions and one profile per query in the full suite. Totals sum individual query results.

| Metric | A | C | Delta | Change |
| --- | --- | --- | --- | --- |
| Warm medians, ms | 5,802.3 / 5,396.4 | 4,845.8 / 4,883.4 | -734.7 | -13.1% |
| First actions, ms | 9,252.7 / 8,461.3 | 8,413.7 / 8,424.2 | -438.0 | -4.9% |
| DuckDB warm medians, ms | 773.8 / 681.8 | 755.7 / 803.6 | +51.9 | +7.1% |
| Worker CPU, ms | 8,670.5 / 8,336.2 | 6,717.7 / 7,447.3 | -1,420.9 | -16.7% |
| Worker allocation, MiB | 805.5 / 805.7 | 735.1 / 735.2 | -70.4 | -8.7% |
| GC pauses, ms | 541.7 / 470.2 | 456.1 / 521.3 | -17.3 | -3.4% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | +0.0 | — |

| Query | A warm | C warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | 145.9 / 158.2 | 190.7 / 152.5 | +19.6 | +12.9% | +30.7% / -3.6% | 22.5% | mixed | 343.4 → 339.8 | 41.4 → 33.6 |
| Q2 | 244.2 / 157.8 | 197.1 / 167.8 | -18.6 | -9.2% | -19.3% / +6.3% | 48.6% | mixed | 347.0 → 357.9 | 18.9 → 21.0 |
| Q3 | 183.8 / 133.7 | 133.8 / 168.7 | -7.5 | -4.7% | -27.2% / +26.2% | 19.0% | mixed | 329.1 → 344.1 | 33.6 → 40.6 |
| Q4 | 112.5 / 95.5 | 105.9 / 120.3 | +9.1 | +8.8% | -5.9% / +26.0% | 25.6% | mixed | 273.7 → 287.6 | 19.0 → 23.1 |
| Q5 | 273.8 / 294.5 | 314.0 / 338.7 | +42.2 | +14.9% | +14.7% / +15.0% | 13.6% | slower | 401.0 → 414.3 | 35.8 → 41.8 |
| Q6 | 102.4 / 81.3 | 89.2 / 83.4 | -5.5 | -6.0% | -12.9% / +2.7% | 14.7% | mixed | 286.9 → 278.2 | 17.1 → 17.8 |
| Q7 | 215.1 / 180.9 | 211.4 / 142.8 | -20.9 | -10.6% | -1.7% / -21.1% | 41.3% | mixed | 404.3 → 376.3 | 49.3 → 45.5 |
| Q8 | 224.0 / 208.9 | 206.5 / 247.4 | +10.5 | +4.8% | -7.8% / +18.4% | 21.0% | mixed | 407.4 → 454.6 | 38.9 → 59.2 |
| Q9 | 480.7 / 460.0 | 419.9 / 527.0 | +3.1 | +0.7% | -12.6% / +14.6% | 11.5% | mixed | 506.1 → 511.5 | 52.2 → 59.5 |
| Q10 | 702.1 / 609.6 | 553.9 / 488.4 | -134.7 | -20.5% | -21.1% / -19.9% | 3.0% | faster | 596.9 → 567.2 | 48.9 → 46.1 |
| Q11 | 76.9 / 68.0 | 58.7 / 71.0 | -7.6 | -10.5% | -23.7% / +4.5% | 9.8% | mixed | 260.7 → 288.1 | 20.2 → 27.4 |
| Q12 | 216.2 / 140.1 | 212.2 / 120.4 | -11.8 | -6.6% | -1.8% / -14.0% | 28.2% | mixed | 335.3 → 360.1 | 29.3 → 26.3 |
| Q13 | 428.7 / 288.9 | 320.9 / 317.3 | -39.7 | -11.1% | -25.1% / +9.8% | 29.4% | mixed | 420.4 → 420.5 | 42.6 → 43.0 |
| Q14 | 135.7 / 121.0 | 159.2 / 131.1 | +16.8 | +13.1% | +17.4% / +8.3% | 12.1% | mixed | 307.0 → 320.8 | 25.3 → 26.4 |
| Q15 | 103.8 / 90.9 | 97.7 / 99.6 | +1.3 | +1.3% | -5.9% / +9.6% | 8.4% | mixed | 303.3 → 284.7 | 17.8 → 17.8 |
| Q16 | 190.2 / 228.0 | 255.7 / 192.0 | +14.8 | +7.1% | +34.4% / -15.8% | 21.4% | mixed | 335.4 → 347.5 | 23.9 → 22.6 |
| Q17 | 742.5 / 647.1 | 213.7 / 223.9 | -476.0 | -68.5% | -71.2% / -65.4% | 27.7% | faster | 885.8 → 418.0 | 33.1 → 38.4 |
| Q18 | 339.0 / 490.3 | 301.6 / 340.3 | -93.7 | -22.6% | -11.0% / -30.6% | 22.2% | mixed | 487.5 → 512.3 | 41.4 → 42.9 |
| Q19 | 143.8 / 135.2 | 166.1 / 133.5 | +10.3 | +7.4% | +15.5% / -1.3% | 8.8% | mixed | 344.8 → 350.1 | 32.6 → 31.9 |
| Q20 | 285.3 / 294.8 | 201.0 / 268.8 | -55.1 | -19.0% | -29.6% / -8.8% | 8.4% | faster | 461.5 → 417.0 | 31.2 → 32.6 |
| Q21 | 366.2 / 431.2 | 333.0 / 445.4 | -9.5 | -2.4% | -9.1% / +3.3% | 29.3% | mixed | 543.6 → 503.3 | 53.4 → 60.7 |
| Q22 | 89.6 / 80.7 | 103.7 / 103.0 | +18.3 | +21.4% | +15.8% / +27.7% | 23.4% | mixed | 275.9 → 265.1 | 22.0 → 21.7 |

The warm total fell 13.1% across the PRs. DuckDB's total rose 7.1% in the same sessions. Worker allocation fell 8.7%. Q17, Q10 and Q20 were faster than their controls in both orders. Q17 accounted for 476 ms of the 735 ms average reduction. Column chunks fell from 236 to 180 and 917,504 rows came from reused columns. Its tracked peak rose from 21.1 to 29.9 MiB. At this scale the additional state coincided with a much larger time saving than at SF 0.1.

Q5 was the one slower query to exceed the control in both orders, by a narrow margin. The two increases were 14.7% and 15.0%, against a 13.6% control difference. Q9 changed direction, ending 3.1 ms higher on average while allocation fell from 69.5 to 55.3 MiB. There was no spill in the suite, so it cannot measure large-partition replay.

### Isolating the bitmap change

The following comparison holds the earlier join, scan and aggregation changes constant. B and E are the unchanged controls. Only Q21 finished a compact build as a bitmap.

| Query | B warm | C warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | 166.4 / 158.2 | 190.7 / 152.5 | +9.3 | +5.7% | +14.6% / -3.6% | 3.9% | mixed | 380.0 → 339.8 | 34.2 → 33.6 |
| Q2 | 163.5 / 164.9 | 197.1 / 167.8 | +18.3 | +11.1% | +20.6% / +1.8% | 16.8% | mixed | 381.7 → 357.9 | 23.8 → 21.0 |
| Q3 | 146.7 / 126.5 | 133.8 / 168.7 | +14.7 | +10.7% | -8.8% / +33.4% | 25.9% | mixed | 336.3 → 344.1 | 45.8 → 40.6 |
| Q4 | 118.4 / 112.4 | 105.9 / 120.3 | -2.3 | -2.0% | -10.5% / +7.0% | 82.2% | mixed | 272.8 → 287.6 | 21.5 → 23.1 |
| Q5 | 346.3 / 231.2 | 314.0 / 338.7 | +37.6 | +13.0% | -9.3% / +46.5% | 56.3% | mixed | 410.3 → 414.3 | 35.8 → 41.8 |
| Q6 | 108.9 / 81.1 | 89.2 / 83.4 | -8.7 | -9.1% | -18.1% / +2.9% | 37.1% | mixed | 287.6 → 278.2 | 20.3 → 17.8 |
| Q7 | 148.1 / 135.9 | 211.4 / 142.8 | +35.1 | +24.7% | +42.7% / +5.0% | 41.6% | mixed | 379.8 → 376.3 | 40.1 → 45.5 |
| Q8 | 248.3 / 240.4 | 206.5 / 247.4 | -17.4 | -7.1% | -16.9% / +2.9% | 14.7% | mixed | 413.7 → 454.6 | 40.6 → 59.2 |
| Q9 | 549.4 / 494.8 | 419.9 / 527.0 | -48.7 | -9.3% | -23.6% / +6.5% | 12.6% | mixed | 558.1 → 511.5 | 56.6 → 59.5 |
| Q10 | 537.4 / 585.8 | 553.9 / 488.4 | -40.4 | -7.2% | +3.1% / -16.6% | 18.2% | mixed | 553.0 → 567.2 | 41.8 → 46.1 |
| Q11 | 67.9 / 58.0 | 58.7 / 71.0 | +1.9 | +3.1% | -13.5% / +22.5% | 39.9% | mixed | 272.8 → 288.1 | 22.2 → 27.4 |
| Q12 | 141.3 / 122.0 | 212.2 / 120.4 | +34.7 | +26.3% | +50.2% / -1.3% | 37.4% | mixed | 315.0 → 360.1 | 26.1 → 26.3 |
| Q13 | 352.0 / 302.1 | 320.9 / 317.3 | -8.0 | -2.4% | -8.8% / +5.0% | 11.4% | mixed | 356.8 → 420.5 | 43.8 → 43.0 |
| Q14 | 121.7 / 120.5 | 159.2 / 131.1 | +24.0 | +19.9% | +30.9% / +8.7% | 7.6% | slower | 334.3 → 320.8 | 27.1 → 26.4 |
| Q15 | 106.1 / 68.8 | 97.7 / 99.6 | +11.2 | +12.8% | -7.9% / +44.7% | 20.3% | mixed | 270.8 → 284.7 | 25.3 → 17.8 |
| Q16 | 211.7 / 255.0 | 255.7 / 192.0 | -9.5 | -4.1% | +20.8% / -24.7% | 15.1% | mixed | 326.6 → 347.5 | 21.0 → 22.6 |
| Q17 | 216.6 / 247.6 | 213.7 / 223.9 | -13.3 | -5.7% | -1.3% / -9.6% | 24.5% | mixed | 398.8 → 418.0 | 35.4 → 38.4 |
| Q18 | 333.5 / 326.5 | 301.6 / 340.3 | -9.1 | -2.7% | -9.6% / +4.2% | 35.5% | mixed | 524.9 → 512.3 | 47.6 → 42.9 |
| Q19 | 146.3 / 129.1 | 166.1 / 133.5 | +12.1 | +8.8% | +13.5% / +3.3% | 20.3% | mixed | 323.9 → 350.1 | 36.4 → 31.9 |
| Q20 | 260.3 / 223.8 | 201.0 / 268.8 | -7.1 | -2.9% | -22.8% / +20.1% | 15.3% | mixed | 421.5 → 417.0 | 29.2 → 32.6 |
| Q21 | 421.3 / 406.5 | 333.0 / 445.4 | -24.7 | -6.0% | -20.9% / +9.6% | 12.0% | mixed | 518.1 → 503.3 | 59.0 → 60.7 |
| Q22 | 92.6 / 81.3 | 103.7 / 103.0 | +16.4 | +18.9% | +12.0% / +26.8% | 37.0% | mixed | 254.0 → 265.1 | 22.5 → 21.7 |

Against B the warm total changed by +0.5%, compared with the previous +8.1%. Cold time rose 1.5%, allocation fell 1.2% and profiled CPU rose 5.0%. The earlier short-session Q4 increase reversed in one order. The B and E copies of the same wheel differed by as much as 82.2% for Q4. Q14 was the only increase beyond the unchanged-wheel range in both orders.

## Longer sessions

The focused series used 15 warm actions and three profiles per session, running Q10, Q4, Q9, Q5 and Q21 in that order. First compare the PRs.

| Query | A warm | C warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q10 | 375.5 / 353.8 | 338.0 / 401.9 | +5.2 | +1.4% | -10.0% / +13.6% | 3.0% | mixed | 591.0 → 556.9 | 39.2 → 40.3 |
| Q4 | 96.2 / 117.0 | 100.0 / 119.0 | +2.9 | +2.7% | +4.0% / +1.7% | 29.6% | mixed | 272.7 → 285.6 | 20.3 → 19.6 |
| Q9 | 325.0 / 324.7 | 344.2 / 334.9 | +14.7 | +4.5% | +5.9% / +3.1% | 3.6% | mixed | 529.6 → 528.6 | 51.4 → 54.1 |
| Q5 | 266.9 / 312.9 | 315.2 / 268.6 | +2.0 | +0.7% | +18.1% / -14.2% | 7.6% | mixed | 420.9 → 428.5 | 30.3 → 32.1 |
| Q21 | 438.9 / 441.0 | 375.3 / 352.6 | -76.0 | -17.3% | -14.5% / -20.0% | 2.5% | faster | 502.6 → 515.2 | 51.3 → 53.0 |

| Query | CPU ms | JIT ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Tree RSS MiB | Spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q10 | 454.0 → 450.5 | 93.3 → 69.2 | 88.56 → 78.81 | 48.3 → 46.9 | 6.2 → 6.8 | 26.1 → 26.1 | 634.0 → 638.7 | 0.0 → 0.0 |
| Q4 | 154.8 → 225.6 | 7.3 → 23.0 | 16.87 → 16.85 | 6.2 → 7.8 | 6.3 → 6.5 | 6.0 → 6.0 | 491.6 → 483.2 | 0.0 → 0.0 |
| Q9 | 463.1 → 492.8 | 119.2 → 122.7 | 69.43 → 55.30 | 14.5 → 12.9 | 8.5 → 7.0 | 83.5 → 83.5 | 618.1 → 645.7 | 0.0 → 0.0 |
| Q5 | 276.5 → 290.6 | 28.6 → 27.7 | 16.74 → 16.74 | 39.9 → 39.7 | 15.2 → 14.5 | 4.4 → 4.4 | 551.5 → 539.6 | 0.0 → 0.0 |
| Q21 | 489.2 → 422.8 | 101.9 → 76.9 | 195.82 → 155.31 | 39.6 → 38.9 | 4.2 → 4.5 | 51.6 → 49.9 | 651.0 → 647.4 | 0.0 → 0.0 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q10 | 363.2 → 344.5 | 364.5 → 369.7 | 0.192 → 0.213 |
| Q4 | 106.2 → 107.4 | 106.5 → 109.4 | 0.056 → 0.057 |
| Q9 | 324.2 → 338.5 | 324.5 → 339.0 | 0.394 → 0.409 |
| Q5 | 289.1 → 291.4 | 289.8 → 291.8 | 0.080 → 0.081 |
| Q21 | 439.3 → 363.4 | 439.8 → 363.8 | 0.117 → 0.140 |

Now compare the pre-bitmap wheel with C.

| Query | B warm | C warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q10 | 340.2 / 367.0 | 338.0 / 401.9 | +16.4 | +4.6% | -0.6% / +9.5% | 38.0% | mixed | 565.9 → 556.9 | 41.5 → 40.3 |
| Q4 | 113.1 / 172.9 | 100.0 / 119.0 | -33.5 | -23.4% | -11.5% / -31.2% | 42.9% | mixed | 324.2 → 285.6 | 20.5 → 19.6 |
| Q9 | 377.8 / 367.2 | 344.2 / 334.9 | -33.0 | -8.8% | -8.9% / -8.8% | 19.5% | mixed | 524.6 → 528.6 | 58.6 → 54.1 |
| Q5 | 334.2 / 334.8 | 315.2 / 268.6 | -42.6 | -12.7% | -5.7% / -19.8% | 19.8% | mixed | 401.8 → 428.5 | 33.0 → 32.1 |
| Q21 | 406.0 / 403.9 | 375.3 / 352.6 | -41.0 | -10.1% | -7.6% / -12.7% | 6.3% | faster | 533.9 → 515.2 | 54.2 → 53.0 |

| Query | CPU ms | JIT ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Tree RSS MiB | Spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q10 | 460.8 → 450.5 | 83.8 → 69.2 | 78.81 → 78.81 | 45.6 → 46.9 | 6.0 → 6.8 | 26.1 → 26.1 | 622.1 → 638.7 | 0.0 → 0.0 |
| Q4 | 181.1 → 225.6 | 3.0 → 23.0 | 16.85 → 16.85 | 6.8 → 7.8 | 5.7 → 6.5 | 6.0 → 6.0 | 505.1 → 483.2 | 0.0 → 0.0 |
| Q9 | 407.5 → 492.8 | 64.2 → 122.7 | 55.31 → 55.30 | 13.9 → 12.9 | 9.2 → 7.0 | 83.5 → 83.5 | 625.1 → 645.7 | 0.0 → 0.0 |
| Q5 | 253.2 → 290.6 | 22.2 → 27.7 | 16.74 → 16.74 | 38.7 → 39.7 | 13.8 → 14.5 | 4.4 → 4.4 | 545.1 → 539.6 | 0.0 → 0.0 |
| Q21 | 430.3 → 422.8 | 62.2 → 76.9 | 164.27 → 155.31 | 42.5 → 38.9 | 4.5 → 4.5 | 51.6 → 49.9 | 595.6 → 647.4 | 0.0 → 0.0 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q10 | 345.2 → 344.5 | 353.3 → 369.7 | 0.202 → 0.213 |
| Q4 | 142.5 → 107.4 | 142.9 → 109.4 | 0.059 → 0.057 |
| Q9 | 371.8 → 338.5 | 372.1 → 339.0 | 0.395 → 0.409 |
| Q5 | 330.0 → 291.4 | 334.4 → 291.8 | 0.078 → 0.081 |
| Q21 | 404.4 → 363.4 | 404.9 → 363.8 | 0.112 → 0.140 |

The Q5 change across PRs was +18.1% in one order and −14.2% in the other. Q9 rose in both orders, but the second rise of 3.1% was smaller than the 3.6% control difference. Q10 reversed. Q21 was faster in both comparisons. It saved another 8.96 MiB of worker allocation relative to B while the largest observed process-tree RSS rose by 51.8 MiB. The two measurements cover different processes and time windows. The [earlier SF 1 CPU increase](bitmap-and-readers.md) still warrants a dedicated-host check.

The post-action Q4 CPU average rose from 181.1 to 225.6 ms against B, even though the timed median fell in both orders. Each wheel used hash membership for all 344,005 build rows. The data give no reason to change membership selection on this path.

### Q4 and the measurement window

We repeated Q4 with 41 warm actions. We chose the full median as the primary statistic before running, with the first three and last 20 warm actions as diagnostics. This time the order was B E C C E B.

| Query | B warm | C warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q4 | 94.8 / 99.2 | 99.3 / 102.0 | +3.7 | +3.8% | +4.8% / +2.9% | 16.3% | mixed | 272.7 → 272.4 | 16.0 → 16.3 |

| Invocation | First three | Full median | Last 20 | Profiled CPU | GC pause | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- |
| longer0b | 176.7 | 94.8 | 86.3 | 136.29 | 5.90 | 16.84 |
| longer1e | 93.9 | 103.3 | 103.3 | 149.05 | 6.43 | 16.84 |
| longer2c | 121.2 | 99.3 | 97.4 | 145.48 | 6.66 | 16.86 |
| longer3c | 90.0 | 102.0 | 104.0 | 129.68 | 6.01 | 16.84 |
| longer4e | 96.9 | 115.3 | 118.1 | 132.51 | 5.37 | 16.85 |
| longer5b | 89.3 | 99.2 | 90.9 | 138.83 | 6.78 | 16.85 |

The 41-action median rose by 3.8% across builds. Both pair changes were smaller than the 16.3% control. Even within a single B session the initial three-action median of 176.7 ms gave way to 86.3 ms in the last 20 actions. That variation and the reversal versus the 15-action series leave the proposed hash-only change without a timing case.

### Q14 and Q12

Q14 exceeded both unchanged-wheel differences in the short B to C comparison. We added a 15-repeat series in B E C C E B order, with Q12 as a control for buffering. Each session included three separate profiles.

| Query | B warm | C warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q14 | 157.8 / 156.9 | 168.4 / 146.9 | +0.3 | +0.2% | +6.7% / -6.4% | 18.8% | mixed | 304.5 → 315.3 | 20.9 → 25.2 |
| Q12 | 148.8 / 134.7 | 165.2 / 161.1 | +21.4 | +15.1% | +11.0% / +19.6% | 30.1% | mixed | 319.7 → 343.3 | 21.3 → 22.2 |

Q14 reversed between orders. Q12 rose 15.1% on average but the unchanged copies differed by as much as 30.1%. Keep the Q12 control when revisiting buffered builds.

## Matched warm action diagnostics

We repeated the focused sequence in A B C C B A order with a temporary observer in each disposable .NET worker. Each row below covers two sessions of 15 warm actions. Warm compares the original mean of session medians with the instrumented equivalent. The remaining columns average the 30 individual actions. Time is in milliseconds.

For each action the client requested two snapshots over a private local socket, one immediately before starting the timer and one after conversion. The observer used `Stopwatch`, `Process.TotalProcessorTime`, `JitInfo.GetCompilationTime`, `GC.GetTotalPauseDuration` and `GC.GetTotalAllocatedBytes(false)`. We checked PID against the profiled worker and the timer boundaries against every recorded duration. We sampled the runnable delay field from each worker thread's Linux `schedstat` around the snapshots. The observer contributes to CPU and allocation. Times across threads can overlap, so adding the columns cannot reconstruct elapsed time.

| Query and build | Warm plain → observed | Shift | Mean elapsed | CPU | JIT | GC pause | Runnable wait | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q10 A | 364.7 → 358.0 | -1.8% | 398.4 | 645.19 | 154.05 | 48.81 | 163.93 | 88.81 |
| Q10 B | 353.6 → 335.3 | -5.2% | 359.7 | 622.96 | 137.90 | 46.41 | 158.98 | 79.07 |
| Q10 C | 369.9 → 356.7 | -3.6% | 381.5 | 635.19 | 141.26 | 46.51 | 186.45 | 79.08 |
| Q4 A | 106.6 → 114.0 | +6.9% | 121.0 | 195.98 | 24.15 | 6.24 | 69.91 | 16.97 |
| Q4 B | 143.0 → 110.0 | -23.0% | 126.4 | 187.47 | 20.96 | 5.95 | 93.05 | 16.97 |
| Q4 C | 109.5 → 106.9 | -2.4% | 118.0 | 195.17 | 26.60 | 6.80 | 74.59 | 16.97 |
| Q9 A | 324.8 → 355.1 | +9.3% | 370.2 | 585.02 | 135.15 | 13.38 | 207.34 | 69.71 |
| Q9 B | 372.5 → 327.1 | -12.2% | 363.6 | 588.47 | 135.20 | 13.16 | 189.16 | 55.55 |
| Q9 C | 339.6 → 327.5 | -3.6% | 381.9 | 599.14 | 143.46 | 12.56 | 207.39 | 55.56 |
| Q5 A | 289.9 → 282.3 | -2.6% | 291.7 | 442.92 | 93.81 | 47.07 | 169.10 | 16.99 |
| Q5 B | 334.5 → 270.9 | -19.0% | 275.4 | 423.83 | 80.22 | 47.05 | 136.73 | 16.98 |
| Q5 C | 291.9 → 273.8 | -6.2% | 275.8 | 407.95 | 75.62 | 45.79 | 165.12 | 16.98 |
| Q21 A | 440.0 → 418.6 | -4.9% | 435.9 | 620.20 | 157.20 | 39.99 | 217.10 | 196.03 |
| Q21 B | 405.0 → 414.1 | +2.3% | 404.3 | 589.32 | 131.51 | 38.43 | 170.37 | 164.47 |
| Q21 C | 363.9 → 385.4 | +5.9% | 393.1 | 563.81 | 124.94 | 41.03 | 174.58 | 155.51 |

The observer windows covered 450 actions. Their median excess over the client timer was 0.102 ms and the largest was 3.73 ms. We observed 0 thread exits between boundary samples. Runnable wait can miss short-lived threads. Shifts versus plain runs ranged from -23.0% to +9.3%. They include host and run variation. The observer was excluded from all decision timings and shipped code.

For Q9, the six subsequent profiles in these same diagnostic sessions averaged 90.7 ms of JIT time on B and 84.1 ms on C. During the timed warm actions JIT averaged 135.2 and 143.5 ms respectively. Q4 changed even within a session. The first three warm actions on C averaged 3.7 ms of JIT work and the last five averaged 39.0 ms. The separate profiles rounded to 0.0 ms. Profiling later would conceal this pattern.

On Q5, the observed B and C means were almost identical at 275.4 and 275.8 ms. C used less CPU but had more runnable wait summed over threads. The timing shifts between ordinary and observed runs are large enough to prevent a causal conclusion about the scheduler, GC or compilation. Keep the runtime defaults. The temporary observer was a diagnostic aid and is not required to reproduce the uninstrumented comparisons below.

## Reproduction

Use the [locked setup and supervisor](baseline-2026-12-21.md#reproduction) for Linux x64, .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its matching TPC-H extension. Use `tpch.py` and `compare_tpch.py` at `444ca08` for the historical comparisons. These reports predate structural Arrow schema evidence. They verify ordered normalized result values and column names against DuckDB. Never infer decimal precision or integer width from the normalized values alone.

| Builds | Wheel SHA-256 |
| --- | --- |
| A, D | `ddcb13702642186b7a36997620f91ff92deb9f5021d9648a6a2a80742ee89472` |
| B, E | `3efea9cf5900ea1152b8bc030f4a28ae99f6ddf5f8fcab8047f1a7c416e450fa` |
| C | `2ba019b150b796d70d7976bc22839247f6b3acab9dda61ae38935db2727272da` |

Use the [work plan's matrix command](../../docs/analytical-work-plan.md#run-the-first-comparison) for the serial smoke comparison with A and C as baseline and candidate on core 23. For the other series, use the [trial helper](scale-2026-12-22.md#reproduction). Set `A` through `E` to the absolute Python executables in the respective environments. Replace the entire `case` inside the loop with these lines so each letter selects exactly one environment and leaves all controls unchanged.

```bash
case "$step" in
  a) py=$A ;;
  b) py=$B ;;
  c) py=$C ;;
  d) py=$D ;;
  e) py=$E ;;
  *) return 1 ;;
esac
```

Use a clean output directory. Substitute four distinct physical CPUs available on the measurement host. Keep .NET tiering at default. Each driver ran separately under [loopback isolation](../../scripts/iceberg/offline.sh) with generated inputs. The supervisor sampled every 100 ms and reserved 18 GiB available RAM and 20 GiB free disk.

```bash
trial suite 23,5,27,13 0.25 abdeccedba 3 all
trial focus 23,5,27,13 0.25 abdeccedba 15 10,4,9,5,21 --profile-repeats 3
trial longer 23,5,27,13 0.25 becceb 41 4 --profile-repeats 3
trial repeat 23,5,27,13 0.25 becceb 15 14,12 --profile-repeats 3
```

Compare within a series with no control overrides. The shared Threadripper 3970X had separate hardware threads on each physical core. We sampled `/proc/stat` before and after each invocation and took the highest busy percentage on the four siblings, excluding idle and I/O wait. This does not capture all host interference.

| Series | Busiest hardware sibling in invocation order |
| --- | --- |
| suite | 16% / 13% / 10% / 18% / 13% / 14% / 22% / 10% / 6% / 8% |
| focus | 21% / 53% / 9% / 6% / 24% / 25% / 24% / 34% / 15% / 9% |
| longer | 16% / 9% / 8% / 12% / 9% / 8% |
| repeat | 7% / 5% / 24% / 5% / 15% / 5% |
