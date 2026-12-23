# Composite grouping and physical Parquet reads

**Keep the C# change for lower worker allocation.** At SF 0.25 on Q10, it saved 22.16 MiB per execution and removed the ordered tail. At SF 1 it saved 30.02 MiB with the same byte limit. Peak process-tree RSS rose at both scales. Treat the timing changes as exploratory on this shared host. Keep execution lanes, Parquet readers, logical batch size, spill settings and .NET tiering at their current defaults.

## Why this query

The [controlled comparison](paired-pr-controls.md#full-suite-at-sf-025) found no sustained Q10 regression across PRs. Q10 still had the largest gap to DuckDB at SF 0.25, averaging 475 ms in the short four-core suite. It also showed a repeatable source of allocation. In the focused #76 profiles the aggregate accounted for about 38 MiB of allocation on the driving thread. Each execution passed 28,712 joined rows into the aggregate. The engine admitted 4,096 of 9,442 groups and sent 14,731 rows to the ordered reducer. Sorting and gathering those rows costs memory even when spill writes stay at zero.

We set two targets before building the candidate. Halve the rows sent to the ordered reducer and save at least 10 MiB of process-wide allocation per execution at SF 0.25. Preserve every grouping column, the byte allowance, the fraction of state rows, the ordering within each group and the fallback on refusal. Check latency and CPU separately.

## Reading the tables

P is the [Parquet instrumentation](../../docs/operations.md#measure-parquet-pulls-and-waits) build. R is an independent installation of the same wheel. T differs from P only in the [serial admission ceiling](../../docs/adaptive-aggregation.md#serial-bounds-and-shared-semantics) in the runtime. Use A and C as defined in the [historical comparison](paired-pr-controls.md#how-to-read-the-results). All runs here use the structural Arrow check at `b23fcb7`, including reruns of older engines. DuckDB verifies values and column order. Comparisons between QEngine builds additionally verify field names, nullability, width, decimal precision and scale.

Each invocation starts a new session per query. For warm time we report session medians and compare their arithmetic means. The control is the larger absolute change between P and R in the two orders. Require both P to T differences to exceed it in the same direction to flag a timing change. Cold, first pull and Arrow completion use the same definitions as in the [controls](paired-pr-controls.md#how-to-read-the-results). Operator self times exclude children. Only the worker allocation figures include all managed threads. CPU, GC pauses, JIT compilation, allocation and spill written are averages of separate profiles. State and tree RSS are maxima. RSS includes Python and the native process. Warm timings exclude the profiles.

## Q10 at SF 0.25

The order was P R T T R P with nine warm actions and three separate profiles per session. The four-core limits match the [PR comparison](paired-pr-controls.md#full-suite-at-sf-025). Both builds have the same key equality checks and the same bound of one sixteenth of the available bytes, up to 8 MiB. T increases the group ceiling for one decimal SUM over composite keys with an integer first column and at least one string, when compact string grouping is enabled. It still stops at one sixteenth of the state row limit. The first refusal permanently closes admission for new keys.

| Wheel | Warm ms | Resident groups | Resident rows | Overflow rows | Allocated MiB | State MiB | Written MiB | Tree MiB | CPU ms | GC ms | JIT ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P | 436.9 / 467.0 | 4,096 | 13,981 | 14,731 | 78.84 | 26.06 | 0.00 | 629.52 | 520.55 | 42.92 | 82.65 |
| R | 393.9 / 438.3 | 4,096 | 13,981 | 14,731 | 78.81 | 26.06 | 0.00 | 639.82 | 473.64 | 41.17 | 55.77 |
| T | 401.0 / 340.8 | 9,442 | 28,712 | 0 | 56.68 | 21.17 | 0.00 | 641.05 | 412.27 | 30.67 | 43.17 |

| Operator | Self ms | Driving thread allocation, MiB |
| --- | --- | --- |
| joinChain | 94.87 → 112.51 | 24.66 → 24.66 |
| aggregate | 150.59 → 62.86 | 38.16 → 16.08 |
| limit | 2.59 → 3.17 | 0.57 → 0.51 |

Warm time changed -8.2% and -27.0% in the two orders (-17.9% overall). The unchanged-wheel control reached 9.8%. Cold actions averaged 556.3 → 499.6 ms. First pull was 451.2 → 370.3 ms, Arrow completion 451.8 → 370.7 ms and Python conversion 0.171 → 0.177 ms. DuckDB warm medians averaged 39.5 → 38.7 ms.

The reduction of 22.16 MiB per worker execution came almost entirely from the aggregate. Its driving thread allocated 22.08 MiB less while the join chain allocated the same amount. The tracked peak fell by 4.89 MiB. The highest tree RSS rose by 11.54 MiB, so these measurements do not establish a reduction in total resident memory. The smaller time saving fell within the unchanged-wheel control.

### Tight limits

With 32,768 state rows and 64 MiB of tracked memory, both builds stop at 2,048 resident groups. We ran T P P T with three warm actions and one profile per session. This is a fallback check without a separate timing control.

| Wheel | Warm ms | Resident groups | Resident rows | Overflow rows | Allocated MiB | State MiB | Written MiB | Tree MiB | CPU ms | GC ms | JIT ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P | 923.9 / 804.2 | 2,048 | 6,372 | 22,340 | 138.08 | 20.13 | 7.63 | 571.27 | 735.98 | 98.37 | 122.55 |
| T | 777.8 / 843.7 | 2,048 | 6,372 | 22,340 | 138.06 | 20.13 | 7.63 | 569.84 | 1,258.88 | 91.67 | 326.46 |

Warm time changed -15.8% and +4.9% in the two orders (-6.2% overall). Cold actions averaged 913.9 → 866.8 ms. First pull was 863.5 → 810.0 ms, Arrow completion 863.9 → 810.5 ms and Python conversion 0.188 → 0.186 ms. DuckDB warm medians averaged 42.6 → 45.5 ms.

The same 22,340 rows went to ordered reduction in every session. The queries each wrote 8,001,464 bytes across 16 runs and released all tracked state and spill. The warm changes reversed. Profiled CPU rose by 523 ms on average and JIT time rose by 204 ms. These post-action measurements need a longer check before making any timing claim under pressure.

We repeated this configuration with nine warm actions and three separate profiles in P R T T R P order to check the CPU increase.

| Wheel | Warm ms | Resident groups | Resident rows | Overflow rows | Allocated MiB | State MiB | Written MiB | Tree MiB | CPU ms | GC ms | JIT ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P | 594.9 / 655.4 | 2,048 | 6,372 | 22,340 | 138.06 | 20.13 | 7.63 | 621.96 | 779.31 | 118.12 | 215.65 |
| R | 585.8 / 591.8 | 2,048 | 6,372 | 22,340 | 138.06 | 20.13 | 7.63 | 641.08 | 720.53 | 110.21 | 134.03 |
| T | 583.0 / 597.0 | 2,048 | 6,372 | 22,340 | 138.04 | 20.13 | 7.63 | 630.93 | 699.51 | 101.95 | 180.60 |

| Operator | Self ms | Driving thread allocation, MiB |
| --- | --- | --- |
| joinChain | 228.95 → 213.84 | 77.38 → 77.37 |
| aggregate | 159.60 → 120.10 | 44.66 → 44.65 |
| limit | 1.51 → 1.40 | 0.52 → 0.52 |

Warm time changed -2.0% and -8.9% in the two orders (-5.6% overall). The unchanged-wheel control reached 9.7%. Cold actions averaged 987.0 → 935.7 ms. First pull was 624.4 → 589.3 ms, Arrow completion 624.9 → 589.8 ms and Python conversion 0.196 → 0.172 ms. DuckDB warm medians averaged 38.1 → 41.9 ms.

All 18 profiles reproduced the same spill bytes, run count and admission split. The CPU increase did not repeat. CPU averaged 779.31 ms on P and 699.51 ms on T. Both timing differences stayed inside the control. The larger ceiling has no effect at this state row limit.

### Q10 at SF 1

We restored the standard limits, increasing the input size while keeping the four-core CPU mask. This series ran P R T T R P with three warm actions and one profile per session.

| Wheel | Warm ms | Resident groups | Resident rows | Overflow rows | Allocated MiB | State MiB | Written MiB | Tree MiB | CPU ms | GC ms | JIT ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P | 1,374.6 / 1,356.3 | 4,096 | 14,902 | 99,803 | 363.22 | 118.76 | 0.00 | 687.90 | 1,734.06 | 164.52 | 175.62 |
| R | 1,210.8 / 1,447.0 | 4,096 | 14,902 | 99,803 | 363.21 | 118.76 | 0.00 | 719.30 | 1,704.37 | 157.16 | 195.06 |
| T | 1,326.6 / 1,063.3 | 10,435 | 36,656 | 78,049 | 333.20 | 110.30 | 0.00 | 732.41 | 1,627.01 | 140.95 | 168.80 |

| Operator | Self ms | Driving thread allocation, MiB |
| --- | --- | --- |
| joinChain | 347.97 → 362.65 | 86.78 → 86.78 |
| aggregate | 478.72 → 450.49 | 213.59 → 183.59 |
| limit | 3.02 → 2.56 | 1.46 → 1.47 |

Warm time changed -3.5% and -21.6% in the two orders (-12.5% overall). The unchanged-wheel control reached 11.9%. Cold actions averaged 2,400.4 → 2,293.1 ms. First pull was 1,364.7 → 1,194.4 ms, Arrow completion 1,365.2 → 1,194.8 ms and Python conversion 0.166 → 0.174 ms. DuckDB warm medians averaged 98.0 → 94.3 ms.

The input yielded 37,967 groups from 114,705 joined rows. T admitted 10,435 groups before reaching the byte bound, below the 16,384 group ceiling. This kept 21,754 additional rows out of ordered reduction. Worker allocation fell by 30.02 MiB and tracked peak state by 8.46 MiB. Peak process-tree RSS rose by 44.51 MiB. One order stayed inside the timing control. Neither scale supports a release speed claim from the focused pairs.

## Full suite at SF 0.25

We reran all 22 queries in A C P R T T R P C A order. Each had three warm actions and a separate profile. The principal comparison is P versus T. Both use the same SDK, telemetry and typed driver. Totals sum per-query medians for timed actions and per-query means for worker resources.

| Metric | P | T | Delta | Change |
| --- | --- | --- | --- | --- |
| Warm medians, ms | 4,617.1 / 4,276.2 | 4,236.8 / 4,201.0 | -227.8 | -5.1% |
| First actions, ms | 7,658.0 / 7,671.3 | 7,502.3 / 7,696.7 | -65.2 | -0.9% |
| DuckDB warm medians, ms | 695.2 / 673.3 | 694.5 / 679.8 | +2.9 | +0.4% |
| Worker CPU, ms | 7,118.8 / 6,426.4 | 5,980.5 / 6,272.9 | -645.9 | -9.5% |
| Worker allocation, MiB | 735.0 / 735.2 | 713.0 / 713.0 | -22.1 | -3.0% |
| GC pauses, ms | 439.3 / 473.2 | 418.3 / 460.9 | -16.6 | -3.6% |
| Spill written, MiB | 0.0 / 0.0 | 0.0 / 0.0 | +0.0 | — |

| Query | P warm | T warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | 178.0 / 163.8 | 140.3 / 147.3 | -27.1 | -15.8% | -21.2% / -10.0% | 20.4% | mixed | 336.0 → 320.1 | 31.5 → 30.4 | 1.22 → 1.20 |
| Q2 | 213.3 / 149.6 | 174.4 / 217.8 | +14.6 | +8.1% | -18.3% / +45.6% | 27.5% | mixed | 342.7 → 330.7 | 17.8 → 21.0 | 40.14 → 40.14 |
| Q3 | 121.2 / 157.5 | 142.0 / 113.8 | -11.5 | -8.2% | +17.1% / -27.8% | 32.0% | mixed | 314.3 → 312.0 | 32.3 → 33.2 | 48.14 → 48.11 |
| Q4 | 103.5 / 84.2 | 91.9 / 97.1 | +0.6 | +0.7% | -11.2% / +15.3% | 8.6% | mixed | 272.7 → 257.9 | 20.6 → 22.8 | 16.88 → 16.89 |
| Q5 | 325.8 / 303.5 | 298.5 / 232.1 | -49.4 | -15.7% | -8.4% / -23.5% | 15.7% | mixed | 393.1 → 407.9 | 32.5 → 30.3 | 16.75 → 16.74 |
| Q6 | 67.6 / 75.8 | 85.8 / 93.3 | +17.8 | +24.9% | +26.9% / +23.1% | 27.7% | mixed | 245.6 → 238.0 | 17.7 → 20.2 | 0.61 → 0.63 |
| Q7 | 152.4 / 141.1 | 146.3 / 156.7 | +4.7 | +3.2% | -4.0% / +11.1% | 23.3% | mixed | 338.4 → 353.9 | 29.4 → 43.4 | 35.47 → 35.47 |
| Q8 | 218.5 / 198.1 | 210.4 / 199.8 | -3.2 | -1.5% | -3.7% / +0.9% | 6.5% | mixed | 380.8 → 386.4 | 36.8 → 39.8 | 17.43 → 17.46 |
| Q9 | 357.1 / 434.8 | 388.9 / 486.2 | +41.6 | +10.5% | +8.9% / +11.8% | 50.8% | mixed | 474.0 → 516.7 | 50.9 → 55.4 | 55.28 → 55.31 |
| Q10 | 558.7 / 504.1 | 464.5 / 331.5 | -133.4 | -25.1% | -16.9% / -34.3% | 2.7% | faster | 524.6 → 448.8 | 47.3 → 43.7 | 78.85 → 56.72 |
| Q11 | 59.3 / 55.4 | 64.4 / 55.2 | +2.5 | +4.3% | +8.6% / -0.3% | 11.8% | mixed | 246.4 → 241.6 | 21.8 → 21.1 | 12.41 → 12.46 |
| Q12 | 115.6 / 115.0 | 112.1 / 112.3 | -3.0 | -2.6% | -3.0% / -2.3% | 34.6% | mixed | 297.2 → 290.1 | 22.5 → 25.9 | 3.15 → 3.14 |
| Q13 | 284.4 / 235.6 | 278.6 / 254.8 | +6.7 | +2.6% | -2.1% / +8.1% | 21.7% | mixed | 334.3 → 345.4 | 38.6 → 33.9 | 36.17 → 36.16 |
| Q14 | 113.4 / 112.1 | 117.9 / 121.4 | +6.9 | +6.1% | +4.0% / +8.2% | 7.7% | mixed | 311.2 → 303.2 | 25.8 → 23.9 | 14.88 → 14.88 |
| Q15 | 67.8 / 77.3 | 91.2 / 72.4 | +9.3 | +12.8% | +34.7% / -6.4% | 16.4% | mixed | 250.6 → 276.1 | 21.6 → 19.1 | 8.19 → 8.20 |
| Q16 | 145.3 / 244.6 | 150.9 / 252.9 | +7.0 | +3.6% | +3.9% / +3.4% | 7.5% | mixed | 316.6 → 309.8 | 19.9 → 20.2 | 21.86 → 21.83 |
| Q17 | 209.6 / 210.0 | 236.0 / 270.5 | +43.5 | +20.7% | +12.6% / +28.8% | 22.1% | mixed | 388.2 → 365.0 | 30.6 → 29.9 | 39.28 → 39.32 |
| Q18 | 452.9 / 258.7 | 292.6 / 249.9 | -84.6 | -23.8% | -35.4% / -3.4% | 79.9% | mixed | 434.2 → 428.8 | 50.6 → 43.1 | 39.58 → 39.56 |
| Q19 | 202.4 / 136.9 | 135.8 / 133.3 | -35.1 | -20.7% | -32.9% / -2.6% | 38.6% | mixed | 326.4 → 325.1 | 28.5 → 32.2 | 6.42 → 6.41 |
| Q20 | 199.3 / 191.3 | 193.1 / 203.8 | +3.1 | +1.6% | -3.2% / +6.6% | 32.4% | mixed | 408.7 → 403.7 | 28.9 → 29.8 | 69.12 → 69.11 |
| Q21 | 377.8 / 342.0 | 330.5 / 315.9 | -36.7 | -10.2% | -12.5% / -7.6% | 15.5% | mixed | 476.6 → 475.5 | 58.6 → 48.1 | 155.34 → 155.30 |
| Q22 | 93.3 / 85.0 | 90.9 / 82.9 | -2.2 | -2.5% | -2.6% / -2.5% | 14.2% | mixed | 252.0 → 262.5 | 20.1 → 19.8 | 17.95 → 17.97 |

| Query | CPU ms | JIT ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Tree RSS MiB | Spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q10 | 908.6 → 706.3 | 210.6 → 86.9 | 78.85 → 56.72 | 48.9 → 37.6 | 12.5 → 13.0 | 26.1 → 21.2 | 577.5 → 576.1 | 0.0 → 0.0 |
| Q9 | 682.1 → 774.6 | 120.9 → 220.6 | 55.28 → 55.31 | 10.4 → 12.9 | 7.0 → 8.5 | 83.5 → 83.5 | 584.0 → 569.5 | 0.0 → 0.0 |
| Q17 | 295.2 → 303.8 | 10.1 → 4.4 | 39.28 → 39.32 | 4.8 → 8.4 | 6.5 → 8.0 | 29.9 → 29.9 | 520.3 → 509.1 | 0.0 → 0.0 |
| Q21 | 531.1 → 356.4 | 44.4 → 0.0 | 155.34 → 155.30 | 44.6 → 40.3 | 3.5 → 4.5 | 49.9 → 49.9 | 584.9 → 552.0 | 0.0 → 0.0 |
| Q13 | 391.8 → 342.3 | 9.9 → 0.0 | 36.17 → 36.16 | 54.2 → 48.2 | 2.0 → 3.0 | 24.1 → 24.1 | 502.3 → 487.6 | 0.0 → 0.0 |
| Q1 | 281.3 → 278.1 | 0.0 → 0.0 | 1.22 → 1.20 | 15.3 → 16.8 | 25.0 → 25.0 | 0.0 → 0.0 | 477.0 → 465.7 | 0.0 → 0.0 |
| Q12 | 193.6 → 187.9 | 0.0 → 0.0 | 3.15 → 3.14 | 11.0 → 11.2 | 11.0 → 11.5 | 1.3 → 1.3 | 456.2 → 478.8 | 0.0 → 0.0 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q10 | 530.1 → 397.3 | 531.2 → 397.8 | 0.189 → 0.173 |
| Q9 | 395.1 → 436.8 | 395.5 → 437.2 | 0.367 → 0.425 |
| Q17 | 209.3 → 252.8 | 209.7 → 253.2 | 0.058 → 0.062 |
| Q21 | 359.2 → 322.7 | 359.8 → 323.1 | 0.114 → 0.108 |
| Q13 | 259.6 → 266.3 | 260.0 → 266.6 | 0.066 → 0.063 |
| Q1 | 170.3 → 143.2 | 170.8 → 143.7 | 0.128 → 0.130 |
| Q12 | 114.8 → 111.8 | 115.2 → 112.2 | 0.058 → 0.057 |

The sum of warm medians fell 5.1%. Q10 accounted for 133.4 ms of the 227.8 ms difference. It was the only query whose resident group count changed on these builds and the only timing gain to clear the control in both orders. Its 22.13 MiB allocation saving accounts for essentially the entire 22.1 MiB suite reduction. The other timing changes do not establish effects of this patch.

Q17 had the largest increase in milliseconds, 43.5 ms, followed by Q9 at 41.6 ms. Q6 had the largest percentage increase. Q17 made 469 physical pulls over 180 column chunks on both builds. Q9 made 333 pulls and never spilled. The average post-action Q9 JIT time increased by 99.7 ms. Separate profiles cannot attribute the earlier warm times to compilation. None of the slowdowns exceeded the unchanged-wheel control in both orders.

The typed reruns of A and C averaged 5,292.6 and 4,483.8 ms for the suite, respectively. All 220 results matched on schema and values across the ten invocations. The P and C warm totals differed by less than 1% on average, with the same worker allocation to the nearest 0.1 MiB. These sessions do not isolate the cost of profile collection during profiled actions.

### Query increases in both orders

All five queries whose warm medians rose in both orders returned for a longer comparison. The order was P R T T R P with nine warm actions and three profiles per session. The CPU mask and quotas matched the full suite.

| Query | P warm | T warm | Delta ms | Mean change | Per pair | Control | Signal | Cold | DuckDB warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 249.3 / 215.4 | 255.8 / 223.9 | +7.5 | +3.2% | +2.6% / +4.0% | 13.8% | mixed | 386.5 → 394.6 | 32.6 → 25.5 |
| Q9 | 419.5 / 437.7 | 402.1 / 417.5 | -18.8 | -4.4% | -4.2% / -4.6% | 9.9% | mixed | 509.7 → 547.6 | 55.0 → 54.5 |
| Q6 | 80.9 / 85.8 | 80.4 / 70.6 | -7.9 | -9.4% | -0.6% / -17.8% | 7.2% | mixed | 251.3 → 245.6 | 16.6 → 16.7 |
| Q14 | 150.9 / 146.7 | 137.5 / 135.8 | -12.1 | -8.1% | -8.9% / -7.4% | 14.6% | mixed | 322.9 → 291.3 | 22.8 → 21.2 |
| Q16 | 293.8 / 245.9 | 232.2 / 217.9 | -44.8 | -16.6% | -21.0% / -11.4% | 29.4% | mixed | 337.0 → 348.0 | 21.6 → 21.7 |

| Query | CPU ms | JIT ms | Allocated MiB | GC pause ms | Gen 2 | State MiB | Tree RSS MiB | Spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q17 | 470.9 → 409.0 | 83.3 → 42.8 | 39.28 → 39.28 | 8.1 → 9.4 | 7.0 → 7.0 | 29.9 → 29.9 | 551.5 → 567.5 | 0.0 → 0.0 |
| Q9 | 469.2 → 482.0 | 58.7 → 96.3 | 55.29 → 55.28 | 12.5 → 12.8 | 7.5 → 7.8 | 83.5 → 83.5 | 617.3 → 633.8 | 0.0 → 0.0 |
| Q6 | 133.2 → 119.4 | 0.0 → 0.0 | 0.61 → 0.62 | 14.0 → 12.3 | 16.3 → 16.5 | 0.0 → 0.0 | 484.0 → 485.0 | 0.0 → 0.0 |
| Q14 | 228.3 → 174.6 | 22.3 → 3.3 | 14.89 → 14.88 | 8.1 → 8.1 | 3.0 → 3.0 | 9.1 → 9.1 | 432.3 → 435.2 | 0.0 → 0.0 |
| Q16 | 283.2 → 216.5 | 60.3 → 28.6 | 21.83 → 21.85 | 18.3 → 16.5 | 2.0 → 2.0 | 9.9 → 9.9 | 469.3 → 465.6 | 0.0 → 0.0 |

| Query | First pull ms | Through Arrow ms | Python conversion ms |
| --- | --- | --- | --- |
| Q17 | 231.8 → 239.5 | 232.3 → 239.8 | 0.060 → 0.061 |
| Q9 | 427.7 → 409.0 | 428.2 → 409.4 | 0.397 → 0.354 |
| Q6 | 83.0 → 74.7 | 83.3 → 75.4 | 0.062 → 0.060 |
| Q14 | 148.3 → 136.1 | 148.7 → 136.6 | 0.064 → 0.061 |
| Q16 | 254.2 → 210.5 | 265.7 → 221.5 | 4.144 → 2.833 |

Q9, Q6, Q14 and Q16 reversed direction in both orders. Q17 still rose, by 2.6% and 4.0%, below the 13.8% difference between installations of the same P wheel. Its worker CPU fell 13.1%. For each of these five queries the group admission counts, overflow rows, column chunks, physical pulls and decoded rows matched between P and T throughout both series. Keep Q17 on the dedicated-host list, without treating the smaller change as an established regression.

## Fixed eight-core sweep

We used the P wheel at SF 1 and fixed both CPU visibility and DuckDB threads at eight. Every invocation measured Q17 then Q13, each with three warm actions and one separate profile. We tested one, four and eight readers at four execution lanes, then one and eight lanes at four readers, then reversed the order. This shares the four-by-four reference. The measurement unit is a new session for a single client. No simultaneous clients or distributed workers participated.

The [new counters](../../docs/operations.md#measure-parquet-pulls-and-waits) count actual native Arrow pulls, including end of stream. Reader pull time sums concurrent calls. Driver wait covers incomplete reader channels. These durations overlap. Worker peak is the highest lifetime working set of the native process. Reader and worker counts show work assigned, without proving simultaneous execution. Slashes in a structural column indicate values that differed across invocations.

### Q17

| Readers / lanes | Warm ms | Readers used | Group workers | Parallel rows | Grouped runs | Pulls | Batches | Rows decoded | Largest batch | Chunks | Reused rows |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 / 4 | 944.7 / 1,037.0 | 1 | 0 | 0 | 6 | 1,688 | 1,491 | 12,202,430 | 8,192 | 941 | 0 |
| 4 / 4 | 1,173.8 / 1,118.8 | 4 | 0 | 0 | 92 | 1,774 | 1,491 | 12,202,430 | 8,192 | 941 | 0 |
| 8 / 4 | 1,046.5 / 1,221.1 | 8 | 0 | 0 | 92 | 1,774 | 1,491 | 12,202,430 | 8,192 | 941 | 0 |
| 4 / 1 | 1,139.0 / 783.2 | 4 | 0 | 0 | 92 | 1,774 | 1,491 | 12,202,430 | 8,192 | 941 | 0 |
| 4 / 8 | 847.5 / 1,067.5 | 4 | 0 | 0 | 92 | 1,774 | 1,491 | 12,202,430 | 8,192 | 941 | 0 |

| Readers / lanes | Cold ms | First pull ms | Through Arrow ms | Python ms | Reader pull ms | Driver wait ms | CPU ms | GC ms | Allocated MiB | State MiB | Worker peak MiB | Tree MiB | Spill written MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 / 4 | 1,276.75 | 990.41 | 990.76 | 0.07 | 376.77 | 0.00 | 1,270.92 | 35.49 | 72.67 | 35.42 | 214.1 | 427.84 | 0.00 |
| 4 / 4 | 1,211.76 | 1,145.78 | 1,146.25 | 0.06 | 484.03 | 242.50 | 1,682.00 | 47.61 | 73.81 | 35.42 | 318.9 | 532.55 | 0.00 |
| 8 / 4 | 1,239.87 | 1,133.36 | 1,133.75 | 0.06 | 505.10 | 248.07 | 1,653.00 | 53.98 | 73.85 | 35.42 | 391.0 | 593.76 | 0.00 |
| 4 / 1 | 1,040.11 | 960.53 | 961.02 | 0.07 | 575.44 | 119.90 | 2,078.59 | 54.88 | 73.73 | 35.42 | 332.2 | 544.89 | 0.00 |
| 4 / 8 | 926.45 | 957.14 | 957.44 | 0.06 | 573.38 | 207.77 | 1,542.67 | 54.21 | 73.98 | 35.42 | 321.1 | 534.45 | 0.00 |

### Q13

| Readers / lanes | Warm ms | Readers used | Group workers | Parallel rows | Grouped runs | Pulls | Batches | Rows decoded | Largest batch | Chunks | Reused rows |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 / 4 | 1,495.6 / 1,145.7 | 1 | 4 | 149,999 | 0 | 254 | 203 | 1,650,000 | 8,192 | 143 | 0 |
| 4 / 4 | 1,423.0 / 1,180.5 | 4 | 4 | 149,999 | 0 | 254 | 203 | 1,650,000 | 8,192 | 143 | 0 |
| 8 / 4 | 1,434.2 / 1,117.9 | 8 | 4 | 149,999 | 0 | 254 | 203 | 1,650,000 | 8,192 | 143 | 0 |
| 4 / 1 | 1,369.9 / 1,231.1 | 4 | 0 | 0 | 0 | 254 | 203 | 1,650,000 | 8,192 | 143 | 0 |
| 4 / 8 | 1,143.5 / 1,283.2 | 4 | 8 | 149,999 | 0 | 254 | 203 | 1,650,000 | 8,192 | 143 | 0 |

| Readers / lanes | Cold ms | First pull ms | Through Arrow ms | Python ms | Reader pull ms | Driver wait ms | CPU ms | GC ms | Allocated MiB | State MiB | Worker peak MiB | Tree MiB | Spill written MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 / 4 | 1,723.43 | 1,320.07 | 1,320.56 | 0.08 | 194.20 | 0.00 | 1,348.24 | 196.56 | 239.79 | 60.29 | 229.3 | 441.23 | 24.06 |
| 4 / 4 | 1,364.69 | 1,301.19 | 1,301.65 | 0.08 | 347.95 | 25.41 | 1,523.07 | 182.69 | 239.82 | 60.29 | 361.2 | 577.65 | 24.06 |
| 8 / 4 | 1,718.19 | 1,275.54 | 1,275.95 | 0.08 | 363.73 | 34.87 | 1,489.44 | 184.69 | 239.90 | 60.29 | 373.0 | 555.03 | 24.06 |
| 4 / 1 | 1,429.65 | 1,299.99 | 1,300.43 | 0.08 | 336.82 | 29.75 | 1,344.86 | 175.55 | 243.14 | 60.29 | 338.0 | 537.23 | 24.06 |
| 4 / 8 | 1,462.25 | 1,212.82 | 1,213.25 | 0.09 | 355.71 | 25.99 | 1,647.75 | 201.13 | 239.85 | 60.29 | 332.2 | 544.18 | 24.06 |

At four execution lanes Q17 used 24.4% less worker CPU with one reader than with four. It completed each warm session faster with one reader, although its mean first action took longer. Four readers increased the worker peak from 214.1 to 318.9 MiB. Eight took it to 391.0 MiB. The 35.42 MiB state peak did not capture those differences. The driver spent 242.5 ms waiting with four readers. A serial reader has no channel wait, but the driver does the pull itself.

Q17 pulled 12,202,430 rows in every pass, equal to two full lineitem scans and the part table. All passes produced the same 1,491 physical batches across 941 column chunks and reused zero rows. Six grouped runs on one reader became 92 on multiple readers. The 86 extra calls were end-of-stream responses. No additional data batches were delivered. Test the cost of opening those streams separately from the size of physical batches. Preserve logical output size and the adaptive cache admission decision.

Q17 did not use parallel aggregation. On Q13 the four- and eight-lane configurations assigned 149,999 rows to parallel windows. The single-lane configuration assigned none. Spill writes held at 24.06 MiB. The warm comparison between four and eight lanes changed direction. Keep the defaults. These measurements do not isolate per-reader CPU or establish how throughput scales with concurrent clients.

## Reproduction

Use separate installed Release wheels with the [same dependencies, generator, resource floors and loopback isolation](paired-pr-controls.md#reproduction). For these measurements use the driver and comparator at `b23fcb7`. The SF 0.25 and SF 1 lineitem files contained 1,499,579 and 6,001,215 rows respectively. All tests used generated inputs and disposable storage.

| Builds | Runtime revision | Wheel SHA-256 |
| --- | --- | --- |
| P, R | `130e8f3` | `1f01585f2a8728b5576e94ca166c128a5e4f934b40103676a8661e92db0211f5` |
| T | `7f3f181` | `3eb724daebeeaed50fa374973f68029cf9b2fceb78451c35fde29653c61891d1` |

Use the [trial helper](scale-2026-12-22.md#reproduction) with A, C, P, R and T set to the Python paths in the respective installations. Set `B=$P` for the default inside the helper and replace its case statement with this block. Select distinct physical CPUs on the target machine. Keep default tiering, 8,192-row logical batches and the same four-core mask for the Q10 and full-suite studies. Use eight visible processors and eight DuckDB threads throughout the reader sweep.

```bash
case "$step" in
  a) py=$A ;;
  c) py=$C ;;
  p) py=$P ;;
  r) py=$R ;;
  t) py=$T ;;
  f) py=$P lanes=8 readers=1 ;;
  g) py=$P lanes=8 ;;
  h) py=$P lanes=8 readers=8 ;;
  j) py=$P lanes=8 workers=1 ;;
  k) py=$P lanes=8 workers=8 ;;
  *) return 1 ;;
esac
```

```bash
mask=23,5,27,13
trial optcheck "$mask" 0.25 prttrp 9 10 --profile-repeats 3
trial tight "$mask" 0.25 tppt 3 10 --max-state-rows 32768 --max-memory-bytes 67108864
trial large "$mask" 1.0 prttrp 3 10
trial final "$mask" 0.25 acprttrpca 3 all
trial pressure "$mask" 0.25 prttrp 9 10 --profile-repeats 3 --max-state-rows 32768 --max-memory-bytes 67108864
trial sweep "$mask,24,31,8,15" 1.0 fghjkkjhgf 3 17,13
trial losses "$mask" 0.25 prttrp 9 17,9,6,14,16 --profile-repeats 3
```

Use the [comparator](compare-tpch.md) within each fixed configuration and require `output_schema_verified` on every query. For different processor or reader settings compare only the matching configurations directly, then check input hashes, SQL, schemas and results across configurations. Keep raw reports local.

## Verification and scope

The 48 reports with structural schema evidence cover 292 verified query comparisons at 25 query and scale combinations. Each engine ran 1,420 timed actions. The 376 QEngine profile executions finished with no outstanding tracked memory or spill. These counts exclude the [historical runs and diagnostic sampling](paired-pr-controls.md). No production data or remote services were involved.

The supervisor sampled available memory and free space every 100 ms. Across the successful supervised work, including builds and tests, the minimum available RAM was 89.3 GiB and the minimum free disk space was 523.7 GiB. We reserved 18 and 20 GiB respectively. The table shows the busiest sibling hardware thread per invocation using the [same method](paired-pr-controls.md#reproduction).

| Series | Busiest sibling in invocation order |
| --- | --- |
| optcheck | 11% / 3% / 15% / 12% / 16% / 5% |
| tight | 20% / 49% / 6% / 9% |
| large | 10% / 11% / 14% / 12% / 12% / 13% |
| final | 11% / 8% / 6% / 5% / 7% / 4% / 13% / 4% / 16% / 8% |
| pressure | 18% / 21% / 18% / 31% / 38% / 26% |
| losses | 22% / 16% / 11% / 18% / 14% / 15% |
| sweep | 46% / 34% / 36% / 52% / 38% / 19% / 11% / 53% / 11% / 27% |

The [composite admission tests](../../tests/QEngine.Tests/CompositeAggregateAdmissionTests.cs) compare the new ceiling with the original ceiling and ordered fallback. Cases cover row and byte refusal, duplicate and null keys, wide decimal totals, late winners and ties, cancellation, output ownership, quota failure and spill cleanup. The [native decoder tests](../../tests/QEngine.Tests/ParquetDecoderMetricsTests.cs) and [Python transport checks](../../tests/engine/test_parquet_decoder_metrics.py) exercise serial and parallel readers, projection reuse, grouped reads, footer-only scans, early limits and counter resets.

Locked Release verification passed all 2,655 native tests. The installed candidate wheel passed 847 Python tests covering aggregation, joins, Parquet, scans, execution and SQL. All 271 benchmark tests passed. A separate minimal environment without DuckDB passed the 215 selected benchmark tests. Ruff and both mypy profiles passed. These checks do not qualify live Iceberg providers, physical worker recovery or multi-client throughput.
