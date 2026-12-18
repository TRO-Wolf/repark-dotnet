# Keeping dimension tables in Arrow for Q10

**Warm Q10 took 26.6% to 28.0% less time on one worker at scale factor 0.1 with default limits.** At scale factor 0.25 it took 25.6% to 26.9% less time. The largest saving came from keeping customer columns in their Arrow batches. Both versions allowed disk spill.

## Why change the build side?

The [previous study](decimal-arguments.md) reduced decimal work on Q1. Q10 combines three joins with grouped decimal revenue and a final top 20. Its customer table carries several strings, a decimal and a nation key. Even when all those rows fit, the spill-capable join used to allocate scalar rows and decode the customer strings before it could probe. The goal was to cut whole-query time and managed allocation in both execution orders, while retaining the same state limits, answers and ability to spill.

An exploratory build permitted one additional payload shape at a time. On generated SF 0.1 data it ran each setting twice in reverse orders on one core with two cold and warm pairs per invocation. Keeping just the 15,000 customer rows in Arrow moved warm time from 209 to 146 ms and managed allocation from 40.53 to 29.86 MB. The 5,677 order rows alone took 207 ms and the 25 nation rows alone took 191 ms. These short runs located the cost. The comparisons below use the finished wheels with all checks enabled.

The [C# planner](../../src/QEngine/Operators/Joins/SpillInnerJoin.cs) still chooses the physical build side. A right build with one signed 32-bit or 64-bit key can reuse the resident hash join for integer, date, decimal and string payloads. The [reader](../../src/QEngine/Operators/Joins/BufferedJoin.cs) checks retained owners and index space together, validates UTF-8 per value and keeps duplicate rows in input order. On refusal it hands the complete input to staging exactly once. Only the previously eligible shapes can skip staging on the way to disk.

The [native tests](../../tests/QEngine.Tests/BufferedDimensionJoinTests.cs) cover sliced input, late refusal, malformed UTF-8, cancellation and holding an output batch across disposal. The [installed Python tests](../../tests/joins/test_buffered_dimensions.py) compare results with scalar staging, force real spill, exercise late null keys and check cleanup after quota refusal. See [join planning](../../docs/join-planning.md#keeping-an-inner-join-in-arrow) for the admission rules.

## Paired measurements

A is the baseline. B adds the new admission rules. A/A uses the baseline wheel under both labels to estimate variation. Each row reports the median of all samples under each label. Pair 1 and pair 2 show changes from A to B in the first and last two invocations separately, with execution order reversed. Negative numbers mean less time. Timings include collection in Python. Cold execution includes worker startup. Sibling load is the highest average utilization of a paired hardware thread during any invocation.

The generated Parquet files contain 600,572 line items at SF 0.1 and 1,499,579 at SF 0.25. Q10 returns 20 rows. Default limits allow 256 MiB of tracked memory and 1,000,000 state rows. Tight limits allow 64 MiB and 32,768 rows. Both allow 1 GiB of spill. Disabling spill bypasses this change.

| Builds | Workers | Limits | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | Default | 0.1 | Q10 | 237.80 → 263.69 | +10.9% | -1.9% | +14.6% | 468.45 → 484.35 | 55.1% |
| A/A repeat | 1 | Default | 0.1 | Q10 | 205.89 → 197.56 | -4.0% | -7.1% | +3.9% | 382.15 → 372.47 | 17.3% |
| A/B | 1 | Default | 0.1 | Q10 | 203.50 → 146.58 | -28.0% | -31.4% | -10.9% | 391.58 → 322.20 | 44.6% |
| A/B repeat | 1 | Default | 0.1 | Q10 | 212.25 → 155.76 | -26.6% | -23.7% | -25.2% | 395.80 → 351.40 | 16.0% |
| A/A | 1 | Default | 0.25 | Q10 | 552.61 → 551.05 | -0.3% | -2.0% | -6.5% | 741.42 → 748.96 | 30.5% |
| A/B | 1 | Default | 0.25 | Q10 | 577.32 → 429.25 | -25.6% | -28.7% | -22.0% | 761.41 → 628.22 | 14.4% |
| A/B repeat | 1 | Default | 0.25 | Q10 | 587.95 → 429.70 | -26.9% | -21.9% | -29.8% | 778.15 → 615.76 | 8.8% |
| A/B | 1 | Tight | 0.1 | Q10 | 231.31 → 172.56 | -25.4% | -29.6% | -22.3% | 439.46 → 362.54 | 9.9% |
| A/A | 1 | Tight | 0.25 | Q10 | 727.38 → 689.07 | -5.3% | -4.3% | -0.4% | 940.50 → 888.62 | 6.8% |
| A/B | 1 | Tight | 0.25 | Q10 | 692.28 → 793.59 | +14.6% | +1.0% | +20.1% | 1,065.55 → 888.24 | 3.0% |
| A/B repeat | 1 | Tight | 0.25 | Q10 | 834.99 → 740.53 | -11.3% | -4.6% | -0.4% | 994.30 → 958.29 | 25.5% |
| A/B third | 1 | Tight | 0.25 | Q10 | 742.50 → 692.85 | -6.7% | +10.3% | -11.1% | 967.13 → 891.15 | 12.5% |
| A/B | 1 | Disabled | 0.1 | Q10 | 113.24 → 113.14 | -0.1% | +0.5% | +0.4% | 289.89 → 285.53 | 3.8% |
| A/A | 4 | Default | 0.1 | Q10 | 174.45 → 206.27 | +18.2% | +39.5% | +12.4% | 366.25 → 367.27 | 59.9% |
| A/B | 4 | Default | 0.1 | Q10 | 218.51 → 127.03 | -41.9% | -43.3% | -40.3% | 397.66 → 321.86 | 99.7% |
| A/B repeat | 4 | Default | 0.1 | Q10 | 210.01 → 133.54 | -36.4% | -32.2% | -37.8% | 407.27 → 327.67 | 100.0% |
| A/B | 4 | Default | 0.25 | Q10 | 731.25 → 620.47 | -15.1% | -31.1% | +3.1% | 709.19 → 611.85 | 94.0% |
| A/B repeat | 4 | Default | 0.25 | Q10 | 818.07 → 889.34 | +8.7% | +10.1% | +8.1% | 746.08 → 722.84 | 84.0% |
| A/A | 4 | Default | 0.25 | Q10 | 926.87 → 1,139.92 | +23.0% | +36.8% | +8.3% | 836.03 → 890.52 | 59.2% |
| A/B third | 4 | Default | 0.25 | Q10 | 683.14 → 789.62 | +15.6% | +21.9% | -10.2% | 754.53 → 645.18 | 46.4% |
| A/A final | 4 | Default | 0.25 | Q10 | 681.35 → 710.75 | +4.3% | -12.3% | +8.9% | 669.85 → 660.74 | 12.5% |
| A/B final | 4 | Default | 0.25 | Q10 | 600.58 → 622.25 | +3.6% | -1.5% | +20.5% | 667.74 → 629.89 | 9.7% |

Keep the change for the measured single-worker gain at default limits. Both orders were faster at each scale on two separate cores. The improvement also held at SF 0.1 with the smaller budget. With spill disabled warm time moved by 0.1%.

At SF 0.25 with tight limits the initial 14.6% increase reversed to decreases of 11.3% and 6.7%. The last comparison changed direction between orders. This case supports no consistent latency claim.

With four workers at SF 0.1 both comparisons were faster, though sibling utilization reached 100%. At SF 0.25 three of four comparisons were slower. The first three changed by −15.1%, +8.7% and +15.6%, with a +23.0% unchanged-wheel control on the second set of cores. On a quieter set of four cores the control moved +4.3% and the candidate moved +3.6%. Worker CPU and managed allocation fell even in the slower comparisons. Repeat on a dedicated host before drawing a conclusion about four-worker scaling.

## Q10 costs

First pull and Python conversion are timed in the warm runs. Join time is the sum of exclusive `joinChain` time from a separate profile on the last worker of each invocation. CPU, managed allocation and GC pauses come from that profile. Tracked memory covers the query's accounts. Worker peak covers the worker process lifetime. RSS gives the highest sampled process-tree usage across the comparison, including the driver, input generator and DuckDB.

| Workers and limits | SF | First pull ms | Python ms | Join ms | CPU ms | Allocated MB | GC pause ms | Tracked MiB | Worker peak MiB | RSS MiB |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- | ---: |
| 1 default | 0.1 | 202.85 → 145.95 | 0.16 → 0.17 | 97.12 → 38.65 | 200.78 → 145.77 | 40.53 → 28.11 | 29.55 → 18.50 | 17.50 → 11.86 | 183.68 → 155.97 | 560.4 |
| 1 default repeat | 0.1 | 197.58 → 155.22 | 0.17 → 0.17 | 88.77 → 39.29 | 189.40 → 146.98 | 40.58 → 28.11 | 26.99 → 19.14 | 17.50 → 11.86 | 179.27 → 162.68 | 562.2 |
| 1 default | 0.25 | 568.37 → 428.64 | 0.19 → 0.17 | 239.60 → 126.12 | 561.09 → 434.28 | 127.56 → 96.98 | 76.00 → 40.69 | 48.11 → 33.96 | 225.99 → 190.83 | 638.0 |
| 1 default repeat | 0.25 | 587.38 → 429.11 | 0.17 → 0.16 | 229.17 → 112.08 | 573.98 → 416.25 | 127.53 → 96.98 | 82.64 → 37.61 | 48.11 → 33.96 | 220.23 → 187.78 | 640.8 |
| 1 tight | 0.1 | 230.65 → 171.94 | 0.17 → 0.17 | 91.22 → 40.18 | 229.98 → 165.22 | 48.51 → 36.05 | 32.08 → 21.70 | 18.98 → 13.34 | 186.99 → 165.88 | 559.9 |
| 1 tight | 0.25 | 691.52 → 792.98 | 0.17 → 0.17 | 332.83 → 334.57 | 696.51 → 665.28 | 163.83 → 159.61 | 110.69 → 106.53 | 20.57 → 20.57 | 195.48 → 193.01 | 730.9 |
| 1 tight repeat | 0.25 | 831.13 → 739.78 | 0.19 → 0.17 | 442.58 → 420.82 | 702.29 → 796.70 | 163.84 → 159.58 | 106.87 → 115.92 | 20.57 → 20.57 | 180.68 → 189.22 | 735.5 |
| 1 tight third | 0.25 | 741.89 → 692.20 | 0.18 → 0.17 | 371.14 → 315.26 | 690.75 → 674.38 | 163.82 → 159.58 | 106.19 → 113.36 | 20.57 → 20.57 | 194.02 → 196.78 | 737.3 |
| 1 disabled | 0.1 | 112.82 → 112.67 | 0.17 → 0.17 | 18.81 → 17.90 | 109.01 → 111.82 | 25.62 → 25.63 | 13.21 → 17.28 | 11.52 → 11.52 | 157.44 → 156.33 | 559.7 |
| 4 default | 0.1 | 207.94 → 126.37 | 0.20 → 0.18 | 104.53 → 50.21 | 322.36 → 156.28 | 40.59 → 28.20 | 28.69 → 18.06 | 17.50 → 11.86 | 240.80 → 214.96 | 563.8 |
| 4 default repeat | 0.1 | 209.43 → 132.79 | 0.21 → 0.18 | 151.14 → 57.51 | 358.68 → 189.07 | 40.58 → 28.17 | 39.17 → 19.10 | 17.50 → 11.86 | 227.64 → 210.04 | 562.1 |
| 4 default | 0.25 | 730.71 → 619.89 | 0.18 → 0.22 | 432.52 → 335.03 | 1,375.36 → 1,234.05 | 127.70 → 97.23 | 87.74 → 55.28 | 48.11 → 33.96 | 284.04 → 260.33 | 636.4 |
| 4 default repeat | 0.25 | 817.46 → 888.82 | 0.21 → 0.17 | 420.30 → 310.84 | 1,299.17 → 1,159.89 | 127.70 → 97.26 | 83.59 → 60.83 | 48.11 → 33.96 | 300.78 → 256.64 | 631.3 |
| 4 default third | 0.25 | 682.56 → 788.67 | 0.18 → 0.22 | 389.28 → 220.34 | 1,327.97 → 1,029.05 | 127.73 → 97.24 | 82.35 → 56.33 | 48.11 → 33.96 | 288.27 → 263.46 | 736.1 |
| 4 default final | 0.25 | 600.03 → 621.71 | 0.21 → 0.16 | 305.20 → 237.80 | 1,114.37 → 982.53 | 127.69 → 97.21 | 72.84 → 46.16 | 48.11 → 33.96 | 316.10 → 263.41 | 639.3 |

At default limits, B kept 20,702 build rows in Arrow at SF 0.1 and 51,742 at SF 0.25. A recorded zero buffered rows. Neither build wrote spill files. In the first single-worker comparison the join operators allocated 21.88 → 9.46 MB on the driving thread at SF 0.1. Their time dropped by 58.47 ms, while exclusive scan time rose from 64.61 to 71.23 ms. With B the warm median was still 146.58 ms versus 35.88 ms for DuckDB on the same input.

With 64 MiB and SF 0.25, B kept 14,217 orders and 25 nations in Arrow. Both builds spilled the 37,500 customers to eight partitions. They wrote 16 runs in total, including the probe. Peak spill and total bytes written both rose by 72 bytes, from 8,001,784 to 8,001,856. Peak tracked memory held at 20.57 MiB. Worker peak rose on two of the three comparisons, by up to 8.54 MiB. All profiles finished with zero tracked memory and spill.

## All 22 queries

One worker at SF 0.1. Totals sum the warm medians. In the detailed table each cell gives A → B in ms with the percentage change. **↑** marks a slowdown in both orders, even when small.

| Limits | A ms | B ms | Change |
| --- | ---: | ---: | ---: |
| Default | 2,217.39 | 1,979.70 | -10.7% |
| Default repeat | 2,336.25 | 2,106.39 | -9.8% |
| Tight | 2,771.34 | 2,548.97 | -8.0% |
| Tight repeat | 2,780.57 | 2,663.33 | -4.2% |
| Spill disabled | 1,572.31 | 1,550.50 | -1.4% |
| Spill disabled repeat | 1,635.42 | 1,592.63 | -2.6% |

In both default comparisons B buffered additional rows on Q2, Q3, Q5, Q7–Q11, Q14–Q18 and Q21. Q14 benefited from keeping 20,000 part rows in Arrow. Q4, Q12 and Q15 took longer in both orders of both comparisons. No query did so in both tight comparisons. With spill disabled Q4 did so twice, even though that setting bypasses this change. Q19's 34.9% increase in the second default comparison also warrants a separate check.

On B, Q9 had the largest warm gap to DuckDB in the default runs, 162 and 170 ms. Exclusive join time was 133 and 147 ms. At tight limits the Q9 joins took 252 and 285 ms and Q13's join took 174 and 162 ms. Those are the next places to separate index construction, probing and partition I/O. In Q10 the scan now takes longer than the joins at default limits.

| Query | Default | Default repeat | Tight | Tight repeat | Spill disabled | Spill disabled repeat |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 132.14 → 124.69 (-5.6%) | 157.59 → 143.61 (-8.9%) | 151.21 → 135.21 (-10.6%) | 135.85 → 137.62 (+1.3%) **↑** | 106.23 → 107.30 (+1.0%) | 103.99 → 102.35 (-1.6%) |
| Q2 | 73.54 → 67.89 (-7.7%) | 77.71 → 70.08 (-9.8%) | 70.20 → 75.98 (+8.2%) | 69.16 → 70.90 (+2.5%) **↑** | 26.17 → 26.39 (+0.9%) | 27.53 → 27.11 (-1.5%) |
| Q3 | 93.98 → 64.08 (-31.8%) | 101.70 → 79.79 (-21.5%) | 103.86 → 68.72 (-33.8%) | 101.44 → 67.22 (-33.7%) | 59.22 → 63.20 (+6.7%) **↑** | 59.33 → 59.58 (+0.4%) |
| Q4 | 46.87 → 47.97 (+2.3%) **↑** | 46.91 → 53.64 (+14.4%) **↑** | 104.98 → 106.57 (+1.5%) | 106.61 → 126.19 (+18.4%) | 29.92 → 30.94 (+3.4%) **↑** | 29.57 → 29.60 (+0.1%) **↑** |
| Q5 | 103.64 → 95.48 (-7.9%) | 106.91 → 96.23 (-10.0%) | 128.83 → 98.07 (-23.9%) | 112.07 → 94.84 (-15.4%) | 63.10 → 64.54 (+2.3%) **↑** | 61.63 → 62.29 (+1.1%) |
| Q6 | 37.98 → 38.04 (+0.2%) **↑** | 38.31 → 38.29 (-0.1%) | 38.65 → 38.40 (-0.6%) | 58.45 → 37.34 (-36.1%) | 36.15 → 35.47 (-1.9%) | 46.35 → 39.18 (-15.5%) |
| Q7 | 92.24 → 76.23 (-17.4%) | 98.10 → 76.92 (-21.6%) | 101.82 → 79.35 (-22.1%) | 99.66 → 78.78 (-21.0%) | 65.52 → 62.49 (-4.6%) | 78.70 → 63.92 (-18.8%) |
| Q8 | 102.57 → 87.01 (-15.2%) | 101.02 → 84.94 (-15.9%) | 101.98 → 83.81 (-17.8%) | 105.63 → 86.43 (-18.2%) | 78.16 → 78.18 (+0.0%) | 78.20 → 78.56 (+0.5%) |
| Q9 | 235.48 → 212.86 (-9.6%) | 230.19 → 220.71 (-4.1%) | 279.57 → 271.91 (-2.7%) **↑** | 282.30 → 347.65 (+23.1%) | 134.90 → 141.14 (+4.6%) **↑** | 146.82 → 149.37 (+1.7%) |
| Q10 | 201.59 → 155.13 (-23.0%) | 205.81 → 161.35 (-21.6%) | 244.79 → 227.87 (-6.9%) | 237.12 → 169.39 (-28.6%) | 116.94 → 118.94 (+1.7%) | 122.16 → 126.13 (+3.3%) |
| Q11 | 43.60 → 44.63 (+2.4%) | 45.00 → 43.82 (-2.6%) | 46.72 → 52.55 (+12.5%) | 44.52 → 46.14 (+3.7%) | 34.46 → 34.62 (+0.5%) | 36.93 → 33.41 (-9.5%) |
| Q12 | 64.24 → 67.25 (+4.7%) **↑** | 67.27 → 72.69 (+8.1%) **↑** | 70.77 → 78.36 (+10.7%) | 66.15 → 68.01 (+2.8%) | 69.41 → 71.58 (+3.1%) **↑** | 73.80 → 71.44 (-3.2%) |
| Q13 | 93.38 → 87.80 (-6.0%) | 91.30 → 90.02 (-1.4%) | 268.84 → 281.61 (+4.7%) | 233.03 → 274.47 (+17.8%) **↑** | 94.63 → 83.82 (-11.4%) | 102.07 → 93.92 (-8.0%) |
| Q14 | 90.88 → 52.98 (-41.7%) | 90.29 → 55.67 (-38.3%) | 88.84 → 53.52 (-39.8%) | 92.56 → 53.99 (-41.7%) | 51.77 → 49.99 (-3.4%) | 54.21 → 50.26 (-7.3%) |
| Q15 | 37.00 → 40.92 (+10.6%) **↑** | 42.39 → 43.30 (+2.1%) **↑** | 38.26 → 36.68 (-4.1%) | 39.27 → 39.01 (-0.7%) | 29.86 → 29.87 (+0.0%) | 32.81 → 30.37 (-7.4%) |
| Q16 | 65.13 → 57.31 (-12.0%) | 68.98 → 59.81 (-13.3%) | 64.84 → 58.74 (-9.4%) | 68.25 → 70.52 (+3.3%) | 35.89 → 34.53 (-3.8%) | 35.24 → 34.76 (-1.4%) |
| Q17 | 169.13 → 144.88 (-14.3%) | 210.35 → 151.64 (-27.9%) | 197.31 → 160.77 (-18.5%) | 180.66 → 166.51 (-7.8%) | 109.97 → 101.13 (-8.0%) | 112.05 → 103.52 (-7.6%) |
| Q18 | 158.06 → 146.20 (-7.5%) | 166.35 → 145.45 (-12.6%) | 195.88 → 170.11 (-13.2%) | 193.88 → 167.70 (-13.5%) | 78.93 → 70.84 (-10.3%) | 74.91 → 77.15 (+3.0%) **↑** |
| Q19 | 81.98 → 83.31 (+1.6%) | 84.68 → 114.21 (+34.9%) **↑** | 82.97 → 82.66 (-0.4%) | 87.77 → 89.50 (+2.0%) **↑** | 81.18 → 81.18 (-0.0%) | 81.71 → 98.27 (+20.3%) **↑** |
| Q20 | 114.35 → 106.58 (-6.8%) | 109.64 → 118.99 (+8.5%) **↑** | 132.34 → 131.86 (-0.4%) | 162.14 → 150.03 (-7.5%) | 79.09 → 66.50 (-15.9%) | 73.59 → 74.72 (+1.5%) **↑** |
| Q21 | 134.48 → 133.54 (-0.7%) **↑** | 145.78 → 137.08 (-6.0%) | 213.80 → 209.40 (-2.1%) **↑** | 254.84 → 267.81 (+5.1%) | 147.83 → 155.65 (+5.3%) **↑** | 163.08 → 145.09 (-11.0%) |
| Q22 | 45.12 → 44.94 (-0.4%) | 49.99 → 48.16 (-3.7%) | 44.89 → 46.79 (+4.2%) | 49.21 → 53.29 (+8.3%) | 42.95 → 42.21 (-1.7%) | 40.73 → 41.65 (+2.3%) |

### Checking Q4, Q12, Q14, Q15, Q19 and Q21

| Builds | Workers | Limits | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | Default | 0.1 | Q12 | 79.52 → 63.37 | -20.3% | -28.9% | -6.7% | 253.65 → 230.78 | 8.8% |
| A/A | 1 | Default | 0.1 | Q14 | 92.18 → 87.56 | -5.0% | -9.4% | +6.9% | 263.49 → 254.56 | 8.8% |
| A/A | 1 | Default | 0.1 | Q15 | 37.12 → 37.38 | +0.7% | -3.5% | +4.6% | 219.66 → 209.01 | 8.8% |
| A/A | 1 | Default | 0.1 | Q21 | 138.96 → 137.08 | -1.3% | +2.1% | +0.6% | 319.08 → 322.32 | 8.8% |
| A/B | 1 | Default | 0.1 | Q12 | 63.25 → 67.02 | +6.0% | -1.0% | +6.6% | 224.54 → 232.64 | 8.0% |
| A/B | 1 | Default | 0.1 | Q14 | 87.14 → 53.38 | -38.7% | -40.5% | -37.9% | 249.12 → 218.14 | 8.0% |
| A/B | 1 | Default | 0.1 | Q15 | 38.68 → 35.85 | -7.3% | -4.2% | -7.0% | 206.73 → 210.27 | 8.0% |
| A/B | 1 | Default | 0.1 | Q21 | 133.08 → 139.12 | +4.5% | +22.3% | -0.5% | 331.08 → 329.23 | 8.0% |
| A/B | 1 | Tight | 0.1 | Q12 | 66.70 → 73.73 | +10.5% | +7.2% | +46.7% | 233.02 → 242.99 | 7.7% |
| A/B | 1 | Tight | 0.1 | Q14 | 91.59 → 52.96 | -42.2% | -42.9% | -39.8% | 257.97 → 226.18 | 7.7% |
| A/B | 1 | Tight | 0.1 | Q15 | 45.13 → 37.45 | -17.0% | -15.8% | -16.1% | 253.96 → 217.92 | 7.7% |
| A/B | 1 | Tight | 0.1 | Q21 | 216.56 → 213.05 | -1.6% | -22.9% | +1.1% | 410.63 → 399.13 | 7.7% |
| A/A | 1 | Default | 0.1 | Q4 | 60.28 → 54.03 | -10.4% | -14.2% | -3.6% | 253.92 → 229.91 | 57.9% |
| A/A | 1 | Default | 0.1 | Q12 | 76.02 → 79.09 | +4.0% | -5.0% | +9.9% | 274.53 → 262.90 | 57.9% |
| A/A | 1 | Default | 0.1 | Q15 | 49.15 → 53.02 | +7.9% | +20.8% | -7.6% | 260.21 → 271.91 | 57.9% |
| A/A | 1 | Default | 0.1 | Q19 | 107.65 → 105.50 | -2.0% | +13.5% | -14.0% | 341.12 → 328.30 | 57.9% |
| A/B | 1 | Default | 0.1 | Q4 | 48.97 → 58.52 | +19.5% | -5.1% | +43.1% | 215.70 → 247.51 | 58.7% |
| A/B | 1 | Default | 0.1 | Q12 | 68.57 → 65.34 | -4.7% | -18.7% | -0.5% | 262.68 → 232.55 | 58.7% |
| A/B | 1 | Default | 0.1 | Q15 | 41.01 → 37.05 | -9.7% | -7.7% | -2.5% | 235.78 → 243.49 | 58.7% |
| A/B | 1 | Default | 0.1 | Q19 | 82.67 → 82.69 | +0.0% | -5.8% | +1.0% | 268.37 → 257.43 | 58.7% |
| A/B | 1 | Disabled | 0.1 | Q4 | 32.67 → 31.59 | -3.3% | -0.3% | -0.9% | 201.97 → 200.16 | 41.3% |
| A/B | 1 | Disabled | 0.1 | Q19 | 100.97 → 82.94 | -17.9% | -31.2% | +2.7% | 279.41 → 257.79 | 41.3% |

Q4 uses a semi join and Q12 built on the left in both versions. Neither took the new path. Q4's 19.5% increase at defaults came from the second pair. Q12 slowed with tight limits and changed direction across default comparisons. Its baseline varied by 20.3% on the first core. Q19 kept staging and its separate default medians differed by 0.02 ms.

Q15 buffered 1,000 rows and lowered managed allocation by about 0.4 MB. It was faster in both orders of all three focused comparisons with B. The full-suite slowdown did not reproduce here. Q14 improved in both orders under both limits. Q21 buffered 47 additional rows with little change in allocation. Its timings moved in opposite directions between orders. Keep these controls and recheck Q4 and Q12 on a dedicated machine.

## Reproduce

Follow the [installed Release wheel procedure](filtered-parquet-reads.md#reproduce). Both builds report QEngine 0.88.0. An independent Linux build reproduced B's wheel and CycloneDX inventory byte for byte. These local tests used a shared AMD Ryzen Threadripper 3970X with Linux x86-64, SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0.

| Build | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `8abf545a8f410b4eb0307d46ad99e88d7d2f610a` | `8c70199a85e75e555be057ce019627a3d476d5225d85d798fedabc67c586d425` |
| B | `434265387fe716a3bbcba89ab6263b922e75a3e4` | `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd` |

Use the driver from B. Set A and B to absolute paths to the installed Python interpreters and choose quiet cores. Each invocation generates fresh Parquet data and validates the collected rows against DuckDB. The comparison also checks matching input hashes, limits and results. Here is the first A/B comparison.

```bash
set -eu
out=$(mktemp -d)
for run in b1 a1 a2 b2; do
    py=$A
    if [[ $run == b* ]]; then py=$B; fi
    python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
        --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
        --report "$out/resources-$run.json" -- scripts/iceberg/offline.sh \
        env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
        taskset -c 21 "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 --queries 10 \
        --runs 6 --phase-timings --execution-parallelism 1 --parquet-parallelism 1 \
        --duckdb-threads 1 --output "$out/$run.json"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" --output "$out/$1-$2.json"
done
```

Use `a1 b1 b2 a2` for ABBA and use A throughout for A/A. Runs count independent cold and warm pairs per query in each invocation. For four cores set the processor count and all three thread and parallelism flags to four. For tight limits add `--max-memory-bytes 67108864 --max-state-rows 32768`. For spill disabled add `--no-spill`. For all queries omit `--queries`. Some comparisons ran concurrently on separate physical cores. All data tests used disposable inputs, loopback-only networking and the resource supervisor. Each comparison ran one client.

For the exploratory check, start at A and temporarily admit one of these single-key right builds alongside the existing eligible builds in [SpillInnerJoin.cs](../../src/QEngine/Operators/Joins/SpillInnerJoin.cs). Test one integer payload, multiple payloads and one string payload separately, then together. Use SF 0.1, default limits and core 19. Run baseline, integer, multiple, string and combined, then reverse that order. These diagnostic builds predate the per-value UTF-8 checks. The measured wheels in the table use the unmodified revisions above.

| Queries | Limits | SF | Builds | Order | CPU IDs | Runs |
| --- | --- | --- | --- | --- | --- | --- |
| 10 | Default | 0.1 | A/A | ABBA | 21 | 4 |
| 10 | Default | 0.1 | A/A repeat | BAAB | 8 | 4 |
| 10 | Default | 0.1 | A/B | BAAB | 21 | 6 |
| 10 | Default | 0.1 | A/B repeat | ABBA | 8 | 6 |
| 10 | Default | 0.25 | A/A | ABBA | 21 | 3 |
| 10 | Default | 0.25 | A/B | BAAB | 21 | 4 |
| 10 | Default | 0.25 | A/B repeat | ABBA | 8 | 4 |
| 10 | Tight | 0.1 | A/B | ABBA | 13 | 4 |
| 10 | Tight | 0.25 | A/A | ABBA | 23 | 4 |
| 10 | Tight | 0.25 | A/B | BAAB | 13 | 3 |
| 10 | Tight | 0.25 | A/B repeat | ABBA | 23 | 6 |
| 10 | Tight | 0.25 | A/B third | BAAB | 13 | 6 |
| 10 | Disabled | 0.1 | A/B | ABBA | 13 | 4 |
| 10 | Default | 0.1 | A/A | BAAB | 22,19,16,14 | 3 |
| 10 | Default | 0.1 | A/B | ABBA | 22,19,16,14 | 5 |
| 10 | Default | 0.1 | A/B repeat | BAAB | 22,19,16,14 | 5 |
| 10 | Default | 0.25 | A/B | BAAB | 22,19,16,14 | 3 |
| 10 | Default | 0.25 | A/B repeat | ABBA | 22,19,16,14 | 4 |
| 10 | Default | 0.25 | A/A | ABBA | 17,24,16,22 | 3 |
| 10 | Default | 0.25 | A/B third | BAAB | 17,24,16,22 | 5 |
| 10 | Default | 0.25 | A/A final | BAAB | 2,3,4,5 | 4 |
| 10 | Default | 0.25 | A/B final | ABBA | 2,3,4,5 | 5 |
| All | Default | 0.1 | A/B | BAAB | 24 | 2 |
| All | Default | 0.1 | A/B repeat | ABBA | 25 | 2 |
| All | Tight | 0.1 | A/B | ABBA | 28 | 2 |
| All | Tight | 0.1 | A/B repeat | BAAB | 26 | 2 |
| All | Disabled | 0.1 | A/B | ABBA | 15 | 2 |
| All | Disabled | 0.1 | A/B repeat | BAAB | 11 | 2 |
| 12,14,15,21 | Default | 0.1 | A/A | ABBA | 12 | 3 |
| 12,14,15,21 | Default | 0.1 | A/B | BAAB | 12 | 5 |
| 12,14,15,21 | Tight | 0.1 | A/B | ABBA | 12 | 4 |
| 4,12,15,19 | Default | 0.1 | A/A | BAAB | 28 | 4 |
| 4,12,15,19 | Default | 0.1 | A/B | ABBA | 28 | 6 |
| 4,19 | Disabled | 0.1 | A/B | BAAB | 28 | 5 |
