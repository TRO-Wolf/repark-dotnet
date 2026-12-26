# Reusing decimal arguments in Q1

**Q1 warm latency fell 29.6% and 33.4% on a single worker at the default limits.** At scale factor (SF) 0.25 it took 315 ms instead of 449 ms. The engine evaluated the discounted amount once and reused its Arrow column for the tax calculation. The .NET runtime settings are unchanged.

## Where the time went

The [previous checks](join-index-buffers.md#checking-q20-and-q1-separately) found a small but repeated slowdown in Q1. It has no join. At SF 0.1 the first baseline profile below spent 56.46 ms evaluating the aggregate arguments. Only 0.13 ms of the warm time was spent converting the Arrow result to Python. The goal was to cut argument evaluation time on this path and reduce end-to-end latency beyond the variation between identical wheels in both run orders.

With spill enabled, the previous Q1 plan compiled the two aggregate expressions separately. Both calculated the discounted price. A separate JIT trace of 55 executions counted 224 compilations of dynamic methods with decimal batch inputs, including the final profile execution. The candidate trace counted zero for this signature. This is a count of generated delegates. It does not identify a cause for every latency spike.

The [projection](../../src/RePark/Execution/ColumnProjection.cs) now shares the [decimal evaluator](../../src/RePark/Expressions/ScalarExpression.AdjustedProduct.cs) used by [filtered string groups](q1-q21-followup.md). Named columns pass through. Every computed argument in the ordinary projection must qualify. A rate must be a decimal column with scale at most 18. Neither the factor nor the product may require scale reduction. A nested amount must match a complete earlier argument by its serialized expression. Mixed expressions and forward references keep the existing implementation.

The engine builds the requested columns in definition order. Each result owns its values and can supply a later argument in the same batch. The engine still checks the right operand for overflow when the earlier amount is null. The [C# tests](../../tests/RePark.Tests/CompactStringGroupingTests.cs) cover reversed order, different operands, schema, nulls and slices. The [installed Python tests](../../tests/aggregates/test_filtered_decimal_products.py) check actual spill, repeated use of a worker, wide values, rounding, rejected rows and recovery after an overflow.

## Paired measurements

A is the previous build. B adds decimal argument reuse to ordinary aggregate projections. A/A runs the same baseline wheel twice under each label. Each row gives the median of warm samples pooled across alternating invocations on the same cores. The two pairs compare the first and last two invocations separately. Each execution includes Python row collection. Cold time includes worker startup. Negative changes are faster. Sibling load gives the largest average utilization of a paired hardware thread during an invocation.

The generated input has 600,572 line items at SF 0.1 and 1,499,579 at SF 0.25. Q1 selects 591,856 and 1,478,426 rows respectively and returns four groups. Default limits allow 256 MiB of tracked memory and 1,000,000 state rows. Tight limits allow 64 MiB and 32,768 rows. Both allow 1 GiB of spill. Q1 never spilled in these comparisons. Disabling spill selects the existing fused implementation on both builds.

| Builds | Workers | Limits | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | Default | 0.1 | Q1 | 187.18 → 180.68 | -3.5% | -3.2% | -3.8% | 343.74 → 334.99 | 14.2% |
| A/A | 1 | Default | 0.1 | Q14 | 84.35 → 80.44 | -4.6% | -4.4% | -5.6% | 248.19 → 233.79 | 14.2% |
| A/B | 1 | Default | 0.1 | Q1 | 181.58 → 127.85 | -29.6% | -29.2% | -30.7% | 337.48 → 290.93 | 9.8% |
| A/B | 1 | Default | 0.1 | Q14 | 80.52 → 83.96 | +4.3% | +5.1% | +2.3% | 236.71 → 243.32 | 9.8% |
| A/B repeat | 1 | Default | 0.1 | Q1 | 192.27 → 128.07 | -33.4% | -31.8% | -34.3% | 346.85 → 295.44 | 16.8% |
| A/B repeat | 1 | Default | 0.1 | Q14 | 85.61 → 85.83 | +0.3% | +1.9% | -1.9% | 244.35 → 241.01 | 16.8% |
| A/A repeat | 1 | Default | 0.1 | Q1 | 195.10 → 187.61 | -3.8% | -0.8% | -6.4% | 367.49 → 371.15 | 6.2% |
| A/A repeat | 1 | Default | 0.1 | Q14 | 90.50 → 92.57 | +2.3% | +2.7% | +3.3% | 255.50 → 261.70 | 6.2% |
| A/B | 1 | Default | 0.25 | Q1 | 448.92 → 314.70 | -29.9% | -29.7% | -30.1% | 627.45 → 495.75 | 21.7% |
| A/B | 1 | Tight | 0.1 | Q1 | 191.75 → 132.21 | -31.0% | -32.6% | -29.6% | 359.22 → 301.07 | 16.9% |
| A/B | 1 | Disabled | 0.1 | Q1 | 107.14 → 111.72 | +4.3% | -1.7% | +10.5% | 264.37 → 275.22 | 25.0% |
| A/B repeat | 1 | Disabled | 0.1 | Q1 | 104.12 → 106.70 | +2.5% | -2.4% | +6.1% | 254.22 → 261.54 | 21.4% |
| A/A | 1 | Disabled | 0.1 | Q1 | 105.91 → 106.70 | +0.7% | -0.4% | -0.4% | 259.99 → 260.03 | 10.7% |
| A/A | 4 | Default | 0.1 | Q1 | 150.65 → 153.01 | +1.6% | +2.5% | -4.1% | 320.38 → 346.46 | 32.8% |
| A/B | 4 | Default | 0.1 | Q1 | 158.44 → 99.84 | -37.0% | -35.7% | -41.4% | 333.37 → 291.23 | 19.3% |
| A/B repeat | 4 | Default | 0.1 | Q1 | 161.29 → 108.25 | -32.9% | -35.8% | -29.9% | 329.52 → 280.76 | 34.0% |
| A/A repeat | 4 | Default | 0.1 | Q1 | 163.39 → 175.58 | +7.5% | -28.9% | +30.7% | 329.25 → 331.80 | 34.6% |
| A/B | 4 | Default | 0.25 | Q1 | 564.38 → 244.48 | -56.7% | -57.9% | -55.5% | 636.23 → 481.35 | 20.1% |
| A/B repeat | 4 | Default | 0.25 | Q1 | 440.38 → 255.19 | -42.1% | -47.7% | -35.8% | 599.51 → 407.46 | 17.3% |
| A/A | 4 | Default | 0.25 | Q1 | 487.43 → 468.24 | -3.9% | -21.3% | +7.5% | 640.36 → 646.39 | 30.0% |

On one worker the largest change on the unchanged Q1 wheel was 3.8% overall. On four workers Q1 at SF 0.1 fell 37.0% and 32.9%. At SF 0.25 the baseline moved by 124 ms between comparisons. Both orders favored B, but the size of the improvement varied. The unchanged four-worker control at that scale moved by −21.3% and +7.5% across its pairs.

Q14 did not select this projection. Its initial 4.3% slowdown fell to 0.3% on another core. With spill disabled Q1 was 4.3% and 2.5% slower. Each of those comparisons changed direction between pairs. Both wheels already used the fused decimal loop there.

## Q1 costs

First pull and Python conversion are timed in the warm runs. Argument time is the exclusive `aggregateArguments` time from a separate profile on the last worker of each invocation. CPU, managed allocation and GC pauses come from that profile. Tracked memory covers the query's accounts. Worker peak covers the worker process lifetime. RSS gives the highest sampled process-tree usage across the comparison, including the driver, input generator and DuckDB.

| Workers and limits | SF | First pull ms | Python ms | Arguments ms | CPU ms | Allocated MB | GC pause ms | Tracked MiB | Worker peak MiB | RSS MiB |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- | ---: |
| 1 default | 0.1 | 180.67 → 126.96 | 0.13 → 0.13 | 56.46 → 19.01 | 174.92 → 140.85 | 63.64 → 63.63 | 4.79 → 5.01 | 0.02 → 0.02 | 114.38 → 118.10 | 562.6 |
| 1 default repeat | 0.1 | 190.35 → 127.44 | 0.13 → 0.13 | 58.54 → 19.16 | 178.18 → 130.39 | 63.64 → 63.60 | 4.94 → 4.33 | 0.02 → 0.02 | 119.30 → 126.44 | 560.5 |
| 1 default | 0.25 | 445.56 → 314.06 | 0.14 → 0.14 | 149.80 → 44.78 | 431.51 → 316.64 | 158.84 → 158.74 | 16.78 → 13.49 | 0.02 → 0.02 | 132.30 → 129.96 | 627.2 |
| 1 tight | 0.1 | 191.19 → 131.60 | 0.14 → 0.14 | 59.56 → 18.50 | 186.32 → 132.31 | 63.64 → 63.61 | 7.01 → 5.63 | 0.02 → 0.02 | 112.09 → 115.22 | 556.4 |
| 1 disabled | 0.1 | 106.68 → 111.28 | 0.13 → 0.14 | Fused | 111.75 → 114.56 | 20.07 → 20.05 | 8.58 → 9.24 | 0.04 → 0.04 | 107.44 → 108.65 | 556.6 |
| 1 disabled repeat | 0.1 | 103.69 → 106.30 | 0.13 → 0.14 | Fused | 105.36 → 114.62 | 20.07 → 20.05 | 6.68 → 7.88 | 0.04 → 0.04 | 102.01 → 108.99 | 560.5 |
| 4 default | 0.1 | 157.96 → 99.34 | 0.14 → 0.14 | 60.27 → 20.16 | 220.88 → 169.71 | 63.75 → 63.72 | 11.06 → 11.70 | 0.02 → 0.02 | 175.78 → 189.66 | 563.7 |
| 4 default repeat | 0.1 | 160.54 → 103.14 | 0.14 → 0.14 | 69.04 → 18.77 | 228.15 → 152.75 | 63.74 → 63.79 | 10.47 → 8.64 | 0.02 → 0.02 | 183.28 → 176.84 | 562.5 |
| 4 default | 0.25 | 563.70 → 244.01 | 0.17 → 0.13 | 117.82 → 46.06 | 936.86 → 409.51 | 159.03 → 158.99 | 34.59 → 18.58 | 0.02 → 0.02 | 205.68 → 201.87 | 634.6 |
| 4 default repeat | 0.25 | 439.95 → 254.55 | 0.13 → 0.14 | 451.72 → 45.25 | 978.71 → 360.25 | 159.03 → 159.02 | 33.95 → 15.24 | 0.02 → 0.02 | 210.56 → 211.33 | 679.1 |

On one worker at SF 0.1 the exclusive cost of evaluating Q1's arguments fell from 56.46 to 19.01 ms and then from 58.54 to 19.16 ms. Managed allocation stayed close to 64 MB. Each query still produces two columns. The second product reads 591,856 values from the first. At SF 0.25 this increases to 1,478,426 reused values and the one-worker argument cost fell from 149.80 to 44.78 ms.

The four-worker peak at SF 0.1 rose by 13.88 MiB in one comparison and fell by 6.44 MiB on the repeat. On the larger input a separate four-worker profile on A spent more time on arguments than the median warm execution spent on the entire query. Profiles use a separate execution and can include outliers. DuckDB remained faster, taking 30.73 ms on one thread for the initial SF 0.1 comparison and 69.45 ms at SF 0.25. Both engines collected Python rows. The resource limits differ.

## Repeated execution in one worker

Each session ran Q1 once cold and then 30 more times on one worker at SF 0.1 with default limits. Each row uses four sessions. The last pair columns show the individual changes for warm executions 11–30. All answers matched DuckDB.

| Core | Builds | First warm ms | Warm 2–10 ms | Warm 11–30 ms | Change 11–30 | Pair 1 | Pair 2 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 21 | A/A | 185.84 → 192.84 | 183.91 → 188.91 | 189.49 → 192.66 | +1.7% | +3.1% | +7.6% |
| 21 | A/B | 196.92 → 131.42 | 184.22 → 133.84 | 185.24 → 130.62 | −29.5% | −24.8% | −33.4% |
| 10 | A/A | 204.98 → 198.39 | 192.04 → 193.32 | 186.26 → 202.63 | +8.8% | −34.1% | +52.4% |
| 10 | A/B | 194.97 → 129.26 | 188.84 → 132.13 | 189.68 → 127.67 | −32.7% | −31.8% | −45.8% |

For a diagnostic count, a spike is a warm sample above 130% of the same worker's median over its first ten warm executions. Across the A/B sessions A had 16 such samples out of 120 and B had four out of 120. The identical-wheel controls had 60 out of 240. The long-session medians support the latency result. The variable spike counts warrant further tracing before attributing them to a specific runtime mechanism.

## All 22 queries

One worker at SF 0.1. Totals sum the warm medians. In the detailed table each cell gives A → B in ms with the percentage change. **↑** marks a slowdown in both orders, even when small.

| Limits | A ms | B ms | Change |
| --- | ---: | ---: | ---: |
| Default | 2,401.35 | 2,244.02 | -6.6% |
| Default repeat | 2,172.74 | 2,118.16 | -2.5% |
| Tight | 3,005.84 | 3,107.93 | +3.4% |
| Tight repeat | 2,498.85 | 2,496.13 | -0.1% |
| Spill disabled | 1,601.61 | 1,615.83 | +0.9% |
| Spill disabled repeat | 1,517.52 | 1,515.90 | -0.1% |

Both default comparisons were faster overall. Tight limits and spill disabled showed mixed totals. Q1 ran 28.4–35.1% faster within the four spill-enabled suites. With spill disabled, both wheels already reused Q1's discounted amount. Q3, Q5, Q10, Q15 and Q19 also used the new product loop. Only Q1 reused a previous argument.

At the defaults Q18 ran slower in both orders each time. The increase fell from 16.9% to 1.1%. On the repeat Q11 slowed 32.0%. With tight limits Q2, Q4, Q6, Q7, Q8, Q12, Q13 and Q20 slowed in both orders on both cores. Q3 slowed 19.8% in the first tight comparison and then improved 2.3%. With spill disabled Q7 and Q16 slowed in both orders both times. The [roadmap](../../docs/roadmap.md#analytical-execution-after-milestone-098) retains these checks.

| Query | Default | Default repeat | Tight | Tight repeat | Spill disabled | Spill disabled repeat |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 197.96 → 128.44 (-35.1%) | 179.21 → 127.58 (-28.8%) | 217.32 → 144.67 (-33.4%) | 180.26 → 129.05 (-28.4%) | 106.61 → 106.89 (+0.3%) | 101.06 → 103.21 (+2.1%) |
| Q2 | 72.74 → 74.68 (+2.7%) | 69.74 → 69.11 (-0.9%) | 69.42 → 80.04 (+15.3%) **↑** | 65.45 → 68.46 (+4.6%) **↑** | 27.14 → 28.69 (+5.7%) **↑** | 26.95 → 26.56 (-1.4%) |
| Q3 | 103.03 → 103.70 (+0.6%) | 92.17 → 88.82 (-3.6%) | 100.64 → 120.52 (+19.8%) **↑** | 94.94 → 92.73 (-2.3%) | 63.07 → 61.77 (-2.1%) | 61.65 → 59.23 (-3.9%) |
| Q4 | 49.53 → 47.64 (-3.8%) | 45.81 → 44.82 (-2.1%) | 106.89 → 135.52 (+26.8%) **↑** | 98.76 → 102.43 (+3.7%) **↑** | 30.01 → 30.85 (+2.8%) | 29.12 → 30.04 (+3.2%) |
| Q5 | 114.98 → 104.79 (-8.9%) | 107.42 → 104.06 (-3.1%) | 125.91 → 133.03 (+5.7%) | 106.34 → 104.20 (-2.0%) | 66.21 → 63.16 (-4.6%) | 64.98 → 61.99 (-4.6%) |
| Q6 | 38.18 → 37.15 (-2.7%) | 37.03 → 35.44 (-4.3%) | 41.38 → 43.84 (+5.9%) **↑** | 35.10 → 35.54 (+1.3%) **↑** | 37.02 → 36.72 (-0.8%) | 35.28 → 37.34 (+5.9%) **↑** |
| Q7 | 95.18 → 89.36 (-6.1%) | 89.23 → 92.23 (+3.4%) | 95.50 → 105.05 (+10.0%) **↑** | 87.63 → 93.40 (+6.6%) **↑** | 64.30 → 84.15 (+30.9%) **↑** | 59.22 → 63.13 (+6.6%) **↑** |
| Q8 | 106.84 → 101.93 (-4.6%) | 91.68 → 91.67 (-0.0%) | 108.65 → 119.37 (+9.9%) **↑** | 89.67 → 99.87 (+11.4%) **↑** | 74.57 → 79.58 (+6.7%) **↑** | 73.81 → 74.50 (+0.9%) |
| Q9 | 245.72 → 217.49 (-11.5%) | 214.52 → 209.47 (-2.4%) | 323.97 → 348.28 (+7.5%) **↑** | 254.83 → 259.26 (+1.7%) | 142.49 → 145.07 (+1.8%) **↑** | 137.76 → 138.56 (+0.6%) |
| Q10 | 213.08 → 216.10 (+1.4%) | 199.53 → 197.20 (-1.2%) | 255.95 → 245.82 (-4.0%) | 217.53 → 223.89 (+2.9%) | 118.65 → 122.23 (+3.0%) | 115.61 → 112.91 (-2.3%) |
| Q11 | 76.82 → 43.66 (-43.2%) | 40.84 → 53.90 (+32.0%) **↑** | 47.58 → 47.72 (+0.3%) | 41.27 → 41.75 (+1.2%) **↑** | 33.13 → 34.16 (+3.1%) | 31.14 → 32.17 (+3.3%) |
| Q12 | 67.53 → 62.97 (-6.8%) | 60.48 → 62.10 (+2.7%) **↑** | 70.51 → 75.27 (+6.8%) **↑** | 61.33 → 63.61 (+3.7%) **↑** | 68.01 → 70.31 (+3.4%) | 68.69 → 68.78 (+0.1%) |
| Q13 | 90.10 → 90.57 (+0.5%) | 80.83 → 87.56 (+8.3%) **↑** | 251.13 → 272.95 (+8.7%) **↑** | 203.83 → 216.78 (+6.4%) **↑** | 91.30 → 94.46 (+3.5%) | 82.03 → 82.03 (-0.0%) |
| Q14 | 84.75 → 85.46 (+0.8%) | 82.86 → 83.48 (+0.7%) | 95.31 → 112.41 (+17.9%) **↑** | 80.60 → 87.02 (+8.0%) | 49.08 → 49.78 (+1.4%) | 47.47 → 47.46 (-0.0%) |
| Q15 | 48.28 → 39.89 (-17.4%) | 44.28 → 36.55 (-17.5%) | 47.43 → 40.41 (-14.8%) | 44.63 → 37.83 (-15.2%) | 40.86 → 31.56 (-22.8%) | 37.28 → 29.57 (-20.7%) |
| Q16 | 66.79 → 66.51 (-0.4%) | 65.02 → 63.81 (-1.9%) | 67.84 → 74.50 (+9.8%) **↑** | 63.34 → 62.57 (-1.2%) | 34.46 → 35.94 (+4.3%) **↑** | 33.09 → 33.62 (+1.6%) **↑** |
| Q17 | 174.40 → 166.02 (-4.8%) | 162.65 → 161.12 (-0.9%) | 211.46 → 237.30 (+12.2%) | 160.45 → 156.10 (-2.7%) | 111.53 → 101.95 (-8.6%) | 96.36 → 99.30 (+3.0%) **↑** |
| Q18 | 159.34 → 186.31 (+16.9%) **↑** | 151.39 → 153.10 (+1.1%) **↑** | 193.02 → 198.08 (+2.6%) | 169.66 → 180.32 (+6.3%) **↑** | 76.02 → 81.43 (+7.1%) **↑** | 75.84 → 74.75 (-1.4%) |
| Q19 | 88.98 → 84.94 (-4.5%) | 83.30 → 78.36 (-5.9%) | 96.77 → 94.66 (-2.2%) | 84.61 → 78.03 (-7.8%) | 84.08 → 82.24 (-2.2%) | 83.40 → 78.88 (-5.4%) |
| Q20 | 118.90 → 115.12 (-3.2%) | 103.07 → 104.05 (+1.0%) **↑** | 136.36 → 162.17 (+18.9%) **↑** | 118.80 → 120.57 (+1.5%) **↑** | 84.00 → 77.42 (-7.8%) | 66.11 → 69.60 (+5.3%) |
| Q21 | 140.79 → 134.40 (-4.5%) | 127.89 → 129.45 (+1.2%) **↑** | 293.45 → 262.99 (-10.4%) | 197.18 → 199.93 (+1.4%) | 155.75 → 153.12 (-1.7%) | 149.57 → 151.25 (+1.1%) |
| Q22 | 47.43 → 46.88 (-1.2%) | 43.80 → 44.27 (+1.1%) | 49.33 → 53.33 (+8.1%) | 42.65 → 42.78 (+0.3%) | 43.31 → 44.34 (+2.4%) | 41.09 → 41.01 (-0.2%) |

### Checking Q7 and Q18

| Builds | Workers | Limits | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | Disabled | 0.1 | Q7 | 72.44 → 61.91 | -14.5% | -17.1% | -3.1% | 251.78 → 238.23 | 28.1% |
| A/A | 1 | Disabled | 0.1 | Q18 | 72.95 → 72.99 | +0.1% | +0.6% | -0.3% | 261.87 → 254.12 | 28.1% |
| A/B | 1 | Disabled | 0.1 | Q7 | 60.83 → 64.62 | +6.2% | +13.7% | +6.1% | 239.77 → 250.97 | 5.3% |
| A/B | 1 | Disabled | 0.1 | Q18 | 71.06 → 71.23 | +0.2% | +11.9% | -1.4% | 247.96 → 249.14 | 5.3% |
| A/B | 1 | Default | 0.1 | Q18 | 151.30 → 152.66 | +0.9% | -2.4% | +1.8% | 321.52 → 324.57 | 1.9% |

Neither query used the new decimal loop. Q18 was 16.9% slower in the first default suite. The change was 0.9% in isolation and the pairs differed in sign. With spill disabled the two suite comparisons showed Q7 slowdowns of 30.9% and 6.6%. The individual comparison was 6.2% slower overall and slower in both orders. Its unchanged control moved by 14.5%. Keep Q7 on the regression list.

## Reproduce

Follow the [installed Release wheel procedure](filtered-parquet-reads.md#reproduce). Both builds report QEngine 0.88.0. An independent Linux build reproduced B's wheel and CycloneDX inventory byte for byte. These local tests used a shared AMD Ryzen Threadripper 3970X with Linux x86-64, SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0.

| Build | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `b4396b86eb335f3cc9087564f3fa7ac3e88a46f3` | `3f5b43fb3f92cc94816d1db585d01c163b5670973822126d285a139532315ce5` |
| B | `776ed52d17cbed0317b8810a5f97840c9d5306ae` | `8c70199a85e75e555be057ce019627a3d476d5225d85d798fedabc67c586d425` |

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
        taskset -c 21 "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 --queries 1,14 \
        --runs 6 --phase-timings --execution-parallelism 1 --parquet-parallelism 1 \
        --duckdb-threads 1 --output "$out/$run.json"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" --output "$out/$1-$2.json"
done
```

Use `a1 b1 b2 a2` for ABBA and use A throughout for A/A. Runs count independent cold and warm pairs per query in each invocation. For four cores set the processor count and all three thread and parallelism flags to four. For tight limits add `--max-memory-bytes 67108864 --max-state-rows 32768`. For spill disabled add `--no-spill`. For all queries omit `--queries`. Some comparisons ran concurrently on separate physical cores.

| Queries | Limits | SF | Builds | Order | CPU IDs | Runs |
| --- | --- | --- | --- | --- | --- | --- |
| 1,14 | Default | 0.1 | A/A | ABBA | 21 | 4 |
| 1,14 | Default | 0.1 | A/B | BAAB | 21 | 6 |
| 1,14 | Default | 0.1 | A/B repeat | ABBA | 10 | 6 |
| 1,14 | Default | 0.1 | A/A repeat | BAAB | 10 | 4 |
| 1 | Default | 0.25 | A/B | ABBA | 15 | 4 |
| 1 | Tight | 0.1 | A/B | BAAB | 15 | 5 |
| 1 | Disabled | 0.1 | A/B | ABBA | 15 | 5 |
| 1 | Disabled | 0.1 | A/B repeat | BAAB | 13 | 5 |
| 1 | Disabled | 0.1 | A/A | ABBA | 13 | 4 |
| 1 | Default | 0.1 | A/A | BAAB | 22,19,16,14 | 3 |
| 1 | Default | 0.1 | A/B | ABBA | 22,19,16,14 | 5 |
| 1 | Default | 0.1 | A/B repeat | BAAB | 20,23,26,29 | 5 |
| 1 | Default | 0.1 | A/A repeat | ABBA | 20,23,26,29 | 3 |
| 1 | Default | 0.25 | A/B | BAAB | 22,19,16,14 | 3 |
| 1 | Default | 0.25 | A/B repeat | ABBA | 22,19,16,14 | 3 |
| 1 | Default | 0.25 | A/A | BAAB | 22,19,16,14 | 2 |
| All | Default | 0.1 | A/B | BAAB | 24 | 2 |
| All | Default | 0.1 | A/B repeat | ABBA | 25 | 2 |
| All | Tight | 0.1 | A/B | ABBA | 28 | 2 |
| All | Tight | 0.1 | A/B repeat | BAAB | 21 | 2 |
| All | Disabled | 0.1 | A/B | ABBA | 12 | 2 |
| All | Disabled | 0.1 | A/B repeat | BAAB | 11 | 2 |
| 7,18 | Disabled | 0.1 | A/A | BAAB | 17 | 3 |
| 7,18 | Disabled | 0.1 | A/B | ABBA | 17 | 5 |
| 18 | Default | 0.1 | A/B | BAAB | 17 | 5 |

For the long sessions use one core, default limits, `--queries 1 --runs 1` and a temporary copy of the driver with the QEngine repeat loop extended. Use A/A followed by A/B on core 21 with ABBA, then core 10 with BAAB. Keep the validation inside the repeat loop. Check the inputs, SQL, columns, rows, execution settings and sample counts directly. The standard comparison expects one warm execution per cold execution.

```bash
sed -e '/^def repark_dotnet_query(/,/^def main(/s/for repeat in range(2):/for repeat in range(31):/' \
    -e 's/tpch-derived-parquet-v1/q1-worker-lifetime-diagnostic/' \
    tools/benchmarks/tpch.py > "$out/worker.py"
```

To repeat the separate compilation diagnostic, change 31 to 55 and run A and B once each with `DOTNET_JitDisasmSummary=1` and a distinct absolute `DOTNET_JitStdOutFile` for each wheel. Count lines matching `dynamicClass.*DecimalBatchInput`. The original trace used cores 21 and 23 and also logged the end of each execution. All data tests used generated inputs, disposable directories, loopback-only networking and the memory and disk supervisor. These measurements cover local execution without concurrent clients.
