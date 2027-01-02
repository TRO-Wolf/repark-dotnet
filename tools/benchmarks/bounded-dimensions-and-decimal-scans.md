# Bounded joins, decimal scans and first actions

At SF 0.25, bounded Q2 went from 157 to 37 ms and Q10 went from 587 to 272 ms. Both finished without spilling. At SF 0.1, Q2 improved in both orders while Q10 already fit in memory. The [overnight plan](../../docs/overnight-query-plan.md) starts from these measurements.

A is the installed Release wheel from the [previous comparison](oversized-counts-and-partial-pages.md). F is this change. A/A uses two installations of A. H predates the last round of serial scan changes. Arrows point from the baseline to the candidate. Percentages give the two execution orders separately, with negative values indicating a reduction. Timings are from deterministic local data on a shared host.

Warm time is the average of four session medians per wheel. Each session starts with one cold call. CPU, GC, allocation, operator self time, spill writes and runs are medians from separate profiles. Allocation covers managed bytes across the worker. Tracked memory, worker peak RSS and live spill are maxima. Each comparison checked DuckDB results, input identity, SQL, output schema, limits and release of tracked resources. The queries are derived from TPC-H. Results are specific to these inputs.

## Bounded Q2 and Q10

We wanted to reduce sorting, boxing and repeated staging without relaxing the 32,768-row limit. For Q2 a [decimal reducer](../../src/RePark/Operators/Aggregates/DecimalExtremeRuns.cs) retains one exact MIN or MAX for each run of an integer key. Sampling only determines eligibility. The existing partial ordering check detects a return to an earlier key, including a late null, and sorts the partials if needed. A [typed hash index](../../src/RePark/Operators/Joins/SpillInnerJoin.cs) preserves all matches for key-only integer and decimal pairs.

At SF 0.1, 16,320 input rows became 11,985 final partials. At SF 0.25, 38,080 became 28,468. Aggregate self time at the larger scale fell from 68.51 to 5.73 ms. The two-order improvement in warm time exceeded the matching A/A movement at both sizes.

For Q10 the [join](../../docs/join-planning.md#filtering-an-oversized-dimension) can now filter an oversized customer build from a completed probe. At SF 0.25 the filter rejected 28,058 of 37,500 customer rows. The [grouping operator](../../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs) can use one third of the row limit for repeated groups with at least five keys while keeping its byte allowance. All 9,442 groups fit, up from 8,192. Join self time fell from 240.91 to 100.94 ms, while aggregate self time rose from 77.19 to 104.39 ms.

A trial also buffered the smaller dimension at SF 0.1. Warm Q10 rose from 98.42 to 108.19 ms. The retained rule requires a footer estimate above the row limit. The ordinary resident join handles the smaller case.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q2 0.1 A/A | 71.98 → 63.05 | -17.5% / -6.5% | 86.30 → 95.11 | +7.0% / +35.2% | 15.30 → 15.31 | 7.13 → 7.13 |
| Q10 0.1 A/A | 105.79 → 88.89 | -4.9% / -26.7% | 177.57 → 218.92 | +31.1% / +18.2% | 11.23 → 11.23 | 8.45 → 8.45 |
| Q2 0.1 | 75.83 → 26.01 | -68.4% / -62.7% | 91.37 → 41.99 | -63.5% / -48.2% | 15.30 → 4.58 | 7.13 → 3.86 |
| Q10 0.1 | 118.66 → 118.52 | +0.5% / -0.7% | 217.43 → 207.51 | +2.3% / -3.2% | 11.23 → 11.27 | 8.45 → 9.02 |
| Q2 0.25 A/A | 145.87 → 157.13 | +21.8% / -6.7% | 167.85 → 191.82 | +34.7% / -9.7% | 38.40 → 38.40 | 13.66 → 13.66 |
| Q10 0.25 A/A | 585.76 → 613.01 | +29.3% / -18.0% | 728.67 → 547.21 | -41.8% / +3.4% | 95.10 → 95.10 | 15.19 → 15.19 |
| Q2 0.25 | 156.61 → 37.09 | -75.3% / -77.2% | 176.57 → 67.98 | -57.4% / -66.6% | 38.40 → 7.27 | 13.66 → 6.30 |
| Q10 0.25 | 586.65 → 272.09 | -53.2% / -54.1% | 582.07 → 476.95 | -18.8% / -15.6% | 95.10 → 29.11 | 15.19 → 10.35 |
| Q10 alone A/A | 120.25 → 118.72 | +0.2% / -2.6% | 183.70 → 180.12 | +12.8% / -14.2% | 11.24 → 11.23 | 8.45 → 8.45 |
| Q10 alone | 113.27 → 114.43 | +8.9% / -6.4% | 226.46 → 189.47 | -4.3% / -26.8% | 11.24 → 11.26 | 8.45 → 9.02 |
| Q10 repeat | 122.20 → 97.79 | +4.4% / -40.6% | 211.06 → 176.42 | -4.1% / -19.7% | 11.23 → 11.26 | 8.45 → 9.02 |

At the smaller scale both isolated Q10 comparisons split by order. The median number of Gen 2 collections fell from seven to two in the mixed run, but peak tracked state rose by 0.57 MiB. Small Q10 remains a priority.

| Query and SF | Runs | Bytes written | Peak live bytes |
| --- | --- | --- | --- |
| Q2 0.1 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q10 0.1 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q2 0.25 | 2 → 0 | 916,864 → 0 | 916,864 → 0 |
| Q10 0.25 | 16 → 0 | 7,988,168 → 0 | 7,988,168 → 0 |
| Q21 0.1 | 20 → 4 | 8,338,304 → 7,361,776 | 2,366,232 → 2,366,232 |
| Q21 0.25 | 56 → 56 | 25,806,688 → 25,806,688 | 6,733,576 → 6,733,576 |

## Q21 and Q8 startup

The Q21 probe can also narrow a filtered key-only Parquet build. At SF 0.1 the new filter tested 72,884 rows and rejected 64,767. It cut 16 runs and 976,528 bytes of writes. The peak live spill stayed the same. The larger case still required partitioning.

An early version forced a complete probe on Q8 at SF 0.25. Warm time rose from 73.02 to 107.31 ms and sparse decoding disappeared. The [new guard](../../tests/RePark.Tests/FilterDimensionBuildTests.cs) keeps build-first evaluation whenever a Parquet payload reader can borrow membership. Both installed wheels recorded 1,360,288 late decoded values at SF 0.1 and 3,359,352 at SF 0.25.

To reduce schema setup the [decimal projection](../../src/RePark/Expressions/ScalarExpression.DecimalBatch.cs) uses typed arithmetic for a column combined with a literal adjustment of another column. It preserves left-to-right evaluation and defers scalar compilation until requested. A separate `DOTNET_JitDisasmSummary=1` trace across one fresh and one prestarted Q8 invocation showed ten `lambda_method` entries on A and four on F. The timing runs had tracing off.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q21 0.1 A/A | 77.90 → 81.77 | +10.0% / +0.5% | 141.95 → 143.88 | +3.8% / -3.0% | 10.10 → 10.10 | 2.69 → 2.69 |
| Q8 0.1 A/A | 34.02 → 35.25 | +0.7% / +6.5% | 63.84 → 63.28 | -11.2% / +16.0% | 4.63 → 4.64 | 3.87 → 3.87 |
| Q21 0.1 | 84.70 → 79.65 | -7.9% / -3.9% | 140.66 → 141.06 | -5.4% / -0.4% | 10.09 → 8.01 | 2.69 → 2.31 |
| Q8 0.1 | 39.04 → 33.93 | -21.8% / -4.1% | 69.96 → 66.01 | -6.3% / -5.8% | 4.62 → 4.66 | 3.87 → 3.87 |
| Q21 0.25 | 300.78 → 290.96 | -16.7% / +13.8% | 501.51 → 504.65 | -9.9% / +7.9% | 42.32 → 42.36 | 5.56 → 5.56 |
| Q8 0.25 | 77.85 → 69.97 | -6.6% / -13.4% | 157.80 → 140.06 | -14.7% / -10.1% | 10.09 → 10.12 | 6.86 → 6.86 |
| Q21 0.25 A/A | 281.35 → 301.17 | +7.5% / +6.6% | 478.42 → 548.71 | +9.4% / +16.3% | 42.34 → 42.33 | 5.56 → 5.56 |
| Q8 0.25 A/A | 71.18 → 71.48 | +5.3% / -4.3% | 144.78 → 139.58 | -3.6% / -2.2% | 10.09 → 10.10 | 6.86 → 6.86 |
| Q21 0.25 repeat | 266.99 → 265.84 | +2.1% / -3.0% | 484.04 → 462.47 | -4.6% / -5.6% | 42.34 → 42.49 | 5.56 → 5.56 |
| Q8 0.25 repeat | 68.06 → 67.68 | +0.9% / -2.0% | 143.24 → 143.34 | +1.0% / -2.8% | 10.10 → 10.11 | 6.86 → 6.86 |

For each startup comparison, four independent workers per wheel ran one measured first action and four warm calls. Prestarted workers had completed the handshake before timing. Pull is the incremental interval from schema through first pull here. CPU uses the worker counters around the action. RSS is residency after the first call.

| Query | Worker | First ms | First by order | Schema ms | Pull ms | Python ms | CPU ms | RSS MiB | Warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 A/A | fresh | 247.22 → 247.12 | +1.8% / -1.8% | 76.32 → 75.79 | 169.91 → 170.32 | 0.11 → 0.11 | 287.50 → 292.50 | 139.36 → 140.92 | 73.86 → 72.86 |
| Q21 A/A | prestarted | 205.27 → 206.74 | -0.2% / +1.7% | 33.16 → 33.45 | 171.37 → 172.69 | 0.09 → 0.08 | 250.00 → 250.00 | 141.54 → 141.02 | 75.97 → 76.25 |
| Q21 | fresh | 253.62 → 259.71 | +4.4% / +0.4% | 78.82 → 77.64 | 173.68 → 180.98 | 0.12 → 0.12 | 297.50 → 287.50 | 139.42 → 139.84 | 77.27 → 72.75 |
| Q21 | prestarted | 213.87 → 212.88 | -2.1% / +1.2% | 34.42 → 35.11 | 178.85 → 177.02 | 0.06 → 0.09 | 257.50 → 255.00 | 140.60 → 143.63 | 76.84 → 72.18 |
| Q21 repeat | fresh | 240.92 → 243.77 | +1.9% / +0.5% | 74.57 → 74.70 | 165.35 → 168.05 | 0.11 → 0.12 | 290.00 → 277.50 | 139.84 → 142.73 | 76.66 → 71.25 |
| Q21 repeat | prestarted | 206.11 → 200.53 | -5.8% / +0.6% | 34.43 → 32.81 | 171.04 → 167.06 | 0.07 → 0.08 | 250.00 → 247.50 | 141.92 → 145.54 | 78.18 → 72.54 |
| Q8 A/A | fresh | 235.25 → 222.56 | +0.7% / -10.6% | 110.70 → 114.55 | 122.67 → 106.93 | 0.13 → 0.13 | 255.00 → 245.00 | 151.04 → 153.39 | 34.04 → 35.45 |
| Q8 A/A | prestarted | 185.71 → 184.73 | -3.7% / +2.7% | 76.55 → 74.22 | 108.60 → 109.95 | 0.07 → 0.07 | 217.50 → 210.00 | 152.78 → 149.75 | 35.42 → 35.22 |
| Q8 | fresh | 223.03 → 212.92 | -9.2% / +0.6% | 116.65 → 88.33 | 105.07 → 123.37 | 0.14 → 0.13 | 240.00 → 237.50 | 153.96 → 153.97 | 36.02 → 31.78 |
| Q8 | prestarted | 186.15 → 179.66 | -2.9% / -4.1% | 76.64 → 46.92 | 108.93 → 132.21 | 0.07 → 0.06 | 207.50 → 210.00 | 153.32 → 152.37 | 36.22 → 31.60 |
| Q8 repeat | fresh | 225.71 → 217.55 | +4.8% / -10.9% | 116.52 → 87.21 | 108.03 → 129.12 | 0.14 → 0.14 | 247.50 → 235.00 | 153.43 → 157.06 | 35.63 → 31.71 |
| Q8 repeat | prestarted | 188.66 → 174.03 | -11.6% / -3.5% | 78.86 → 45.78 | 109.27 → 127.68 | 0.07 → 0.07 | 205.00 → 195.00 | 151.62 → 153.05 | 35.71 → 31.80 |

Q8 schema time dropped by 28–33 ms across both runs, while the first pull after schema took roughly 18–23 ms longer. The prestarted first action improved in all four order comparisons. Fresh Q8 first actions split by order and the smaller mixed-session cold call got slower. Warm Q8 fell from 77.85 to 69.97 ms in the first SF 0.25 run, then split by order in the repeat. Keep the typed projection for lower schema cost and the consistent warm improvement in the first-action sessions. End-to-end fresh startup still needs work.

Fresh Q21 first actions rose 6.09 ms and 2.85 ms across the two comparisons. Worker CPU fell in both, but the first pull took longer. Prestarted first calls split by order. Keep the filter for the smaller allocation and spill volume at SF 0.1. Treat Q21 startup and the 56 runs at SF 0.25 as open work.

## Serial CPU and variability

The [reader](../../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs) now accepts a pair of integer keys with a decimal on the serial path. It also handles one or two strings in projections of up to seven columns with at least two Int64-backed decimals and an integer or date. A native Arrow owner supplies both the text and the row count. Numeric columns advance in lockstep even for a short last page. String ownership follows the returned batch. Nested columns, unsupported storage, coalescing and scarce scratch retain their ordinary readers.

We checked Q1 and Q2 CPU against both A and H. Q15 served as a control. Serial Q20 read 600,572 rows through the decimal reader at SF 0.1. This change does not select that reader for the reused serial Q2 pages.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 A/A | 65.16 → 64.74 | -0.9% / -0.3% | 68.36 → 67.34 | -2.2% / -1.2% | 0.46 → 0.46 | 0.04 → 0.04 |
| Q2 A/A | 17.96 → 17.40 | -5.5% / -0.6% | 17.34 → 17.34 | -7.7% / +10.8% | 6.09 → 6.09 | 7.48 → 7.48 |
| Q20 A/A | 38.01 → 37.63 | +1.8% / -3.7% | 37.85 → 38.36 | +5.2% / -1.2% | 7.28 → 7.28 | 16.78 → 16.78 |
| Q15 A/A | 23.49 → 23.53 | -0.7% / +1.1% | 24.93 → 25.02 | -2.0% / +1.4% | 2.80 → 2.80 | 1.42 → 1.42 |
| Q1 | 68.26 → 63.29 | -7.2% / -7.4% | 71.11 → 64.05 | -9.3% / -10.2% | 0.46 → 0.49 | 0.04 → 0.18 |
| Q2 | 18.76 → 19.02 | -1.2% / +3.9% | 18.82 → 19.99 | +15.2% / +1.1% | 6.09 → 6.09 | 7.48 → 7.48 |
| Q20 | 43.28 → 37.34 | -12.2% / -15.2% | 42.09 → 37.47 | -10.1% / -8.5% | 7.28 → 7.24 | 16.78 → 16.82 |
| Q15 | 25.13 → 24.67 | -1.6% / -2.0% | 26.98 → 26.70 | -1.4% / -1.7% | 2.80 → 2.80 | 1.42 → 1.42 |
| Q1 H/F | 66.59 → 62.28 | -6.3% / -6.7% | 72.24 → 62.77 | -13.3% / -12.9% | 0.46 → 0.49 | 0.04 → 0.18 |
| Q2 H/F | 18.04 → 18.01 | +0.1% / -0.4% | 17.81 → 17.67 | -6.4% / +3.5% | 6.09 → 6.09 | 7.48 → 7.48 |
| Q20 H/F | 40.86 → 36.22 | -12.8% / -9.9% | 40.81 → 38.02 | -14.9% / -1.5% | 7.28 → 7.24 | 16.78 → 16.82 |
| Q15 H/F | 25.43 → 24.91 | -1.3% / -2.8% | 26.45 → 25.80 | +0.1% / -5.3% | 2.80 → 2.80 | 1.42 → 1.42 |
| Q20 0.25 | 116.70 → 102.86 | -9.6% / -14.1% | 124.11 → 109.40 | -13.2% / -6.8% | 22.34 → 22.24 | 41.84 → 41.84 |
| Q2 0.25 | 32.26 → 32.84 | -2.7% / +6.7% | 32.42 → 33.14 | +1.9% / +0.9% | 13.69 → 13.69 | 18.06 → 18.06 |
| Q1 0.25 | 165.82 → 153.98 | -6.1% / -8.2% | 173.08 → 155.31 | -11.0% / -10.1% | 1.07 → 1.12 | 0.04 → 0.18 |

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q2 A/A | 18.54 → 18.17 | -3.9% / +0.0% | 18.18 → 17.52 | -6.2% / -2.7% | 6.09 → 6.09 | 7.48 → 7.48 |
| Q14 A/A | 36.68 → 36.05 | +0.1% / -3.5% | 37.09 → 36.69 | +0.4% / -2.7% | 1.67 → 1.67 | 3.20 → 3.20 |
| Q16 A/A | 13.55 → 13.26 | -3.5% / -0.8% | 12.80 → 12.38 | -2.7% / -2.8% | 2.89 → 2.89 | 1.16 → 1.16 |
| Q22 A/A | 35.31 → 35.19 | +1.2% / -1.8% | 35.50 → 35.15 | -0.8% / +0.0% | 6.80 → 6.80 | 0.06 → 0.06 |
| Q2 | 18.23 → 18.14 | -0.5% / -0.5% | 17.89 → 18.06 | -1.4% / +3.4% | 6.09 → 6.09 | 7.48 → 7.48 |
| Q14 | 36.39 → 32.90 | -9.2% / -10.0% | 36.38 → 33.43 | -8.3% / -7.0% | 1.67 → 1.69 | 3.20 → 3.20 |
| Q16 | 13.09 → 13.19 | +1.8% / -0.3% | 12.24 → 12.59 | +1.6% / +2.7% | 2.89 → 2.89 | 1.16 → 1.16 |
| Q22 | 33.96 → 35.47 | +5.4% / +3.5% | 34.77 → 35.19 | +5.1% / -0.8% | 6.80 → 6.80 | 0.06 → 0.06 |

Serial Q1 and Q20 improved against both baselines at SF 0.1 and against A at SF 0.25. Q1 CPU fell by about 10% at both sizes. Q2 at SF 0.1 had a CPU increase in both orders of the first A/F run, then split in the other query mix and against H. At SF 0.25 CPU rose by 0.72 ms. Keep serial Q2 open. Q14 improved and Q16 CPU varied between the focused runs. The second mix raised Q22 warm time by 1.51 ms, so we ran it separately below.

We alternated the order of Q19 and Q20 to check variation. MAD is the median absolute deviation from each session median. The p95 column averages the nearest-rank p95 within each session. With only 32 or 36 calls, each p95 is the second slowest call. The last column averages the session maxima.

| Mode | Warm ms | By order | MAD ms | p95 ms | p95 by order | Maximum ms |
| --- | --- | --- | --- | --- | --- | --- |
| Serial Q20 A/A | 42.96 → 41.79 | -4.8% / -0.6% | 1.96 → 1.75 | 48.96 → 48.77 | -4.3% / +3.4% | 50.59 → 50.40 |
| Serial Q20 | 42.81 → 37.13 | -12.8% / -13.7% | 1.56 → 1.95 | 48.13 → 44.97 | -10.2% / -2.9% | 50.24 → 48.81 |
| Serial Q19 A/A | 69.33 → 67.91 | -1.6% / -2.5% | 1.38 → 1.22 | 74.55 → 72.60 | -4.5% / -0.6% | 75.78 → 74.63 |
| Serial Q19 | 68.21 → 64.10 | -5.2% / -6.8% | 1.48 → 1.15 | 73.74 → 66.89 | -11.0% / -7.5% | 78.29 → 68.97 |
| Parallel Q20 A/A | 27.85 → 26.61 | -4.2% / -4.7% | 1.82 → 1.58 | 36.78 → 36.17 | +10.4% / -12.3% | 39.52 → 40.38 |
| Parallel Q20 | 28.45 → 29.67 | +3.8% / +4.7% | 2.21 → 2.03 | 37.80 → 38.64 | -3.3% / +7.7% | 43.74 → 42.38 |
| Parallel Q19 A/A | 34.74 → 35.43 | -1.6% / +5.6% | 1.62 → 2.40 | 40.55 → 41.61 | -5.3% / +10.6% | 41.38 → 42.88 |
| Parallel Q19 | 39.12 → 32.86 | -15.9% / -16.1% | 2.18 → 1.52 | 46.81 → 39.74 | -15.4% / -14.8% | 48.73 → 41.55 |

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Parallel Q17 A/A | 50.41 → 49.29 | +10.0% / -12.9% | 98.51 → 93.76 | -23.4% / +8.6% | 18.90 → 18.91 | 21.47 → 21.47 |
| Parallel Q19 A/A | 33.08 → 34.77 | -2.3% / +12.9% | 78.52 → 86.93 | +6.4% / +15.1% | 2.55 → 2.55 | 0.01 → 0.01 |
| Parallel Q21 A/A | 55.61 → 53.53 | -2.4% / -5.0% | 97.00 → 93.87 | +3.7% / -6.2% | 23.67 → 23.68 | 58.46 → 58.46 |
| Parallel Q17 | 48.27 → 56.90 | -6.0% / +43.7% | 99.85 → 111.79 | +19.7% / +6.5% | 18.90 → 18.91 | 21.47 → 21.47 |
| Parallel Q19 | 36.37 → 33.15 | -14.1% / -3.0% | 86.56 → 85.59 | -7.7% / +4.1% | 2.55 → 2.63 | 0.01 → 0.58 |
| Parallel Q21 | 58.62 → 54.52 | -2.9% / -10.5% | 100.78 → 97.34 | +3.1% / -5.3% | 23.67 → 23.66 | 58.46 → 58.46 |
| Serial Q20 | 42.81 → 37.13 | -12.8% / -13.7% | 44.93 → 36.34 | -20.2% / -18.9% | 7.28 → 7.24 | 16.78 → 16.82 |
| Serial Q19 | 68.21 → 64.10 | -5.2% / -6.8% | 73.64 → 65.08 | -15.3% / -8.2% | 2.52 → 2.56 | 0.01 → 0.15 |
| Parallel Q20 | 28.45 → 29.67 | +3.8% / +4.7% | 54.64 → 53.16 | -18.2% / -0.9% | 5.66 → 5.66 | 17.24 → 17.24 |
| Parallel Q19 | 39.12 → 32.86 | -15.9% / -16.1% | 94.56 → 85.30 | -14.6% / -4.6% | 2.56 → 2.64 | 0.01 → 0.58 |

The 36-call serial comparison reduced Q20 median time and CPU beyond control movement in both orders. MAD rose 0.39 ms, so the lower p95 does not by itself establish more predictable service. The parallel Q20 median rose 1.22 ms. For parallel Q19 the 32-call comparison reduced both median and p95 by about 15–16% in both orders, beyond control movement. The shorter Q17, Q19 and Q21 comparison was less conclusive. On Q19 the parallel reader needs about 0.57 MiB more tracked state and a little more managed allocation.

## First calls and collections

Cold is the first action for that query in its matrix session. The worker can have run other queries already. Here pull includes schema time. Counts and GC pauses come from the profiling calls.

| Query and SF | Cold ms | Schema ms | Pull ms | Python ms | Gen 2 | Pause ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q2 0.1 | 219.73 → 188.46 | 83.61 → 86.33 | 217.98 → 187.07 | 0.27 → 0.24 | 1.00 → 1.00 | 14.30 → 1.25 | 192.86 → 179.00 |
| Q10 0.1 | 250.28 → 257.90 | 96.63 → 93.87 | 249.10 → 256.72 | 0.18 → 0.21 | 7.00 → 2.00 | 18.44 → 6.75 | 275.27 → 272.91 |
| Q2 0.25 | 317.88 → 209.81 | 84.28 → 87.01 | 316.51 → 208.31 | 0.36 → 0.37 | 2.00 → 1.00 | 29.04 → 2.66 | 218.02 → 193.76 |
| Q10 0.25 | 643.46 → 357.61 | 93.41 → 91.14 | 642.26 → 356.18 | 0.18 → 0.20 | 12.50 → 4.00 | 81.97 → 15.81 | 351.68 → 340.55 |
| Q21 0.1 | 266.27 → 267.95 | 82.83 → 82.62 | 265.27 → 267.01 | 0.10 → 0.11 | 0.00 → 0.00 | 2.31 → 3.05 | 220.95 → 211.75 |
| Q8 0.1 | 237.14 → 258.94 | 127.00 → 99.29 | 235.94 → 257.96 | 0.10 → 0.09 | 1.00 → 1.00 | 2.77 → 3.33 | 232.20 → 228.25 |
| Q21 0.25 | 451.88 → 449.03 | 84.90 → 84.55 | 451.05 → 448.20 | 0.24 → 0.20 | 2.00 → 2.00 | 17.77 → 16.52 | 223.41 → 222.47 |
| Q8 0.25 | 294.43 → 265.06 | 130.10 → 92.04 | 293.28 → 263.81 | 0.16 → 0.14 | 2.00 → 2.00 | 5.98 → 5.67 | 267.74 → 248.26 |
| Serial Q1 | 211.91 → 214.77 | 104.03 → 92.56 | 211.15 → 214.23 | 0.16 → 0.17 | 11.00 → 2.00 | 8.69 → 2.05 | 125.63 → 139.78 |
| Serial Q20 | 215.53 → 225.27 | 123.56 → 127.49 | 214.91 → 224.57 | 0.08 → 0.08 | 3.00 → 1.00 | 4.78 → 1.30 | 132.22 → 135.30 |
| Serial Q19 | 224.42 → 218.77 | 95.58 → 89.46 | 223.18 → 217.53 | 0.12 → 0.12 | 11.00 → 4.00 | 11.19 → 4.79 | 149.50 → 151.07 |
| Parallel Q20 | 218.32 → 215.03 | 114.39 → 119.81 | 217.54 → 214.02 | 0.09 → 0.08 | 1.00 → 0.00 | 1.49 → 0.88 | 228.90 → 244.12 |
| Parallel Q19 | 190.83 → 182.99 | 83.80 → 81.31 | 189.92 → 181.87 | 0.12 → 0.12 | 6.50 → 3.00 | 8.14 → 2.57 | 259.87 → 242.68 |

## Full matrix

These are sums of per-query times, CPU, managed allocations and spill writes across the 22 queries at SF 0.1. Each query gets equal weight. RSS is the maximum. The warm sum fell 3.4% serial, 7.9% parallel and 8.9% bounded. Serial cold time rose 0.3%. Maximum worker RSS rose by 9.0 MiB parallel and 9.5 MiB bounded, while bounded managed allocation fell by 12.4 MiB. The short sweeps ran alongside other work, and same-build comparisons also moved. Use the focused runs to assess each change.

| Mode | Warm ms | Warm by order | Cold ms | CPU ms | Allocated MiB | RSS MiB | Writes MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial A/A | 896.3 → 893.4 | -0.6% / -0.0% | 4228.5 → 4223.6 | 902.7 → 900.1 | 143.9 → 143.9 | 175.5 → 175.3 | 0.00 → 0.00 |
| Serial A/F | 973.2 → 940.5 | -3.8% / -2.9% | 4609.2 → 4623.7 | 984.7 → 939.5 | 144.0 → 144.0 | 175.2 → 161.5 | 0.00 → 0.00 |
| Parallel A/A | 709.9 → 698.1 | -0.1% / -3.2% | 3952.3 → 3930.6 | 1231.3 → 1241.8 | 134.4 → 134.1 | 232.8 → 231.3 | 0.00 → 0.00 |
| Parallel A/F | 762.0 → 702.0 | -4.6% / -11.1% | 4340.0 → 4282.9 | 1236.1 → 1215.7 | 134.2 → 134.9 | 230.4 → 239.4 | 0.00 → 0.00 |
| Bounded A/A | 938.2 → 954.2 | +2.3% / +1.1% | 4324.9 → 4279.6 | 1555.4 → 1596.1 | 113.4 → 112.9 | 232.5 → 227.8 | 17.13 → 17.13 |
| Bounded A/F | 988.0 → 899.9 | -8.1% / -9.8% | 4528.0 → 4466.5 | 1561.6 → 1523.0 | 112.8 → 100.4 | 223.8 → 233.3 | 17.13 → 16.20 |

| Query | Serial warm ms | Serial by order | Parallel warm ms | Parallel by order | Bounded warm ms | Bounded by order |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 68.73 → 63.97 | -7.1% / -6.8% | 45.43 → 32.64 | -25.8% / -30.5% | 51.09 → 36.80 | -25.1% / -31.0% |
| Q2 | 20.71 → 21.05 | +5.1% / -1.7% | 27.93 → 20.87 | -15.7% / -35.1% | 71.49 → 28.73 | -64.8% / -54.0% |
| Q3 | 36.34 → 35.20 | -0.9% / -5.4% | 30.90 → 27.05 | -8.3% / -16.7% | 29.87 → 29.10 | +9.0% / -12.6% |
| Q4 | 26.41 → 26.36 | -4.8% / +4.6% | 24.54 → 21.39 | -10.2% / -15.3% | 23.96 → 23.76 | -7.7% / +6.3% |
| Q5 | 37.28 → 36.01 | -1.3% / -5.4% | 28.12 → 29.49 | +11.0% / -0.9% | 38.97 → 38.89 | +8.5% / -7.4% |
| Q6 | 21.25 → 22.17 | +1.7% / +7.2% | 13.87 → 13.31 | +13.7% / -19.7% | 12.21 → 13.84 | +23.4% / +4.3% |
| Q7 | 42.84 → 38.25 | -12.5% / -8.9% | 32.13 → 29.04 | -6.5% / -12.9% | 38.85 → 32.41 | -13.8% / -18.7% |
| Q8 | 52.88 → 51.43 | -6.1% / +0.6% | 36.90 → 33.97 | -2.9% / -12.7% | 38.13 → 35.83 | -9.3% / -2.5% |
| Q9 | 74.17 → 74.14 | +0.6% / -0.7% | 51.38 → 48.88 | +3.1% / -12.7% | 81.91 → 75.58 | +0.7% / -14.9% |
| Q10 | 69.40 → 64.24 | -7.7% / -7.2% | 47.33 → 38.38 | -20.2% / -17.5% | 78.55 → 75.27 | -0.3% / -8.5% |
| Q11 | 28.40 → 26.01 | -11.1% / -5.8% | 34.16 → 28.43 | -8.4% / -25.8% | 41.49 → 36.71 | -4.3% / -17.7% |
| Q12 | 49.01 → 52.97 | -0.1% / +16.2% | 30.09 → 30.32 | +1.1% / +0.4% | 36.99 → 36.56 | +0.0% / -2.3% |
| Q13 | 30.61 → 30.35 | -4.3% / +2.6% | 18.54 → 18.24 | +2.3% / -5.4% | 23.64 → 19.44 | -20.2% / -15.1% |
| Q14 | 38.46 → 36.75 | -4.7% / -4.2% | 37.76 → 34.53 | -9.1% / -8.0% | 42.32 → 41.80 | +2.9% / -5.8% |
| Q15 | 26.73 → 26.54 | -0.7% / -0.7% | 17.01 → 17.70 | -2.5% / +10.2% | 18.73 → 21.11 | +20.0% / +5.9% |
| Q16 | 14.78 → 15.16 | +4.2% / +0.9% | 16.62 → 15.45 | -11.3% / -1.9% | 41.33 → 43.38 | +10.7% / -0.5% |
| Q17 | 61.65 → 64.83 | +9.1% / +1.6% | 48.72 → 49.53 | +6.9% / -2.8% | 43.03 → 43.23 | -0.1% / +1.0% |
| Q18 | 48.62 → 45.18 | -7.6% / -6.5% | 40.88 → 42.74 | +8.1% / +1.2% | 59.69 → 56.40 | -6.3% / -4.7% |
| Q19 | 69.76 → 66.31 | -3.7% / -6.2% | 35.94 → 33.50 | -6.3% / -7.2% | 56.99 → 52.40 | +0.3% / -15.5% |
| Q20 | 44.46 → 38.79 | -15.7% / -9.8% | 36.65 → 31.20 | -9.8% / -19.2% | 39.34 → 39.11 | -11.6% / +13.7% |
| Q21 | 73.77 → 68.81 | -3.9% / -9.5% | 62.89 → 58.20 | +1.1% / -16.4% | 73.57 → 83.41 | +6.2% / +20.7% |
| Q22 | 36.94 → 35.95 | -3.8% / -1.6% | 44.16 → 47.14 | +0.3% / +13.1% | 45.89 → 36.11 | -26.4% / -15.2% |

| Mode | Largest warm gaps to DuckDB in ms | Largest cold gaps in ms |
| --- | --- | --- |
| Serial | Q19 (+40.2), Q17 (+35.8), Q1 (+34.8) | Q21 (+210.2), Q17 (+209.5), Q10 (+209.1) |
| Parallel | Q22 (+36.3), Q17 (+27.3), Q14 (+19.6) | Q21 (+207.6), Q17 (+195.4), Q8 (+190.5) |
| Bounded | Q10 (+47.3), Q21 (+44.7), Q9 (+38.4) | Q10 (+229.4), Q9 (+219.2), Q21 (+213.7) |

## Regression checks

Every A/F warm loss in both sweep orders received a nine-call repeat in both orders. An order change printed as +0.0% was positive before rounding.

| Mode | Sweep by order | Repeat ms | Repeat by order | Repeat CPU by order |
| --- | --- | --- | --- | --- |
| Serial Q6 | +1.7% / +7.2% | 20.61 → 20.90 | -2.0% / +4.7% | -1.0% / -0.2% |
| Serial Q16 | +4.2% / +0.9% | 13.67 → 13.68 | -1.9% / +2.1% | +1.8% / +0.7% |
| Serial Q17 | +9.1% / +1.6% | 60.33 → 59.29 | +1.0% / -4.4% | -0.4% / -4.7% |
| Parallel Q12 | +1.1% / +0.4% | 29.71 → 31.64 | +11.7% / +1.2% | -2.8% / +11.6% |
| Parallel Q18 | +8.1% / +1.2% | 47.30 → 46.75 | -17.6% / +15.9% | -9.0% / +17.7% |
| Parallel Q22 | +0.3% / +13.1% | 43.32 → 40.33 | -15.4% / +1.8% | -12.7% / -22.5% |
| Bounded Q6 | +23.4% / +4.3% | 11.53 → 12.19 | +8.0% / +3.5% | +12.0% / +3.0% |
| Bounded Q15 | +20.0% / +5.9% | 17.99 → 16.96 | -4.9% / -6.5% | +9.1% / -1.6% |
| Bounded Q21 | +6.2% / +20.7% | 83.70 → 78.07 | -2.1% / -11.0% | +1.3% / -15.0% |

Only bounded Q6 and parallel Q12 slowed in both orders of both the sweep and its repeat. We ran both alone. The serial sweep also showed higher CPU in both orders for Q4, Q15 and Q17. We checked those together and revisited the parallel Q20 increase and the mixed Q17 and Q22 timings.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Serial A/A Q6 | 20.63 → 20.79 | +1.9% / -0.3% | 22.40 → 22.55 | +2.5% / +0.0% | 0.24 → 0.24 | 0.03 → 0.03 |
| Serial A/A Q16 | 13.30 → 13.28 | +1.0% / -1.3% | 12.61 → 12.71 | +1.9% / -2.5% | 2.89 → 2.89 | 1.16 → 1.16 |
| Serial A/A Q17 | 58.69 → 58.88 | -2.9% / +3.7% | 60.47 → 59.27 | -5.0% / +2.0% | 18.77 → 18.77 | 21.47 → 21.47 |
| Serial Q6 | 20.33 → 20.39 | +1.3% / -0.7% | 22.56 → 22.19 | -0.7% / -1.5% | 0.24 → 0.24 | 0.03 → 0.03 |
| Serial Q16 | 12.95 → 12.84 | -1.8% / +0.1% | 12.29 → 11.98 | -4.5% / -0.2% | 2.89 → 2.89 | 1.16 → 1.16 |
| Serial Q17 | 57.71 → 58.55 | +2.3% / +0.7% | 58.59 → 59.98 | +5.4% / +3.3% | 18.77 → 18.78 | 21.47 → 21.47 |
| Bounded Q6 A/A | 10.78 → 11.49 | +15.2% / -2.1% | 23.56 → 24.37 | +3.7% / +2.2% | 0.24 → 0.24 | 0.60 → 0.60 |
| Bounded Q6 | 11.11 → 10.85 | +4.6% / -8.5% | 24.91 → 24.29 | -0.4% / -5.0% | 0.24 → 0.24 | 0.60 → 0.60 |

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Serial Q4 A/A | 25.03 → 24.93 | +0.2% / -1.0% | 25.05 → 25.53 | -1.0% / +4.2% | 7.39 → 7.39 | 1.24 → 1.24 |
| Serial Q4 | 24.12 → 24.19 | -0.8% / +1.4% | 24.64 → 24.41 | -2.5% / +2.8% | 7.39 → 7.39 | 1.24 → 1.24 |
| Serial Q15 A/A | 24.53 → 24.31 | -2.4% / +0.6% | 25.82 → 25.28 | +0.3% / -4.0% | 2.80 → 2.80 | 1.42 → 1.42 |
| Serial Q15 | 23.37 → 23.52 | +0.2% / +1.0% | 24.46 → 24.59 | +0.0% / +1.3% | 2.80 → 2.80 | 1.42 → 1.42 |
| Serial Q17 A/A | 57.32 → 57.18 | +0.2% / -0.7% | 58.67 → 58.37 | -3.0% / +3.3% | 18.77 → 18.77 | 21.47 → 21.47 |
| Serial Q17 | 55.53 → 55.68 | -0.4% / +1.0% | 55.84 → 56.34 | -1.4% / +3.9% | 18.77 → 18.78 | 21.47 → 21.47 |
| Parallel Q20 A/A | 26.63 → 27.43 | -1.6% / +7.9% | 48.57 → 55.81 | +16.3% / +11.4% | 5.66 → 5.67 | 17.24 → 17.24 |
| Parallel Q20 | 26.19 → 27.23 | +11.0% / -2.7% | 51.06 → 57.76 | +24.2% / -15.3% | 5.66 → 5.67 | 17.24 → 17.24 |
| Parallel Q17 A/A | 60.88 → 51.24 | -15.9% / -15.7% | 109.74 → 113.16 | +10.9% / -18.6% | 18.90 → 18.90 | 21.47 → 21.47 |
| Parallel Q17 | 54.47 → 56.50 | +19.8% / -11.6% | 103.20 → 121.86 | +31.1% / +9.8% | 18.92 → 18.91 | 21.47 → 21.47 |
| Parallel Q22 A/A | 40.95 → 41.04 | +16.3% / -13.2% | 47.16 → 46.43 | -2.6% / +7.7% | 6.82 → 6.82 | 0.06 → 0.06 |
| Parallel Q22 | 44.99 → 38.55 | -13.6% / -15.0% | 53.22 → 46.17 | -8.1% / -19.2% | 6.82 → 6.82 | 0.06 → 0.06 |
| Parallel Q12 A/A | 32.14 → 36.39 | +15.1% / +11.3% | 74.00 → 76.87 | +5.4% / +6.9% | 0.96 → 0.97 | 23.56 → 23.56 |
| Parallel Q12 | 32.90 → 30.48 | +7.5% / -20.2% | 74.43 → 61.22 | -10.6% / -22.0% | 0.96 → 0.96 | 23.56 → 23.56 |
| Serial Q22 A/A | 32.71 → 32.86 | +0.8% / +0.1% | 32.66 → 32.79 | +0.9% / -0.0% | 6.80 → 6.80 | 0.06 → 0.06 |
| Serial Q22 | 31.78 → 32.22 | +2.3% / +0.4% | 32.18 → 32.55 | +0.1% / -0.8% | 6.80 → 6.80 | 0.06 → 0.06 |

Both isolated Q6 and Q12 comparisons split by order. Serial Q22 still lost 0.44 ms in isolation and both orders exceeded the A/A movement. CPU split, so recheck scan and scheduling time separately. Q15 CPU rose by 0.13 ms in the Q4 mix and improved in the Q1 mix. Q4 and Q17 CPU split by order in the Q4 mix. Parallel Q17 CPU rose in both focused query mixes, even though its latency split. Parallel Q20 also split on the second mix. Retest these on quiet cores before adjusting reader or worker counts.

## Verification

The Release solution passed 4,591 .NET cases and the installed wheel passed 2,805 Python cases. Offline Iceberg checks passed four cross-build write and replay cases, four merge reservation cases and three interruption phases.

The [partial tests](../../tests/RePark.Tests/PartialAggregationTests.cs) exercise run boundaries, nullable keys and coefficients, late order changes, both integer widths, 38-digit extremes and quota failure. [Pair tests](../../tests/RePark.Tests/IntegerDecimalJoinTests.cs) cover repeated matches, key order and a nullable build. [Scan tests](../../tests/RePark.Tests/ParquetDecimalReadTests.cs) retain mixed pages across reader reuse, including nulls, empty text and non-ASCII data. [Expression tests](../../tests/RePark.Tests/DecimalBatchTests.cs) compare typed and scalar projections using shared and separate operands.

We used synthetic inputs and disposable catalogs inside [loopback isolation](../../scripts/iceberg/offline.sh). Build trees, installed wheels, data, spill and raw reports stayed in tmpfs. The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with floors of 60 GiB available RAM and 32 GiB free on each volume. The minimum effective available RAM was 93.43 GiB, with at least 58.06 GiB free on tmpfs and 634.81 GiB free on the checkout volume. The largest sampled child tree for any single job reached 3.46 GiB RSS. The host swap-out counter did not increase.

## Reproduce

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [Release build steps](decimal-readers-and-first-actions.md#reproduce). Install each wheel in a separate environment and make a second installation of A for controls. The shared Threadripper 3970X ran .NET SDK 11.0.100, Python 3.12.3 and DuckDB 2.0.0. Use one DuckDB thread, deterministic dbgen defaults, Snappy compression and 32,768-row Parquet groups. SF 0.1 and 0.25 have 600,572 and 1,499,579 line items, respectively.

| Build | Revision | Wheel SHA-256 |
| --- | --- | --- |
| H | `58ca048` | `94585de1ca6fd6d1f3253a1c3a7b1d80275133341c2b1fb6d2a16bc31ac1f947` |
| A | `25b4880` | `85e88c995a00178569212eb34cabd969fe07decd4e1ca71257cbba0518fbbad0` |
| F | `c338ea2` | `193afed1256179f4fa212666b40eb0202e6c589a9697e631bd6083dbad8359d8` |

Set A and F to the installed Python executables. Use the benchmark tools at F, a fresh tag and an empty output directory per run.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$F" --cpus 20 21 22 23 \
  --mode parallel-spill --spill bounded --queries 2,10,8,21 \
  --scale-factor .1 --duckdb-threads 1 --runs 1 \
  --warm-repeats 10 --profile-repeats 3 --schema-timings \
  --output-dir "$scratch/$tag"
```

Each matrix executes X Y Y X. Swap the interpreters and reverse any explicit query list to execute Y X X Y. Omit `--queries` for all 22. Use 8,192-row batches. Serial (`--mode serial`) and parallel (`--mode parallel`) use one and four lanes respectively, 256 MiB of tracked memory, a million state rows and spill off. Bounded uses four lanes, 64 MiB, 32,768 state rows and 1 GiB of spill. Different comparisons ran concurrently on separate logical CPUs. The host also ran other work, so clock speed and memory bandwidth can vary.

| Builds | Queries | Mode | Logical CPUs | SF | Warm / profiles per session |
| --- | --- | --- | --- | --- | --- |
| A/A, A/F | 2,10,8,21 | Bounded | 20–23 | 0.1 | 10 / 3 |
| A/A, A/F | 2,10 | Bounded | 12–15 | 0.25 | 5 / 3 |
| A/F, A/A, A/F | 10 | Bounded | 12–15 | 0.1 | 19 / 5 |
| A/F | 21,8 | Bounded | 20–23 | 0.25 | 6 / 3 |
| A/A, A/F | 21,8 | Bounded | 24–27 | 0.25 | 6 / 3 |
| A/A, A/F, H/F | 1,2,20,15 | Serial | 28 | 0.1 | 20 / 5 |
| A/F | 20,2,1 | Serial | 31 | 0.25 | 8 / 3 |
| A/A, A/F | 2,14,16,22 | Serial | 31 | 0.1 | 16 / 5 |
| A/A, A/F | 17,19,21 | Parallel | 16–19 | 0.1 | 18 / 4 |
| A/F, A/A | 20,19 | Serial | 29 | 0.1 | 36 / 4 |
| A/F, A/A | 19,20 | Parallel | 20–23 | 0.1 | 32 / 5 |
| A/A, A/F | All | Serial | 30 | 0.1 | 3 / 1 |
| A/A, A/F | All | Parallel | 16–19 | 0.1 | 3 / 1 |
| A/A, A/F | All | Bounded | 24–27 | 0.1 | 3 / 1 |
| A/F | 6,16,17 | Serial | 30 | 0.1 | 9 / 2 |
| A/F | 12,18,22 | Parallel | 16–19 | 0.1 | 9 / 2 |
| A/F | 6,15,21 | Bounded | 24–27 | 0.1 | 9 / 2 |
| A/A, A/F | 6,16,17 | Serial | 30 | 0.1 | 16 / 4 |
| A/A, A/F | 6 | Bounded | 12–15 | 0.1 | 24 / 4 |
| A/A, A/F | 4,15,17 | Serial | 28 | 0.1 | 15 / 5 |
| A/A, A/F | 20,17,22 | Parallel | 16–19 | 0.1 | 16 / 4 |
| A/A, A/F | 12 | Parallel | 8–11 | 0.1 | 20 / 4 |
| A/A, A/F | 22 | Serial | 31 | 0.1 | 17 / 4 |

Run this command separately for each cold leg on CPUs 8–11. For each query use A F F A F A A F. Substitute the second A installation for F in the control. The A/F repeat reverses the query sequence from 21,8 to 8,21. Set `py` to the selected interpreter and `q` to one query number.

```bash
run_checked "$tag" taskset -c 8-11 "$py" -m tools.benchmarks.tpch_cold_actions \
  --query "$q" --scale-factor .1 --runs 1 --warm-repeats 4 \
  --worker-totals --worker-residency --schema-timings \
  --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
  --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
  --output "$scratch/$tag.json"
```
