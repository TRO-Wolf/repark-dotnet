# Oversized left counts, decimal partials and Parquet key reads

At 37,500 customers, bounded Q13 fell from 739 to 38 ms and wrote 98.4% fewer spill bytes. At 75,000 it fell from 1,088 to 103 ms. Bounded Q18 used 45% less CPU at SF 0.1 in the mixed run and 30% less at SF 0.25. Serial Q3, Q4 and Q8 improved at both scales. The [Q8 comparison](#bounded-q8) separates membership key costs from payload decoding. The [regression checks](#regression-checks) include all queries that slowed down in both orders of a full sweep.

We compared the installed Release wheel from the [previous study](serial-scans-and-bounded-reductions.md) (A) with the new one (F). A/A uses two installations of the same wheel. H predates the previous study's changes. Arrows point from the reference to F unless labeled A/A. Percentages show the change in each execution order separately. Lower is better. Warm time averages four session medians per wheel. CPU, worker-wide managed allocation, GC and operator self times use medians from separate profiles. Tracked memory, live spill and worker RSS are maxima. All data came from local deterministic generation.

## Bounded Q18

The engine used to find runs twice even when every key in a batch fell outside the frozen table’s integer range. The [adaptive aggregate](../../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs) now passes contiguous windows of these misses to the [partial reducer](../../src/RePark/Operators/Aggregates/PartialAggregate.cs). For one decimal SUM, the reducer can consume integer keys and non-null coefficients together. It keeps the same accumulator across nullable batches, splits partials at 65,536 rows and checks final precision. Complete pages reuse typed scratch and make independently owned Arrow copies. Only power-of-two page sizes use the pool. The ordinary builder handles short pages and nulls.

The aim was to lower CPU and allocation while keeping spill volume, partial rows and state limits stable. A typed inner loop alone gave mixed results. In the combined change, total `scanPipeline` self time across the query fell from 148.22 to 45.52 ms at SF 0.1 and from 170.50 to 82.70 ms at SF 0.25. With Q18 alone, warm median absolute deviation fell from 26.60 to 3.89 ms. The count of 592,388 overflow rows and 147,952 ordered partials at SF 0.1 stayed the same.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q18 0.1 A/A | 135.93 → 134.97 | +20.2% / -20.0% | 208.64 → 207.30 | +12.7% / -5.2% | 6.35 → 6.36 | 4.26 → 4.26 |
| Q18 0.1 | 150.40 → 65.27 | -55.3% / -57.8% | 233.37 → 128.11 | -48.8% / -44.0% | 6.36 → 2.92 | 4.26 → 4.26 |
| Q18 0.1 alone | 122.98 → 66.82 | -31.9% / -55.7% | 242.04 → 124.56 | -16.6% / -65.6% | 6.33 → 2.92 | 4.26 → 4.26 |
| Q18 0.25 A/A | 377.41 → 394.15 | +2.0% / +7.0% | 580.47 → 535.43 | +8.2% / -12.1% | 32.55 → 32.56 | 8.83 → 8.83 |
| Q18 0.25 | 424.93 → 252.60 | -40.6% / -40.6% | 534.88 → 376.46 | -27.4% / -27.4% | 32.56 → 23.91 | 8.83 → 8.83 |

## Oversized Q13

The [bounded count](../../src/RePark/Operators/Aggregates/BoundedLeftJoinCount.cs) previously returned to the ordinary join when the left side exceeded one table. For an exact Parquet row estimate up to four times the effective limit, the [range path](../../src/RePark/Operators/Aggregates/RangeLeftJoinCount.cs) checks each signed integer key for a consecutive ascending sequence before reading any right rows. This requires a width of at least 128 and a count budget of at least 256 KiB. The estimate only selects the attempt. Nulls, duplicates, gaps or too many actual rows cause the engine to reconstruct the verified prefix and replay it with the pending batch and unread tail. The fallback keeps the original left stream open.

The first range receives counts directly. A non-null right match in a later range writes one local 32-bit slot to Arrow IPC. Each of at most three overflow files is read once into the reused count vector. Quota and cancellation checks stay active. The target was to avoid a full join and sort above 32,768 rows without increasing that cap. Q13 still used the existing resident path for 15,000 customers. The 37,500 and 75,000 customer cases exercised one and two overflow files respectively. Sparse and unordered keys still need the ordinary plan.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q13 0.1 A/A | 19.04 → 21.17 | +1.9% / +20.8% | 41.31 → 39.94 | -22.3% / +21.9% | 3.27 → 3.27 | 4.76 → 4.76 |
| Q13 0.1 | 19.49 → 19.44 | -3.5% / +3.2% | 38.86 → 38.99 | -11.9% / +6.1% | 3.27 → 3.27 | 4.76 → 4.76 |
| Q13 0.25 A/A | 678.29 → 738.34 | +10.3% / +7.3% | 804.83 → 707.84 | -23.6% / -11.5% | 104.44 → 104.42 | 9.11 → 9.11 |
| Q13 0.25 | 738.87 → 38.41 | -95.1% / -94.5% | 724.55 → 96.52 | -87.9% / -84.7% | 104.42 → 6.93 | 9.11 → 1.32 |
| Q13 0.5 | 1087.97 → 102.92 | -90.9% / -90.3% | 1171.21 → 196.21 | -84.5% / -81.1% | 201.18 → 13.58 | 10.75 → 1.39 |

| Query and SF | Runs | Bytes written | Peak live bytes |
| --- | --- | --- | --- |
| Q13 0.1 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q13 0.25 | 30 → 1 | 14,427,072 → 228,064 | 7,912,488 → 228,064 |
| Q13 0.5 | 44 → 2 | 29,317,320 → 1,725,712 | 14,551,400 → 1,725,712 |
| Q18 0.1 | 1 → 1 | 3,566,024 → 3,566,024 | 3,566,024 → 3,566,024 |
| Q18 0.25 | 14 → 14 | 10,124,408 → 10,124,408 | 10,120,968 → 10,120,968 |

## Bounded Q8

The [sparse join reader](../../src/RePark/Storage/Parquet/ParquetPayloadRead.cs) can read the membership key with the existing [fixed-width decoder](../../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs) after checking its physical descriptor. The key lane reserves scratch separately. If that fails, the ordinary key reader can still select sparse payloads. A key alone never increments `parquetPairRows`. The goal was to reduce CPU without decoding extra payloads or widening the scan.

The dedicated A/F tests improved warm latency in both orders on both CPU sets at each scale. CPU moved down overall in all four comparisons, but split by order twice. The A/A CPU swings can exceed these differences. Treat the CPU gain as tentative. Tracked peak rose by 0.32 MiB and managed allocation rose by about 0.2 MiB. Median Gen 2 collections fell from two to one and from five to two at the two scales. The per-query count of late decoded values held at 1,360,288 and 3,359,352. The two example Q8 worker peaks below also increased by 10–15 MiB. A wider coalescing gap raised the smaller count to 2,112,616 without a dependable CPU win. We discarded that experiment and a separate change to optional payload reads.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q8 mixed 0.1 A/A | 38.18 → 38.00 | +8.7% / -9.1% | 73.61 → 70.80 | +8.3% / -7.6% | 4.39 → 4.39 | 3.55 → 3.55 |
| Q8 mixed 0.1 | 42.51 → 38.18 | +8.0% / -24.8% | 71.90 → 65.81 | -3.3% / -10.6% | 4.39 → 4.62 | 3.55 → 3.87 |
| Q8 16–19 at 0.1 | 41.23 → 37.09 | -6.2% / -13.8% | 70.75 → 65.38 | -6.0% / -7.8% | 4.39 → 4.62 | 3.55 → 3.87 |
| Q8 8–11 at 0.1 A/A | 39.67 → 40.00 | +0.8% / +0.9% | 69.68 → 75.81 | +5.9% / +10.5% | 4.39 → 4.39 | 3.55 → 3.55 |
| Q8 8–11 at 0.1 | 38.20 → 36.54 | -5.2% / -3.5% | 70.04 → 68.90 | +4.0% / -8.8% | 4.39 → 4.62 | 3.55 → 3.87 |
| Q8 8–11 at 0.25 | 79.33 → 74.32 | -6.5% / -6.2% | 153.62 → 149.67 | -4.9% / +1.7% | 9.90 → 10.09 | 6.54 → 6.86 |
| Q8 20–23 at 0.25 A/A | 88.02 → 85.04 | -0.8% / -5.7% | 161.94 → 168.75 | +12.8% / -1.0% | 9.89 → 9.88 | 6.54 → 6.54 |
| Q8 20–23 at 0.25 | 74.08 → 68.94 | -6.2% / -7.6% | 150.25 → 141.76 | -7.2% / -3.2% | 9.89 → 10.09 | 6.54 → 6.86 |
| Q8 8–11 at 0.1 H/F | 36.38 → 35.87 | -4.1% / +1.3% | 70.34 → 64.71 | -13.1% / -3.9% | 4.39 → 4.62 | 3.55 → 3.87 |

## Serial scans

The [single lane](../../src/RePark/Storage/Parquet/ParquetScan.cs) can now decode eligible local files projected to one integer key and two dates, or four to six supported fields including an integer key and at least two decimals. The previous serial decimal shape required exactly two integer columns. The same descriptor, nesting, scratch and file-source checks apply. The aim was to recover the [previous serial losses](serial-scans-and-bounded-reductions.md#regression-checks) without starting a second reader.

Q3 and Q8 each sent all 600,572 line items through the fixed-width decimal path. Q4 sent the same number through the date path. At SF 0.25 the count was 1,499,579 on each. At the smaller scale, decoder times fell from 28.90 to 21.97 ms for Q3, 16.69 to 12.61 ms for Q4 and 38.79 to 31.61 ms for Q8. The decimal lane added about 0.14 MiB of tracked scratch. Serial Q1, Q2, Q14 and Q18 did not use either new reader.

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 0.1 | 71.02 → 67.27 | -6.1% / -4.4% | 69.77 → 69.43 | -1.5% / -1.6% | 0.46 → 0.46 | 0.04 → 0.04 |
| Q2 0.1 | 18.94 → 18.93 | +2.7% / -2.7% | 20.20 → 19.02 | -2.1% / -10.3% | 6.09 → 6.09 | 7.48 → 7.48 |
| Q3 0.1 | 39.88 → 32.67 | -19.3% / -16.8% | 41.59 → 33.01 | -21.7% / -19.9% | 2.76 → 2.71 | 2.88 → 3.02 |
| Q4 0.1 | 27.86 → 25.84 | -4.8% / -9.6% | 29.88 → 27.00 | -9.4% / -10.0% | 7.35 → 7.39 | 1.23 → 1.24 |
| Q8 0.1 | 58.80 → 50.14 | -15.6% / -13.8% | 59.98 → 51.28 | -15.8% / -12.6% | 5.38 → 5.33 | 1.97 → 2.11 |
| Q14 0.1 | 36.26 → 35.50 | -2.1% / -2.2% | 37.70 → 37.23 | -2.1% / +0.7% | 1.67 → 1.67 | 3.20 → 3.20 |
| Q18 0.1 | 46.22 → 44.67 | -2.1% / -4.7% | 46.51 → 43.36 | -15.8% / -0.4% | 17.60 → 17.60 | 50.41 → 50.41 |
| Q3 0.25 | 90.06 → 77.34 | -14.9% / -13.3% | 94.81 → 78.85 | -17.5% / -15.2% | 6.44 → 6.32 | 6.98 → 7.12 |
| Q4 0.25 | 63.44 → 57.64 | -8.5% / -9.8% | 66.62 → 61.44 | -6.7% / -9.9% | 17.87 → 17.87 | 3.06 → 3.06 |
| Q8 0.25 | 125.46 → 110.82 | -11.4% / -11.9% | 130.80 → 110.92 | -15.9% / -15.2% | 12.70 → 12.56 | 4.95 → 5.09 |

### Earlier baseline

The H/F run starts from the revision before the previous study. Each cell reports the two order changes in warm time, except for the H/F times and CPU column. The control and both comparisons used the same query list and CPU.

| Serial | A/A warm | A/F warm | H/F warm ms | H/F warm | H/F CPU |
| --- | --- | --- | --- | --- | --- |
| Q1 | -0.6% / -6.3% | -6.1% / -4.4% | 64.26 → 64.53 | -1.3% / +2.2% | +0.4% / +3.8% |
| Q2 | -4.2% / +2.1% | +2.7% / -2.7% | 17.92 → 17.80 | -1.4% / +0.1% | +1.0% / +5.1% |
| Q3 | +1.1% / +2.3% | -19.3% / -16.8% | 36.86 → 32.23 | -12.9% / -12.2% | -16.8% / -17.0% |
| Q4 | +0.6% / +6.1% | -4.8% / -9.6% | 25.83 → 24.14 | -8.7% / -4.2% | -9.0% / -6.9% |
| Q8 | -2.3% / +1.5% | -15.6% / -13.8% | 55.25 → 48.01 | -14.5% / -11.7% | -16.0% / -13.3% |
| Q14 | -2.8% / -1.3% | -2.1% / -2.2% | 34.12 → 34.13 | -0.7% / +0.7% | -1.1% / +4.7% |
| Q18 | +3.5% / -6.3% | -2.1% / -4.7% | 44.60 → 41.74 | -2.6% / -9.9% | -7.3% / -12.7% |

Serial Q3, Q4 and Q8 beat both earlier wheels in both orders. Q18 was faster here, but split on the nine-call repeat below. Q1, Q2 and Q14 split against H, with differences of less than 0.3 ms in the combined warm times. Q1 and Q2 used more CPU than H in both orders. Leave them open for profiling.

## First results and resources

Cold is one first action per session. Schema and first pull both run from the start of the action. Pull includes the time to receive the schema. Python conversion excludes Arrow transfer. MAD averages the within-session median absolute deviations of warm calls. GC pause and Gen 2 counts cover the worker. RSS is the highest worker peak in the profiles. Session history can affect the peak.

| Query and SF | Cold ms | Schema ms | Pull ms | Python ms | MAD ms | Gen 2 | Pause ms | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q18 0.1 | 248.49 → 222.47 | 80.63 → 84.57 | 247.37 → 221.40 | 0.19 → 0.18 | 29.64 → 5.71 | 5.00 → 5.00 | 10.59 → 7.29 | 236.16 → 216.62 |
| Q18 0.25 | 464.79 → 373.43 | 79.42 → 79.65 | 463.54 → 372.08 | 0.22 → 0.21 | 42.70 → 9.99 | 11.00 → 6.50 | 36.93 → 28.76 | 279.58 → 269.55 |
| Q13 0.25 | 617.60 → 172.95 | 76.03 → 81.47 | 616.68 → 171.95 | 0.08 → 0.08 | 85.37 → 1.62 | 10.00 → 5.00 | 38.41 → 8.15 | 232.93 → 188.00 |
| Q13 0.5 | 1439.25 → 232.53 | 77.39 → 73.28 | 1438.32 → 231.64 | 0.09 → 0.10 | 210.27 → 6.30 | 20.50 → 12.00 | 79.37 → 12.14 | 277.01 → 213.83 |
| Q8 16–19 at 0.1 | 249.61 → 237.85 | 129.75 → 126.66 | 248.31 → 236.72 | 0.13 → 0.13 | 2.76 → 2.15 | 2.00 → 1.00 | 4.71 → 2.85 | 245.37 → 260.58 |
| Q8 8–11 at 0.25 | 285.20 → 274.31 | 121.86 → 120.10 | 284.03 → 273.13 | 0.12 → 0.13 | 3.09 → 3.71 | 5.00 → 2.00 | 9.40 → 5.46 | 280.51 → 290.80 |
| Serial Q3 0.1 | 206.29 → 198.29 | 94.67 → 98.35 | 205.62 → 197.29 | 0.13 → 0.13 | 0.77 → 0.46 | 7.00 → 1.00 | 7.55 → 2.22 | 142.27 → 139.87 |
| Serial Q4 0.1 | 181.60 → 178.63 | 124.80 → 122.00 | 180.73 → 177.80 | 0.06 → 0.06 | 0.90 → 0.62 | 3.00 → 1.00 | 3.58 → 1.66 | 113.12 → 119.60 |
| Serial Q8 0.1 | 240.01 → 233.75 | 125.34 → 128.32 | 239.40 → 232.87 | 0.07 → 0.08 | 1.16 → 0.63 | 7.50 → 1.00 | 8.80 → 2.83 | 143.28 → 149.57 |

## Full matrix

These are sums of per-query times, CPU, managed allocations and spill writes across the 22 queries at SF 0.1. Each query gets equal weight. RSS is the maximum. The serial warm sum fell 1.7%, parallel fell 0.8% and bounded fell 6.3%. Bounded A/A alone fell 3.4%. Short sweeps on this shared host help identify where to investigate. Use the focused runs to assess each change.

| Mode | Warm ms | Warm by order | Cold ms | CPU ms | Allocated MiB | RSS MiB | Writes MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial A/A | 936.5 → 929.5 | -1.0% / -0.5% | 4332.0 → 4316.6 | 933.0 → 935.6 | 144.0 → 144.0 | 162.1 → 166.5 | 0.00 → 0.00 |
| Serial A/F | 966.7 → 949.9 | -2.9% / -0.5% | 4500.5 → 4529.0 | 974.8 → 951.6 | 144.0 → 143.9 | 164.5 → 175.5 | 0.00 → 0.00 |
| Parallel A/A | 717.8 → 723.4 | +1.5% / +0.0% | 4138.9 → 4090.5 | 1269.7 → 1238.9 | 134.1 → 133.9 | 243.2 → 232.6 | 0.00 → 0.00 |
| Parallel A/F | 729.3 → 723.4 | +0.1% / -1.7% | 4253.3 → 4283.5 | 1240.8 → 1216.6 | 134.2 → 134.4 | 236.7 → 236.5 | 0.00 → 0.00 |
| Bounded A/A | 1036.6 → 1001.1 | -3.2% / -3.6% | 4328.5 → 4287.6 | 1712.7 → 1702.9 | 116.0 → 117.2 | 214.3 → 223.8 | 17.13 → 17.13 |
| Bounded A/F | 1038.9 → 973.0 | -6.0% / -6.6% | 4620.3 → 4606.9 | 1737.6 → 1532.2 | 115.8 → 113.1 | 225.9 → 227.5 | 17.13 → 17.13 |

| Query | Serial warm ms | Serial by order | Parallel warm ms | Parallel by order | Bounded warm ms | Bounded by order |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 70.12 → 68.68 | -6.6% / +3.1% | 37.98 → 39.48 | +6.6% / +1.3% | 47.39 → 48.94 | -6.9% / +14.0% |
| Q2 | 21.43 → 20.49 | -11.9% / +4.4% | 21.81 → 23.54 | +0.0% / +15.4% | 70.69 → 70.19 | +7.8% / -9.9% |
| Q3 | 40.96 → 35.82 | -11.1% / -14.1% | 29.08 → 25.18 | -25.0% / +1.5% | 28.08 → 28.67 | +9.0% / -4.0% |
| Q4 | 27.69 → 25.59 | -11.6% / -3.2% | 21.83 → 20.50 | -8.2% / -3.9% | 22.81 → 22.49 | +6.8% / -8.1% |
| Q5 | 35.77 → 36.56 | +3.9% / +0.5% | 28.10 → 28.50 | -5.8% / +9.6% | 37.09 → 40.60 | +18.2% / +1.4% |
| Q6 | 21.88 → 22.19 | +2.2% / +0.7% | 12.63 → 11.83 | -18.0% / +7.8% | 14.73 → 11.38 | -5.2% / -37.2% |
| Q7 | 42.02 → 42.19 | +3.3% / -2.5% | 32.90 → 33.28 | +16.5% / -12.2% | 37.46 → 32.59 | -16.9% / -8.8% |
| Q8 | 58.98 → 52.78 | -10.2% / -10.8% | 37.98 → 35.46 | -3.9% / -9.2% | 40.11 → 38.97 | -3.4% / -2.3% |
| Q9 | 74.79 → 70.86 | -5.9% / -4.6% | 50.31 → 50.36 | +4.6% / -4.4% | 79.38 → 72.84 | -14.3% / -1.9% |
| Q10 | 66.96 → 66.89 | -5.2% / +5.3% | 42.31 → 42.11 | -0.5% / -0.4% | 73.71 → 79.94 | +6.8% / +10.3% |
| Q11 | 28.10 → 29.48 | +10.6% / -0.9% | 37.76 → 34.47 | -18.0% / +1.6% | 38.05 → 37.15 | -7.0% / +3.1% |
| Q12 | 48.84 → 48.21 | -1.7% / -0.9% | 32.07 → 33.67 | +16.3% / -5.1% | 37.29 → 35.57 | -7.5% / -1.5% |
| Q13 | 30.38 → 31.53 | +9.0% / -1.4% | 19.07 → 20.33 | +10.6% / +2.6% | 19.34 → 22.26 | +21.8% / +8.4% |
| Q14 | 37.66 → 38.16 | +3.0% / -0.3% | 43.67 → 39.45 | -25.0% / +11.2% | 45.84 → 47.88 | +13.0% / -4.6% |
| Q15 | 25.98 → 27.09 | +8.6% / +0.0% | 18.70 → 16.79 | -13.2% / -7.2% | 17.51 → 18.64 | +17.3% / -4.6% |
| Q16 | 14.70 → 14.98 | -6.1% / +9.8% | 16.00 → 17.19 | +8.5% / +6.3% | 51.75 → 42.81 | -6.6% / -25.3% |
| Q17 | 59.84 → 59.50 | -0.1% / -1.0% | 47.32 → 50.18 | +20.1% / -6.8% | 44.69 → 47.44 | +3.2% / +9.3% |
| Q18 | 45.54 → 47.06 | +0.6% / +6.3% | 40.64 → 38.25 | -1.2% / -10.2% | 132.66 → 58.55 | -58.8% / -52.1% |
| Q19 | 68.78 → 65.49 | -8.3% / -0.9% | 35.27 → 37.19 | +10.8% / +0.3% | 47.24 → 53.28 | +14.8% / +10.7% |
| Q20 | 40.43 → 41.94 | +3.1% / +4.4% | 34.17 → 32.14 | -4.2% / -7.4% | 37.91 → 39.41 | +1.1% / +6.6% |
| Q21 | 70.24 → 69.96 | -3.1% / +2.5% | 52.97 → 55.85 | +2.1% / +8.5% | 80.07 → 78.52 | +8.4% / -10.9% |
| Q22 | 35.64 → 34.49 | -7.4% / +1.2% | 36.79 → 37.70 | +24.3% / -15.9% | 35.05 → 44.89 | +18.5% / +37.5% |

| Mode | Largest warm gaps to DuckDB in ms | Largest cold gaps in ms |
| --- | --- | --- |
| Serial | Q19 (+39.9), Q1 (+39.2), Q10 (+33.2) | Q17 (+201.6), Q21 (+201.5), Q8 (+199.7) |
| Parallel | Q17 (+28.7), Q22 (+24.9), Q14 (+24.0) | Q21 (+199.0), Q22 (+197.6), Q8 (+195.2) |
| Bounded | Q2 (+56.1), Q10 (+51.9), Q21 (+38.3) | Q21 (+223.0), Q8 (+220.1), Q9 (+219.0) |

## Regression checks

Every A/F warm loss in both sweep orders received a nine-call repeat in both orders. The first parallel repeat overlapped a wheel build on its CPUs. We repeated that entire list after the build and use the clean run below. An order change printed as +0.0% was positive before rounding.

| Mode | Sweep by order | Repeat ms | Repeat by order | Repeat CPU by order |
| --- | --- | --- | --- | --- |
| Serial Q5 | +3.9% / +0.5% | 35.12 → 34.90 | +0.8% / -2.1% | -0.5% / -2.4% |
| Serial Q6 | +2.2% / +0.7% | 20.21 → 20.71 | +1.1% / +3.8% | -1.4% / +5.3% |
| Serial Q15 | +8.6% / +0.0% | 24.22 → 25.24 | +5.5% / +2.9% | +5.9% / +5.9% |
| Serial Q18 | +0.6% / +6.3% | 48.49 → 48.45 | -4.8% / +5.0% | -0.7% / +5.6% |
| Serial Q20 | +3.1% / +4.4% | 40.37 → 41.12 | +0.3% / +3.5% | +4.5% / -2.0% |
| Parallel Q1 | +6.6% / +1.3% | 36.41 → 35.92 | -0.8% / -1.9% | +2.9% / +15.5% |
| Parallel Q2 | +0.0% / +15.4% | 23.24 → 22.43 | +3.5% / -10.0% | +0.3% / -1.9% |
| Parallel Q13 | +10.6% / +2.6% | 18.23 → 17.13 | -8.1% / -3.7% | +7.4% / -12.8% |
| Parallel Q16 | +8.5% / +6.3% | 19.21 → 20.00 | +15.1% / -5.0% | +0.5% / +68.5% |
| Parallel Q19 | +10.8% / +0.3% | 32.54 → 33.80 | +3.8% / +3.9% | -0.1% / +9.5% |
| Parallel Q21 | +2.1% / +8.5% | 54.23 → 50.69 | -11.5% / -1.4% | +7.4% / +19.7% |
| Bounded Q5 | +18.2% / +1.4% | 38.06 → 38.72 | -1.5% / +5.4% | -1.8% / -11.5% |
| Bounded Q10 | +6.8% / +10.3% | 107.67 → 111.45 | +35.9% / -17.0% | +95.3% / -4.8% |
| Bounded Q13 | +21.8% / +8.4% | 19.05 → 20.41 | +7.3% / +7.1% | -21.1% / +6.0% |
| Bounded Q17 | +3.2% / +9.3% | 45.85 → 44.05 | -5.0% / -2.8% | +7.1% / -25.3% |
| Bounded Q19 | +14.8% / +10.7% | 51.38 → 50.29 | +0.4% / -4.6% | +11.0% / -21.0% |
| Bounded Q20 | +1.1% / +6.6% | 34.85 → 36.21 | -5.3% / +13.6% | +17.7% / -0.3% |
| Bounded Q22 | +18.5% / +37.5% | 41.41 → 46.10 | +17.7% / +4.6% | -9.3% / -23.4% |

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Serial Q6 A/A | 20.00 → 19.56 | +0.4% / -4.6% | 22.11 → 21.74 | +1.8% / -5.1% | 0.24 → 0.24 | 0.03 → 0.03 |
| Serial Q15 A/A | 23.40 → 23.07 | -2.0% / -0.8% | 25.28 → 24.35 | -1.4% / -4.5% | 2.80 → 2.80 | 1.42 → 1.42 |
| Serial Q20 A/A | 36.67 → 36.28 | +0.2% / -2.2% | 36.36 → 36.34 | -1.0% / +3.2% | 7.28 → 7.28 | 16.78 → 16.78 |
| Serial Q6 | 19.85 → 19.83 | -0.7% / +0.5% | 21.58 → 21.78 | -2.3% / +0.7% | 0.24 → 0.24 | 0.03 → 0.03 |
| Serial Q15 | 23.82 → 23.30 | -2.4% / -2.0% | 25.21 → 24.60 | -2.4% / -1.0% | 2.80 → 2.80 | 1.42 → 1.42 |
| Serial Q20 | 36.71 → 37.17 | +1.1% / +1.4% | 37.81 → 37.34 | -1.9% / -2.0% | 7.28 → 7.28 | 16.78 → 16.78 |
| Bounded Q13 | 22.41 → 20.94 | +9.5% / -19.9% | 42.48 → 42.04 | +16.6% / -23.8% | 3.27 → 3.27 | 4.76 → 4.76 |
| Bounded Q22 | 41.46 → 49.50 | +53.7% / -7.4% | 70.32 → 56.51 | +7.5% / -16.9% | 7.03 → 7.03 | 0.91 → 0.91 |

| Query and comparison | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Parallel Q19 alone A/A | 32.93 → 33.38 | +3.7% / -1.0% | 78.91 → 81.20 | -1.7% / +4.7% | 2.55 → 2.55 | 0.01 → 0.01 |
| Parallel Q19 alone | 32.79 → 32.11 | -6.0% / +1.9% | 82.61 → 76.62 | -16.4% / -2.2% | 2.55 → 2.55 | 0.01 → 0.01 |
| Serial Q20 alone A/A | 34.10 → 35.49 | +7.8% / +0.3% | 34.22 → 35.24 | +11.0% / +0.4% | 7.28 → 7.28 | 16.78 → 16.78 |
| Serial Q20 alone | 34.50 → 34.29 | +0.1% / -1.3% | 34.56 → 34.44 | +6.0% / -3.1% | 7.28 → 7.28 | 16.78 → 16.78 |

Serial Q6, Q15 and Q20 slowed in the short sweep and its repeat. On a second core Q6 was flat and Q15 improved. Q20 stayed 0.46 ms slower there, then split by order over 28 calls alone. The same-build control moved more than that. Parallel Q19 also lost in both shorter runs, then split alone. Bounded Q13 below the state limit and Q22 both lost twice and split on the longer repeat. Keep these cases under observation. The largest remaining warm gaps were bounded Q2 and Q10. Cold totals rose slightly in both modes with spill off, and serial peak RSS rose by 11 MiB.

## Verification

All reported matrices matched DuckDB. Across both orders we checked input fingerprints, row counts, output schemas, SQL, parallelism and resource limits. Every final profile released its current charges. Release tests passed 4,573 .NET cases and 2,805 installed-wheel Python cases. Offline Iceberg checks passed four cross-build write and replay cases, four merge reservation cases and three interruption phases.

The new tests cover typed keys near signed limits, nulls, duplicate multiplicity, late range refusal, stale estimates, cancellation, spill quota failure, decimal runs crossing page and null boundaries, retained slices, late disorder and tight decoder budgets. During development one test still expected the old serial decoder. It now compares with the forced low-budget path. A separate experiment pooling IPC replay buffers failed a retention test using a slice without the owning batch. We dropped that pooling change and verified the supported `BatchOwner` lifetime. The shipped IPC reader is unchanged.

We used synthetic inputs and disposable catalogs inside [loopback isolation](../../scripts/iceberg/offline.sh). Build trees, installed wheels, data, spill and raw reports stayed in tmpfs. The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with floors of 60 GiB available RAM and 32 GiB free on each volume. Sampled minima were 96.60 GiB available RAM, 58.14 GiB free in tmpfs and 635.52 GiB free on the checkout volume. The largest sampled child tree for a single command reached 3.47 GiB RSS. The host swap-out counter did not advance.

## Reproduce

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [Release build steps](decimal-readers-and-first-actions.md#reproduce). Install each wheel in a separate environment and make a second installation of A for controls. The shared Threadripper 3970X ran .NET SDK 11.0.100, Python 3.12.3 and DuckDB 2.0.0. Use one DuckDB thread, deterministic dbgen defaults, Snappy compression and 32,768-row Parquet groups. SF 0.1 and 0.25 have 600,572 and 1,499,579 line items, respectively. Q13 reads customer and orders only, with 15,000 and 150,000 rows at SF 0.1, 37,500 and 375,000 at SF 0.25, and 75,000 and 750,000 at SF 0.5.

| Build | Revision | Wheel SHA-256 |
| --- | --- | --- |
| H | `ed87233` | `5155ba89fba98aeaa820da22124e6a8cb2aec45c06f000b450fce9c514cfee47` |
| A | `58ca048` | `94585de1ca6fd6d1f3253a1c3a7b1d80275133341c2b1fb6d2a16bc31ac1f947` |
| F | `631de25` | `85e88c995a00178569212eb34cabd969fe07decd4e1ca71257cbba0518fbbad0` |

Set A and F to the installed Python executables. Use the benchmark tools at F, a fresh tag and an empty output directory per run. Set the `run_checked` resource floors to 60 GiB of available RAM and 32 GiB of free storage per volume.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$F" --cpus 20 21 22 23 \
  --mode parallel-spill --spill bounded --queries 18,8,13 \
  --scale-factor .1 --duckdb-threads 1 --runs 1 \
  --warm-repeats 10 --profile-repeats 4 --schema-timings \
  --output-dir "$scratch/$tag"
```

Each matrix executes X Y Y X. Swap the interpreters and reverse any explicit query list to execute Y X X Y. Omit `--queries` for all 22. Use 8,192-row batches. Serial (`--mode serial`) and parallel (`--mode parallel`) use one and four lanes respectively, 256 MiB of tracked memory, a million state rows and spill off. Bounded uses four lanes, 64 MiB, 32,768 state rows and 1 GiB of spill. Different comparisons ran concurrently on separate logical CPUs. The host also ran other work, so clock speed and memory bandwidth can vary.

| Builds | Queries | Mode | Logical CPUs | SF | Warm / profiles per session |
| --- | --- | --- | --- | --- | --- |
| A/A, A/F | 18,8,13 | Bounded | 20–23 | 0.1 | 10 / 4 |
| A/F | 18 | Bounded | 20–23 | 0.1 | 21 / 5 |
| A/A, A/F | 13,18 | Bounded | 12–15 | 0.25 | 4 / 3 |
| A/F | 13 | Bounded | 12–15 | 0.5 | 3 / 2 |
| A/F | 8 | Bounded | 16–19 | 0.1 | 24 / 5 |
| A/A, A/F, H/F | 8 | Bounded | 8–11 | 0.1 | 24 / 5 |
| A/F | 8 | Bounded | 8–11 | 0.25 | 15 / 5 |
| A/A, A/F | 8 | Bounded | 20–23 | 0.25 | 15 / 5 |
| A/A, A/F, H/F | 2,4,8,14,3,18,1 | Serial | 28 | 0.1 | 12 / 3 |
| A/F | 3,4,8 | Serial | 31 | 0.25 | 9 / 3 |
| A/A, A/F | All | Serial | 30 | 0.1 | 3 / 1 |
| A/A, A/F | All | Parallel | 16–19 | 0.1 | 3 / 1 |
| A/A, A/F | All | Bounded | 24–27 | 0.1 | 3 / 1 |
| A/F | 5,6,15,18,20 | Serial | 29 | 0.1 | 9 / 2 |
| A/F | 1,2,13,16,19,21 | Parallel | 16–19 | 0.1 | 9 / 2 |
| A/F | 5,10,13,17,19,20,22 | Bounded | 24–27 | 0.1 | 9 / 2 |
| A/A, A/F | 6,15,20 | Serial | 31 | 0.1 | 18 / 4 |
| A/F | 22,13 | Bounded | 24–27 | 0.1 | 16 / 4 |
| A/A, A/F | 19 | Parallel | 16–19 | 0.1 | 20 / 5 |
| A/A, A/F | 20 | Serial | 29 | 0.1 | 28 / 5 |
