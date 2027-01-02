# Serial scans and bounded reductions

This follows the [grouped join study](left-count-and-resident-joins.md). We targeted the serial Q5 regression and Q7 variability, bounded Q20 CPU, Q13 join replay and Q6 startup. The goal was to beat same-build variation in both orders while preserving results, admission limits and spill safety.

**Keep the four changes.** At SF 0.1 the serial Q5 and Q7 medians improved by 10.3% and 12.0% respectively. Bounded Q20 CPU fell by 21.1% and Q13 avoided 2,509,856 bytes of writes. Fresh Q6 delivered its result 27 ms earlier. The full serial warm sum was flat. Warm sums changed by -1.9% parallel and -5.8% bounded. Use the focused comparisons to judge the changes. The bounded A/A warm sum alone fell 5.5%, so the focused wins do not establish a suite-wide speedup.

A and F are installed Release wheels before and after the changes. A/A compares the same wheel against itself. Arrows run from baseline to candidate. Percentages show the two execution orders separately. Negative means lower. Warm time averages four session medians per wheel. Cold and first-pull times average the first call in those sessions. CPU, worker-wide managed allocation, GC and operator self time use medians from separate profiles. Tracked state, live spill and worker peaks use maxima. Results default to SF 0.1.

## Serial Q5 and Q7

Both queries read a wide fixed-width projection with two integer keys and multiple decimals. The [serial scan](../../src/RePark/Storage/Parquet/ParquetScan.cs) now borrows one lane of the existing decoder for compatible local files. It keeps pruning and batch boundaries, with no queue or additional reader. Ineligible layouts, Iceberg and small budgets retain their existing readers.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q5 control A/A | 36.04 → 35.99 | +1.0% / -1.2% | 38.28 → 37.95 | +0.3% / -1.8% | 3.58 → 3.58 | 1.39 → 1.39 |
| Q5 core 30 | 38.37 → 34.40 | -9.1% / -11.5% | 40.82 → 34.59 | -15.3% / -16.1% | 3.58 → 3.53 | 1.39 → 1.54 |
| Q5 core 28 | 37.91 → 33.66 | -10.9% / -11.4% | 39.68 → 34.15 | -13.7% / -14.5% | 3.58 → 3.53 | 1.39 → 1.54 |
| Q5 SF 0.25 | 91.58 → 77.23 | -16.4% / -14.9% | 98.67 → 80.11 | -16.5% / -19.2% | 8.26 → 8.13 | 3.40 → 3.54 |
| Q7 control A/A | 40.74 → 40.70 | -0.4% / +0.2% | 42.34 → 42.44 | +0.8% / -0.2% | 3.61 → 3.61 | 1.94 → 1.94 |
| Q7 core 30 | 43.69 → 38.45 | -13.9% / -10.0% | 45.94 → 38.23 | -19.4% / -11.9% | 3.61 → 3.56 | 1.94 → 2.09 |
| Q7 core 28 | 43.21 → 38.34 | -10.8% / -11.7% | 45.08 → 38.64 | -13.5% / -16.1% | 3.61 → 3.56 | 1.94 → 2.09 |
| Q7 SF 0.25 | 97.95 → 82.78 | -17.8% / -13.1% | 101.74 → 83.42 | -17.8% / -15.8% | 8.55 → 8.40 | 4.89 → 5.03 |
| Q4 control A/A | 24.28 → 24.15 | +0.5% / -1.5% | 25.76 → 25.77 | -0.2% / +0.4% | 7.35 → 7.35 | 1.23 → 1.23 |
| Q4 core 30 | 25.95 → 26.59 | +3.5% / +1.5% | 27.64 → 28.29 | +1.2% / +4.3% | 7.35 → 7.35 | 1.23 → 1.23 |

All 600,572 line items used the decimal decoder. The lane adds about 0.14 MiB of tracked scratch. Q5 decoder time fell from 27.94 to 21.22 ms and Q7 from 29.00 to 21.67 ms. Gen 2 collections fell from seven to one per profile in each case. Q7 join self time held at 3.69 to 3.70 ms. Q4 used the original path and was 0.64 ms slower on core 30.

### Variation

MAD is median absolute deviation. Each p95 uses the nearest rank within a session, then averages across sessions. The last column averages session maxima. Core 30 uses 22 warm calls and core 28 uses 40.

| Serial | Warm ms | By order | MAD ms | p95 ms | p95 by order | Mean maximum ms |
| --- | --- | --- | --- | --- | --- | --- |
| Core 30 A/A Q7 | 40.74 → 40.70 | -0.4% / +0.2% | 0.34 → 0.37 | 42.58 → 42.90 | +2.7% / -1.1% | 43.85 → 44.59 |
| Core 30 A/A Q5 | 36.04 → 35.99 | +1.0% / -1.2% | 0.52 → 0.52 | 38.24 → 38.68 | +1.6% / +0.8% | 38.99 → 39.11 |
| Core 30 A/F Q7 | 43.69 → 38.45 | -13.9% / -10.0% | 0.35 → 0.96 | 46.04 → 41.07 | -12.4% / -9.1% | 47.19 → 43.36 |
| Core 30 A/F Q5 | 38.37 → 34.40 | -9.1% / -11.5% | 0.62 → 0.80 | 40.37 → 37.18 | -5.9% / -9.9% | 42.24 → 39.12 |
| Core 28 A/A Q7 | 43.40 → 43.74 | +1.1% / +0.5% | 0.56 → 0.71 | 45.44 → 46.71 | +4.8% / +0.8% | 47.12 → 49.24 |
| Core 28 A/A Q5 | 38.74 → 38.27 | -1.9% / -0.5% | 0.65 → 0.71 | 40.70 → 42.07 | +3.2% / +3.5% | 41.18 → 44.43 |
| Core 28 A/F Q7 | 43.21 → 38.34 | -10.8% / -11.7% | 0.59 → 1.05 | 45.74 → 40.82 | -10.5% / -11.0% | 46.84 → 42.80 |
| Core 28 A/F Q5 | 37.91 → 33.66 | -10.9% / -11.4% | 0.57 → 0.42 | 39.63 → 35.15 | -10.8% / -11.8% | 42.78 → 38.97 |

Q7 p95 fell by about 5 ms on both cores, while MAD rose on both. Removing the first five warm calls left MAD at 0.26 → 0.93 ms on core 30 and 0.61 → 1.07 ms on core 28. The change improves absolute tail latency. It does not eliminate variability.

Here is the separate 40-call test with one worker per session on core 28. The last row samples .NET runtime counters between actions.

| Serial Q7 worker | Warm ms | By order | MAD ms | p95 ms | p95 by order |
| --- | --- | --- | --- | --- | --- |
| fresh | 43.77 → 38.27 | -12.5% / -12.6% | 0.48 → 0.94 | 45.86 → 40.33 | -13.7% / -10.4% |
| prestarted | 44.13 → 38.17 | -15.5% / -11.5% | 0.77 → 0.92 | 46.52 → 40.44 | -15.4% / -10.7% |
| prestarted with sampler | 45.95 → 38.80 | -15.9% / -15.2% | 0.55 → 1.08 | 48.14 → 41.60 | -15.3% / -11.9% |

Mean GC pause per sampled interval fell from 6.66 to 1.28 ms. Each of the 160 baseline intervals had six to eight Gen 2 collections. On F, the 60 intervals without a Gen 2 collection had a median call time of 36.75 ms. The other 100 had one and a median of 39.21 ms. This difference can explain some of the wider spread. The sampler includes work between calls, so this association does not establish causality.

## Bounded Q20 and Q13

The [pair sorter](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) now checks resident groups as it reads the two keys. An admitted key stays resident even when the overflow buffer is full. This removes a second key read and an Arrow gather for misses. At SF 0.1 both paths admitted 2,048 groups covering 4,352 rows and sent 87,688 rows to ordered reduction. The sorter wrote the same three runs. Allocation dropped by 30.6%.

The [bounded grouped count](../../src/RePark/Operators/Aggregates/BoundedLeftJoinCount.cs) can store the narrow left keys, then stream each right batch directly into final counts. It preserves duplicate multiplicity, null keys and null payloads. At SF 0.1 this eliminated a 153,318-row intermediate and 16 spill runs. A footer estimate only gates the attempt. Actual rows and retained bytes must fit before counting starts. If the read exceeds its budget after a stale estimate, the engine replays the buffered prefix, pending batch and unread tail once through the ordinary plan.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q13 control A/A | 90.71 → 72.23 | -17.5% / -23.1% | 124.25 → 113.36 | -11.3% / -9.1% | 26.25 → 26.25 | 7.52 → 7.52 |
| Q13 SF 0.1 | 79.51 → 18.28 | -77.4% / -76.6% | 117.37 → 40.66 | -65.6% / -64.0% | 26.25 → 3.27 | 7.52 → 4.76 |
| Q13 SF 0.2 | 576.76 → 36.57 | -93.2% / -94.1% | 538.61 → 85.96 | -83.7% / -83.6% | 83.97 → 6.29 | 8.78 → 8.54 |
| Q13 SF 0.25 | 685.80 → 584.75 | -9.8% / -19.1% | 599.93 → 700.06 | +3.5% / +22.2% | 104.42 → 104.42 | 9.11 → 9.11 |
| Q20 control A/A | 40.58 → 40.41 | +4.4% / -5.6% | 80.72 → 77.42 | -6.8% / +5.9% | 9.03 → 9.02 | 4.12 → 4.12 |
| Q20 SF 0.1 | 39.21 → 35.51 | -12.3% / -6.1% | 77.87 → 61.41 | -28.7% / -16.8% | 9.02 → 6.26 | 4.12 → 4.12 |
| Q20 SF 0.2 | 79.03 → 70.46 | -18.8% / -2.0% | 144.53 → 114.32 | -20.9% / -28.5% | 17.70 → 12.09 | 4.15 → 4.15 |
| Q20 SF 0.25 | 101.40 → 85.28 | -22.2% / -9.6% | 207.46 → 150.76 | -34.5% / -19.2% | 21.15 → 14.11 | 4.16 → 4.16 |
| Q13 SF 0.25 repeat | 629.31 → 701.84 | -1.7% / +29.1% | 681.59 → 626.33 | -0.4% / -10.6% | 104.42 → 104.41 | 9.11 → 9.11 |

| Query and SF | Spill runs | Bytes written | Peak live bytes |
| --- | --- | --- | --- |
| Q13 at 0.1 | 16 → 0 | 2,509,856 → 0 | 2,509,856 → 0 |
| Q13 at 0.2 | 28 → 0 | 11,390,160 → 0 | 6,196,144 → 0 |
| Q13 at 0.25 | 30 → 30 | 14,427,072 → 14,427,072 | 7,912,488 → 7,912,488 |
| Q20 at 0.1 | 3 → 3 | 884,688 → 884,688 | 884,688 → 884,688 |
| Q20 at 0.2 | 6 → 6 | 1,973,448 → 1,973,448 | 1,973,448 → 1,973,448 |
| Q20 at 0.25 | 8 → 8 | 2,522,064 → 2,522,064 | 2,522,064 → 2,522,064 |

Q13 fit at 15,000 and 30,000 left rows. At 37,500 it exceeded the 32,768-row cap. The fallback produced the same 30 runs and 14,427,072 written bytes. The first over-limit test ran faster but used more CPU. On other cores the elapsed-time changes split and CPU moved the opposite way. We see no dependable improvement once the left side exceeds the limit. The operator name can still be `leftJoinCount` on fallback. Inspect spill and join counters alongside it.

## Q6 startup

Q6 was paying expression compilation costs before reading rows. [Direct decimal arithmetic](../../src/RePark/Expressions/ScalarExpression.DecimalBatch.cs) now calls the existing typed kernels for two decimal column reads. [Selected reduction](../../src/RePark/Expressions/ScalarExpression.SelectedDecimal.cs) compiles its scalar fallback on first use. This keeps validation at bind time, with no process-wide plan cache.

The independent worker runs below each time one first action followed by six warm actions. Schema time starts at the action boundary. The next interval ends at the first Arrow pull. First CPU comes from tick-granular process counters. First peak is worker RSS through the first action. The separately instrumented runtime sample stays out of these timings.

| Worker | First action ms | By order | Schema ms | Schema to first pull ms | Python ms | First CPU ms | First peak MiB | Warm ms | Warm by order |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A/A fresh | 164.03 → 164.59 | -6.5% / +8.5% | 112.91 → 111.82 | 49.99 → 51.65 | 0.10 → 0.10 | 170.00 → 170.00 | 124.82 → 122.42 | 20.96 → 18.15 | -16.4% / -10.4% |
| A/A prestarted | 128.02 → 118.81 | +1.2% / -14.6% | 71.46 → 67.66 | 55.93 → 50.58 | 0.07 → 0.06 | 137.50 → 130.00 | 123.60 → 123.73 | 21.18 → 18.29 | -26.5% / +1.2% |
| A/F fresh | 175.37 → 148.28 | -16.7% / -14.1% | 111.30 → 80.67 | 62.69 → 66.26 | 0.11 → 0.10 | 182.50 → 152.50 | 123.07 → 117.93 | 20.26 → 12.28 | -44.4% / -34.0% |
| A/F prestarted | 133.05 → 113.13 | -7.3% / -22.1% | 72.25 → 39.08 | 60.13 → 73.50 | 0.06 → 0.06 | 145.00 → 120.00 | 125.29 → 119.73 | 21.05 → 12.93 | -31.1% / -45.0% |
| A/F repeat fresh | 171.13 → 149.37 | -14.1% / -11.5% | 113.27 → 81.51 | 56.77 → 66.57 | 0.10 → 0.11 | 182.50 → 157.50 | 125.54 → 120.06 | 18.60 → 13.34 | -25.3% / -31.0% |
| A/F repeat prestarted | 131.78 → 127.86 | -7.0% / +1.5% | 72.41 → 48.54 | 58.66 → 78.71 | 0.07 → 0.05 | 137.50 → 140.00 | 123.48 → 121.92 | 19.40 → 12.22 | -36.8% / -37.2% |

Fresh schema delivery improved by about 31 ms on both CPU sets. Some of that time moved to the first pull. The fresh end-to-end savings held at 22–27 ms. The prestarted repeat split by order. Warm latency improved in both orders in every A/F run.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q6 four A/A | 17.01 → 17.16 | +0.7% / +1.1% | 30.27 → 31.76 | -2.1% / +6.1% | 0.24 → 0.24 | 0.60 → 0.60 |
| Q6 four | 17.85 → 11.18 | -36.4% / -38.3% | 32.12 → 24.43 | -22.7% / -26.5% | 0.24 → 0.24 | 0.60 → 0.60 |
| Q6 eight | 19.25 → 11.74 | -39.6% / -38.5% | 45.98 → 38.87 | -9.1% / -21.2% | 0.24 → 0.24 | 0.60 → 0.60 |
| Q4 eight | 28.01 → 28.67 | -8.2% / +14.0% | 55.82 → 57.44 | +38.8% / -29.0% | 1.06 → 1.06 | 0.22 → 0.22 |

Four readers ran even with eight requested. The four-lane scan still selected 11,618 of 600,572 rows. The reader limits and scheduling policy are unchanged.

## First results and resources

These are the separate matrix runs. First pull includes schema delivery. Python covers result conversion. Worker peak excludes the driver and other processes.

| A/F | Cold ms | First pull ms | Python ms | Warm MAD ms | Gen 2 | Pause ms | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 208.36 → 206.52 | 207.68 → 205.70 | 0.11 → 0.09 | 0.62 → 0.80 | 7.00 → 1.00 | 7.09 → 2.13 | 145.70 → 144.49 |
| Q7 | 215.55 → 211.16 | 214.72 → 210.15 | 0.10 → 0.10 | 0.35 → 0.96 | 7.00 → 1.00 | 7.19 → 1.12 | 144.66 → 153.15 |
| Q13 | 189.16 → 136.33 | 188.44 → 135.26 | 0.09 → 0.08 | 13.91 → 1.36 | 3.00 → 2.00 | 9.68 → 3.55 | 240.13 → 225.02 |
| Q13 SF 0.2 | 461.87 → 155.25 | 460.91 → 154.20 | 0.08 → 0.08 | 54.19 → 1.71 | 8.00 → 3.50 | 30.58 → 6.67 | 264.35 → 221.05 |
| Q13 SF 0.25 | 538.45 → 550.40 | 537.55 → 549.46 | 0.08 → 0.09 | 125.18 → 62.55 | 9.50 → 9.00 | 36.35 → 38.17 | 257.15 → 250.51 |
| Q20 | 216.13 → 212.47 | 215.38 → 211.76 | 0.07 → 0.06 | 2.82 → 3.05 | 0.50 → 0.50 | 2.00 → 1.03 | 213.92 → 214.04 |
| Q20 SF 0.2 | 246.64 → 260.33 | 245.77 → 259.61 | 0.08 → 0.09 | 3.21 → 4.42 | 1.00 → 1.00 | 3.13 → 2.41 | 259.49 → 258.63 |
| Q20 SF 0.25 | 273.72 → 260.76 | 272.96 → 259.97 | 0.10 → 0.11 | 6.33 → 6.05 | 1.00 → 1.00 | 3.81 → 3.38 | 259.96 → 255.09 |
| Q6 four | 158.49 → 149.06 | 157.42 → 147.84 | 0.11 → 0.10 | 0.92 → 0.74 | 0.00 → 0.00 | 0.00 → 0.00 | 173.16 → 171.99 |
| Q6 eight | 169.12 → 149.59 | 168.06 → 148.33 | 0.11 → 0.11 | 1.24 → 0.83 | 0.00 → 0.00 | 0.00 → 0.00 | 187.33 → 191.06 |

## Full matrix

The warm, CPU, cold and allocation columns sum one estimate per query. The peak is the largest worker measurement. All sweeps with spill disabled wrote zero bytes. The largest tracked state was 58.46 MiB with spill disabled and 8.45 MiB bounded. Peak live spill stayed at 5,171,232 bytes in the bounded sweeps.

| Mode | Warm ms | By order | CPU ms | Cold ms | Allocated MiB | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Serial A/A | 907.0 → 910.3 | +0.1% / +0.7% | 914.7 → 918.4 | 4140.7 → 4186.8 | 144.1 → 144.1 | 157.3 → 172.4 |
| Serial A/F | 916.1 → 915.7 | -1.1% / +1.0% | 924.4 → 922.6 | 4201.9 → 4261.4 | 144.1 → 144.0 | 177.6 → 175.8 |
| Parallel A/A | 738.5 → 722.9 | -1.6% / -2.6% | 1252.2 → 1266.4 | 4106.9 → 4054.4 | 133.8 → 134.2 | 233.3 → 241.3 |
| Parallel A/F | 730.7 → 716.8 | -3.5% / -0.3% | 1232.8 → 1223.9 | 4216.5 → 4194.4 | 133.9 → 134.2 | 247.9 → 228.2 |
| Bounded A/A | 1115.5 → 1054.0 | -4.0% / -7.0% | 1766.8 → 1755.4 | 4331.5 → 4368.2 | 142.2 → 142.1 | 233.6 → 226.1 |
| Bounded A/F | 1081.7 → 1018.7 | -7.8% / -3.8% | 1832.5 → 1610.5 | 4458.9 → 4441.4 | 142.4 → 116.1 | 224.6 → 221.1 |

| Query | Serial ms | By order | Parallel ms | By order | Bounded ms | By order |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 64.25 → 66.00 | +1.9% / +3.5% | 38.18 → 39.21 | +2.4% / +3.1% | 49.19 → 45.70 | -5.4% / -8.7% |
| Q2 | 18.63 → 19.38 | +0.1% / +8.1% | 25.27 → 23.88 | +27.6% / -31.5% | 66.33 → 61.80 | -12.7% / -0.7% |
| Q3 | 38.28 → 39.63 | +2.0% / +5.1% | 25.17 → 24.18 | -9.5% / +2.0% | 26.04 → 26.81 | -3.3% / +9.6% |
| Q4 | 25.76 → 26.49 | +1.3% / +4.5% | 19.66 → 20.62 | -2.4% / +12.2% | 20.50 → 21.16 | +0.2% / +6.2% |
| Q5 | 39.52 → 34.29 | -13.2% / -13.3% | 25.80 → 25.58 | +0.3% / -1.9% | 35.76 → 36.66 | +5.1% / -0.2% |
| Q6 | 26.47 → 21.58 | -17.7% / -19.3% | 20.71 → 12.01 | -48.0% / -34.1% | 20.60 → 11.85 | -48.4% / -35.3% |
| Q7 | 44.61 → 40.59 | -11.9% / -5.9% | 32.98 → 31.60 | -8.1% / -0.5% | 32.49 → 33.92 | +10.5% / -1.4% |
| Q8 | 55.75 → 57.65 | +1.3% / +5.5% | 40.75 → 36.87 | -14.5% / -5.0% | 37.47 → 43.58 | +9.4% / +23.3% |
| Q9 | 68.23 → 69.15 | +1.6% / +1.1% | 53.38 → 52.63 | -3.2% / +0.2% | 74.30 → 75.85 | -1.1% / +5.2% |
| Q10 | 60.25 → 61.95 | -0.4% / +6.2% | 42.25 → 40.27 | -6.6% / -2.8% | 84.18 → 71.84 | -18.9% / -9.8% |
| Q11 | 25.96 → 26.16 | -0.5% / +2.1% | 34.24 → 35.32 | +3.5% / +2.7% | 39.92 → 44.88 | +26.0% / +2.3% |
| Q12 | 46.22 → 46.69 | +0.2% / +1.8% | 30.33 → 31.89 | +8.2% / +2.3% | 36.64 → 38.68 | +0.8% / +10.4% |
| Q13 | 28.66 → 29.09 | -0.2% / +3.3% | 21.65 → 18.52 | -23.3% / -3.4% | 69.35 → 20.34 | -67.3% / -73.5% |
| Q14 | 34.84 → 35.93 | +1.4% / +4.9% | 37.21 → 39.16 | +3.2% / +7.4% | 44.49 → 43.76 | +3.6% / -6.3% |
| Q15 | 24.55 → 24.74 | +3.7% / -2.2% | 17.15 → 17.38 | -3.3% / +6.2% | 15.19 → 16.21 | +2.2% / +11.6% |
| Q16 | 13.29 → 13.62 | +3.7% / +1.2% | 18.08 → 16.43 | -3.9% / -14.9% | 43.19 → 41.96 | -1.4% / -4.2% |
| Q17 | 57.11 → 56.28 | -3.3% / +0.5% | 47.21 → 52.36 | -5.0% / +26.5% | 44.15 → 45.58 | -2.5% / +9.1% |
| Q18 | 40.34 → 44.93 | +13.7% / +8.9% | 41.02 → 41.43 | -7.5% / +9.1% | 122.55 → 128.35 | -8.7% / +22.4% |
| Q19 | 64.37 → 64.77 | +1.7% / -0.4% | 34.36 → 36.51 | +5.3% / +7.2% | 50.11 → 49.29 | -11.8% / +8.9% |
| Q20 | 38.90 → 38.94 | +1.6% / -1.4% | 31.37 → 29.57 | -1.7% / -9.1% | 39.92 → 34.30 | -6.5% / -20.7% |
| Q21 | 66.52 → 65.39 | -6.9% / +3.9% | 53.81 → 55.75 | +16.3% / -8.5% | 83.86 → 84.17 | +10.9% / -8.5% |
| Q22 | 33.59 → 32.46 | -2.5% / -4.3% | 40.11 → 35.64 | -19.4% / -2.3% | 45.42 → 42.06 | -16.7% / +3.7% |

### Regression checks

Every query slower in both orders went through a longer two-order repeat. Percentages in the last two columns come from those repeats.

| Mode | Sweep by order | Nine warm calls ms | Nine calls by order | Repeat CPU by order |
| --- | --- | --- | --- | --- |
| Serial Q1 | +1.9% / +3.5% | 63.54 → 65.40 | +2.3% / +3.6% | +0.9% / +2.7% |
| Serial Q2 | +0.1% / +8.1% | 16.68 → 17.27 | +2.4% / +4.7% | +3.7% / +5.8% |
| Serial Q3 | +2.0% / +5.1% | 36.37 → 37.85 | +2.5% / +5.7% | +5.0% / +3.9% |
| Serial Q4 | +1.3% / +4.5% | 25.38 → 25.65 | +0.5% / +1.7% | +0.9% / +1.4% |
| Serial Q8 | +1.3% / +5.5% | 54.43 → 55.47 | +2.2% / +1.6% | +1.6% / +0.8% |
| Serial Q9 | +1.6% / +1.1% | 68.67 → 67.97 | -2.8% / +0.9% | -4.7% / +2.5% |
| Serial Q12 | +0.2% / +1.8% | 44.46 → 44.83 | -1.6% / +3.4% | -3.6% / +2.1% |
| Serial Q14 | +1.4% / +4.9% | 33.86 → 34.67 | +1.8% / +3.0% | -1.4% / +3.2% |
| Serial Q16 | +3.7% / +1.2% | 12.37 → 12.97 | -1.3% / +11.8% | -1.3% / +3.5% |
| Serial Q18 | +13.7% / +8.9% | 41.24 → 42.75 | +3.1% / +4.2% | +5.2% / -5.2% |
| Parallel Q1 | +2.4% / +3.1% | 37.32 → 36.81 | -4.2% / +1.7% | -1.9% / +23.6% |
| Parallel Q11 | +3.5% / +2.7% | 31.73 → 30.92 | +31.5% / -27.3% | +17.2% / -1.3% |
| Parallel Q12 | +8.2% / +2.3% | 30.21 → 29.58 | +4.3% / -8.1% | +4.2% / +8.0% |
| Parallel Q14 | +3.2% / +7.4% | 40.98 → 40.50 | +2.4% / -4.8% | -11.9% / -18.2% |
| Parallel Q19 | +5.3% / +7.2% | 35.25 → 35.82 | +12.0% / -8.1% | +10.4% / -2.0% |
| Bounded Q4 | +0.2% / +6.2% | 21.30 → 23.08 | +3.8% / +13.0% | +2.0% / +0.6% |
| Bounded Q8 | +9.4% / +23.3% | 37.99 → 36.77 | -6.3% / +0.1% | +6.2% / +7.2% |
| Bounded Q11 | +26.0% / +2.3% | 49.23 → 45.84 | -1.4% / -12.3% | +6.3% / +6.2% |
| Bounded Q12 | +0.8% / +10.4% | 36.21 → 36.86 | -1.0% / +4.7% | -17.8% / -9.9% |
| Bounded Q15 | +2.2% / +11.6% | 17.57 → 17.49 | +4.7% / -5.4% | -10.7% / -1.5% |

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q8 bounded A/A | 39.66 → 37.93 | -2.3% / -6.5% | 71.59 → 71.84 | -0.2% / +0.7% | 4.39 → 4.39 | 3.55 → 3.55 |
| Q8 bounded A/F | 36.83 → 37.80 | +5.7% / -0.5% | 68.83 → 76.64 | +0.4% / +21.7% | 4.39 → 4.39 | 3.55 → 3.55 |
| Q11 bounded A/A | 48.46 → 43.95 | -6.0% / -12.3% | 39.66 → 42.77 | +6.3% / +10.2% | 4.20 → 4.20 | 4.36 → 4.36 |
| Q11 bounded A/F | 48.75 → 48.20 | +3.6% / -5.8% | 55.48 → 54.11 | -5.2% / -2.9% | 4.20 → 4.20 | 4.36 → 4.36 |
| Q4 bounded A/A | 23.13 → 22.72 | +0.6% / -3.9% | 43.65 → 45.25 | +12.5% / -5.7% | 1.06 → 1.06 | 0.22 → 0.22 |
| Q4 bounded A/F | 24.22 → 23.10 | -2.1% / -7.0% | 46.77 → 46.69 | -9.6% / +18.4% | 1.06 → 1.06 | 0.22 → 0.22 |

Parallel losses all split on repeat. Bounded Q4 slowed again, then improved in both orders when tested alone. Bounded Q8 time split twice, while CPU still rose in both orders. Q11 varied substantially even between identical builds. Serial Q1, Q2, Q3, Q4, Q8, Q14 and Q18 slowed in both the sweep and repeat. None of their repeat profiles used the new decimal decoder. We checked the three largest repeat losses by elapsed time on another core.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 serial A/A | 63.07 → 63.37 | +0.7% / +0.2% | 65.62 → 65.79 | +1.3% / +0.3% | 0.46 → 0.46 | 0.04 → 0.04 |
| Q1 serial A/F | 63.08 → 63.02 | -0.0% / -0.1% | 66.44 → 65.53 | -0.4% / -1.3% | 0.46 → 0.46 | 0.04 → 0.04 |
| Q3 serial A/A | 37.27 → 37.06 | +1.2% / -2.3% | 38.84 → 39.24 | +0.8% / +1.7% | 2.76 → 2.76 | 2.88 → 2.88 |
| Q3 serial A/F | 36.85 → 36.93 | +2.4% / -2.0% | 39.34 → 39.34 | +0.6% / -3.2% | 2.76 → 2.76 | 2.88 → 2.88 |
| Q18 serial A/A | 41.63 → 41.57 | +5.1% / -5.0% | 40.47 → 40.13 | -0.8% / -1.7% | 17.60 → 17.60 | 50.41 → 50.41 |
| Q18 serial A/F | 42.73 → 40.30 | -4.9% / -6.5% | 44.75 → 40.82 | -14.8% / -2.2% | 17.60 → 17.60 | 50.41 → 50.41 |

On core 30, Q1 was flat, Q3 split and Q18 improved in both orders. Keep the other four serial losses open for targeted checks. Avoid attributing them to a particular stage from these measurements alone.

These additional 20-call checks exercise different execution modes. The serial decoder does not apply to parallel joins, and spill-free Q20 bypasses the bounded sorter.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Parallel Q20 | 26.80 → 26.64 | +3.9% / -5.1% | 57.44 → 51.38 | -16.5% / -3.3% | 5.66 → 5.66 | 17.24 → 17.24 |
| Parallel Q7 | 28.20 → 28.87 | -3.8% / +8.6% | 49.38 → 52.20 | +1.0% / +9.4% | 3.63 → 3.64 | 2.51 → 2.51 |
| Bounded Q5 | 42.33 → 45.29 | -12.1% / +30.7% | 88.24 → 89.78 | -9.1% / +10.0% | 6.39 → 6.40 | 2.61 → 2.61 |
| Bounded Q7 | 31.10 → 31.30 | -4.1% / +5.6% | 60.65 → 67.67 | +4.2% / +15.6% | 4.88 → 4.89 | 2.75 → 2.75 |

Elapsed time split in every comparison above. Q7 used more CPU in both parallel modes on these repeats, with no consistent increase in the full sweeps. The improvement applies to serial scans. Keep parallel Q7 CPU as a separate investigation.

### Remaining gaps

Each gap subtracts the corresponding DuckDB time in the candidate sessions. Warm and cold are ranked separately. These local generated queries include Python and worker costs. They are outside audited TPC-H reporting.

| Mode | Largest warm gaps in ms | Largest cold gaps in ms |
| --- | --- | --- |
| Serial | Q19 (+41.0), Q1 (+37.2), Q10 (+31.3) | Q8 (+196.1), Q21 (+191.1), Q17 (+185.2) |
| Parallel | Q17 (+30.9), Q22 (+25.2), Q14 (+24.8) | Q21 (+196.8), Q8 (+196.7), Q17 (+195.9) |
| Bounded | Q18 (+102.0), Q2 (+47.3), Q21 (+47.3) | Q9 (+216.9), Q18 (+209.1), Q8 (+208.6) |

Prioritize bounded Q18, including its first action, and Q13 replay above the row limit. For Q7, compare GC intervals with decoder buffer lifetimes. Recheck bounded Q8 CPU and the time from Q6 schema to first pull before changing worker or reader defaults.

## Verification

All comparisons matched DuckDB. We checked input fingerprints, row counts, schemas, SQL and resource limits in both orders. All current profile charges returned to zero. The startup runs left no spill files. Release checks passed 4,560 .NET tests and 2,805 installed-wheel Python tests. Offline Iceberg checks passed four cross-build writes and replays, four merge reservation cases and three interruption phases.

Tests used synthetic inputs, disposable catalogs and loopback isolation. Build trees, wheels, generated data, spill and raw results stayed in tmpfs. The [supervisor](../../scripts/ci/watch_resources.py) sampled at 250 ms with floors of 60 GiB available RAM and 32 GiB free on each volume. Minima were 98.09 GiB available RAM, 58.66 GiB free in tmpfs and 637.13 GiB free on the checkout volume. The largest sampled child process tree for one command was 3.50 GiB RSS.

## Reproduce

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [Release wheel build](decimal-readers-and-first-actions.md#reproduce). Use the benchmark tools at `54cb7a7` and separate installed Python environments. The shared Threadripper 3970X ran .NET SDK 11.0.100, Python 3.12 and DuckDB 2.0.0. One DuckDB thread generated each input with deterministic dbgen defaults, Snappy compression and 32,768-row Parquet groups. Scale factors 0.1, 0.2 and 0.25 have 600,572, 1,199,969 and 1,499,579 line items and 150,000, 300,000 and 375,000 orders respectively.

| Build | Revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `ed87233` | `5155ba89fba98aeaa820da22124e6a8cb2aec45c06f000b450fce9c514cfee47` |
| F | `54cb7a7` | `94585de1ca6fd6d1f3253a1c3a7b1d80275133341c2b1fb6d2a16bc31ac1f947` |

Set A and F to the installed Python executables. Use two installations of A for A/A. Give every run its own output directory and tag.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$F" --cpus 20 21 22 23 \
  --mode parallel-spill --spill bounded --queries 13,20,6 \
  --scale-factor .1 --duckdb-threads 1 --runs 1 \
  --warm-repeats 15 --profile-repeats 4 --schema-timings \
  --output-dir "$scratch/$tag"
```

Each matrix runs X Y Y X. Swap the interpreters and reverse explicit query lists to run Y X X Y. Omit the list in both full sweeps. Use 8,192 rows per batch. Serial and parallel use one and four lanes respectively, with spill disabled, 256 MiB of tracked memory and a million state rows. Bounded uses four lanes with the limits below. The eight-lane matrix adds `--execution-parallelism 8 --parquet-parallelism 8`.

| Builds | Queries | Mode | CPUs | SF | Warm / profiles per session |
| --- | --- | --- | --- | --- | --- |
| A/A, A/F | 5,7,4 | Serial | 30 | 0.1 | 22 / 5 |
| A/A, A/F | 7,5 | Serial | 28 | 0.1 | 40 / 5 |
| A/F | 5,7 | Serial | 31 | 0.25 | 10 / 3 |
| A/A, A/F | 13,20,6 | Bounded | 20–23 | 0.1 | 15 / 4 |
| A/F | 13,20 | Bounded | 12–15 | 0.2 | 7 / 3 |
| A/F | 13,20 | Bounded | 20–23 | 0.25 | 6 / 3 |
| A/F | 13 | Bounded | 8–11 | 0.25 | 5 / 5 |
| A/A, A/F | 8,11 | Bounded | 20–23 | 0.1 | 15 / 3 |
| A/A, A/F | 4 | Bounded | 24–27 | 0.1 | 22 / 4 |
| A/F | 6,4 | Bounded eight | 8–15 | 0.1 | 22 / 5 |
| A/F | 20,7 | Parallel | 16–19 | 0.1 | 20 / 4 |
| A/F | 5,7 | Bounded | 24–27 | 0.1 | 20 / 4 |
| A/A, A/F | 1,3,18 | Serial | 29 for A/A, 30 for A/F | 0.1 | 12 / 3 |
| A/A, A/F | All | Serial, parallel, bounded | 30, 16–19, 24–27 | 0.1 | 3 / 1 |
| A/F | Two-order losses in ascending order | Serial, parallel, bounded | 29, 16–19, 24–27 | 0.1 | 9 / 2 |

Use the same eight-leg sequence for [first actions](tpch_cold_actions.py). Set `py` to the corresponding interpreter and `cores` to `0-7` for A/A and the A/F repeat or `8-15` for the first A/F run.

```bash
run_checked "$tag" taskset -c "$cores" env DOTNET_PROCESSOR_COUNT=8 \
  "$py" -m tools.benchmarks.tpch_cold_actions \
  --query 6 --scale-factor .1 --runs 1 --warm-repeats 6 \
  --batch-size 8192 --execution-parallelism 8 --parquet-parallelism 8 \
  --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824 \
  --worker-totals --worker-residency --worker-runtime-deltas --schema-timings \
  --output "$scratch/$tag.json"
```

For the Q7 worker check, use the same command with query 7, CPU 28, one processor, one execution lane and one reader. Set `--no-spill --max-memory-bytes 268435456 --max-state-rows 1000000 --warm-repeats 40` in place of the corresponding bounded settings.

CPU affinity does not reserve cores. Some builds, correctness tests and comparisons overlapped. Treat small timing shifts cautiously, especially where run orders disagree or the same-wheel controls vary.
