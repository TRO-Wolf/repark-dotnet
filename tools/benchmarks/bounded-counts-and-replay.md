# Bounded counts, replay and spill CPU

This follows [decimal readers and first actions](decimal-readers-and-first-actions.md). At SF 0.1 the most consistent win was Q16 with spilling enabled. Q21 allocated less memory per action. Mid-session delays still need work. Q17 spent less CPU merging dense windows, and Q6 spent less CPU widening decimals. Whole-query timings for those two queries varied with worker load.

The 22-query warm sum fell 3.4% with bounded spill and 2.6% in parallel with spill disabled. It rose 0.1% serial. These are local comparisons on generated data. They do not establish a release-wide speedup. No change to SQL, the Python API, parallelism or state limits.

## Q16 bounded counts

We first retested the [prior Q16 loss](decimal-readers-and-first-actions.md#checking-individual-regressions) on CPUs 12–15. The no-change A/A comparison split +10.8% / −10.9%. O/A went from 74.18 to 97.93 ms (+19.1% / +48.1%). Process CPU split −18.6% / +40.2%, and allocation was unchanged. This reproduced the latency problem without establishing its original cause. A profile spent 44 of 75 ms in the aggregate and 0.31 ms waiting on the Parquet channels.

With spilling enabled, [the sorter](../../src/RePark/Operators/Sort/StatefulExternalSort.cs) can now lend a complete ordered buffer to the [distinct reducer](../../src/RePark/Operators/Aggregates/CountDistinctAggregate.cs). It checks the full grouping prefix before sharing immutable adjacent keys. The reducer skips null arguments, keeps groups of all nulls and builds only result pages. The sorted buffer stays charged. The [eligibility rules](../../docs/adaptive-aggregation.md#counting-distinct-integers-within-text-groups) leave actual spills on the ordinary merge path.

At SF 0.1 the comparison with just this change reduced median aggregate self time from 61.37 to 30.41 ms. Aggregate allocation on the driving thread fell from 5.50 to 2.60 MiB. The output had 2,762 groups from 11,635 rows after both joins. Bounded Q21 ran on the same cores as a comparison. Its A/B warm change split −4.7% / +10.0%.

## Focused measurements

A is the starting engine. B changes Q16, D changes decimal expansion, and F combines all four changes. See [reproduction](#reproduce) for wheel identities and sampling. Values are baseline → candidate. Times are ms. Changes compare warm elapsed time within each order. The control column compares two installs of A on those cores. The shared host was busier during the final wheel runs.

| Comparison | Warm | Change by order | A/A by order | Warm MAD | Warm first pull | Worker CPU | GC pause | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A/B Q16 | 85.92 → 59.61 | −29.6% / −31.7% | +10.8% / −10.9% | 9.08 → 9.20 | 83.33 → 56.85 | 110.96 → 62.09 | 5.94 → 4.31 | 8.15 → 5.25 |
| A/F Q16 | 103.53 → 62.05 | −54.6% / −22.3% | +10.8% / −10.9% | 16.45 → 9.05 | 101.27 → 59.67 | 117.19 → 61.07 | 5.72 → 4.68 | 8.15 → 5.25 |
| A/F Q21 | 126.27 → 126.58 | −11.5% / +14.4% | −5.9% / +5.5% | 11.58 → 15.35 | 125.91 → 126.25 | 147.31 → 155.52 | 6.21 → 5.44 | 15.83 → 10.10 |
| A/D Q6 | 18.29 → 16.98 | −7.4% / −6.9% | −5.0% / −2.5% | 1.17 → 0.92 | 18.04 → 16.74 | 31.30 → 32.76 | 0.00 → 0.00 | 0.24 → 0.24 |
| A/F Q6 | 22.42 → 23.42 | −7.6% / +16.0% | −5.0% / −2.5% | 0.91 → 2.29 | 22.13 → 23.10 | 32.37 → 31.32 | 0.00 → 0.00 | 0.24 → 0.24 |
| A/F Q4 | 24.66 → 36.08 | −0.5% / +89.6% | +5.4% / +7.8% | 2.06 → 4.76 | 24.37 → 35.79 | 43.54 → 45.83 | 4.10 → 4.13 | 1.06 → 1.06 |
| A/F repeat Q6 | 22.24 → 26.75 | −1.1% / +43.4% | +38.3% / −5.9% | 1.09 → 1.98 | 21.92 → 26.41 | 34.88 → 34.17 | 0.00 → 0.00 | 0.24 → 0.24 |
| A/F repeat Q4 | 24.20 → 31.84 | +11.0% / +52.2% | +35.7% / +2.2% | 1.20 → 2.50 | 23.92 → 31.21 | 41.26 → 44.17 | 3.78 → 4.10 | 1.06 → 1.06 |
| A/F alternate Q6 | 18.60 → 19.31 | +1.1% / +6.3% | +15.4% / −10.9% | 1.43 → 1.80 | 18.34 → 18.95 | 33.53 → 28.81 | 0.00 → 0.00 | 0.24 → 0.24 |
| A/F alternate Q4 | 21.96 → 21.78 | −1.6% / −0.0% | +2.2% / +6.1% | 2.14 → 1.74 | 21.70 → 21.52 | 43.24 → 42.17 | 3.41 → 3.69 | 1.06 → 1.06 |
| A/F SF 0.25 Q17 | 265.79 → 268.45 | −2.3% / +3.6% | — | 26.49 → 13.91 | 265.46 → 268.10 | 417.16 → 398.94 | 8.72 → 8.44 | 39.54 → 39.54 |
| A/F SF 0.5 Q17 | 718.11 → 661.88 | −5.4% / −9.9% | +0.8% / +3.3% | 75.15 → 150.05 | 717.81 → 661.50 | 1394.03 → 1394.48 | 19.74 → 23.23 | 83.75 → 83.75 |
| A/F SF 0.5 Q16 | 491.53 → 427.63 | −19.5% / −5.4% | — | 96.03 → 68.12 | 476.64 → 411.65 | 430.09 → 423.23 | 37.37 → 28.52 | 57.33 → 51.77 |

| Comparison | Cold | Schema | First pull | Python | Reader wait | Tracked MiB | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A/B Q16 | 203.07 → 182.96 | 103.97 → 102.80 | 200.42 → 179.87 | 1.26 → 1.22 | 0.60 → 0.67 | 4.53 → 4.08 | 190.01 → 176.33 |
| A/F Q16 | 232.93 → 205.87 | 118.38 → 118.03 | 230.01 → 203.13 | 1.19 → 1.14 | 0.66 → 0.69 | 4.53 → 4.08 | 195.54 → 176.28 |
| A/F Q21 | 348.41 → 330.05 | 94.16 → 90.63 | 347.59 → 329.29 | 0.10 → 0.10 | 21.01 → 11.02 | 2.69 → 2.69 | 228.12 → 223.43 |
| A/D Q6 | 166.02 → 163.26 | 111.85 → 113.12 | 165.04 → 162.18 | 0.11 → 0.12 | 4.52 → 4.66 | 0.60 → 0.60 | 181.81 → 174.25 |
| A/F Q6 | 188.12 → 192.80 | 122.81 → 131.51 | 187.50 → 192.00 | 0.12 → 0.10 | 7.00 → 6.38 | 0.60 → 0.60 | 186.50 → 193.46 |
| A/F Q4 | 265.13 → 228.76 | 124.17 → 131.62 | 264.16 → 227.85 | 0.09 → 0.08 | 9.70 → 13.22 | 0.22 → 0.22 | 221.46 → 218.65 |
| A/F repeat Q6 | 184.62 → 186.79 | 120.99 → 123.91 | 183.92 → 185.78 | 0.10 → 0.11 | 8.76 → 9.37 | 0.60 → 0.60 | 181.97 → 195.33 |
| A/F repeat Q4 | 187.49 → 221.13 | 118.34 → 129.15 | 186.71 → 219.87 | 0.08 → 0.09 | 9.33 → 9.41 | 0.22 → 0.22 | 224.62 → 220.16 |
| A/F alternate Q6 | 173.57 → 173.19 | 116.57 → 125.22 | 172.57 → 171.94 | 0.10 → 0.12 | 5.30 → 5.37 | 0.60 → 0.60 | 174.11 → 179.58 |
| A/F alternate Q4 | 173.95 → 184.24 | 113.89 → 116.06 | 172.85 → 182.60 | 0.07 → 0.09 | 6.85 → 7.39 | 0.22 → 0.22 | 200.33 → 203.33 |
| A/F SF 0.25 Q17 | 421.07 → 427.16 | 119.50 → 123.21 | 419.90 → 426.14 | 0.15 → 0.13 | 60.21 → 42.02 | 4.89 → 4.89 | 256.18 → 246.72 |
| A/F SF 0.5 Q17 | 780.60 → 736.10 | 137.49 → 125.24 | 779.87 → 734.94 | 0.13 → 0.12 | 111.06 → 95.69 | 4.90 → 4.90 | 259.98 → 273.28 |
| A/F SF 0.5 Q16 | 531.87 → 470.67 | 117.46 → 108.68 | 520.05 → 458.91 | 5.46 → 4.24 | 2.14 → 1.98 | 11.76 → 11.76 | 220.46 → 219.27 |

At SF 0.5 both builds used 2 spill runs on Q16. Total bytes written and peak live bytes were both 2,899,584. There was no matched control at this scale.

## Q6 buffer reuse

We timed the builder clear, decimal expansion and Arrow copy independently. In the diagnostic A D D A sequence the four median clears were 0.012, 0.012, 0.011 and 0.012 ms. The copies took 1.54, 1.53, 1.42 and 1.48 ms. Expanding signed values took 3.36 → 2.44 ms and 3.79 → 2.31 ms of summed reader CPU. This is the part we changed.

The [decoder](../../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs) reads a complete four-value block before overwriting either half. AVX2 rearranges the values and interleaves their sign bits as high words. Other processors and remaining rows use the reverse scalar loop. The reader still clears reused builders. It keeps the same 584 KiB reservation across four full readers and 512 KiB process limit on idle builders.

In isolation D improved warm time in both orders beyond the identical-wheel changes. In F's first comparison CPU fell 0.5% / 5.7% while elapsed time split. The reverse order also slowed Q4 by 89.6%. Q4 did not use decimal expansion.

In the repeat on 8–11, Q6 took 22.24 → 26.75 ms while its CPU changed 34.88 → 34.17 ms. Q4 slowed in both orders. After the full correctness suites finished, the alternate placement on 4–7 measured Q6 decoder time of 14.66 → 12.58 ms and worker CPU changes of −10.4% / −16.8%. Elapsed time rose 1.1% / 6.3%, within the size of the A/A changes. Keep the reduction in conversion work. Check the wait before the first pull on quieter workers before claiming a general latency gain.

## Q17 merge CPU

The earlier dense window cleared and copied 64-byte groups. The [merge](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) uses a 16-byte sum and encoded count at the end of the existing output area. The slot determines the key. A zero marker skips a gap. A one preserves a group with only null sums. Each run contributes at most one Int32 partial per key. With at most eight readers, the intermediate sum and count fit in Int64. The forward expansion loads both fields before overwriting the occupied slot. No new heap buffer or higher admission limit is required.

A first instrumented A C C A sequence at SF 0.5 put dense merge iterations at 74.87, 68.02, 67.05 and 72.15 ms of driver CPU. Those intervals included cursor reads and page emission. C changes just the merge. The second experiment ended the merge timer before page emission and removed the CPU spent inside nested cursor loads. These are separate CLI measurements. The stage times overlap, so avoid adding them.

| SF 0.5 stage | CPU ms | Change by order |
| --- | --- | --- |
| Dense window excluding page reads | 37.20 → 27.62 | −30.2% / −21.3% |
| All cursor loads | 29.74 → 28.72 | −13.4% / +5.7% |
| Output page construction | 19.34 → 19.56 | +4.9% / −2.5% |
| Initial compaction | 73.00 → 72.51 | +4.2% / −5.2% |
| Initial run writes | 51.14 → 50.39 | +5.8% / −7.3% |
| Intermediate consolidation | 92.58 → 80.22 | −16.9% / −10.0% |

At SF 0.25 and 0.5 both builds retained 37 and 115 runs. Bytes written stayed at 9,825,312 and 33,882,032, peak live bytes at 3,687,240 and 8,158,968 and tracked bytes at 5,123,136 and 5,141,536. SF 0.1 stayed spill-free for Q17. Worker CPU also includes decoding, joins, GC and scheduling effects.

At SF 0.25, whole-worker CPU changed −3.7% / −16.7% by order.
At SF 0.5, whole-worker CPU changed +9.7% / −13.7% by order.

## Q21 long sessions

One A profile allocated 6.47 MiB on the driving thread in the scan that returned 379,809 filtered pairs. A [replayed mask](../../src/RePark/Storage/Parquet/ParquetScanReuse.cs) can now gather two Int64 columns using a charged builder and pooled [output allocations](../../src/RePark/Arrow/PooledArrowAllocator.cs). Maximum builder size is 64 KiB, subject to a headroom check. Each column retains its own Arrow owner. Shared slices, null handling and the unfiltered scan keep their existing paths. [The tests](../../tests/RePark.Tests/ParquetFilterReuseTests.cs) cover reuse after long selections, padding, retained slices, nulls, cancellation and low memory.

Each worker ran one first action followed by 60 warm calls on the same data. The table shows average session medians, median absolute deviations and nearest-rank p95, in ms. Fresh and prestarted sessions record process totals. A third prestarted session took extra runtime samples around each action. Its results are separate because sampling affects timing. The repeat omits that third mode. The control column uses the earlier three-mode A/A run.

| Session | Calls | Warm | Change by order | A/A by order | MAD | p95 | Mean CPU |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Fresh | 1–20 | 92.89 → 91.78 | +2.3% / −4.6% | −7.9% / +12.6% | 5.92 → 8.24 | 113.91 → 152.13 | 158.62 → 158.50 |
| Fresh | 21–40 | 108.26 → 114.22 | +6.3% / +4.7% | +2.5% / −10.1% | 8.23 → 7.07 | 128.95 → 142.32 | 183.38 → 189.88 |
| Fresh | 41–60 | 104.61 → 110.68 | +5.6% / +6.0% | +6.4% / −13.8% | 6.80 → 6.05 | 162.24 → 148.67 | 189.38 → 199.00 |
| Fresh | 1–60 | 101.91 → 108.39 | +4.8% / +7.9% | +1.9% / −8.9% | 8.58 → 11.13 | 132.09 → 151.82 | 177.12 → 182.46 |
| Prestarted | 1–20 | 95.21 → 97.87 | +4.6% / +1.1% | +3.9% / +9.5% | 6.21 → 7.14 | 109.72 → 123.30 | 162.38 → 163.62 |
| Prestarted | 21–40 | 107.86 → 109.53 | +2.8% / +0.3% | +0.7% / +4.1% | 4.16 → 6.01 | 130.91 → 153.26 | 186.12 → 189.75 |
| Prestarted | 41–60 | 103.45 → 107.38 | +2.4% / +5.1% | −4.9% / −3.0% | 5.46 → 5.31 | 136.43 → 135.77 | 185.25 → 189.62 |
| Prestarted | 1–60 | 102.40 → 105.87 | +4.9% / +2.0% | −1.1% / +2.2% | 7.36 → 8.63 | 131.15 → 150.50 | 177.92 → 181.00 |
| Sampled | 1–20 | 104.18 → 95.04 | −17.5% / −0.1% | −0.9% / +11.6% | 9.55 → 9.54 | 136.15 → 125.85 | 169.38 → 159.88 |
| Sampled | 21–40 | 107.85 → 114.20 | −2.6% / +14.6% | +6.5% / +4.9% | 5.22 → 7.62 | 135.51 → 139.14 | 189.00 → 195.38 |
| Sampled | 41–60 | 105.15 → 102.59 | +4.2% / −8.8% | +2.6% / −2.0% | 5.22 → 7.26 | 127.84 → 122.62 | 193.75 → 184.25 |
| Sampled | 1–60 | 106.15 → 105.96 | −2.4% / +2.1% | +3.9% / +1.5% | 7.86 → 9.89 | 136.92 → 132.10 | 184.04 → 179.83 |
| Repeat Fresh | 21–40 | 102.71 → 107.14 | +3.9% / +4.7% | +2.5% / −10.1% | 4.87 → 5.42 | 117.36 → 132.49 | 185.12 → 188.12 |
| Repeat Fresh | 1–60 | 101.10 → 102.21 | −0.4% / +2.8% | +1.9% / −8.9% | 6.08 → 7.51 | 115.15 → 120.39 | 173.58 → 174.50 |
| Repeat Prestarted | 21–40 | 102.24 → 103.48 | +1.2% / +1.2% | +0.7% / +4.1% | 4.29 → 5.24 | 113.65 → 120.99 | 180.38 → 177.00 |
| Repeat Prestarted | 1–60 | 97.99 → 100.72 | +2.7% / +2.9% | −1.1% / +2.2% | 7.25 → 7.38 | 114.92 → 122.92 | 169.42 → 172.46 |

| Sampled calls | Allocated MiB | Gen 2 collections | GC pause ms | Compilation ms | Through schema ms | First pull ms |
| --- | --- | --- | --- | --- | --- | --- |
| 1–20 | 16.10 → 10.38 | 2.34 → 2.35 | 5.12 → 4.31 | 23.65 → 21.17 | 4.30 → 3.90 | 107.27 → 98.20 |
| 21–40 | 16.05 → 10.33 | 2.31 → 2.30 | 4.71 → 4.31 | 33.52 → 36.08 | 4.54 → 4.62 | 112.82 → 116.07 |
| 41–60 | 16.04 → 10.31 | 2.34 → 2.30 | 4.63 → 4.13 | 43.21 → 37.76 | 4.56 → 4.54 | 107.46 → 104.05 |
| 1–60 | 16.06 → 10.34 | 2.33 → 2.32 | 4.82 → 4.25 | 33.46 → 31.67 | 4.47 → 4.35 | 109.19 → 106.11 |

| Session | First action ms | Total allocated MiB | Total Gen 2 | Total pause ms | Peak RSS MiB |
| --- | --- | --- | --- | --- | --- |
| fresh | 311.23 → 310.13 | 982.89 → 634.21 | 142.00 → 140.75 | 266.62 → 239.47 | 242.52 → 247.56 |
| prestarted | 228.98 → 264.90 | 982.96 → 634.14 | 141.75 → 141.75 | 262.26 → 234.68 | 254.54 → 243.74 |
| prestarted_runtime | 264.20 → 239.28 | 984.64 → 635.58 | 141.75 → 141.00 | 298.05 → 263.20 | 263.67 → 267.85 |

In the sampled middle window, worker allocation fell 35.6% and mean pause time fell 4.71 → 4.31 ms. The rate of Gen 2 collections barely moved. In prestarted sessions the first action rose 228.98 → 264.90 ms. The middle-window p95 rose 130.91 → 153.26 ms. On repeat, p95 rose 113.65 → 120.99 ms and median time increased by 1.2% in each order. Fresh sessions also showed higher middle-window p95 on repeat.

Keep this as an allocation improvement with an unresolved latency cost. Before changing the memory cap, measure the per-column copy and channel wait alongside compilation on the same calls. The GC improvement alone did not stabilize Q21.


## Full sweep

Each cell sums per-query times in ms or allocation in MiB across the 22 queries. The schema and first-pull timings are cumulative from the start of the cold action. Python conversion is a separate interval. This short sweep on a shared host has no all-query control.

| Mode | Cold | Schema | First pull | Python | Warm | Worker CPU | GC pause | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 4855.87 → 5004.70 | 2521.09 → 2592.54 | 4834.20 → 4981.29 | 6.49 → 6.51 | 1118.22 → 1119.06 | 1067.18 → 1087.18 | 76.39 → 77.46 | 153.69 → 153.67 |
| Parallel | 5324.87 → 5096.28 | 2483.48 → 2438.75 | 5295.76 → 5068.83 | 6.35 → 6.37 | 1029.80 → 1003.25 | 1313.28 → 1346.19 | 61.24 → 63.18 | 142.36 → 142.46 |
| Bounded | 5174.54 → 5142.39 | 2328.03 → 2429.59 | 5145.41 → 5114.03 | 6.40 → 6.26 | 1330.50 → 1284.80 | 1895.96 → 1849.43 | 99.62 → 95.94 | 150.78 → 142.38 |

| Mode | RSS MiB | Tracked MiB | Queue MiB | Written bytes | Peak live bytes | Max child tree MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Serial | 161.90 → 170.38 | 58.46 → 58.46 | 0.00 → 0.00 | 0 → 0 | 0 → 0 | 626 |
| Parallel | 240.47 → 237.04 | 58.46 → 58.46 | 10.03 → 9.41 | 0 → 0 | 0 → 0 | 632 |
| Bounded | 237.77 → 230.77 | 8.45 → 8.45 | 3.25 → 3.25 | 20,470,104 → 20,470,104 | 5,171,232 → 5,171,232 | 634 |

### Regression checks

We repeated queries whose warm times increased in both orders, plus Q16 in serial, Q21 in parallel and Q6, Q16 and Q21 bounded. Each repeat uses eight warm calls, two separate profiles and a matching same-build matrix on the same cores.

| Mode | Query | Sweep ms | Repeat ms | Repeat by order | A/A by order |
| --- | --- | --- | --- | --- | --- |
| Serial | Q4 | 28.83 → 32.11 | 28.73 → 27.53 | −4.9% / −3.3% | −3.6% / +13.4% |
| Serial | Q13 | 63.53 → 66.13 | 51.63 → 54.13 | +1.4% / +8.9% | −4.3% / +3.7% |
| Serial | Q16 | 15.87 → 16.26 | 14.01 → 13.59 | −0.9% / −5.2% | −3.3% / +5.5% |
| Serial | Q21 | 73.94 → 82.39 | 69.30 → 69.20 | +0.1% / −0.4% | −0.4% / +0.6% |
| Parallel | Q13 | 50.71 → 63.74 | 42.49 → 39.71 | −8.1% / −4.6% | −2.1% / +8.9% |
| Parallel | Q15 | 22.61 → 26.97 | 19.57 → 16.28 | −17.5% / −15.9% | −12.0% / −4.5% |
| Parallel | Q16 | 17.08 → 19.20 | 15.58 → 15.42 | −2.1% / −0.0% | −18.2% / −20.4% |
| Parallel | Q21 | 64.14 → 75.80 | 57.18 → 55.88 | −1.3% / −3.3% | +1.9% / +22.2% |
| Parallel | Q22 | 36.84 → 45.95 | 40.75 → 37.43 | −1.7% / −14.4% | +26.8% / −7.5% |
| Bounded | Q3 | 30.46 → 40.83 | 30.33 → 32.48 | +7.6% / +6.5% | −8.5% / −2.1% |
| Bounded | Q6 | 30.09 → 44.30 | 22.33 → 25.82 | +8.9% / +23.0% | +6.1% / −44.0% |
| Bounded | Q13 | 68.89 → 89.37 | 100.35 → 84.70 | −15.9% / −15.3% | −18.5% / −4.2% |
| Bounded | Q14 | 45.10 → 50.41 | 46.73 → 43.90 | +1.7% / −13.0% | −10.7% / −13.7% |
| Bounded | Q16 | 76.20 → 48.30 | 75.59 → 51.44 | −35.7% / −28.8% | +2.4% / +8.6% |
| Bounded | Q17 | 50.48 → 62.02 | 46.45 → 52.29 | +9.9% / +15.5% | −13.0% / −1.8% |
| Bounded | Q21 | 84.34 → 87.63 | 84.06 → 89.39 | +7.9% / +4.8% | −6.8% / −1.1% |
| Bounded | Q22 | 39.11 → 44.07 | 39.27 → 48.68 | +37.0% / +12.2% | −19.9% / −6.8% |

Every parallel slowdown split or reversed on repeat. Serial Q13 slowed again. Bounded Q3, Q6, Q17, Q21 and Q22 lost time in both orders of the first repeat. We ran those five again after the full correctness suites finished with nine warm calls and two profiles on CPUs 20–23, followed by A/A. The host remained shared.

| Bounded | Warm ms | Change by order | A/A by order | Worker CPU ms | Reader wait ms | GC pause ms |
| --- | --- | --- | --- | --- | --- | --- |
| Q3 | 27.51 → 28.07 | +4.6% / −0.3% | −0.7% / −0.9% | 49.71 → 49.22 | 8.65 → 7.73 | 0.82 → 0.27 |
| Q6 | 21.30 → 18.33 | −12.6% / −15.3% | +0.4% / −2.8% | 34.91 → 33.24 | 5.36 → 6.04 | 0.00 → 0.00 |
| Q17 | 49.28 → 44.66 | −15.0% / −3.4% | +2.5% / +8.1% | 90.99 → 107.10 | 8.79 → 9.70 | 4.20 → 4.51 |
| Q21 | 86.93 → 79.09 | −5.0% / −12.9% | −7.2% / +11.2% | 143.50 → 149.25 | 8.76 → 6.76 | 4.59 → 4.76 |
| Q22 | 44.07 → 37.51 | −26.4% / −1.9% | −12.4% / −27.0% | 60.63 → 43.69 | 0.92 → 0.85 | 2.25 → 2.08 |

On this final subset Q3 split by order. Q6, Q17, Q21 and Q22 all reversed their earlier elapsed-time losses. Q17 worker CPU rose with spill disabled, so the dense merge improvement cannot explain that movement. Serial Q13 still needs a separate check. The short Q21 results also leave the higher middle-window p95 unresolved.

## Reproduce

Use the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Set the available-RAM floor to 60 GiB and each free-space floor to 32 GiB. Use [the preceding build procedure and input sizes](decimal-readers-and-first-actions.md#reproduce) on Linux x86-64. This run used a shared Threadripper 3970X, .NET 11.0.100, Python 3.12, PyArrow 26.0.1, Polars 2.2.0 and DuckDB with its matching TPC-H extension at 2.0.0. The offline wrapper isolated all data tests on loopback. Reuse the locked package cache and put build trees, bundle extraction, generated Parquet, temporary catalogs and spill on executable tmpfs.

| Label | Release engine | Installed 0.100.0 wheel SHA-256 |
| --- | --- | --- |
| O | `2f059ff` | `a55fb17a8814aa88d5d364e001b050c61c6fc2e7709848aa6924e47db65e889a` |
| A | `81e3dd1` | `0cc0e7f1e5225ccad6c06e695cff9763e0e05315f3a78cbcc9e0a43edec164a9` |
| B | `1b8047e` | `91c48de74da23a81fe3b7da92c63a9a08db5a0bef71e8209d5d1833d692bd7cf` |
| D | `81e3dd1 + 1d115a2` | `f9311b40e5eec75130157dc9b6b368764735445cf74ced8ce93a6df969976f21` |
| F | `cf3b361` | `40127307e8cdbf8d207ead62b389762bb8e3cdfa1ae8f3f49ee965637f46ae57` |

A/A uses two installs of A. D is A with just the decoder change from `1d115a2`. C is an instrumented CLI build of A with just the merge change from `64f5ec1`. An intermediate combined development build was replaced after checking alignment padding. All combined numbers in this report use F.

From the checkout root, set `A` and `F` to the installed Python paths. Use a unique `tag` per invocation. Each matrix runs X Y Y X. Swap interpreters to run Y X X Y and reverse explicit query lists. Use the default order for the full 22. Match generated input hashes, limits, SQL, schema and row counts across all legs and compare each result to DuckDB. Check that profiles release current memory and spill charges.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$F" --cpus 12 13 14 15 --scale-factor .1 \
  --duckdb-threads 1 --runs 1 --warm-repeats 16 --profile-repeats 4 \
  --schema-timings --output-dir "$scratch/$tag" \
  --mode parallel-spill --spill bounded --queries 16,21
```

Use 8,192-row batches throughout. Bounded runs have four lanes and readers, 64 MiB of state, 32,768 rows and 1 GiB spill. For `--mode parallel` and `--mode serial` omit the spill override. These modes run four and one lanes respectively, with matching reader counts, 256 MiB state, one million rows and spill off.

| Comparisons | Queries | Mode | CPUs | Scale | Warm / profiles |
| --- | --- | --- | --- | --- | --- |
| A/A, O/A, A/B, A/F | 16,21 | Bounded | 12–15 | 0.1 | 16 / 4 |
| A/A, A/D, A/F twice, A/A | 6,4 | Bounded | 8–11 | 0.1 | 32 / 8 |
| A/A, A/F | 6,4 | Bounded | 4–7 | 0.1 | 24 / 5 |
| A/A, A/F | 17 | Bounded | 16–19 | 0.5 | 5 / 3 |
| A/F | 17 | Bounded | 16–19 | 0.25 | 5 / 3 |
| A/F | 16 | Bounded | 16–19 | 0.5 | 4 / 2 |
| A/F | All | Serial, parallel, bounded | 28, 12–15, 20–23 respectively | 0.1 | 3 / 1 |
| A/F, A/A | 4,13,16,21 | Serial | 28 | 0.1 | 8 / 2 |
| A/F, A/A | 13,15,16,21,22 | Parallel | 12–15 | 0.1 | 8 / 2 |
| A/F, A/A | 3,6,13,14,16,17,21,22 | Bounded | 20–23 | 0.1 | 8 / 2 |
| A/F, A/A | 3,6,17,21,22 | Bounded | 20–23 | 0.1 | 9 / 2 |

Each cell averages four session medians per side for warm timings or four first actions for cold timings. MAD is the average within-session median absolute deviation. Compute each order’s percentage from the two sessions per side in that order. Profiles run separately. Pool profile medians, except for maxima of worker RSS, queue, tracked bytes and peak spill. Reader time sums work across threads. Operator self measurements refer to the driving thread. Worker GC, allocation and CPU cover the process. Several checks ran concurrently on distinct CPU sets. Same-build comparisons were separate in time. Treat order effects and controls as indicators of variation.

For Q21 use four A and four F runs in the same two orders with separate output paths. Run the same sequence with A/A. Repeat A/F without `--worker-runtime-deltas`. A worker starts fresh or is started before the first timed call. Each invocation verifies all 61 results per mode and checks scratch cleanup. Worker CPU uses process counters with 10 ms granularity. Average those counters across calls. Compilation can run on other threads and overlap query execution.

```bash
run_checked "$tag" taskset -c 24-27 env DOTNET_PROCESSOR_COUNT=4 "$A" \
  -m tools.benchmarks.tpch_cold_actions --query 21 --scale-factor .1 \
  --runs 1 --warm-repeats 60 --batch-size 8192 --max-memory-bytes 67108864 \
  --max-state-rows 32768 --max-spill-bytes 1073741824 \
  --execution-parallelism 4 --parquet-parallelism 4 --worker-totals \
  --worker-residency --schema-timings --worker-runtime-deltas --output "$scratch/$tag.json"
```

### Isolating CPU

For these separate diagnostics, build Release CLIs from the indicated revisions in scratch and select one with `REPARK_CLI`. Use the A interpreter, `python -m tools.benchmarks.tpch` with the same limits, `--queries`, `--runs 1` and the warm and profile counts below. Use Linux `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` in temporary probes. Sum nanosecond differences by stage per action, including work in each reader thread. Discard the cold action. Compute the median over subsequent warm and profiled calls in each leg and then the average per build. Each output still has to match the reference. Instrumentation and CLI compilation differ from wheel timings.

- For Q6 run A D D A on CPUs 20–23 at SF 0.1 with 32 warm and five profiled calls. Time the borrowed-builder clear loop, the in-place widening block and `Build` separately in [the fixed-width reader](../../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs).
- For Q17 use A C C A on CPUs 20–23 at SF 0.5 with six warm and three profiled calls. Time each iteration from selecting the window length through yielding the resulting page. For the second measurement use A C C A and C A A C on CPUs 8–11 with five warm and three profiled calls. Wrap just `MergeRange` in [the run reducer](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs). Subtract the change in the cumulative CPU timer for `cursor.Load` inside [the run cursor](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs). Also time `Compact`, `WriteRun` and `Consolidate` individually and the page construction block before each yield. Stop collecting at the end of the final merge.

## Verification

The Release suite passed 4,525 .NET tests. All seven [decimal reader tests](../../tests/RePark.Tests/ParquetDecimalReadTests.cs) also passed with AVX2 disabled. The installed wheel passed 2,789 Python tests. Both full suites reported zero skips. New coverage includes [resident and spilled distinct counts](../../tests/RePark.Tests/CountDistinctAggregateTests.cs), cancellation, null arguments, retained outputs, unaligned decimal inputs, unused buffer padding and [dense ranges with gaps and wide totals](../../tests/RePark.Tests/DecimalSpillPageTests.cs).

All 22 queries matched DuckDB in each mode. The installed A and F wheels passed four [cross-build read and write checks](../../scripts/iceberg/qualify_write_replay.py) using `--compare-hosts`, four [reservation cases](../../scripts/iceberg/qualify_merge_reservation.py) with `--writer-python` pointing to A and three [interrupted merge cases](../../scripts/iceberg/qualify_merge_recovery.py) with `--phase all`. These local tests used disposable catalogs. No production table or remote service was involved.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms. Available RAM stayed above 95 GiB. Free space stayed above 58 GiB on tmpfs and 640 GiB on the checkout volume. The largest sampled child tree used about 3,357 MiB. The host reported some swap writes, which the system-wide counters cannot attribute to individual processes. The measurements do not establish zero physical writes or durable-storage performance.
