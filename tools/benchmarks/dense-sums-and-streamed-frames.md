# Dense decimal groups and streamed Arrow frames

This study follows the [Q17 regression and Q9 replay measurements](arrow-partitions-and-worker-cpu.md). It uses generated TPC-H data and installed Linux Release wheels. These are local comparisons on a shared machine.

- **Keep the Q17 grouping change.** In the SF 0.1 bounded comparison, warm Q17 fell 23.8%, from 93.51 to 71.29 ms. Calls 11–32 fell 43.5%. Worker allocation fell from 9.07 to 2.38 MiB per profile. Calls 49–72 were 8.1% slower. The larger spilling cases did not establish a speedup.
- **Keep the existing Q9 reader.** Pooling reduced CPU inside successful reads but slowed full warm queries by 9.4% at 24 partitions and 9.6% at 32 in the isolated comparison. We reverted the allocator.
- **Keep investigating Q21.** Neither compilation experiment reliably improved Q21. With only the Q17 change, Q21 was 3.4% faster across the 72-call sessions and used 1.3% more CPU across 96 separate profiles.
- **The 22-query warm sum fell 3.0% bounded and 0.4% serial.** Serial timing changed direction with order. The [longer checks](#rechecks) show where individual queries slowed.

## How to read the results

A is `500c4f8`. C extends admission for dense decimal groups. E (`6071687`) adds typed output to C. Z (`95f5271`, reverted at `b0891b6`) adds a bounded frame allocator to E. B, D and F are independent experiments against A. AA is a separate installation of the exact A wheel. Labels describe the actual wheel in each position, including when the runner swapped their roles.

For each comparison the runner used left, right, right, left and then right, left, left, right. Fwd and Rev show the change in each group of four, always relative to the same left wheel. Negative means lower. Warm is the mean of the four within-session medians per wheel. MAD averages the within-session median absolute deviations. Cold is the mean first action per new query session, excluding setup. CPU and managed allocation are means from separate worker profiles after the timed calls. Times are in ms. Allocation is in MiB per action. All reported changes use unrounded samples.

## Q17 grouping and output

The first 4,096 sampled rows with an integer grouping key can justify a direct table for a sum and count over the same decimal column. For spans at or above the old half-budget cutoff, require at least 128 nonadjacent repeats and distinct keys covering at least one eighth of the span. Stay strictly below both 65,536 and three quarters of the state row limit in that extension. Reserve the padded range including a null slot before use. Route later misses to ordered reduction. See [aggregation rules](../../docs/adaptive-aggregation.md#dense-decimal-sums-and-counts).

At scale factor (SF) 0.1, C reduced peak tracked state from 6.75 to 0.88 MiB. The direct path also removed about half of managed allocation. E writes key, Decimal128 sum and Int64 count buffers directly from the exact totals. It keeps separate validity masks for keys and sums, including a null key with a valid sum and a non-null key with only null amounts. Both steps improved warm Q17 in both orders. Compare within rows because sampling windows and host load differ.

| Pair and SF | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → AA 0.1 | Q17 | -3.9% | +22.0% | 106.61 → 115.39 | +8.2% | 28.89 → 22.60 | 271.2 → 248.8 | 117.2 → 118.7 | 9.08 → 9.08 |
| A → AA 0.1 | Q21 | -4.2% | -3.7% | 146.96 → 141.08 | -4.0% | 15.55 → 16.88 | 349.6 → 407.7 | 176.8 → 171.0 | 20.64 → 20.63 |
| A → C 0.1 | Q17 | -20.7% | -10.5% | 108.93 → 91.80 | -15.7% | 18.11 → 16.55 | 263.4 → 230.3 | 139.3 → 125.6 | 9.08 → 4.57 |
| C → E 0.1 | Q17 | -24.7% | -17.6% | 76.49 → 60.33 | -21.1% | 16.19 → 12.78 | 209.6 → 199.0 | 170.2 → 146.2 | 4.57 → 2.38 |
| A → C 0.25 | Q17 | -9.9% | +21.6% | 512.65 → 542.28 | +5.8% | 78.58 → 66.21 | 535.1 → 517.9 | 1284.5 → 1319.5 | 40.76 → 40.76 |
| A → E 0.1 | Q17 | -22.3% | -25.3% | 93.51 → 71.29 | -23.8% | 22.43 → 12.49 | 238.4 → 200.6 | 105.9 → 133.0 | 9.07 → 2.38 |
| A → E 0.1 | Q21 | -3.4% | -3.4% | 129.40 → 125.01 | -3.4% | 13.01 → 12.65 | 301.0 → 303.7 | 173.9 → 177.9 | 20.67 → 20.65 |
| A → E 0.1 | Q9 | +5.1% | +2.9% | 128.56 → 133.70 | +4.0% | 24.34 → 26.18 | 280.1 → 270.0 | 156.1 → 145.0 | 26.65 → 26.65 |
| A → E 0.25 | Q17 | +15.7% | -17.0% | 458.63 → 446.22 | -2.7% | 46.03 → 87.83 | 465.5 → 480.4 | 1048.2 → 1135.0 | 40.65 → 40.67 |
| A → E 0.50 | Q17 | +0.1% | +7.0% | 860.09 → 889.63 | +3.4% | 272.17 → 283.91 | 990.5 → 1028.4 | 988.8 → 997.4 | 86.29 → 86.23 |
| A → E 0.50 repeat | Q17 | -0.9% | -16.7% | 1121.89 → 1016.50 | -9.4% | 185.65 → 132.74 | 1053.4 → 1039.0 | 1179.6 → 1284.3 | 86.20 → 86.36 |
| A → Z 0.1 | Q17 | -22.8% | -32.0% | 100.07 → 72.39 | -27.7% | 22.04 → 14.89 | 243.5 → 223.3 | 110.6 → 150.4 | 9.08 → 2.38 |
| A → Z 0.1 | Q21 | -0.6% | -4.3% | 131.57 → 128.35 | -2.4% | 15.58 → 9.32 | 316.9 → 312.0 | 172.0 → 169.9 | 20.64 → 20.63 |
| A → Z 0.1 | Q9 | -8.7% | +3.6% | 134.65 → 131.14 | -2.6% | 28.72 → 26.11 | 275.2 → 287.1 | 151.5 → 149.3 | 26.64 → 26.65 |
| A → Z 0.25 | Q17 | +15.4% | +7.7% | 360.73 → 402.35 | +11.5% | 35.23 → 20.70 | 458.1 → 473.7 | 760.1 → 913.8 | 40.57 → 40.78 |
| A → Z 0.25 repeat | Q17 | +3.2% | -0.5% | 468.45 → 474.51 | +1.3% | 86.54 → 88.15 | 470.6 → 461.1 | 646.2 → 621.8 | 40.63 → 40.65 |
| A → Z 0.50 | Q17 | +2.0% | -5.4% | 1271.65 → 1253.05 | -1.5% | 48.80 → 97.81 | 966.1 → 1044.9 | 1864.3 → 1716.6 | 86.73 → 86.50 |

At SF 0.25 and 0.50, the sample exceeded the direct table limit. Q17 retained 37 and 115 runs respectively. The first A to Z comparison at SF 0.25 slowed in both orders. A 12-call repeat moved +3.2% and −0.5%. On E the same scale moved +15.7% and −17.0%. At SF 0.50 E was 3.4% slower overall with large within-leg variation. A repeat on cores 16–19 with five warm calls per leg was 9.4% faster and used more CPU. The larger-scale latency result remains unresolved.

### Warm calls by position

Each cell averages session medians over that range of unprofiled calls. The same-wheel Q17 control varied from −3.9% to +22.0% across orders. Avoid treating small changes as reliable gains.

| A → E | 1–10 | 11–32 | 33–48 | 49–72 |
|---|---:|---:|---:|---:|
| Q17 | 83.98 → 55.13 (-34.3%) | 109.55 → 61.90 (-43.5%) | 122.61 → 80.23 (-34.6%) | 76.94 → 83.14 (+8.1%) |
| Q21 | 118.08 → 126.23 (+6.9%) | 137.47 → 139.40 (+1.4%) | 140.37 → 131.35 (-6.4%) | 110.18 → 111.55 (+1.2%) |
| Q9 | 161.04 → 145.33 (-9.8%) | 167.86 → 164.86 (-1.8%) | 121.64 → 141.15 (+16.0%) | 101.12 → 107.48 (+6.3%) |

| A → Z | 1–10 | 11–32 | 33–48 | 49–72 |
|---|---:|---:|---:|---:|
| Q17 | 93.95 → 52.28 (-44.4%) | 119.71 → 54.20 (-54.7%) | 108.81 → 83.08 (-23.6%) | 80.74 → 82.76 (+2.5%) |
| Q21 | 122.07 → 126.15 (+3.3%) | 140.62 → 134.40 (-4.4%) | 146.27 → 133.69 (-8.6%) | 109.71 → 118.61 (+8.1%) |
| Q9 | 140.52 → 154.89 (+10.2%) | 182.92 → 167.85 (-8.2%) | 143.26 → 127.08 (-11.3%) | 104.45 → 100.18 (-4.1%) |

## Q21 compilation and worker lifetime

D separated scalar function dispatch and skipped nested selection planning for flat scans. F split worker request dispatch, plan execution and profile writing. Neither gave a repeatable Q21 benefit. F also slowed Q17 in both orders. Both were dropped. In separate Q21 traces the initial native code for `RequestDispatch.Dispatch.MoveNext` was 43,727 bytes on A. F emitted 16,900 bytes for `DispatchPlan.MoveNext` and 8,402 for `WriteProfile.MoveNext`. These counts cover selected methods only. The runtime tiering policy stayed unchanged.

| Pair | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → D | Q21 | +3.5% | -0.2% | 134.90 → 136.98 | +1.5% | 9.78 → 8.91 | 302.8 → 297.7 | 217.3 → 217.4 | 20.63 → 20.63 |
| A → D | Q17 | -9.6% | -5.4% | 117.97 → 109.20 | -7.4% | 19.50 → 19.24 | 243.3 → 237.9 | 190.3 → 176.1 | 9.08 → 9.07 |
| A → F | Q21 | +1.1% | -1.7% | 136.34 → 135.84 | -0.4% | 11.79 → 10.62 | 284.0 → 298.4 | 221.3 → 217.8 | 20.64 → 20.69 |
| A → F | Q17 | +19.1% | +15.3% | 101.58 → 119.00 | +17.1% | 16.77 → 19.17 | 237.1 → 223.8 | 200.9 → 203.7 | 9.08 → 9.08 |

For each query below, two workers per wheel ran one cold and one warm action followed by 96 consecutive profiles. The ranges count profiles from one. The table averages within each range. Worker CPU, JIT compilation and GC pause counters have different scopes. Join and scan are operator self times. Reader wait and decoder measurements can overlap with operator time. Do not add the columns or treat these profiles as latency measurements.

| A → E | Profiles | CPU | JIT | GC pause | Join chain | Scan pipeline | Reader wait | Decoder | Alloc MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q17 | 1–10 | 129.8 → 102.3 | 6.8 → 3.4 | 11.8 → 10.6 | 15.6 → 16.5 | 51.8 → 22.6 | 12.2 → 15.1 | 50.0 → 53.9 | 9.10 → 2.39 |
| Q17 | 11–32 | 182.5 → 135.2 | 28.3 → 18.0 | 15.0 → 12.1 | 23.6 → 23.9 | 68.1 → 30.4 | 13.2 → 12.7 | 60.6 → 59.1 | 9.08 → 2.39 |
| Q17 | 33–48 | 231.9 → 182.6 | 43.4 → 31.9 | 16.5 → 14.3 | 37.6 → 41.8 | 86.1 → 40.7 | 9.5 → 10.7 | 61.1 → 61.1 | 9.08 → 2.39 |
| Q17 | 49–72 | 230.6 → 175.6 | 57.0 → 31.4 | 15.9 → 14.5 | 35.3 → 42.6 | 82.0 → 35.9 | 18.1 → 10.5 | 63.1 → 61.6 | 9.08 → 2.39 |
| Q17 | 73–96 | 165.2 → 150.3 | 45.4 → 28.6 | 12.1 → 12.9 | 13.4 → 35.3 | 53.7 → 28.0 | 17.0 → 12.4 | 53.6 → 56.8 | 9.08 → 2.39 |
| Q17 | 1–96 | 192.9 → 153.6 | 40.0 → 24.8 | 14.4 → 13.1 | 25.5 → 33.6 | 69.3 → 32.1 | 14.7 → 12.0 | 58.5 → 58.9 | 9.08 → 2.39 |
| Q21 | 1–10 | 219.5 → 191.7 | 23.7 → 12.2 | 18.6 → 17.9 | 54.4 → 41.1 | 35.9 → 35.2 | 17.1 → 18.2 | 58.8 → 62.1 | 20.69 → 20.66 |
| Q21 | 11–32 | 248.2 → 237.8 | 42.2 → 40.5 | 16.4 → 17.8 | 65.5 → 58.3 | 33.5 → 35.1 | 13.5 → 15.6 | 55.5 → 57.7 | 20.67 → 20.63 |
| Q21 | 33–48 | 254.7 → 259.7 | 47.9 → 44.8 | 10.6 → 14.2 | 57.6 → 68.2 | 37.7 → 35.6 | 13.8 → 12.4 | 47.9 → 51.2 | 20.64 → 20.64 |
| Q21 | 49–72 | 211.0 → 238.4 | 38.7 → 42.5 | 7.5 → 8.9 | 38.5 → 55.2 | 37.2 → 33.4 | 15.9 → 11.8 | 38.1 → 42.2 | 20.68 → 20.66 |
| Q21 | 73–96 | 202.6 → 205.0 | 52.2 → 40.7 | 6.8 → 7.2 | 30.6 → 36.0 | 38.1 → 28.8 | 20.6 → 12.3 | 35.1 → 38.6 | 20.65 → 20.65 |
| Q21 | 1–96 | 225.6 → 228.6 | 42.9 → 38.8 | 11.0 → 12.4 | 47.6 → 51.8 | 36.5 → 33.2 | 16.3 → 13.6 | 45.1 → 48.4 | 20.67 → 20.65 |

| A → Z | Profiles | CPU | JIT | GC pause | Join chain | Scan pipeline | Reader wait | Decoder | Alloc MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q17 | 1–10 | 132.1 → 93.4 | 2.6 → 0.3 | 13.3 → 9.0 | 15.4 → 16.1 | 55.4 → 18.7 | 15.4 → 11.7 | 56.5 → 51.2 | 9.09 → 2.40 |
| Q17 | 11–32 | 199.9 → 131.3 | 33.9 → 15.9 | 15.3 → 11.7 | 27.2 → 27.9 | 73.4 → 27.3 | 13.5 → 12.4 | 61.9 → 55.8 | 9.09 → 2.39 |
| Q17 | 33–48 | 233.8 → 151.8 | 40.9 → 21.8 | 17.6 → 12.7 | 40.1 → 37.7 | 80.0 → 27.7 | 9.3 → 11.3 | 68.2 → 57.6 | 9.08 → 2.38 |
| Q17 | 49–72 | 196.2 → 165.3 | 40.3 → 27.6 | 15.9 → 13.7 | 28.0 → 38.0 | 66.1 → 33.7 | 14.3 → 13.1 | 61.6 → 61.0 | 9.08 → 2.39 |
| Q17 | 73–96 | 126.8 → 143.2 | 30.6 → 28.4 | 10.8 → 11.7 | 9.4 → 27.8 | 43.0 → 28.5 | 18.4 → 14.0 | 46.8 → 55.4 | 9.08 → 2.38 |
| Q17 | 1–96 | 179.3 → 142.3 | 32.6 → 21.3 | 14.5 → 12.1 | 23.9 → 30.8 | 63.2 → 28.4 | 14.4 → 12.7 | 58.6 → 56.8 | 9.08 → 2.39 |
| Q21 | 1–10 | 202.7 → 184.7 | 17.8 → 13.5 | 17.3 → 16.4 | 45.6 → 39.7 | 31.9 → 30.3 | 15.1 → 14.2 | 62.9 → 57.1 | 20.63 → 20.75 |
| Q21 | 11–32 | 237.6 → 240.8 | 38.7 → 38.0 | 18.0 → 16.1 | 59.8 → 62.2 | 35.0 → 32.3 | 15.3 → 13.6 | 58.7 → 58.7 | 20.64 → 20.62 |
| Q21 | 33–48 | 263.7 → 262.4 | 48.5 → 41.9 | 15.3 → 9.8 | 64.6 → 65.9 | 37.3 → 33.6 | 12.3 → 10.4 | 56.5 → 48.2 | 20.60 → 20.70 |
| Q21 | 49–72 | 230.9 → 231.6 | 40.6 → 41.9 | 12.3 → 8.0 | 47.5 → 45.6 | 32.5 → 32.2 | 12.9 → 10.9 | 51.9 → 43.1 | 20.64 → 20.66 |
| Q21 | 73–96 | 197.9 → 194.6 | 39.0 → 31.2 | 6.8 → 7.0 | 31.5 → 31.7 | 27.8 → 28.2 | 12.6 → 11.0 | 40.9 → 42.1 | 20.67 → 20.66 |
| Q21 | 1–96 | 226.7 → 224.7 | 38.7 → 35.4 | 13.2 → 10.8 | 49.0 → 48.7 | 32.6 → 31.3 | 13.5 → 11.8 | 52.6 → 48.7 | 20.64 → 20.67 |

After the 72 timed calls, Q17 on E used 133.0 ms of CPU per profile, up from 105.9 ms. Across 96 continuously profiled calls in separate workers it used 20.4% less CPU. The two windows sample different stages of the worker lifetime. The largest change was in the scan pipeline. Check the later join cost separately. At 73–96 join self time rose from 13.4 to 35.3 ms. On Q21, E used 4.2% less CPU over profiles 11–32 and 13.0% more over 49–72. Across all 96 Q21 profiles, CPU rose 1.3% despite shorter compilation. This leaves the mid-session join and decoder work open. These counters cannot establish runnable delay.

## Q9 streamed frames

B tried a pool for copied consumers on the incremental Arrow path with frame reservations above 64 KiB. Z restricted that experiment to runs over 512 KiB and one active lease. It reserved space for the 32 KiB stream, capped requests at the smaller of 256 KiB and half the remaining reservation, checked the rounded rental and cleared it on return. Other requests used Arrow's allocator. Readers that let data escape retained their original ownership.

| Pair and SF | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → B 0.50 | Q9 | -2.6% | -3.4% | 888.11 → 861.63 | -3.0% | 31.80 → 63.68 | 824.8 → 992.5 | 1334.6 → 1303.2 | 111.89 → 112.03 |
| A → B 0.55 | Q9 | -8.2% | -7.9% | 1007.48 → 926.37 | -8.1% | 88.90 → 68.64 | 1024.8 → 978.4 | 1235.3 → 1254.2 | 127.06 → 127.11 |
| A → Z 0.50 | Q9 | +4.9% | +4.8% | 764.85 → 802.18 | +4.9% | 48.35 → 70.86 | 839.4 → 907.6 | 1029.2 → 1109.1 | 111.97 → 111.96 |
| A → Z 0.55 | Q9 | +2.1% | +10.9% | 862.02 → 917.88 | +6.5% | 79.77 → 87.96 | 942.2 → 924.4 | 1133.9 → 1068.3 | 127.07 → 127.13 |
| E → Z 0.50 | Q9 | +5.5% | +13.3% | 744.03 → 814.05 | +9.4% | 59.32 → 97.06 | 844.1 → 847.1 | 1044.2 → 1057.0 | 111.85 → 111.70 |
| E → Z 0.55 | Q9 | +10.8% | +8.5% | 837.73 → 918.39 | +9.6% | 115.02 → 86.06 | 953.7 → 881.4 | 1088.5 → 1148.6 | 127.13 → 127.22 |

B improved warm Q9 in both orders at both scales, with a higher peak RSS and a slower first action at SF 0.50. Z slowed warm Q9 in both orders against both baselines. Against E at SF 0.55 the first action improved from 953.7 to 881.4 ms, but worker CPU increased from 1,088.5 to 1,148.6 ms. Measuring only the successful reads would have missed that cost.

### Successful frame reads

A temporary Linux build T ran the same Q9 query with the allocator off, on, on, off. Each worker ran one cold action and one warm action before four profiles. The figures average eight profiled actions per side. Around each successful `ReadNextRecordBatch` on eligible files, the reader recorded `CLOCK_THREAD_CPUTIME_ID` and `GC.GetAllocatedBytesForCurrentThread()`. The times include stream reads and Arrow decoding. They exclude opening the stream, the final EOF check, consuming the batch and returning its buffer. The instrumentation cannot separate kernel I/O from decoding or measure blocked time.

| SF | Files | File bytes | Frames | Read CPU off → on | Change | Alloc MiB | Cumulative rented MiB | Largest rental bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0.50 | 24 | 17110080 | 984 | 27.91 → 19.63 | -29.7% | 2.576 → 2.578 | 25.188 | 32768 |
| 0.55 | 32 | 18955896 | 1440 | 36.44 → 26.39 | -27.6% | 3.659 → 3.656 | 22.539 | 32768 |

All measured rentals were returned with zero fallbacks. Cumulative rented bytes count reuse. They do not measure live memory. The 8–10 ms CPU saving covers only the successful read calls.

In a second temporary C# check, 32 new cursors read the same 793,088-byte file. It held 56 uncompressed Int32 batches of 3,500 consecutive values each. The frame reservation was 1 MiB. Each pass checked the sum of the last value in every batch and zero outstanding state. The first of ten off/on/on/off rounds was discarded. Each row averages 18 passes. First reads include opening. Total CPU also includes cursor bookkeeping and teardown.

| Pool | Frames | File bytes | Total CPU | First reads | Later reads | Dispose | Thread alloc MiB | Wall |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| False | 1792 | 793088 | 16.8 | 1.01 | 11.98 | 1.6 | 1.918 | 18.92 |
| True | 1792 | 793088 | 15.94 | 1.6 | 9.91 | 1.67 | 1.906 | 16.23 |

## First pull and resource checks

Schema and first pull are cumulative from the start of the first SQL action. Python is the warm conversion phase. Join includes join and join-chain self time. GC is pause time. RSS is the maximum worker high-water mark in the profiles, in MiB. Pairs report means unless marked as peaks.

| Pair and SF | Query | Cold first pull | Cold schema | Warm Python | Join | Scan pipeline | GC | JIT | Peak RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → E 0.1 | Q17 | 236.9 → 199.4 | 111.9 → 111.3 | 0.06 → 0.06 | 9.4 → 31.7 | 39.5 → 34.2 | 9.8 → 12.0 | 0.0 → 2.9 | 270.0 → 265.3 |
| A → E 0.1 | Q21 | 300.0 → 302.8 | 79.0 → 78.7 | 0.09 → 0.09 | 31.1 → 31.6 | 28.1 → 26.8 | 8.3 → 7.7 | 9.3 → 7.7 | 251.0 → 244.6 |
| A → E 0.1 | Q9 | 278.9 → 268.7 | 93.8 → 92.2 | 0.51 → 0.49 | 52.5 → 50.9 | 23.0 → 19.1 | 13.3 → 12.2 | 10.7 → 3.4 | 329.3 → 328.2 |
| A → Z 0.1 | Q17 | 242.2 → 222.2 | 115.3 → 119.9 | 0.06 → 0.06 | 8.5 → 35.1 | 43.3 → 38.3 | 10.8 → 12.7 | 1.3 → 9.9 | 262.7 → 259.8 |
| A → Z 0.1 | Q21 | 316.1 → 311.2 | 82.0 → 86.3 | 0.09 → 0.10 | 31.2 → 30.0 | 27.9 → 28.3 | 8.4 → 9.2 | 9.3 → 6.4 | 249.8 → 282.1 |
| A → Z 0.1 | Q9 | 274.1 → 285.9 | 95.2 → 92.6 | 0.50 → 0.47 | 51.0 → 52.8 | 21.2 → 21.5 | 12.2 → 12.7 | 6.2 → 3.1 | 344.0 → 328.4 |
| A → E 0.25 | Q17 | 464.6 → 479.3 | 110.2 → 112.6 | 0.06 → 0.06 | 59.3 → 67.6 | 472.3 → 511.5 | 19.5 → 19.9 | 219.0 → 249.4 | 282.6 → 289.8 |
| A → E 0.50 | Q17 | 989.3 → 1027.3 | 110.1 → 110.3 | 0.06 → 0.06 | 40.5 → 39.5 | 426.5 → 435.7 | 25.2 → 26.6 | 154.5 → 165.6 | 278.4 → 287.3 |
| A → B 0.50 | Q9 | 823.5 → 991.5 | 100.6 → 103.4 | 0.37 → 0.45 | 521.2 → 498.5 | 149.7 → 105.5 | 108.9 → 96.0 | 338.4 → 265.9 | 311.6 → 336.2 |
| A → B 0.55 | Q9 | 1023.6 → 977.3 | 101.6 → 100.0 | 0.43 → 0.44 | 476.2 → 479.0 | 116.4 → 102.8 | 96.5 → 96.8 | 235.3 → 264.3 | 344.6 → 351.2 |
| A → Z 0.50 | Q9 | 838.2 → 906.4 | 96.3 → 100.9 | 0.45 → 0.48 | 411.0 → 409.8 | 73.3 → 86.9 | 83.2 → 76.3 | 128.5 → 185.7 | 336.2 → 343.4 |
| A → Z 0.55 | Q9 | 941.0 → 923.5 | 98.3 → 94.9 | 0.45 → 0.43 | 434.8 → 404.2 | 97.8 → 108.9 | 79.3 → 75.4 | 198.9 → 180.6 | 365.0 → 345.3 |
| E → Z 0.50 | Q9 | 842.8 → 845.0 | 98.2 → 102.8 | 0.43 → 0.46 | 397.2 → 414.2 | 93.6 → 82.4 | 89.2 → 87.1 | 174.9 → 209.0 | 340.4 → 346.3 |
| E → Z 0.55 | Q9 | 952.7 → 880.3 | 101.4 → 94.8 | 0.40 → 0.43 | 410.4 → 425.0 | 111.0 → 110.8 | 88.6 → 78.3 | 223.3 → 239.3 | 377.6 → 368.7 |

The next table shows maxima. Tracked state excludes worker runtime, retained pools and the returned result. Spill bytes count logical files on tmpfs.

| Pair and SF | Query | State MiB | Runs | Peak spill bytes | Bytes written | Aggregate overflow rows |
|---|---|---:|---:|---:|---:|---:|
| A → E 0.1 | Q17 | 6.75 → 0.88 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| A → E 0.1 | Q21 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 | 0 → 0 |
| A → E 0.1 | Q9 | 3.58 → 3.58 | 16 → 16 | 5172368 → 5172368 | 5172368 → 5172368 | 0 → 0 |
| A → Z 0.1 | Q17 | 6.75 → 0.88 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| A → Z 0.1 | Q21 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 | 0 → 0 |
| A → Z 0.1 | Q9 | 3.58 → 3.58 | 16 → 16 | 5172368 → 5172368 | 5172368 → 5172368 | 0 → 0 |
| A → E 0.25 | Q17 | 4.87 → 4.87 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 | 1373564 → 1373564 |
| A → E 0.50 | Q17 | 4.89 → 4.89 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 | 2873285 → 2873285 |
| A → Z 0.25 | Q17 | 4.87 → 4.87 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 | 1373564 → 1373564 |
| A → Z 0.50 | Q17 | 4.89 → 4.89 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 | 2873285 → 2873285 |
| E → Z 0.50 | Q9 | 6.99 → 6.99 | 48 → 48 | 26175976 → 26175976 | 26175976 → 26175976 | 0 → 0 |
| E → Z 0.55 | Q9 | 7.52 → 7.52 | 64 → 64 | 28931224 → 28931224 | 28931224 → 28931224 | 0 → 0 |

## All 22 queries

Sums of per-query measurements at SF 0.1, with two timed warm calls and one profile per leg. Totals are sensitive to worker age and shared CPU load. Each comparison used fresh sessions, including a fresh baseline.

| Pair and mode | Quantity | Left → right | Change | Fwd | Rev |
|---|---|---:|---:|---:|---:|
| A → E bounded | warm | 1330.47 → 1290.81 | -3.0% | -4.4% | -1.6% |
| A → E bounded | cold | 4943.87 → 4896.02 | -1.0% | +0.8% | -2.6% |
| A → E bounded | cpu | 1898.66 → 1878.89 | -1.0% | -4.0% | +1.9% |
| A → E bounded | alloc | 181.85 → 175.68 | -3.4% | -3.2% | -3.5% |
| A → E serial | warm | 1036.82 → 1032.47 | -0.4% | +0.7% | -1.6% |
| A → E serial | cold | 4684.62 → 4637.46 | -1.0% | -0.3% | -1.7% |
| A → E serial | cpu | 1041.08 → 1038.47 | -0.3% | +1.2% | -1.6% |
| A → E serial | alloc | 188.98 → 188.94 | -0.0% | +0.0% | -0.1% |
| A → Z bounded | warm | 1361.91 → 1280.08 | -6.0% | -6.4% | -5.6% |
| A → Z bounded | cold | 4910.43 → 4865.29 | -0.9% | -3.4% | +1.6% |
| A → Z bounded | cpu | 1948.42 → 1840.54 | -5.5% | -5.0% | -6.1% |
| A → Z bounded | alloc | 182.18 → 175.18 | -3.8% | -3.7% | -3.9% |
| A → Z serial | warm | 1047.65 → 1046.56 | -0.1% | +1.8% | -2.0% |
| A → Z serial | cold | 4722.10 → 4731.66 | +0.2% | +2.6% | -2.1% |
| A → Z serial | cpu | 1044.46 → 1046.33 | +0.2% | +0.4% | +0.0% |
| A → Z serial | alloc | 189.00 → 188.95 | -0.0% | +0.0% | -0.1% |

### A to E warm times

| Query | Bounded | Change | Fwd | Rev | Serial | Change | Fwd | Rev |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 | 51.00 → 46.36 | -9.1% | -22.2% | +7.0% | 68.71 → 66.33 | -3.5% | -2.7% | -4.2% |
| Q2 | 62.00 → 59.28 | -4.4% | -6.6% | -2.0% | 21.15 → 20.02 | -5.4% | -3.8% | -6.8% |
| Q3 | 45.37 → 47.14 | +3.9% | -3.0% | +11.1% | 41.46 → 42.69 | +3.0% | +3.5% | +2.4% |
| Q4 | 26.04 → 27.89 | +7.1% | +1.0% | +12.4% | 29.04 → 27.23 | -6.2% | -5.8% | -6.6% |
| Q5 | 51.74 → 49.97 | -3.4% | -1.5% | -5.3% | 42.39 → 40.10 | -5.4% | -7.8% | -3.0% |
| Q6 | 39.06 → 31.29 | -19.9% | -22.4% | -17.6% | 31.13 → 28.22 | -9.3% | -10.6% | -8.0% |
| Q7 | 58.01 → 57.19 | -1.4% | +0.6% | -3.4% | 49.55 → 48.72 | -1.7% | -4.5% | +1.4% |
| Q8 | 46.04 → 46.21 | +0.4% | +6.2% | -5.0% | 59.44 → 60.32 | +1.5% | +6.3% | -3.2% |
| Q9 | 126.66 → 114.64 | -9.5% | -3.9% | -14.6% | 75.40 → 76.89 | +2.0% | +4.1% | -0.1% |
| Q10 | 89.58 → 80.66 | -10.0% | +1.7% | -19.8% | 67.91 → 69.35 | +2.1% | +8.8% | -4.1% |
| Q11 | 37.64 → 45.65 | +21.3% | +5.9% | +35.7% | 27.63 → 29.79 | +7.8% | +4.1% | +11.7% |
| Q12 | 37.34 → 47.90 | +28.3% | +15.2% | +41.4% | 47.13 → 48.23 | +2.4% | +2.6% | +2.1% |
| Q13 | 81.00 → 75.71 | -6.5% | +1.5% | -13.8% | 53.95 → 54.61 | +1.2% | +2.7% | -0.2% |
| Q14 | 47.32 → 52.01 | +9.9% | +14.6% | +6.0% | 39.04 → 39.49 | +1.2% | +4.9% | -2.5% |
| Q15 | 23.29 → 24.95 | +7.2% | +15.5% | -0.7% | 30.03 → 30.13 | +0.3% | +18.4% | -14.4% |
| Q16 | 52.39 → 58.89 | +12.4% | +18.1% | +7.1% | 15.93 → 15.74 | -1.2% | +7.9% | -9.0% |
| Q17 | 86.50 → 59.57 | -31.1% | -27.7% | -34.0% | 59.58 → 63.09 | +5.9% | +1.7% | +10.1% |
| Q18 | 103.90 → 102.08 | -1.7% | -15.8% | +14.3% | 48.75 → 51.30 | +5.2% | -1.4% | +11.9% |
| Q19 | 52.83 → 53.57 | +1.4% | -1.6% | +4.5% | 70.39 → 69.31 | -1.5% | +0.4% | -3.4% |
| Q20 | 59.35 → 53.80 | -9.4% | -23.1% | +7.5% | 49.31 → 46.76 | -5.2% | -5.3% | -5.0% |
| Q21 | 111.87 → 118.61 | +6.0% | +1.6% | +10.5% | 73.22 → 69.54 | -5.0% | -2.7% | -7.2% |
| Q22 | 41.54 → 37.44 | -9.9% | -12.6% | -7.2% | 35.69 → 34.59 | -3.1% | -2.5% | -3.7% |

### A to Z warm times

| Query | Bounded | Change | Fwd | Rev | Serial | Change | Fwd | Rev |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 | 47.59 → 42.60 | -10.5% | -14.3% | -6.2% | 69.17 → 68.51 | -0.9% | +1.5% | -3.3% |
| Q2 | 70.53 → 61.11 | -13.4% | -13.5% | -13.2% | 20.25 → 20.99 | +3.7% | +4.1% | +3.2% |
| Q3 | 51.60 → 47.99 | -7.0% | -16.9% | +3.4% | 42.56 → 43.73 | +2.8% | +9.2% | -3.3% |
| Q4 | 28.05 → 25.97 | -7.4% | -11.6% | -2.8% | 28.29 → 27.46 | -2.9% | +1.2% | -7.0% |
| Q5 | 45.73 → 48.23 | +5.5% | +11.6% | +0.1% | 40.27 → 40.92 | +1.6% | +5.1% | -1.8% |
| Q6 | 33.43 → 32.80 | -1.9% | +7.9% | -12.2% | 29.94 → 31.14 | +4.0% | +2.7% | +5.2% |
| Q7 | 62.47 → 59.81 | -4.3% | -6.2% | -2.0% | 49.94 → 49.50 | -0.9% | +2.2% | -3.9% |
| Q8 | 46.59 → 48.04 | +3.1% | +7.1% | -0.5% | 60.48 → 60.19 | -0.5% | +0.8% | -1.7% |
| Q9 | 127.62 → 120.80 | -5.3% | -5.8% | -4.9% | 77.83 → 76.07 | -2.3% | +1.1% | -5.4% |
| Q10 | 89.55 → 80.23 | -10.4% | -7.5% | -12.9% | 68.78 → 69.83 | +1.5% | +5.7% | -2.4% |
| Q11 | 41.66 → 38.79 | -6.9% | -7.2% | -6.6% | 28.25 → 28.94 | +2.5% | +7.1% | -2.0% |
| Q12 | 41.03 → 40.20 | -2.0% | -12.1% | +10.1% | 48.53 → 48.11 | -0.9% | +1.4% | -3.1% |
| Q13 | 83.54 → 85.64 | +2.5% | -3.3% | +8.9% | 59.57 → 55.08 | -7.5% | +4.8% | -18.3% |
| Q14 | 47.50 → 44.22 | -6.9% | -4.2% | -9.3% | 39.47 → 39.72 | +0.6% | -1.2% | +2.5% |
| Q15 | 24.04 → 23.90 | -0.5% | +8.8% | -8.6% | 27.82 → 26.51 | -4.7% | -3.8% | -5.7% |
| Q16 | 62.98 → 53.29 | -15.4% | -8.3% | -21.6% | 15.68 → 15.42 | -1.6% | -5.3% | +2.3% |
| Q17 | 79.50 → 51.64 | -35.1% | -32.3% | -37.5% | 61.08 → 59.58 | -2.5% | -0.2% | -4.6% |
| Q18 | 103.30 → 101.42 | -1.8% | -8.4% | +6.3% | 50.99 → 50.55 | -0.9% | -3.8% | +2.1% |
| Q19 | 56.98 → 55.25 | -3.0% | -0.0% | -6.2% | 73.55 → 74.19 | +0.9% | -3.5% | +5.3% |
| Q20 | 53.39 → 53.45 | +0.1% | -5.2% | +5.7% | 49.66 → 52.06 | +4.8% | -0.3% | +10.2% |
| Q21 | 120.73 → 123.77 | +2.5% | -0.3% | +5.2% | 69.39 → 71.50 | +3.1% | +5.9% | +0.2% |
| Q22 | 44.11 → 40.91 | -7.3% | +3.9% | -17.1% | 36.17 → 36.57 | +1.1% | +4.6% | -2.2% |

### Rechecks

| Pair and mode | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → Z bounded | Q5 | -16.6% | +13.9% | 53.20 → 51.13 | -3.9% | 4.15 → 7.52 | 212.4 → 205.7 | 98.7 → 111.6 | 6.77 → 6.71 |
| A → Z bounded | Q6 | -3.6% | -10.7% | 34.41 → 31.93 | -7.2% | 4.49 → 3.69 | 163.8 → 162.3 | 49.6 → 39.8 | 0.25 → 0.24 |
| A → Z bounded | Q7 | -9.7% | +12.3% | 58.09 → 58.65 | +1.0% | 5.45 → 4.02 | 231.6 → 230.1 | 72.7 → 73.5 | 4.96 → 4.87 |
| A → Z bounded | Q21 | +3.4% | -5.0% | 128.74 → 127.55 | -0.9% | 4.54 → 9.36 | 310.8 → 312.6 | 213.2 → 203.4 | 20.81 → 20.67 |
| A → Z serial | Q2 | +2.9% | -0.5% | 17.55 → 17.76 | +1.2% | 0.87 → 0.91 | 187.5 → 186.0 | 17.9 → 18.4 | 6.10 → 6.10 |
| A → Z serial | Q6 | +3.2% | +2.8% | 26.87 → 27.68 | +3.0% | 0.81 → 0.68 | 158.3 → 165.6 | 29.0 → 29.6 | 0.24 → 0.24 |
| A → Z serial | Q21 | +1.2% | +2.0% | 65.25 → 66.29 | +1.6% | 2.26 → 1.78 | 255.1 → 267.5 | 70.1 → 69.0 | 29.83 → 29.83 |
| A → E bounded | Q4 | +0.5% | -6.5% | 22.74 → 22.05 | -3.0% | 1.23 → 1.36 | 190.5 → 206.3 | 44.5 → 44.4 | 1.06 → 1.06 |
| A → E bounded | Q7 | -10.7% | -6.3% | 61.24 → 56.05 | -8.5% | 5.01 → 4.16 | 222.1 → 233.9 | 72.4 → 64.3 | 4.93 → 4.87 |
| A → E bounded | Q11 | +10.6% | -6.6% | 36.90 → 37.45 | +1.5% | 4.27 → 3.34 | 195.0 → 202.9 | 43.5 → 46.0 | 4.19 → 4.20 |
| A → E bounded | Q12 | +7.0% | +14.2% | 39.21 → 43.34 | +10.5% | 2.28 → 3.08 | 216.8 → 229.5 | 75.2 → 96.4 | 1.22 → 1.22 |
| A → E bounded | Q14 | -4.0% | +3.0% | 48.15 → 47.93 | -0.4% | 3.64 → 3.65 | 201.1 → 209.2 | 54.7 → 63.3 | 3.99 → 4.01 |
| A → E bounded | Q16 | +2.9% | +7.2% | 82.04 → 86.29 | +5.2% | 15.91 → 9.68 | 221.5 → 218.8 | 98.2 → 103.0 | 8.15 → 8.17 |
| A → E bounded | Q21 | +0.4% | +1.8% | 121.29 → 122.64 | +1.1% | 6.21 → 5.79 | 302.1 → 300.6 | 202.2 → 192.2 | 20.75 → 20.73 |
| A → E serial | Q3 | +4.1% | -0.5% | 39.23 → 39.93 | +1.8% | 0.87 → 0.73 | 211.6 → 214.1 | 41.9 → 42.8 | 16.46 → 16.47 |
| A → E serial | Q6 | -13.8% | +3.5% | 29.83 → 28.00 | -6.1% | 0.58 → 1.60 | 158.6 → 169.2 | 29.0 → 29.2 | 0.24 → 0.24 |
| A → E serial | Q11 | +4.1% | -0.6% | 25.87 → 26.30 | +1.7% | 1.08 → 0.95 | 186.6 → 189.4 | 23.1 → 22.5 | 3.70 → 3.70 |
| A → E serial | Q12 | +3.3% | -4.7% | 46.45 → 46.09 | -0.8% | 1.08 → 1.27 | 214.6 → 215.7 | 48.6 → 50.0 | 1.84 → 1.84 |
| A → E serial | Q17 | +4.8% | +0.5% | 56.90 → 58.41 | +2.7% | 1.57 → 1.56 | 222.6 → 267.6 | 57.3 → 60.2 | 18.77 → 18.78 |
| A → E serial | Q21 | -0.6% | +4.5% | 66.05 → 67.30 | +1.9% | 1.66 → 2.41 | 264.0 → 271.6 | 67.2 → 66.4 | 29.83 → 29.83 |
| A → E focused | Q12 | -1.8% | +4.6% | 40.11 → 40.68 | +1.4% | 3.99 → 3.42 | 204.5 → 215.6 | 95.3 → 92.3 | 1.20 → 1.23 |
| A → E focused | Q16 | -4.1% | -3.1% | 84.31 → 81.21 | -3.7% | 9.43 → 11.93 | 213.0 → 221.7 | 106.9 → 95.6 | 8.17 → 8.18 |
| A → E focused | Q9 | +0.7% | -10.1% | 154.79 → 146.93 | -5.1% | 16.89 → 14.53 | 264.6 → 275.4 | 258.2 → 248.8 | 26.69 → 26.73 |
| A → AA focused | Q12 | +8.7% | -6.3% | 40.89 → 41.13 | +0.6% | 3.96 → 4.57 | 203.3 → 211.1 | 91.6 → 96.2 | 1.20 → 1.22 |
| A → AA focused | Q16 | -6.8% | +22.8% | 83.53 → 89.10 | +6.7% | 9.32 → 15.60 | 204.6 → 207.6 | 105.9 → 121.7 | 8.17 → 8.17 |
| A → AA focused | Q9 | -16.6% | -1.7% | 153.07 → 137.90 | -9.9% | 12.50 → 15.77 | 264.5 → 260.6 | 260.3 → 258.8 | 26.69 → 26.66 |

In the 16-call repeats of A against E, Q12 and Q16 were slower in both bounded orders, by 10.5% and 5.2% respectively. Q21 was 1.1% slower. Serial Q17 rose 2.7% after a 5.9% rise in the sweep. Neither serial wheel reported resident aggregate groups on Q17. Q7 warmed faster while its first action rose from 222.1 to 233.9 ms. The earlier A to Z slowdown on bounded Q5 changed direction on repeat. A separate 20-call check on cores 0–3 gave +1.4% on Q12, −3.7% on Q16 and −5.1% on Q9. The last result reverses the +4.0% from the 72-call sessions. Two installations of A on cores 12–15 showed +0.6%, +6.7% and −9.9% respectively. The control measures variation on a different CPU set. It does not correct the timings.

## Reproduction

Follow the [RAM setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [measure wrapper](short-scans-and-order-lookups.md#reproduction). Use the pinned .NET SDK 11.0.100, locked restore, Release wheels at 0.100.0, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with matching TPC-H extension. We ran on a shared Linux x86-64 Threadripper 3970X. The generator used its default seeds, one thread, Snappy and 32,768-row groups. Each process used isolated loopback networking. Test data, build trees, wheel installations, temporary catalogs, reports and spill were RAM-backed. Independent comparisons on disjoint CPU sets sometimes overlapped with tests, builds and other host work.

| Input | SF | Line items | Parquet bytes |
|---|---:|---:|---:|
| All 22 | 0.1 | 600,572 | 32,074,382 |
| Q17, Q21 and Q9 | 0.1 | 600,572 | 30,835,654 |
| Q17 | 0.1 | 600,572 | 20,896,440 |
| Q17 | 0.25 | 1,499,579 | 53,343,239 |
| Q17 | 0.50 | 2,999,671 | 109,219,816 |
| Q9 | 0.50 | 2,999,671 | 159,732,133 |
| Q9 | 0.55 | 3,299,774 | 176,097,422 |

Set the uppercase variables to absolute paths of installed interpreters. The second E installation was rebuilt from the commit and had identical wheel bytes. The table records local wheel identities. Temporary instrumented and rejected variants were not distributed.

| Wheel | SHA-256 |
|---|---|
| A | `855bd033f78e38a4cc66c7a710aa44caa969fed8de861525c835ddc88a6b1848` |
| C | `31e30fe09aad148195ee0b5e1bbdf4918d33bbc7ddb52c4147e3b4feef8b8ef4` |
| E | `a7503d86282d2356fd1a920c53106c4d867e0d0d077f3b30df3ef9503b7c135f` |
| B | `6dc42decf3af1a495428ab0162e323390afb3b249c59256bf818d27be3e52401` |
| Z | `ef2283c2d9239de4dee511fd41c839fdaf8ce95164ba2c8239b889c41b7de709` |
| D | `d48130769020a0a2165dc955aaae85d016d377fc95af62a0db4d085a9e717d90` |
| F | `260953e522f996a9e5b770887bebd29d563bf465739c0c1e53a49dc64383e7df` |
| T | `aed475a0cb224f28396e4346c45da0255363bdc3295116b710b1a6cfe0911ff5` |

Run each forward command again with new output names, swapped interpreters and reversed explicit query lists. Leave the full sweep in ascending order. Keep runtime defaults, set `DOTNET_PROCESSOR_COUNT=4` inside the offline wrapper and record actual placement. Bounded uses four cores, 8,192-row batches, 64 MiB tracked state, 32,768 state rows and 1 GiB spill. Serial uses one core, 256 MiB, 1,000,000 state rows and no spill.

```bash
bounded=(--mode parallel-spill --spill bounded --schema-timings)
cpus=(16 17 18 19)
measure control "$A" "$AA" .1 1 64 4 "${bounded[@]}" --queries 17,21
measure repeat50 "$A" "$E" .50 1 5 2 "${bounded[@]}" --queries 17
measure scale "$A" "$C" .25 1 5 2 "${bounded[@]}" --queries 17
measure dense "$A" "$C" .1 1 64 4 "${bounded[@]}" --queries 17
measure focus "$A" "$Z" .1 1 72 5 "${bounded[@]}" --queries 17,21,9
cpus=(12 13 14 15)
measure twins "$A" "$AA" .1 1 20 3 "${bounded[@]}" --queries 12,16,9
measure emit "$C" "$E" .1 1 48 3 "${bounded[@]}" --queries 17
measure groups "$A" "$E" .1 1 72 5 "${bounded[@]}" --queries 17,21,9
measure repeat "$A" "$Z" .25 1 12 2 "${bounded[@]}" --queries 17
for sf in 25 50
do
    measure "spill$sf" "$A" "$Z" ".$sf" 1 3 1 "${bounded[@]}" --queries 17
done
cpus=(8 9 10 11)
measure gate "$A" "$D" .1 1 40 3 "${bounded[@]}" --queries 21,17
measure dispatch "$A" "$F" .1 1 40 3 "${bounded[@]}" --queries 21,17
for sf in 25 50
do
    measure "overflow$sf" "$A" "$E" ".$sf" 1 8 2 "${bounded[@]}" --queries 17
done
cpus=(20 21 22 23)
for sf in 50 55
do
    measure "pool$sf" "$A" "$B" ".$sf" 1 4 2 "${bounded[@]}" --queries 9
    measure "big$sf" "$A" "$Z" ".$sf" 1 5 2 "${bounded[@]}" --queries 9
    measure "isolate$sf" "$E" "$Z" ".$sf" 1 6 2 "${bounded[@]}" --queries 9
done
cpus=(0 1 2 3)
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}"
measure fullE "$A" "$E" .1 1 2 1 "${bounded[@]}"
measure checkB "$A" "$E" .1 1 16 2 "${bounded[@]}" --queries 4,7,11,12,14,16,21
measure isolated "$A" "$E" .1 1 20 3 "${bounded[@]}" --queries 12,16,9
measure again "$A" "$Z" .1 1 16 2 "${bounded[@]}" --queries 5,6,7,21
cpus=(4)
measure serial "$A" "$Z" .1 1 2 1 --mode serial --schema-timings
measure serialE "$A" "$E" .1 1 2 1 --mode serial --schema-timings
measure againS "$A" "$Z" .1 1 16 2 --mode serial --schema-timings --queries 2,6,21
measure checkS "$A" "$E" .1 1 16 2 --mode serial --schema-timings --queries 3,6,11,12,17,21
```

For the 96-profile checks use A E E A on cores 16–19 and A Z Z A on 8–11, alternating queries 17 and 21 per leg. Choose a unique name and set `py`, `cores` and `query` for each invocation. The separate JIT traces used `DOTNET_JitDisasmSummary=1` with a fresh `DOTNET_JitStdOutFile`. For the T diagnostic change the query to 9, the scale to 0.50 or 0.55 and the profile count to four. The internal timing boundaries are described [above](#successful-frame-reads).

```bash
run_checked "$name" taskset -c "$cores" "$py" -m tools.benchmarks.tpch \
    --scale-factor .1 --queries "$query" --runs 1 --warm-repeats 1 --profile-repeats 96 \
    --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
    --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
    --output "$scratch/$name.json"
```

## Verification and host load

The retained tree passed 4,377 .NET tests with `dotnet test RePark.slnx -c Release --no-restore` after a locked restore. The installed wheel passed `uv pip check`, `scripts/iceberg/check_install.py` and 2,784 Python tests with `python -m pytest -q -n 4 --dist loadfile --max-worker-restart=0 tests`. The combined Z build passed 4,381 .NET and 2,784 Python tests. During development a truncated-frame test expected the wrong Arrow exception. We corrected the assertion and checked lease return before rerunning the suites.

The 60 paired matrices covered 240 legs, 1,128 cold actions, 12,176 warm calls and 1,816 separate profiles, including intermediate builds and controls. A against E accounted for 528 cold actions, 4,744 warm calls and 800 profiles. All results verified against DuckDB. Input hashes matched across 22 table and scale combinations. Schemas and row counts agreed by query and scale. Each profile stayed inside the state and spill caps and closed with zero tracked balances. The largest sampled process tree for a matrix was 883.1 MiB.

The resource supervisor sampled every 250 ms with floors of 52 GiB available RAM and 25 GiB free on both filesystems. The minima were 95.3 GiB available RAM, 138.3 GiB free on the checkout filesystem and 58.1 GiB free on tmpfs. The largest sampled child tree was 3,426 MiB during a build. The host-wide swap-out counter rose by 42,062 pages (164.3 MiB) early in the work and then stayed flat. Other workloads shared the host. We cannot attribute these pages to a particular job or claim zero SSD writes.
