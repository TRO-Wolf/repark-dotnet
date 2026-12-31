# Arrow partition reads and worker CPU

We tested two C# changes on 31 December 2026 against the [previous replay build](replay-tables-and-fixed-width-gathers.md). The goals were to lower Q21 mid-session CPU and Q9 frame-read cost without increasing the tracked memory budget or changing results. We also checked the earlier Q5 and Q6 regressions.

- **Q21 saved 1.45 MiB per worker profile** in the 72-call comparison. Across 12 instrumented workers per build, calls 11–48 used about 2% less CPU. Over all 96 calls, CPU fell 0.9% and latency rose 0.7%. The clearest effects were less allocation and shorter GC pauses.
- **Q9 used less CPU inside replay** at both 24 and 32 partitions. The larger probe runs still stream. Q9 latency at 32 partitions fell 3.9% in the first comparison. At 24 partitions warm time rose 3.9%, then moved +0.1% with fewer competing benchmark jobs. Both 24-partition comparisons changed direction with order.
- **The sum of 22 warm medians fell 4.8% bounded and 3.9% serial.** Results matched DuckDB in both orders. Variation between identical installations and the [individual regressions](#regression-checks) limit what we can infer from those sums.

## Paired results

A is `ac78d3d` and Z is `e8b2211`. Values read A → Z in milliseconds unless noted. We used installed Linux x64 Release wheels on a shared AMD Ryzen Threadripper 3970X. Each four-leg comparison ran A Z Z A and repeated Z A A Z. We also reversed explicit query lists. Each query in a leg used a fresh worker session, one cold action, warm repeats and separate profiles. Warm and MAD are means of within-leg medians and median absolute deviations. Cold numbers average first actions. First pull includes schema time. Smaller is better for time and bytes.

SF 0.1 used 72 warm calls and five profiles. The larger Q9 runs used four warm calls and two profiles, then six and two for the repeat. Each bounded run had four cores, four execution lanes, four Parquet readers, 8,192-row batches, 64 MiB tracked memory, 32,768 state rows and 1 GiB spill. Other jobs overlapped on the same host. CPU affinity does not isolate memory traffic or prevent preemption.

| Query · scale | Forward | Reverse | Warm | Change | MAD | Cold | Schema | First pull |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | +0.6% | -5.9% | 132.02 → 128.46 | -2.7% | 14.41 → 11.04 | 307.5 → 300.3 | 79.1 → 78.4 | 306.6 → 299.4 |
| Q9 | +0.2% | -8.3% | 137.74 → 132.24 | -4.0% | 26.37 → 24.60 | 279.5 → 270.6 | 95.3 → 95.5 | 278.3 → 269.6 |
| Q7 | +1.6% | -10.8% | 67.42 → 64.18 | -4.8% | 5.84 → 5.15 | 251.6 → 227.9 | 124.7 → 117.9 | 250.5 → 226.7 |
| Q9 · 0.50 | -1.1% | +8.8% | 823.62 → 855.57 | +3.9% | 38.95 → 21.87 | 935.4 → 869.7 | 99.5 → 97.8 | 934.0 → 868.4 |
| Q9 · 0.55 | -5.6% | -2.2% | 916.57 → 880.43 | -3.9% | 81.85 → 50.51 | 1040.1 → 971.1 | 107.9 → 96.4 | 1038.9 → 970.1 |
| Q9 · 0.50 repeat | +11.2% | -9.5% | 751.12 → 752.23 | +0.1% | 66.02 → 55.91 | 890.2 → 735.6 | 87.8 → 90.1 | 889.0 → 734.4 |

Join self sums the `join` and `joinChain` operator timers. Worker CPU spans threads. Compilation and GC times can overlap execution. Allocation is managed bytes per worker profile. RSS and tracked state are maxima in MiB. Pooling can keep idle memory resident between queries.

| Query · scale | Worker CPU | Join self | JIT | GC pause | Gen 2 count | Alloc MiB | Peak RSS MiB | State MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | 179.2 → 183.6 | 32.3 → 32.7 | 16.5 → 11.9 | 15.1 → 9.4 | 9.8 → 8.8 | 22.08 → 20.63 | 246.4 → 248.8 | 3.07 → 3.07 |
| Q9 | 155.9 → 149.0 | 53.9 → 52.4 | 5.4 → 4.9 | 15.3 → 12.9 | 6.8 → 6.6 | 26.89 → 26.65 | 337.4 → 323.5 | 3.58 → 3.58 |
| Q7 | 83.9 → 75.0 | 16.7 → 15.9 | 6.6 → 2.2 | 10.1 → 9.6 | 7.6 → 7.3 | 4.87 → 4.87 | 248.3 → 226.2 | 2.18 → 2.18 |
| Q9 · 0.50 | 1100.4 → 1172.6 | 429.6 → 435.0 | 204.0 → 233.1 | 96.0 → 91.6 | 56.1 → 51.4 | 112.52 → 111.87 | 322.8 → 346.5 | 6.99 → 6.99 |
| Q9 · 0.55 | 1281.0 → 1225.1 | 493.1 → 485.2 | 262.8 → 233.5 | 107.8 → 102.8 | 56.9 → 58.4 | 127.90 → 126.96 | 319.0 → 335.2 | 7.52 → 7.52 |
| Q9 · 0.50 repeat | 999.3 → 1034.7 | 386.3 → 388.8 | 155.9 → 165.6 | 88.0 → 84.4 | 51.0 → 48.5 | 112.49 → 111.86 | 340.0 → 334.2 | 6.99 → 6.99 |

Q21's two orders disagreed. The 72-call unchanged-wheel control on a different core group moved −6.6% for Q21 and +0.1% for Q9. Q7's first action improved by 23.7 ms here, with a 6.8 ms reduction in schema time. The mean of per-leg warm Python conversion medians was 0.09 ms for Q21, 0.53 ms for Q9 and 0.10 ms for Q7 on both builds.

## What changed

The [nested](../../src/RePark/Execution/NestedProjectionPipeline.cs) and [computed](../../src/RePark/Execution/ScanPipeline.cs) scan gates now call separate binding methods after their existing shape checks. In separate Q21 sessions with 96 profiles and JIT summaries enabled, the initial instrumented native code for the two entry points fell from 17,270 + 15,097 bytes to 3,566 + 4,859 bytes. Neither full binding method compiled on that workload in Z. This measures code generated for those methods alone. The isolated scan change had mixed latency.

The [join reader](../../src/RePark/Operators/Joins/JoinRunReader.cs) can read a small immutable Arrow stream into a pooled buffer when the consumer copies every surviving value. The existing frame reservation must cover bucket rounding and reader space. Other consumers and large files keep the 32 KiB stream. See [ownership and limits](../../docs/join-planning.md#reading-bounded-arrow-partitions) and [failure tests](../../tests/RePark.Tests/JoinRunReaderTests.cs). The partition layout, file format, admission limits, probe cap, tiering and worker defaults are unchanged.

B was a reader-only trial with the same bounds and lifetime rules before extracting the final reader. It ran 32 warm calls and four profiles. C was the isolated scan change with 24 and three. These are separate comparisons against A. The reader trial was particularly variable and Q9 slowed in both orders. We kept the bounded path for its repeatable allocation savings and measured CPU inside replay, with end-to-end latency still under review.

| Build | Query | Forward | Reverse | Warm | Change | MAD | Cold | CPU | Alloc MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A → B | Q21 | +13.9% | -3.1% | 149.35 → 158.59 | +6.2% | 26.46 → 27.29 | 316.2 → 379.5 | 224.7 → 210.3 | 22.10 → 20.65 |
| A → B | Q9 | +16.6% | +6.0% | 159.76 → 177.85 | +11.3% | 26.66 → 15.33 | 285.0 → 302.3 | 262.9 → 233.1 | 26.91 → 26.66 |
| A → C | Q21 | -0.0% | +5.6% | 128.22 → 131.73 | +2.7% | 8.58 → 12.19 | 298.8 → 308.1 | 218.8 → 226.6 | 22.16 → 22.08 |
| A → C | Q6 | +12.4% | +3.8% | 29.63 → 32.01 | +8.0% | 2.03 → 3.40 | 161.4 → 167.8 | 38.6 → 37.8 | 0.24 → 0.24 |
| A → C | Q5 | -9.0% | -7.6% | 54.32 → 49.80 | -8.3% | 5.28 → 4.72 | 210.0 → 210.5 | 120.7 → 90.7 | 6.73 → 6.70 |

## Replay costs

Diagnostic copies TA and TB added Linux thread CPU timers and managed allocation counters to A and B. Each measured the same actions in TA TB TB TA order. After one initial and one warm call, each session profiled 72 Q21 actions or six larger Q9 actions. Each cell averages totals per profiled action. Timing paused at output yields. The probes add overhead and were excluded from the shipped code and end-to-end comparisons.

Build and probe include their own reads. Open includes loading the file in TB. Read covers successful Arrow batch reads, including streaming I/O where applicable. Dispose measures explicit batch release. The last column counts managed allocation inside successful reads in decimal MB. These subsets overlap build and probe. They cannot separate all Arrow decoding from copying or allocator overhead. Buffered counts are files per action in TB, starting at zero in TA.

| Path | Frames | Buffered | Build CPU | Probe CPU | Total CPU | Open | Read | Dispose | Read MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 compact | 83 | 32 | 3.95 → 3.35 | 3.02 → 2.55 | 6.97 → 5.89 | 0.26 → 0.63 | 1.54 → 0.53 | 0.08 → 0.06 | 1.15 → 0.10 |
| Q21 count | 72 | 16 | 2.65 → 2.60 | 3.27 → 2.66 | 5.92 → 5.26 | 0.16 → 0.41 | 1.07 → 0.46 | 0.07 → 0.05 | 0.61 → 0.08 |
| Q9 · 0.50 | 1296 | 24 | 30.69 → 22.47 | 68.95 → 68.19 | 99.65 → 90.66 | 0.62 → 2.63 | 40.09 → 29.89 | 1.51 → 1.42 | 3.72 → 2.92 |
| Q9 · 0.55 | 1792 | 32 | 35.04 → 28.80 | 75.60 → 75.09 | 110.64 → 103.89 | 0.79 → 3.03 | 47.19 → 37.82 | 1.79 → 1.72 | 5.16 → 4.09 |

For Q21, total replay CPU fell from 12.89 to 11.16 ms. The 16 compact and eight counted partitions buffered both sides. Q9 buffered the build side. Its batch lookup CPU was 5.32 → 5.42 ms at SF 0.50 and 6.69 → 5.92 ms at SF 0.55. Final output drain used 10.73 → 11.33 and 10.89 → 11.89 ms respectively. Most residual replay work is on the probe side.

A and Z matched on these counters. No measured profile ended with a tracked memory or spill balance.

| Query | Build rows | Arrow probe rows | Runs | Bytes written | Peak spill bytes | Peak state bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | 162,314 compact + 72,884 counted | 17,714 | 52 | 10,029,544 | 3,721,504 | 3,221,176 |
| Q9 · 0.1 | 150,000 indexed | 32,160 | 16 | 5,172,368 | 5,172,368 | 3,757,936 |
| Q9 · 0.50 | 750,000 indexed | 160,635 | 48 | 26,175,976 | 26,175,976 | 7,324,423 |
| Q9 · 0.55 | 825,000 indexed | 176,081 | 64 | 28,931,224 | 28,931,224 | 7,889,971 |

## Q21 worker lifetime

We ran A Z Z A with two rounds per leg, giving four workers per build in each of three modes. Fresh starts a process on the first action. Prestarted runs the parser first. The third mode also samples runtime totals between actions. Every worker executed an initial action followed by 96 warm calls. Latency averages per-worker medians. Other columns average per-action counters. JIT and GC deltas use the four workers with runtime observations. Switches are lower-bound event counts. Observation is the extra first-pull sampling time included in latency.

| Warm calls | Latency | Change | CPU | Change | JIT | GC pause | Voluntary | Involuntary | Observation |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 122.6 → 127.6 | +4.0% | 190.9 → 190.0 | -0.5% | 18.9 → 24.5 | 13.9 → 13.5 | 500 → 495 | 35 → 67 | 3.5 → 3.2 |
| 11–32 | 150.7 → 146.9 | -2.5% | 240.8 → 236.4 | -1.8% | 44.8 → 49.4 | 14.9 → 9.7 | 532 → 558 | 55 → 90 | 3.5 → 3.2 |
| 33–48 | 139.0 → 136.0 | -2.2% | 233.0 → 229.2 | -1.7% | 61.7 → 58.7 | 13.9 → 8.2 | 528 → 566 | 56 → 100 | 3.7 → 3.3 |
| 49–72 | 110.9 → 110.5 | -0.4% | 198.4 → 196.3 | -1.1% | 45.6 → 59.9 | 13.2 → 7.1 | 500 → 534 | 46 → 100 | 3.4 → 3.3 |
| 73–96 | 101.3 → 100.7 | -0.6% | 200.5 → 201.8 | +0.7% | 59.7 → 66.8 | 11.9 → 6.7 | 447 → 503 | 58 → 94 | 3.3 → 3.2 |
| 1–96 | 120.5 → 121.4 | +0.7% | 213.6 → 211.7 | -0.9% | 48.8 → 55.4 | 13.5 → 8.4 | 499 → 533 | 51 → 93 | 3.5 → 3.2 |

| Mode | Workers per build | Initial | Warm | CPU | Lifetime JIT | Lifetime alloc MiB | Max RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fresh | 4 | 316.7 → 313.0 | 121.7 → 119.4 | 215.8 → 207.4 | 4710.5 → 4415.9 | 2168.0 → 2027.1 | 244.6 → 249.5 |
| prestarted | 4 | 260.8 → 274.3 | 119.8 → 118.3 | 211.9 → 209.3 | 4839.7 → 4738.4 | 2167.8 → 2028.9 | 266.1 → 275.3 |
| prestarted_runtime | 4 | 263.5 → 260.0 | 120.1 → 126.5 | 213.2 → 218.4 | 4794.8 → 5421.9 | 2170.0 → 2031.1 | 282.9 → 265.1 |

Calls 11–48 showed lower CPU and latency. JIT costs varied with worker age and sampling. In the last 24 calls CPU rose slightly. Involuntary switches increased in this comparison. Kernel scheduler accounting was disabled, so runnable delay is unknown. We made no host changes.

### Thread CPU

We repeated with one round per leg on another four cores, six workers per build. The [scheduler diagnostic](tpch-cold-actions.md#thread-scheduling-evidence) now reports CPU from the identity-verified thread counters it already reads. The busiest thread is selected separately for each action. The role can change across calls. Remaining CPU sums the other observed threads. At 10 ms resolution per thread, compare averages across calls. Process and observed CPU measure overlapping work. Rounding, sequential reads and short-lived threads explain why they can differ.

| Warm calls | Process CPU | Observed CPU | Busiest | Remaining | Threads | Involuntary | JIT |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 204.7 → 202.7 | 202.0 → 199.7 | 110.3 → 105.0 | 91.7 → 94.7 | 16.5 → 16.6 | 20.7 → 30.9 | 19.2 → 22.0 |
| 11–32 | 245.4 → 236.2 | 244.5 → 235.9 | 125.6 → 121.4 | 118.9 → 114.5 | 17.5 → 17.5 | 42.1 → 37.8 | 51.0 → 44.9 |
| 33–48 | 244.8 → 240.8 | 244.1 → 240.4 | 121.8 → 119.5 | 122.3 → 120.9 | 17.9 → 17.9 | 46.2 → 55.9 | 55.2 → 62.9 |
| 49–72 | 208.2 → 201.5 | 209.0 → 201.0 | 97.9 → 95.3 | 111.0 → 105.7 | 18.2 → 18.2 | 49.3 → 50.9 | 54.8 → 49.5 |
| 73–96 | 208.6 → 213.3 | 209.4 → 214.1 | 94.2 → 95.6 | 115.2 → 118.5 | 18.2 → 18.2 | 57.5 → 46.3 | 72.5 → 77.9 |
| 1–96 | 222.6 → 219.1 | 222.4 → 218.7 | 108.6 → 106.4 | 113.8 → 112.3 | 17.8 → 17.8 | 46.2 → 45.5 | 54.7 → 54.9 |

Both groups used less CPU in calls 11–48. The second group showed much smaller differences in switch counts, including a reversal during calls 11–32. These observations do not establish a scheduling cause.

### Continuous profiles

A separate A Z Z A comparison used one cold and one warm action followed by 96 profiles per process. Reader wait and decoder timers measure elapsed intervals that can overlap. Under this sampling pattern, CPU rose during calls 11–32 and fell most during 49–72. This is why we keep profiles separate from timed calls.

| Profiles | CPU | JIT | GC pause | Join self | Reader wait | Decoder | Alloc MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 197.4 → 194.9 | 14.1 → 10.5 | 18.7 → 18.2 | 43.9 → 42.6 | 17.6 → 18.4 | 63.7 → 60.5 | 22.13 → 20.66 |
| 11–32 | 242.0 → 256.8 | 42.7 → 46.8 | 19.5 → 18.6 | 58.2 → 66.0 | 15.3 → 14.0 | 62.7 → 58.2 | 22.11 → 20.61 |
| 33–48 | 283.1 → 271.6 | 56.6 → 53.6 | 20.1 → 14.6 | 73.3 → 68.5 | 17.5 → 14.4 | 64.5 → 52.6 | 22.10 → 20.64 |
| 49–72 | 252.9 → 219.1 | 56.8 → 36.0 | 18.9 → 10.5 | 56.7 → 46.2 | 15.6 → 14.5 | 60.7 → 46.7 | 22.09 → 20.64 |
| 73–96 | 205.7 → 213.3 | 43.4 → 57.6 | 17.0 → 7.3 | 36.3 → 30.9 | 16.5 → 18.4 | 53.6 → 38.1 | 22.08 → 20.65 |
| 1–96 | 237.8 → 232.5 | 45.7 → 44.1 | 18.8 → 13.1 | 53.4 → 50.3 | 16.3 → 15.8 | 60.3 → 49.6 | 22.10 → 20.64 |

## Regression checks

### Q5 and Q6

H is `1fd4b36`. We first repeated the previous change against A, then compared two independent installations of A and reran H → A with 72 warm calls. The 32-call rows have four profiles per leg and the 72-call rows have five. The last two rows compare the new code to A on the same cores.

| Comparison · calls | Query | Forward | Reverse | Warm | Change | MAD | Cold | CPU | Alloc MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A → A · 72 | Q6 | +2.6% | +4.6% | 30.27 → 31.35 | +3.6% | 3.38 → 4.24 | 163.4 → 158.8 | 36.6 → 35.1 | 0.24 → 0.24 |
| A → A · 72 | Q5 | +4.5% | +7.9% | 60.56 → 64.34 | +6.2% | 5.59 → 7.27 | 200.5 → 208.4 | 107.1 → 119.5 | 6.70 → 6.71 |
| H → A · 32 | Q5 | +1.1% | +24.4% | 55.07 → 61.85 | +12.3% | 6.62 → 6.69 | 307.5 → 220.4 | 114.8 → 115.9 | 6.71 → 6.71 |
| H → A · 32 | Q6 | +5.5% | +6.8% | 31.39 → 33.31 | +6.1% | 2.60 → 4.62 | 170.6 → 177.1 | 36.0 → 35.9 | 0.24 → 0.24 |
| H → A · 72 | Q5 | +7.3% | +5.5% | 62.23 → 66.20 | +6.4% | 6.93 → 6.60 | 220.5 → 206.3 | 110.0 → 103.2 | 6.70 → 6.70 |
| H → A · 72 | Q6 | -6.5% | +3.9% | 31.01 → 30.48 | -1.7% | 4.08 → 2.07 | 159.7 → 185.8 | 36.7 → 33.6 | 0.24 → 0.24 |
| A → Z · 72 | Q5 | -4.5% | +15.6% | 60.59 → 63.43 | +4.7% | 8.21 → 6.19 | 257.5 → 213.0 | 103.1 → 104.3 | 6.70 → 6.70 |
| A → Z · 72 | Q6 | +3.8% | -6.9% | 32.35 → 31.76 | -1.8% | 3.41 → 2.71 | 170.3 → 168.6 | 38.4 → 35.2 | 0.24 → 0.24 |

Q5's 6.4% increase over H came close to the +6.2% identical-wheel change. Q6 reversed in the longer H → A comparison. For A → Z both queries changed direction between orders. Keep checking Q5 join self time and Q6 scan CPU. This evidence does not justify changing reader thresholds.

### All 22 queries

The broad screen used two warm calls and one profile per leg, with ascending query order on both passes. The serial configuration used one core, one lane, one reader, 256 MiB, one million state rows and no spill. Bounded used the focused settings. Both reference and candidate matched DuckDB. No serial profile spilled. The sums of cold times were 5,051.74 → 4,871.31 ms bounded and 4,806.07 → 4,661.42 ms serial. Warm sums were 1,383.65 → 1,317.13 and 1,072.84 → 1,031.23 ms.

| Query | Bounded warm | Change | Forward | Reverse | Serial warm | Change | Forward | Reverse |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 53.72 → 49.26 | -8.3% | -12.4% | -4.3% | 67.19 → 70.21 | +4.5% | +4.8% | +4.1% |
| Q2 | 65.70 → 66.76 | +1.6% | +14.3% | -7.8% | 27.33 → 20.98 | -23.2% | -41.1% | +7.8% |
| Q3 | 45.70 → 54.82 | +20.0% | +9.7% | +31.2% | 42.26 → 41.91 | -0.8% | -1.5% | -0.2% |
| Q4 | 31.09 → 25.58 | -17.7% | -32.9% | +2.0% | 29.51 → 27.26 | -7.6% | -12.0% | -3.0% |
| Q5 | 72.24 → 48.11 | -33.4% | -46.2% | -9.7% | 45.26 → 43.09 | -4.8% | -15.8% | +6.7% |
| Q6 | 31.41 → 31.96 | +1.7% | +5.8% | -1.9% | 32.48 → 30.77 | -5.3% | -0.8% | -9.3% |
| Q7 | 52.28 → 66.33 | +26.9% | +29.5% | +24.2% | 53.69 → 49.67 | -7.5% | -8.9% | -6.0% |
| Q8 | 46.53 → 49.28 | +5.9% | -0.2% | +12.0% | 60.92 → 59.56 | -2.2% | -3.7% | -0.7% |
| Q9 | 125.56 → 119.77 | -4.6% | -2.4% | -6.7% | 75.54 → 75.51 | -0.0% | -2.7% | +2.5% |
| Q10 | 127.72 → 81.65 | -36.1% | -51.3% | -9.1% | 68.74 → 68.34 | -0.6% | -3.9% | +3.0% |
| Q11 | 39.73 → 38.43 | -3.3% | -5.1% | -1.5% | 30.70 → 28.98 | -5.6% | +4.7% | -14.1% |
| Q12 | 44.71 → 43.01 | -3.8% | -0.9% | -6.8% | 52.89 → 48.53 | -8.3% | -1.2% | -14.3% |
| Q13 | 74.18 → 69.86 | -5.8% | -4.5% | -7.1% | 57.01 → 57.01 | -0.0% | -7.8% | +8.5% |
| Q14 | 49.48 → 45.46 | -8.1% | +7.8% | -20.8% | 44.68 → 39.80 | -10.9% | -21.6% | +2.8% |
| Q15 | 23.70 → 22.61 | -4.6% | -12.9% | +4.2% | 28.97 → 25.26 | -12.8% | -16.0% | -9.4% |
| Q16 | 55.79 → 54.29 | -2.7% | +3.8% | -9.5% | 16.05 → 15.30 | -4.7% | -2.2% | -7.1% |
| Q17 | 79.96 → 88.24 | +10.4% | +6.2% | +13.8% | 59.63 → 61.14 | +2.5% | +4.8% | +0.3% |
| Q18 | 101.12 → 94.00 | -7.0% | -18.3% | +5.5% | 51.27 → 47.69 | -7.0% | -6.6% | -7.4% |
| Q19 | 54.47 → 54.50 | +0.1% | -0.6% | +0.7% | 69.92 → 70.16 | +0.3% | +3.9% | -3.0% |
| Q20 | 53.89 → 49.92 | -7.4% | -7.9% | -6.8% | 46.84 → 45.71 | -2.4% | -0.5% | -4.4% |
| Q21 | 114.76 → 124.44 | +8.4% | +10.0% | +6.7% | 75.45 → 69.71 | -7.6% | -8.4% | -6.8% |
| Q22 | 39.92 → 38.82 | -2.7% | -9.0% | +3.5% | 36.48 → 34.65 | -5.0% | +4.8% | -13.9% |

### Longer checks

We repeated every query slower in both orders. Q21 is in the [72-call comparison](#paired-results). The following rows use three separate profiles per leg.

| Mode · calls | Query | Forward | Reverse | Warm | Change | MAD | Cold | CPU | Alloc MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded · 20 | Q3 | +3.5% | -5.3% | 45.83 → 45.42 | -0.9% | 2.41 → 3.65 | 197.9 → 204.4 | 56.9 → 57.1 | 5.40 → 5.40 |
| Bounded · 20 | Q7 | +0.6% | +1.5% | 57.81 → 58.41 | +1.0% | 6.31 → 4.62 | 216.0 → 225.3 | 69.7 → 69.5 | 4.89 → 4.87 |
| Bounded · 20 | Q17 | +16.7% | +13.6% | 78.86 → 90.87 | +15.2% | 8.35 → 14.79 | 225.7 → 225.8 | 180.0 → 192.4 | 9.09 → 9.08 |
| Serial · 16 | Q1 | +10.1% | -0.3% | 64.75 → 67.96 | +4.9% | 0.65 → 2.66 | 202.7 → 238.3 | 69.7 → 68.2 | 0.46 → 0.47 |
| Serial · 16 | Q17 | +12.9% | -8.0% | 61.21 → 62.66 | +2.4% | 4.15 → 4.79 | 243.4 → 224.2 | 68.3 → 65.9 | 18.78 → 18.78 |

Q3 and the two serial cases reversed with order. Q7 rose 1.0% here and fell 4.8% in the 72-call comparison. Serial Q1's first action increased by 35.6 ms. Keep that startup cost separate from Q1 warm throughput.

### Q17 in isolation

Q17 rose 15.2% in the 20-call bounded check, with join self time increasing from 26.55 to 37.40 ms. The profiles had no spill runs. We repeated Q17 by itself on the same cores with 48 warm calls and four profiles per leg. The identical-wheel comparison used one four-leg order.

| Comparison | Query | Forward | Reverse | Warm | Change | MAD | Cold | CPU | Alloc MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A → Z | Q17 | +7.5% | +3.0% | 108.26 → 114.04 | +5.3% | 26.31 → 22.68 | 232.0 → 229.1 | 205.0 → 173.6 | 9.08 → 9.08 |
| A → A | Q17 | -3.8% | — | 107.91 → 103.78 | -3.8% | 24.60 → 25.51 | 223.1 → 219.3 | 140.0 → 166.5 | 9.07 → 9.08 |
| A → C | Q17 | -4.7% | -0.2% | 113.56 → 110.81 | -2.4% | 23.22 → 21.02 | 228.5 → 278.7 | 165.3 → 152.5 | 9.08 → 9.08 |
| A → Z · tiering off | Q17 | +3.5% | +0.7% | 73.57 → 75.10 | +2.1% | 4.41 → 5.44 | 227.7 → 214.6 | 135.9 → 127.8 | 9.08 → 9.08 |

With Q17 alone, A → Z warm time increased by 5.3% even though the profiles used less CPU. Calls 1–10 rose 5.1%, 11–32 rose 23.2% and 33–48 fell 11.5%. The scan-only comparison rose 8.0% in the middle interval and fell 2.4% overall. With tiered compilation disabled for a diagnostic pair, the middle interval rose 1.4% and the overall increase narrowed to 2.1%. Tiering changes compilation, scheduling and the generated code. This comparison cannot assign causality. Keep the current defaults. Next separate resident join CPU, compilation and reader synchronization in calls 11–32, controlling for worker age.

## Reproduction

Use the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [measure function](short-scans-and-order-lookups.md#reproduction) in a clean checkout. Use pinned SDK 11.0.100, .NET 11, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its matching TPC-H extension. Install each Release wheel in a separate environment. The benchmark harness is at `4745651`. No PyIceberg dependency is required.

All data was generated inside a loopback-only network namespace, with disposable catalogs and no production tables. SF 0.1 generated 600,572 line items and 32,074,382 bytes across all eight tables. Focused runs generated only referenced tables. Q9 generated six tables totaling 159,732,133 bytes and 2,999,671 line items at SF 0.50, then 176,097,422 bytes and 3,299,774 line items at SF 0.55. Input hashes matched per table and scale. Builds, installs, generated Parquet files, spills, tests and reports used RAM-backed scratch. The monitor sampled every 250 ms with 52 GiB effective available RAM and 25 GiB free disk floors. Across the supervised jobs the lowest effective available RAM was 96.0 GiB and the lowest free scratch space was 57.4 GiB. The system swap-out page counter did not increase.

All 4,372 .NET tests passed. The installed-wheel suite passed 2,783 Python tests before the diagnostic and scratch-path updates. We reran all 496 benchmark tests including the added scheduler case. Four loopback fixture paths used the system `/tmp` on the first pass. We changed these to honor `TMPDIR` in `03ff609` and reran all eight affected Iceberg tests, verifying directory creation under RAM-backed scratch. Ruff, formatting and both mypy checks passed.

| ID | Source | Wheel SHA-256 |
| --- | --- | --- |
| H | Earlier reference, `1fd4b36` | `55f05ce8a9e6188ff718fd4df459dc076bde2d329ec327ad85d8950d7ef88650` |
| A | Reference, `ac78d3d` | `65c10f4d8bc4f0d17fd0272c033a7703c80b51ef5ec9427bb17eb09c5f217f91` |
| B | Trial of pooled IPC reader only | `50dcb85d43ec40d67514aab1c0173e43a032da6f9b5b105b49d1c6eed801cd75` |
| C | Scan gates only, `151ba62` | `f3246c0bf8d3713219b2b56b93f3c21d686a1f7af10e0b5838bf5985d7d9f107` |
| Z | Both, `e8b2211` | `855bd033f78e38a4cc66c7a710aa44caa969fed8de861525c835ddc88a6b1848` |
| TA | A with timers | `9a868c4cc738f265d789cb521548a2002dfd5240c15ca86365e5d17fd6c85719` |
| TB | B with timers | `15e88936e2d2efa5895a21438671389a18eace4489a0c512666e74f70075d16e` |

Set the named interpreter variables to the installed environments. For each paired run repeat with a fresh name, swap the interpreters and reverse explicit multi-query lists. The single-order controls were `control` and `control17`. The two-installation controls used the same wheel. For the additional tiering diagnostic repeat `only17` in both orders with the override described below.

```bash
bounded=(--mode parallel-spill --spill bounded --schema-timings)
cpus=(12 13 14 15)
measure focus "$A" "$Z" .1 1 72 5 "${bounded[@]}" --queries 21,9,7
measure sc "$A" "$C" .1 1 24 3 "${bounded[@]}" --queries 21,6,5
cpus=(20 21 22 23)
measure img "$A" "$B" .1 1 32 4 "${bounded[@]}" --queries 21,9
measure big50 "$A" "$Z" .50 1 4 2 "${bounded[@]}" --queries 9
measure big55 "$A" "$Z" .55 1 4 2 "${bounded[@]}" --queries 9
measure again50 "$A" "$Z" .50 1 6 2 "${bounded[@]}" --queries 9
cpus=(8 9 10 11)
measure control "$A" "$AA" .1 1 72 5 "${bounded[@]}" --queries 21,9
measure ctr56 "$A" "$AA" .1 1 72 5 "${bounded[@]}" --queries 6,5
measure r56 "$H" "$A" .1 1 72 5 "${bounded[@]}" --queries 5,6
measure check56 "$A" "$Z" .1 1 72 5 "${bounded[@]}" --queries 5,6
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}"
cpus=(12 13 14 15)
measure h56 "$H" "$A" .1 1 32 4 "${bounded[@]}" --queries 5,6
cpus=(16 17 18 19)
measure reg "$A" "$Z" .1 1 20 3 "${bounded[@]}" --queries 3,7,17
measure only17 "$A" "$Z" .1 1 48 4 "${bounded[@]}" --queries 17
measure control17 "$A" "$AA" .1 1 48 4 "${bounded[@]}" --queries 17
measure c17 "$A" "$C" .1 1 48 4 "${bounded[@]}" --queries 17
cpus=(4)
measure serial "$A" "$Z" .1 1 2 1 --mode serial --schema-timings
cpus=(1)
measure sreg "$A" "$Z" .1 1 16 3 --mode serial --schema-timings --queries 1,17
```

Run each worker command in A Z Z A order with distinct output paths. The original life run used the observer at `ac78d3d`, which discarded matched thread CPU. The updated observer uses the same reads. The separate JIT traces set `DOTNET_JitDisasmSummary=1` and `DOTNET_JitStdOutFile` to a fresh scratch file for each process. The TA and TB timer builds were temporary. Reproducing the internal CPU split requires the [timer boundaries above](#replay-costs), using `CLOCK_THREAD_CPUTIME_ID` and `GC.GetAllocatedBytesForCurrentThread()`. The paired and worker comparisons require no instrumentation patches. For the diagnostic Q17 pair, set `DOTNET_TieredCompilation=0` after entering the offline wrapper and before launching the matrix process. Confirm each leg records the override.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
worker() {
    local name=$1 py=$2 cores=$3 runs=$4
    run_checked "$name" taskset -c "$cores" "$py" -m tools.benchmarks.tpch_cold_actions \
        --query 21 --scale-factor .1 --runs "$runs" --warm-repeats 96 "${limits[@]}" \
        --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
        --output "$scratch/$name.json"
}
worker life-a1 "$A" 16-19 2
worker ages-a1 "$A" 0-3 1
run_checked long-a1 taskset -c 4-7 "$A" -m tools.benchmarks.tpch \
    --scale-factor .1 --queries 21 --runs 1 --warm-repeats 1 --profile-repeats 96 \
    "${limits[@]}" --output "$scratch/long-a1.json"
```
