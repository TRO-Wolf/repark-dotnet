# Q21 startup and parallel Parquet pair reads

Keep the bounded reader for its reduction in GC pauses and the measured warm Q21 gains in the single-query runs. The 32-call SF 0.1 comparison moved from 124.0 to 110.5 ms and the 16-call SF 0.25 comparison from 369.9 to 338.0 ms. The trade-off is additional managed allocation. Startup and longer sessions require separate checks. The short bounded suite slowed 8.1%, with [Q3 and Q9 losses](#regression-checks) to follow up.

## Why change the reader

The [previous comparison](selective-join-payloads.md#regression-checks) showed a 94 ms increase in mean Q21 first action. One of four pulls took 579.0 ms. Two installations of the unchanged wheel also produced a 650.9 ms pull. Repeating that revision change in fresh and prestarted workers gave 272.7 / 270.2 and 231.1 / 232.5 ms respectively. That did not reproduce a 94 ms penalty. A different cost was consistent. The worker ran approximately ten generation 2 collections **per action**, even after startup.

Q21 scans the line items for late deliveries, all deliveries and a second use of the late rows. Each scan needs an integer pair, sometimes with two dates. Together the scans deliver 1,801,716 physical rows at SF 0.1. A separate trace showed frequent native memory pressure events. We tested changing the buffer ownership at the reader while keeping the SQL plan, distinct reductions, worker lifetime and runtime defaults fixed.

The [new reader](../../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs) uses ParquetSharp physical reads, one reusable Arrow builder per lane and managed pooled Arrow buffers for the results. It expands packed nullable values from the end, zeros null slots and padding and checks stream lengths. A shared slice keeps its own reference to the Arrow owner. A scratch implementation using a clone per column raised worker allocation above 50 MiB at SF 0.1. We dropped that approach.

The [scan](../../src/RePark/Storage/Parquet/ParquetScan.cs) requires a pinned local file, parallel key ranges, individual groups, little endian storage, 1,024–8,192 rows per batch, two signed 32-bit or 64-bit integers and up to two Date32 columns. It checks physical types, column names and definition and repetition levels. Serial reads, coalescing, verified prefixes, nested files, remote streams, selective payload reads and Iceberg retain their existing paths.

At 8,192 rows, reserve 65,536 bytes for the builder, 16,384 for definition levels and 2,048 for descriptors per reader. Four readers reserve 336,896 bytes. Fall back before opening group readers if scratch would exceed one sixteenth of available query memory or the reservation fails. The existing queue tracks output separately. Pool retention and native library memory can affect RSS beyond these reservations.

## Conditions

Use the [same Linux host and software](overnight-reader-widths.md#inputs-and-method). P precedes the Q8 change. A and AA are separate installations of one Release wheel. The engine at `fcc4001` matches A. B contains the pair reader. All inputs were generated locally.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| P | `911d2ad` | `50bad57bd069b6600d220eb18c9def8a4f92e30f4f8b728b5bcf7d9d73f7f03c` |
| A and AA | `8797020` | `55024638b9f0066786c6b7f9218b6afb2a862660508fd88e920b8c4c4d0a6648` |
| B | `52ae93b` | `4c8e2cf622ec09dae1627a5aec840a47973a88b9e6f339f2e5007bec13e5034f` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| SF 0.25 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| SF 0.25 supplier | 2,500 rows | `20c4c589d098954c095575f225df172acd7955eadac567dba272f99e1af11a0d` |

Compare left, right, right, left and then right, left, left, right. Cells show left / right. Forward and reverse (F and R) compare the right side with the left within each order. Positive elapsed changes mean slower. Each matrix uses one session per leg. Warm averages four session medians, MAD averages their median absolute deviations, cold averages their first actions. Pull measures cumulative time to first batch. Python measures result conversion. Times are milliseconds. Separate profiles measure process CPU, summed decoder time across readers and driver wait. These intervals overlap. Decoder time includes forming the managed Arrow batch on the new path.

Bounded runs use four lanes, four readers, 8,192 rows per batch, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Serial uses one lane, one reader and no spill. The host was shared. Several studies ran concurrently on disjoint CPU sets. Control and candidate runs sometimes saw different machine load. Compare both orders and the later sequential startup repeat before interpreting any latency difference.

## First action and session windows

The sequential eight-call repeat still had a noisy first action. Fresh elapsed rose from 342.1 to 374.9 ms, and prestarted elapsed from 296.7 to 311.2 ms. Combined launch and first parse took 40.2 ms on A and 40.1 ms on B. Comparing two installations of A gave changes of −29.7 ms fresh and −39.1 ms prestarted. In the change comparison only one fresh order exceeded the magnitude of its control. Both prestarted orders were within their controls. Treat higher startup cost as an open risk. In the separate instrumented first action, allocation rose 2.3 MiB and JIT rose 3.1 ms even though pauses fell 6.5 ms.

After the first action the same fresh sessions moved from 110.3 to 98.8 ms elapsed and 181.2 to 154.4 ms CPU over calls 1–8. Both orders exceeded the control movement. Prestarted warm elapsed fell from 113.1 to 101.5 ms, with one order inside its control. In the initial 52-call study, prestarted elapsed rose from 113.3 to 123.3 ms in calls 29–52. The sequential repeat moved from 118.4 to 115.7 ms there. Fresh elapsed moved from 121.4 to 114.0 ms in that same late window. Both worker modes improved more consistently over calls 9–28. Fresh first actions split by order, and prestarted first actions averaged 26.7 ms slower. The 52-call repeats use the original Same ×52 control.

The [first-action driver](tpch-cold-actions.md) kept the same worker PID from first to last action in each session. A fresh first action includes worker launch. Prestarted actions follow two parse requests. Runtime counters come from separate prestarted sessions. The startup columns use ordinary prestarted sessions. First-action MAD spans sessions. For later windows take the median per session, then average those medians and the within-session MADs. CPU comes from worker process counters. RSS is sampled after each action. JIT and GC time can overlap other work.

Same and Quiet control compare A / AA. Q8 check compares P / A on **Q21**. Change and Quiet compare A / B. The number after × counts warm actions following a single first action. Quiet runs followed completion of the other checks in this study. They still used a shared machine. Each eight-call leg includes two sessions per mode. Longer legs include one per mode.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Quiet control ×8 | 40.4 / 39.9 | 1.2 / 1.2 | 8 | 614 |
| Same ×8 | 40.0 / 39.8 | 1.2 / 1.2 | 8 | 613 |
| Same ×28 | 40.2 / 40.1 | 1.2 / 1.2 | 4 | 600 |
| Same ×52 | 40.1 / 40.7 | 1.3 / 1.2 | 4 | 615 |
| Quiet ×8 | 40.2 / 40.1 | 1.2 / 1.2 | 8 | 615 |
| Quiet ×52 | 39.9 / 40.9 | 1.3 / 1.2 | 4 | 604 |
| Q8 check ×8 | 41.3 / 40.2 | 1.3 / 1.4 | 8 | 612 |
| Change ×8 | 44.8 / 45.6 | 1.4 / 1.4 | 8 | 605 |
| Change ×28 | 43.6 / 44.3 | 1.1 / 1.3 | 4 | 614 |
| Change ×52 | 41.3 / 42.2 | 1.3 / 1.3 | 4 | 611 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Quiet control ×8 | fresh | First | 373.0 / 343.3 | 17.3 / 27.2 | -11.2% | -4.7% | 369.5 / 339.8 | 535.0 / 500.0 | -5.8% | -7.2% | 110.9 / 111.9 |
| Quiet control ×8 | fresh | 1–8 | 114.4 / 114.1 | 6.8 / 5.8 | -1.8% | +1.4% | 110.3 / 110.1 | 181.9 / 186.9 | +0.0% | +5.6% | 134.5 / 135.9 |
| Quiet control ×8 | prestarted | First | 331.0 / 291.9 | 23.1 / 29.7 | -9.4% | -14.2% | 326.7 / 287.7 | 471.2 / 417.5 | -17.3% | -5.0% | 112.3 / 110.9 |
| Quiet control ×8 | prestarted | 1–8 | 114.1 / 109.8 | 7.3 / 6.0 | -6.7% | -0.6% | 110.2 / 105.7 | 189.4 / 180.0 | -8.5% | -1.3% | 136.0 / 134.3 |
| Same ×8 | fresh | First | 268.6 / 270.9 | 4.6 / 3.3 | +1.7% | +0.1% | 265.1 / 267.5 | 315.0 / 316.2 | +0.0% | +0.8% | 141.2 / 139.0 |
| Same ×8 | fresh | 1–8 | 103.8 / 112.4 | 4.9 / 6.5 | +3.2% | +13.6% | 99.7 / 108.5 | 165.6 / 173.1 | -2.9% | +12.4% | 178.0 / 173.3 |
| Same ×8 | prestarted | First | 234.2 / 237.2 | 5.3 / 2.7 | +1.0% | +1.6% | 230.2 / 233.3 | 280.0 / 287.5 | +1.8% | +3.5% | 140.3 / 137.6 |
| Same ×8 | prestarted | 1–8 | 108.0 / 106.7 | 6.3 / 4.2 | -0.3% | -2.1% | 104.1 / 102.7 | 173.1 / 172.5 | -1.5% | +0.7% | 182.6 / 176.9 |
| Same ×28 | fresh | First | 275.5 / 271.2 | 7.6 / 1.6 | -0.3% | -2.8% | 272.5 / 268.5 | 312.5 / 315.0 | +1.6% | +0.0% | 141.8 / 142.1 |
| Same ×28 | fresh | 1–8 | 110.3 / 106.2 | 4.1 / 5.0 | +5.0% | -11.6% | 105.9 / 102.1 | 180.0 / 166.2 | +3.0% | -16.9% | 187.3 / 180.0 |
| Same ×28 | fresh | 9–28 | 116.6 / 123.6 | 6.3 / 9.2 | +7.4% | +4.6% | 113.0 / 119.3 | 198.8 / 205.0 | +3.8% | +2.5% | 214.5 / 215.4 |
| Same ×28 | prestarted | First | 240.7 / 235.2 | 5.0 / 5.4 | -5.4% | +0.8% | 236.5 / 231.2 | 285.0 / 297.5 | +3.5% | +5.3% | 143.7 / 142.9 |
| Same ×28 | prestarted | 1–8 | 108.4 / 109.6 | 4.5 / 5.9 | -0.9% | +3.1% | 104.1 / 105.7 | 175.0 / 171.2 | -1.5% | -2.8% | 177.6 / 176.2 |
| Same ×28 | prestarted | 9–28 | 123.6 / 123.0 | 7.6 / 6.6 | -0.6% | -0.3% | 119.7 / 118.9 | 208.8 / 206.2 | -1.2% | -1.2% | 216.3 / 214.1 |
| Same ×52 | fresh | First | 270.6 / 269.0 | 2.5 / 4.0 | +0.9% | -2.1% | 267.9 / 266.4 | 320.0 / 315.0 | -3.1% | +0.0% | 139.5 / 139.0 |
| Same ×52 | fresh | 1–8 | 112.4 / 108.3 | 5.7 / 4.0 | -2.3% | -4.9% | 108.5 / 104.0 | 183.8 / 170.0 | -5.7% | -9.1% | 174.5 / 172.3 |
| Same ×52 | fresh | 9–28 | 121.3 / 122.1 | 5.2 / 6.6 | -2.8% | +4.4% | 117.1 / 118.0 | 205.0 / 203.8 | -2.4% | +1.2% | 214.0 / 205.6 |
| Same ×52 | fresh | 29–52 | 121.1 / 123.8 | 6.3 / 6.1 | -0.9% | +5.6% | 117.0 / 119.6 | 207.5 / 207.5 | -4.7% | +4.9% | 219.8 / 212.9 |
| Same ×52 | prestarted | First | 232.7 / 238.4 | 4.9 / 4.0 | +1.7% | +3.1% | 228.6 / 234.5 | 280.0 / 292.5 | +5.4% | +3.6% | 141.6 / 140.7 |
| Same ×52 | prestarted | 1–8 | 103.0 / 105.8 | 2.0 / 3.6 | +3.6% | +1.7% | 99.2 / 101.8 | 163.8 / 178.8 | +7.5% | +10.9% | 178.5 / 179.9 |
| Same ×52 | prestarted | 9–28 | 124.9 / 123.0 | 5.8 / 4.9 | -3.2% | +0.4% | 120.6 / 118.8 | 206.2 / 203.8 | -5.7% | +3.9% | 210.7 / 209.1 |
| Same ×52 | prestarted | 29–52 | 123.7 / 125.0 | 6.4 / 6.9 | +2.6% | -0.4% | 119.6 / 120.7 | 215.0 / 217.5 | +1.2% | +1.2% | 225.8 / 218.9 |
| Quiet ×8 | fresh | First | 342.1 / 374.9 | 32.5 / 30.6 | +3.8% | +15.5% | 338.8 / 371.2 | 503.8 / 506.2 | +2.6% | -1.4% | 112.0 / 113.1 |
| Quiet ×8 | fresh | 1–8 | 110.3 / 98.8 | 6.3 / 6.9 | -8.3% | -12.5% | 106.4 / 94.6 | 181.2 / 154.4 | -16.3% | -13.3% | 135.6 / 127.8 |
| Quiet ×8 | prestarted | First | 296.7 / 311.2 | 29.3 / 26.1 | +9.3% | +0.2% | 292.5 / 307.1 | 406.2 / 413.8 | +8.6% | -4.9% | 111.8 / 113.4 |
| Quiet ×8 | prestarted | 1–8 | 113.1 / 101.5 | 5.5 / 5.4 | -5.3% | -14.9% | 109.0 / 97.2 | 185.0 / 163.1 | -9.0% | -14.5% | 135.5 / 127.4 |
| Quiet ×52 | fresh | First | 382.9 / 379.2 | 8.3 / 33.4 | +6.0% | -8.5% | 379.9 / 376.5 | 570.0 / 557.5 | +0.8% | -5.5% | 111.1 / 113.1 |
| Quiet ×52 | fresh | 1–8 | 111.8 / 98.1 | 6.7 / 3.7 | -15.7% | -8.8% | 107.8 / 94.1 | 177.5 / 162.5 | -11.3% | -5.6% | 135.0 / 127.5 |
| Quiet ×52 | fresh | 9–28 | 122.5 / 110.1 | 5.6 / 4.6 | -8.1% | -12.1% | 118.3 / 105.7 | 202.5 / 186.2 | -5.1% | -10.8% | 162.5 / 147.3 |
| Quiet ×52 | fresh | 29–52 | 121.4 / 114.0 | 4.3 / 5.9 | -3.3% | -8.8% | 117.0 / 109.7 | 212.5 / 193.8 | -8.2% | -9.4% | 179.0 / 170.6 |
| Quiet ×52 | prestarted | First | 341.9 / 368.6 | 32.7 / 23.4 | -6.4% | +22.3% | 337.5 / 364.4 | 462.5 / 472.5 | -2.3% | +6.2% | 112.1 / 113.9 |
| Quiet ×52 | prestarted | 1–8 | 112.1 / 100.6 | 5.9 / 5.7 | -6.8% | -13.8% | 108.6 / 96.6 | 186.2 / 161.2 | -11.5% | -15.5% | 137.1 / 129.1 |
| Quiet ×52 | prestarted | 9–28 | 122.3 / 104.7 | 5.4 / 6.9 | -10.8% | -17.9% | 117.9 / 100.6 | 207.5 / 180.0 | -11.9% | -14.6% | 161.1 / 146.3 |
| Quiet ×52 | prestarted | 29–52 | 118.4 / 115.7 | 4.5 / 4.1 | -1.4% | -3.1% | 114.1 / 111.1 | 202.5 / 195.0 | +0.0% | -7.1% | 177.2 / 173.0 |
| Q8 check ×8 | fresh | First | 272.7 / 270.2 | 3.0 / 2.4 | -2.5% | +0.7% | 269.4 / 266.7 | 313.8 / 315.0 | -0.8% | +1.6% | 139.6 / 141.6 |
| Q8 check ×8 | fresh | 1–8 | 109.2 / 106.0 | 5.2 / 4.4 | -3.4% | -2.3% | 105.0 / 102.3 | 173.1 / 170.0 | -3.0% | -0.7% | 177.0 / 175.1 |
| Q8 check ×8 | prestarted | First | 231.1 / 232.5 | 6.1 / 3.8 | +0.9% | +0.3% | 227.2 / 228.4 | 275.0 / 278.8 | +1.8% | +0.9% | 140.9 / 139.5 |
| Q8 check ×8 | prestarted | 1–8 | 111.0 / 111.2 | 6.1 / 6.2 | +2.5% | -2.0% | 107.1 / 107.2 | 173.1 / 176.2 | +3.0% | +0.7% | 178.0 / 175.1 |
| Change ×8 | fresh | First | 457.7 / 491.2 | 32.2 / 37.0 | +10.3% | +3.9% | 453.9 / 487.5 | 635.0 / 713.8 | +7.6% | +18.3% | 110.0 / 110.6 |
| Change ×8 | fresh | 1–8 | 132.4 / 118.8 | 11.6 / 12.1 | -7.1% | -13.4% | 128.5 / 114.6 | 203.1 / 182.5 | -6.8% | -13.5% | 136.2 / 127.9 |
| Change ×8 | prestarted | First | 498.9 / 382.7 | 47.9 / 53.9 | -14.0% | -31.2% | 494.6 / 378.5 | 713.8 / 493.8 | -24.1% | -36.7% | 110.8 / 110.9 |
| Change ×8 | prestarted | 1–8 | 127.2 / 127.8 | 16.1 / 20.8 | +1.0% | -0.2% | 123.3 / 123.5 | 200.6 / 186.2 | -8.6% | -5.7% | 135.6 / 128.4 |
| Change ×28 | fresh | First | 422.5 / 521.3 | 18.6 / 79.7 | -5.0% | +56.8% | 419.5 / 517.9 | 637.5 / 727.5 | -5.9% | +36.7% | 107.9 / 110.0 |
| Change ×28 | fresh | 1–8 | 141.1 / 117.4 | 23.1 / 11.8 | -12.7% | -20.6% | 137.5 / 113.0 | 217.5 / 181.2 | -10.0% | -22.3% | 136.3 / 127.0 |
| Change ×28 | fresh | 9–28 | 135.2 / 117.8 | 9.3 / 8.6 | -11.1% | -14.6% | 130.6 / 113.5 | 221.2 / 201.2 | -7.9% | -10.2% | 161.7 / 147.9 |
| Change ×28 | prestarted | First | 398.2 / 431.2 | 2.1 / 50.9 | -10.1% | +28.6% | 393.3 / 427.0 | 522.5 / 570.0 | -14.3% | +36.1% | 108.9 / 109.7 |
| Change ×28 | prestarted | 1–8 | 157.1 / 121.0 | 32.0 / 13.8 | -26.3% | -19.6% | 153.2 / 116.6 | 243.8 / 182.5 | -26.5% | -23.7% | 136.1 / 127.2 |
| Change ×28 | prestarted | 9–28 | 136.9 / 119.0 | 8.7 / 7.4 | -3.3% | -22.1% | 132.7 / 114.5 | 235.0 / 196.2 | -6.7% | -25.3% | 168.0 / 144.7 |
| Change ×52 | fresh | First | 478.4 / 404.0 | 35.0 / 17.7 | -20.0% | -9.6% | 475.4 / 400.9 | 615.0 / 545.0 | -9.6% | -13.5% | 108.6 / 110.0 |
| Change ×52 | fresh | 1–8 | 121.5 / 108.4 | 9.5 / 10.7 | -3.0% | -18.2% | 117.6 / 104.6 | 188.8 / 177.5 | +2.7% | -14.5% | 135.0 / 126.4 |
| Change ×52 | fresh | 9–28 | 131.3 / 113.5 | 6.2 / 6.4 | -14.9% | -12.2% | 126.8 / 109.0 | 217.5 / 192.5 | -12.2% | -10.7% | 159.1 / 145.6 |
| Change ×52 | fresh | 29–52 | 122.2 / 122.4 | 7.4 / 5.3 | -1.3% | +1.7% | 117.7 / 117.7 | 208.8 / 207.5 | -1.2% | +0.0% | 176.7 / 168.1 |
| Change ×52 | prestarted | First | 374.6 / 390.0 | 46.3 / 9.7 | +14.4% | -5.4% | 370.7 / 386.0 | 580.0 / 580.0 | +29.3% | -19.3% | 110.4 / 111.3 |
| Change ×52 | prestarted | 1–8 | 128.2 / 108.6 | 13.1 / 10.3 | -15.9% | -14.7% | 124.3 / 105.0 | 205.0 / 181.2 | -20.2% | -1.3% | 136.0 / 125.0 |
| Change ×52 | prestarted | 9–28 | 131.6 / 119.4 | 9.4 / 8.2 | -13.9% | -4.3% | 127.9 / 115.2 | 215.0 / 193.8 | -17.6% | -1.2% | 161.8 / 150.5 |
| Change ×52 | prestarted | 29–52 | 113.3 / 123.3 | 5.2 / 5.1 | +17.0% | +1.2% | 109.2 / 118.9 | 190.0 / 198.8 | +9.6% | +0.0% | 176.2 / 173.1 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Quiet control ×8 | First | 296.6 / 288.8 | 447.5 / 410.0 | 22.0 / 22.0 | 10.0 / 9.9 | 15.1 / 15.8 | 62.9 / 62.8 |
| Quiet control ×8 | 1–8 | 117.7 / 112.9 | 189.4 / 180.6 | 19.0 / 19.0 | 10.0 / 10.0 | 13.9 / 13.6 | 7.1 / 7.3 |
| Same ×8 | First | 237.9 / 243.4 | 290.0 / 291.2 | 22.0 / 22.0 | 9.6 / 9.6 | 15.9 / 15.9 | 61.5 / 62.2 |
| Same ×8 | 1–8 | 109.6 / 106.0 | 170.0 / 166.2 | 19.1 / 19.0 | 10.0 / 10.0 | 14.0 / 13.5 | 6.1 / 5.8 |
| Same ×28 | First | 244.0 / 243.1 | 292.5 / 295.0 | 22.0 / 22.0 | 10.0 / 9.5 | 15.2 / 17.0 | 63.8 / 62.1 |
| Same ×28 | 1–8 | 111.2 / 106.3 | 173.8 / 171.2 | 19.0 / 19.0 | 10.0 / 10.0 | 13.9 / 13.9 | 3.6 / 7.6 |
| Same ×28 | 9–28 | 121.4 / 122.5 | 200.0 / 200.0 | 19.0 / 19.0 | 10.0 / 10.0 | 9.4 / 10.3 | 26.0 / 24.4 |
| Same ×52 | First | 250.8 / 250.7 | 307.5 / 297.5 | 22.0 / 22.0 | 10.2 / 9.8 | 16.8 / 15.5 | 67.9 / 63.2 |
| Same ×52 | 1–8 | 110.6 / 108.5 | 171.2 / 170.0 | 19.0 / 19.0 | 10.0 / 10.0 | 13.5 / 13.9 | 5.4 / 4.0 |
| Same ×52 | 9–28 | 118.7 / 116.8 | 198.8 / 190.0 | 19.0 / 18.9 | 10.0 / 10.0 | 10.5 / 11.4 | 23.7 / 21.7 |
| Same ×52 | 29–52 | 116.9 / 126.4 | 202.5 / 216.2 | 19.0 / 19.0 | 10.0 / 10.0 | 7.8 / 7.8 | 28.5 / 31.6 |
| Quiet ×8 | First | 306.9 / 333.6 | 426.2 / 472.5 | 22.0 / 24.3 | 9.8 / 2.0 | 15.4 / 8.9 | 66.3 / 69.4 |
| Quiet ×8 | 1–8 | 111.7 / 98.9 | 181.2 / 158.1 | 19.0 / 20.2 | 10.0 / 2.4 | 13.7 / 4.6 | 4.7 / 5.6 |
| Quiet ×52 | First | 335.8 / 288.8 | 485.0 / 447.5 | 22.0 / 24.3 | 10.0 / 2.0 | 15.9 / 9.6 | 66.6 / 64.4 |
| Quiet ×52 | 1–8 | 107.2 / 98.6 | 170.0 / 160.0 | 19.0 / 20.2 | 10.0 / 2.4 | 13.1 / 4.4 | 4.4 / 7.6 |
| Quiet ×52 | 9–28 | 122.2 / 108.8 | 205.0 / 182.5 | 18.9 / 20.1 | 10.0 / 2.1 | 10.8 / 3.7 | 34.1 / 24.0 |
| Quiet ×52 | 29–52 | 122.1 / 119.5 | 206.2 / 200.0 | 19.0 / 20.1 | 10.0 / 2.0 | 8.1 / 3.3 | 29.4 / 28.8 |
| Q8 check ×8 | First | 237.5 / 242.5 | 287.5 / 291.2 | 22.0 / 22.0 | 10.0 / 10.0 | 15.6 / 16.0 | 61.7 / 62.8 |
| Q8 check ×8 | 1–8 | 105.8 / 106.4 | 171.9 / 165.6 | 19.0 / 19.0 | 10.0 / 10.0 | 13.4 / 13.4 | 10.7 / 5.0 |
| Change ×8 | First | 443.2 / 413.6 | 637.5 / 587.5 | 22.0 / 24.3 | 10.0 / 2.0 | 15.9 / 9.2 | 69.7 / 69.2 |
| Change ×8 | 1–8 | 141.5 / 122.8 | 216.9 / 187.5 | 19.1 / 20.2 | 10.0 / 2.4 | 14.4 / 4.9 | 17.1 / 5.5 |
| Change ×28 | First | 408.9 / 431.5 | 605.0 / 580.0 | 22.0 / 24.3 | 10.0 / 2.0 | 15.8 / 9.8 | 67.5 / 73.4 |
| Change ×28 | 1–8 | 144.3 / 122.8 | 230.0 / 187.5 | 19.0 / 20.3 | 10.0 / 2.4 | 14.5 / 5.0 | 16.1 / 8.2 |
| Change ×28 | 9–28 | 125.4 / 114.4 | 203.8 / 190.0 | 18.9 / 20.1 | 10.0 / 2.0 | 11.2 / 3.6 | 34.5 / 23.8 |
| Change ×52 | First | 392.8 / 426.9 | 515.0 / 597.5 | 22.0 / 24.3 | 10.0 / 2.0 | 17.2 / 8.5 | 67.6 / 68.2 |
| Change ×52 | 1–8 | 127.3 / 114.2 | 192.5 / 187.5 | 18.9 / 20.2 | 10.0 / 2.4 | 14.4 / 4.9 | 6.6 / 8.9 |
| Change ×52 | 9–28 | 127.8 / 119.6 | 206.2 / 201.2 | 19.0 / 20.1 | 10.0 / 2.0 | 11.4 / 3.9 | 24.8 / 28.9 |
| Change ×52 | 29–52 | 127.7 / 118.2 | 216.2 / 200.0 | 19.0 / 20.1 | 10.0 / 2.0 | 8.6 / 3.4 | 30.4 / 33.9 |

## Focused comparisons

In the single-query SF 0.1 comparison, warm time fell 14.9% and 6.8% against identical-wheel movement of 2.7% in each order. The median profile recorded 10 / 2 Gen2 collections, 11.65 / 4.46 ms of pauses and 18.74 / 19.88 MiB allocated across worker threads. Cold rose 62.8 ms. At SF 0.25 the 16-call comparison improved 10.3% and 6.9%, with Gen2 falling from 23 to 6. Process CPU was almost flat and the candidate allocated 1.9 MiB more. The shorter SF 0.25 comparison did not separate from both controls.

Q3 lost 14.8% and 7.1% beside Q21. Isolating Q3 gave 34.6 / 34.5 ms warm with 3.6 ms MAD on both. Cold was still higher by 72.0 ms. None of these Q3 runs used the new reader. Retest startup at lower machine load.

Noise and control pairs use A / AA. Other pairs use A / B. At SF 0.1 run Q21 and Q3 together with 20 warm calls and four profiles, reversing query order as well as wheel order. Then run Q21 alone with 32 and five, Q3 alone with 64 and six. Mid and quarter pairs use SF 0.25 with Q21 alone, first 12 and three, then 16 and four.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h3smallnoise | 21 | 114.5 / 115.3 | 6.9 / 10.6 | -1.2% | +2.7% | 277.0 / 274.1 | 114.2 / 115.0 | 0.1 / 0.1 | 191.5 / 199.4 | 53.3 / 56.7 | 10.5 / 9.8 |
| h3smallnoise | 3 | 29.1 / 29.4 | 1.7 / 1.3 | +2.0% | +0.4% | 183.9 / 189.8 | 28.7 / 29.1 | 0.1 / 0.1 | 62.2 / 58.6 | 36.5 / 36.9 | 9.1 / 8.3 |
| h3keyssmall | 21 | 125.0 / 118.9 | 11.8 / 12.5 | -6.4% | -3.2% | 441.0 / 435.8 | 124.7 / 118.6 | 0.1 / 0.1 | 205.5 / 181.2 | 48.1 / 41.0 | 13.4 / 6.7 |
| h3keyssmall | 3 | 36.4 / 40.4 | 3.9 / 6.8 | +14.8% | +7.1% | 360.3 / 499.0 | 36.1 / 40.1 | 0.1 / 0.1 | 62.7 / 64.7 | 38.4 / 39.7 | 8.8 / 10.5 |
| h3midnoise | 21 | 325.8 / 339.0 | 32.1 / 25.8 | +4.5% | +3.6% | 443.5 / 451.3 | 325.4 / 338.7 | 0.1 / 0.1 | 593.6 / 601.7 | 124.6 / 134.5 | 23.3 / 25.1 |
| h3keysmid | 21 | 359.1 / 347.5 | 30.2 / 24.9 | -1.9% | -4.6% | 671.3 / 637.4 | 358.7 / 347.1 | 0.1 / 0.1 | 606.3 / 608.5 | 115.3 / 113.1 | 25.7 / 16.8 |
| h3singlecontrol | 21 | 130.0 / 126.5 | 9.7 / 9.9 | -2.7% | -2.7% | 479.0 / 486.2 | 129.7 / 126.2 | 0.1 / 0.1 | 220.3 / 208.5 | 50.8 / 51.3 | 11.6 / 10.8 |
| h3single | 21 | 124.0 / 110.5 | 8.5 / 10.3 | -14.9% | -6.8% | 467.6 / 530.4 | 123.7 / 110.3 | 0.1 / 0.1 | 220.2 / 185.9 | 57.4 / 41.4 | 13.7 / 6.7 |
| h3quartercontrol | 21 | 372.7 / 370.9 | 30.1 / 24.9 | -2.4% | +1.4% | 671.6 / 673.6 | 372.3 / 370.5 | 0.1 / 0.1 | 576.5 / 536.2 | 125.2 / 111.9 | 29.1 / 26.1 |
| h3quarter | 21 | 369.9 / 338.0 | 24.0 / 25.6 | -10.3% | -6.9% | 758.5 / 600.8 | 369.6 / 337.7 | 0.1 / 0.1 | 550.4 / 549.0 | 118.7 / 108.2 | 25.0 / 19.3 |
| h3threenoise | 3 | 34.0 / 34.5 | 3.5 / 3.3 | +6.3% | -3.5% | 341.1 / 376.0 | 33.6 / 34.1 | 0.1 / 0.1 | 68.2 / 64.0 | 41.6 / 37.6 | 7.4 / 8.1 |
| h3three | 3 | 34.6 / 34.5 | 3.6 / 3.6 | -0.3% | -0.0% | 324.3 / 396.3 | 34.3 / 34.2 | 0.1 / 0.1 | 74.2 / 68.7 | 41.1 / 39.5 | 8.2 / 7.9 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h3smallnoise | 21 | 18.7 / 18.7 | 18.2 / 18.2 | 13.2 / 12.5 | 9.0 / 9.5 | 224.4 / 230.8 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 623 |
| h3smallnoise | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 7.1 / 6.0 | 5.0 / 3.5 | 224.3 / 234.8 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h3keyssmall | 21 | 18.7 / 19.9 | 18.2 / 19.5 | 11.4 / 5.1 | 10.0 / 2.0 | 180.1 / 169.0 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 623 |
| h3keyssmall | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 7.2 / 6.8 | 4.0 / 4.0 | 166.5 / 185.2 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h3midnoise | 21 | 53.8 / 53.7 | 52.4 / 52.4 | 22.0 / 29.5 | 24.0 / 24.0 | 235.2 / 249.9 | 4.9 / 4.9 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 770 |
| h3keysmid | 21 | 53.8 / 55.6 | 52.4 / 54.7 | 24.4 / 19.6 | 24.0 / 6.0 | 198.0 / 204.9 | 4.9 / 4.9 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 768 |
| h3singlecontrol | 21 | 18.7 / 18.7 | 18.2 / 18.2 | 11.7 / 10.8 | 10.0 / 10.0 | 194.4 / 189.8 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 611 |
| h3single | 21 | 18.7 / 19.9 | 18.2 / 19.5 | 11.7 / 4.5 | 10.0 / 2.0 | 199.0 / 180.6 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 624 |
| h3quartercontrol | 21 | 53.7 / 53.7 | 52.4 / 52.4 | 31.1 / 24.3 | 23.0 / 23.0 | 205.7 / 206.6 | 4.9 / 4.9 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 768 |
| h3quarter | 21 | 53.7 / 55.6 | 52.4 / 54.7 | 25.6 / 21.7 | 23.0 / 6.0 | 209.7 / 206.3 | 4.9 / 4.9 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 771 |
| h3threenoise | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 7.3 / 6.9 | 4.0 / 4.0 | 199.0 / 205.2 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 622 |
| h3three | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 7.4 / 7.2 | 4.0 / 4.0 | 198.8 / 193.2 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 632 |

Time to schema is inside the first pull. See [decoder metrics](../../docs/operations.md) for the scope of the new counter. Pair rows are a subset of decoder rows. The baseline lacks this counter. Both versions read the same number of batches and rows, including repeated scans, and performed the same distinct and spill work.

| Pair | Cold schema | Cold pull | Warm schema | Right pair rows | Decoded rows | Tracked B | Pair replay rows | Spill written B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h3smallnoise | 74.45 / 73.38 | 276.07 / 273.15 | 3.70 / 3.68 | – | 1952741 | 3,221,176 / 3,221,176 | 917427 | 10029544 |
| h3keyssmall | 105.94 / 96.63 | 440.07 / 434.94 | 3.16 / 3.23 | 1801716 | 1952741 | 3,221,176 / 3,221,176 | 917427 | 10029544 |
| h3midnoise | 74.54 / 75.53 | 442.55 / 450.39 | 6.90 / 5.22 | – | 4876262 | 5,102,544 / 5,102,544 | 2359106 | 25806688 |
| h3keysmid | 91.86 / 116.65 | 670.45 / 636.49 | 7.51 / 5.80 | 4498737 | 4876262 | 5,102,544 / 5,102,544 | 2359106 | 25806688 |
| h3singlecontrol | 90.23 / 90.68 | 478.08 / 485.44 | 3.37 / 3.27 | – | 1952741 | 3,221,176 / 3,221,176 | 917427 | 10029544 |
| h3single | 93.44 / 131.11 | 466.48 / 529.54 | 3.35 / 3.65 | 1801716 | 1952741 | 3,221,176 / 3,221,176 | 917427 | 10029544 |
| h3quartercontrol | 87.87 / 96.61 | 670.75 / 672.64 | 6.42 / 6.49 | – | 4876262 | 5,102,544 / 5,102,544 | 2359106 | 25806688 |
| h3quarter | 90.47 / 103.81 | 757.79 / 599.81 | 6.19 / 5.78 | 4498737 | 4876262 | 5,102,544 / 5,102,544 | 2359106 | 25806688 |

## Diagnostic traces

In separate local builds, listen to the runtime GC event stream with an `EventListener` on `Microsoft-Windows-DotNETRuntime`, keyword 1, verbose level. Capture one SF 0.1 worker process per version including a first action, two warm actions and one profile. Sum byte arguments of `IncreaseMemoryPressure` and `DecreaseMemoryPressure`. Count `GCStart_V2` events at depth 2 and record the reason code. Pressure is a sum of notifications across the worker lifetime. It does not measure live memory or prove why each individual collection ran.

| Diagnostic | Added pressure MiB | Removed pressure MiB | Gen2 starts | Gen2 with reason 7 |
| --- | --- | --- | --- | --- |
| A | 169.34 | 169.34 | 41 | 41 |
| B | 41.05 | 41.04 | 10 | 10 |

Measure the driver separately on CPUs 0–3. Enable operator profiling on the timed executions in these diagnostic builds only. Read Linux thread CPU via `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` on entry to and exit from each [operator frame](../../src/RePark/Execution/OperatorProfiler.cs). Pause the parent counter during nested calls. Add subintervals around [pair input and replay](../../src/RePark/Operators/Distinct/IntegerPairSort.cs) and [width choice, append and sort](../../src/RePark/Operators/Distinct/ClusteredPairSpill.cs). Time replay iterator advances, excluding the consumer. Append excludes nested sort. Other count work excludes all the named subintervals.

Average the per-session medians for first and calls 1–8 across three sessions of 8, 28 and 52 warm calls, calls 9–28 across two and 29–52 across one. Late covers 379,809 pairs and All covers 600,572. This is a small diagnostic sample, with instrumentation overhead and no reader-thread CPU. The join is the largest measured driver stage in every window. Width selection stays below one millisecond combined in the warm windows. These temporary probes are absent from the installed comparison wheels.

| Driver CPU ms | First | 1–8 | 9–28 | 29–52 |
| --- | --- | --- | --- | --- |
| Final aggregate | 14.84 / 14.07 | 0.09 / 0.08 | 0.11 / 0.09 | 0.11 / 0.12 |
| Join chain | 84.22 / 77.72 | 35.03 / 32.95 | 49.90 / 48.56 | 51.62 / 53.28 |
| Late pair scan | 20.86 / 24.13 | 6.36 / 7.31 | 7.05 / 8.26 | 8.17 / 8.03 |
| All pair scan | 2.51 / 2.22 | 2.43 / 2.31 | 2.59 / 2.36 | 2.40 / 2.32 |
| Mask replay scan | 7.53 / 9.07 | 4.50 / 4.33 | 4.97 / 5.02 | 5.71 / 5.50 |
| Orders scan | 7.47 / 7.13 | 1.77 / 1.75 | 2.03 / 2.17 | 2.30 / 2.33 |
| Late copy into pairs | 5.44 / 4.38 | 1.03 / 1.13 | 1.02 / 1.03 | 1.02 / 1.01 |
| Late choose width | 2.07 / 2.00 | 0.36 / 0.36 | 0.33 / 0.32 | 0.30 / 0.29 |
| Late sort | 4.19 / 4.37 | 2.71 / 3.02 | 2.64 / 2.71 | 2.65 / 2.68 |
| Late append excluding sort | 7.98 / 8.88 | 3.44 / 3.20 | 3.37 / 3.34 | 3.19 / 3.06 |
| Late read and reduce | 10.54 / 9.09 | 4.24 / 4.93 | 5.09 / 4.57 | 4.26 / 4.29 |
| Late other count work | 11.84 / 12.75 | 3.47 / 3.65 | 3.84 / 3.68 | 4.30 / 4.43 |
| All copy into pairs | 1.57 / 1.51 | 1.56 / 1.56 | 1.56 / 1.53 | 1.53 / 1.51 |
| All choose width | 0.56 / 0.54 | 0.57 / 0.56 | 0.55 / 0.53 | 0.51 / 0.51 |
| All sort | 5.39 / 5.36 | 5.41 / 5.47 | 5.48 / 5.45 | 5.45 / 5.43 |
| All append excluding sort | 4.86 / 5.13 | 5.71 / 5.11 | 5.68 / 5.32 | 5.48 / 5.11 |
| All read and reduce | 7.77 / 7.78 | 7.75 / 8.21 | 8.00 / 7.53 | 7.93 / 7.75 |
| All other count work | 3.04 / 2.88 | 3.09 / 2.84 | 3.31 / 2.99 | 3.22 / 3.31 |

## Correctness checks

The [reader tests](../../tests/RePark.Tests/ParquetPairReadTests.cs) compare ordinary and parallel reads with required, nullable and all-null data, extreme signed values, partial groups, non-aligned batch sizes, early close, cancellation, retained slices, buffer padding and a tight memory fallback. The results include checks with profiling disabled.

A separate installed-wheel test used 98,323 rows with zero-based index `i`, 8,195-row Parquet groups and 8,192-byte data pages. Set `d = 0` or `2^40` for wide keys. Write Int64 `k = d + floor(i/7)`, Int64 `v = (i % 7) % 3 - d` with null at multiples of 13, Date32 `a = i % 365` with null at multiples of 23 and Date32 `b = i % 365 + int(i % 5 != 0)`. Test clustered, wide, a penultimate key reset to zero without dictionary encoding, and null keys at multiples of 29. Run both with and without the date predicate.

```sql
SELECT k, count(*) AS n
FROM (SELECT DISTINCT k, v FROM fact WHERE b > a) x
GROUP BY k HAVING count(*) > 1
```

For each file compare one and four readers with 1,537-row batches, four execution lanes, 4,096 state rows, 64 MiB and disposable spill. Check two materializations and a profile per configuration. All 16 configurations matched a map of key to distinct values, including a null as one distinct tuple member. The date predicate kept 75,238 rows. There were 14,046 groups, or 14,047 with nullable keys. Schema, spill runs and spill writes agreed within each pair. The spill directory emptied each time.

## All 22 queries

Run both orders at SF 0.1 with three warm actions and one profile per session. Every reference answer, output schema and input hash matched. All profiles released tracked state, queue and spill. Spill runs, bytes written and peak spill matched per query. **Only bounded Q21 used the pair reader.** The totals sum individual query measurements. Use these short sessions to select follow-ups.

### Serial

Warm total was 1,302.59 / 1,302.55 ms and cold 6,817.79 / 6,661.92 ms. Peak tracked memory was 58.46 MiB on both. Peak worker RSS was 148.13 / 140.46 MiB and the largest sampled process tree was 630.35 MiB.

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 89.11 / 84.94 | 11.49 / 9.52 | -10.8% | +1.7% | 252.94 / 337.91 | 66.47 / 66.82 | 0.46 / 0.46 |
| 2 | 19.47 / 21.17 | 0.62 / 2.28 | +1.3% | +16.9% | 265.05 / 268.27 | 18.78 / 19.74 | 6.09 / 6.09 |
| 3 | 52.27 / 64.17 | 4.92 / 4.42 | +23.8% | +21.7% | 331.72 / 282.28 | 42.23 / 42.61 | 15.15 / 15.15 |
| 4 | 31.39 / 35.52 | 1.98 / 5.82 | +21.8% | +5.0% | 304.21 / 274.55 | 29.13 / 28.31 | 7.35 / 7.35 |
| 5 | 46.34 / 48.79 | 1.37 / 6.69 | -21.9% | +39.4% | 292.98 / 296.74 | 46.24 / 46.09 | 3.58 / 3.58 |
| 6 | 60.42 / 54.71 | 16.00 / 8.24 | +20.7% | -35.3% | 230.45 / 216.28 | 29.60 / 29.05 | 0.24 / 0.24 |
| 7 | 59.79 / 55.65 | 12.23 / 6.55 | -15.5% | +5.0% | 377.67 / 309.39 | 49.00 / 48.18 | 12.71 / 12.71 |
| 8 | 98.74 / 72.30 | 14.05 / 16.13 | -29.7% | -23.4% | 360.63 / 311.99 | 59.47 / 62.20 | 5.39 / 5.39 |
| 9 | 86.52 / 82.25 | 8.97 / 12.84 | +9.0% | -18.3% | 406.12 / 417.47 | 72.51 / 71.25 | 7.61 / 7.61 |
| 10 | 114.44 / 109.30 | 42.41 / 28.78 | +24.2% | -24.4% | 407.03 / 416.35 | 69.15 / 67.87 | 12.89 / 12.89 |
| 11 | 45.20 / 59.83 | 10.74 / 17.35 | +96.8% | -9.2% | 260.05 / 278.13 | 70.69 / 32.72 | 3.70 / 3.70 |
| 12 | 51.06 / 53.48 | 2.53 / 5.80 | +1.6% | +7.7% | 291.76 / 324.89 | 48.77 / 57.49 | 1.84 / 1.85 |
| 13 | 81.69 / 79.61 | 22.53 / 20.05 | -9.4% | +6.2% | 222.80 / 226.83 | 46.33 / 48.26 | 8.75 / 8.75 |
| 14 | 53.07 / 56.71 | 8.46 / 15.16 | -6.9% | +19.2% | 274.33 / 298.03 | 35.91 / 40.21 | 1.67 / 1.67 |
| 15 | 29.59 / 39.22 | 1.55 / 7.18 | +35.7% | +28.4% | 280.34 / 250.71 | 27.56 / 26.63 | 2.81 / 2.80 |
| 16 | 31.47 / 18.63 | 11.45 / 4.45 | -45.9% | -35.4% | 280.82 / 241.88 | 12.96 / 14.69 | 2.89 / 2.89 |
| 17 | 60.42 / 70.09 | 1.93 / 6.80 | +29.3% | +3.7% | 325.78 / 296.08 | 61.58 / 68.35 | 18.78 / 18.77 |
| 18 | 58.32 / 65.70 | 6.57 / 12.88 | +13.3% | +12.1% | 295.52 / 320.33 | 49.87 / 48.55 | 22.95 / 22.95 |
| 19 | 80.96 / 74.94 | 5.45 / 5.55 | -15.8% | +1.4% | 316.18 / 289.58 | 69.83 / 71.11 | 2.53 / 2.53 |
| 20 | 48.95 / 52.96 | 6.07 / 10.19 | +13.6% | +2.3% | 367.87 / 349.02 | 44.22 / 46.51 | 12.18 / 12.19 |
| 21 | 68.72 / 67.60 | 0.80 / 3.73 | -0.7% | -2.5% | 364.59 / 349.69 | 69.20 / 68.82 | 29.83 / 29.82 |
| 22 | 34.64 / 34.95 | 1.08 / 0.89 | +4.9% | -2.8% | 308.94 / 305.50 | 35.62 / 35.81 | 6.80 / 6.80 |

### Bounded

Warm total was 1,801.27 / 1,947.92 ms, **8.1% slower**. Cold total was 8,182.64 / 8,332.09 ms. The sum of profile CPU medians was 2,599.89 / 2,479.61 ms. Peak worker RSS was 162.92 / 162.36 MiB and the largest sampled process tree was 633.45 MiB. Both builds peaked at 8.45 MiB tracked, 3.25 MiB queued, and 4.93 MiB spill.

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 82.07 / 54.62 | 27.80 / 5.38 | -33.4% | -33.6% | 374.71 / 353.79 | 107.83 / 141.42 | 0.58 / 0.54 |
| 2 | 87.46 / 97.52 | 22.53 / 14.77 | +1.4% | +24.4% | 366.04 / 365.43 | 87.28 / 151.11 | 15.32 / 15.31 |
| 3 | 50.76 / 45.41 | 15.91 / 13.77 | +19.0% | -26.3% | 321.09 / 452.48 | 59.68 / 78.19 | 4.12 / 4.36 |
| 4 | 34.17 / 44.74 | 5.61 / 8.19 | +45.7% | +15.5% | 261.79 / 289.89 | 57.71 / 58.66 | 1.11 / 1.09 |
| 5 | 55.05 / 79.65 | 10.53 / 17.29 | +47.3% | +41.8% | 418.36 / 458.17 | 92.17 / 104.48 | 6.43 / 6.55 |
| 6 | 53.62 / 35.64 | 5.50 / 9.39 | -26.7% | -40.3% | 309.06 / 275.02 | 50.63 / 53.02 | 0.29 / 0.29 |
| 7 | 64.74 / 85.85 | 10.26 / 11.57 | +65.7% | +7.3% | 333.01 / 425.32 | 90.05 / 100.63 | 5.03 / 5.14 |
| 8 | 73.37 / 81.72 | 18.29 / 16.45 | +34.4% | -5.9% | 359.41 / 405.03 | 71.41 / 82.62 | 4.39 / 4.51 |
| 9 | 132.30 / 155.98 | 8.29 / 20.93 | +22.4% | +12.8% | 596.64 / 474.58 | 242.52 / 190.89 | 15.48 / 15.67 |
| 10 | 131.50 / 140.66 | 14.03 / 32.94 | +18.9% | -1.0% | 532.64 / 410.86 | 204.32 / 194.24 | 11.23 / 11.23 |
| 11 | 74.98 / 62.88 | 12.85 / 15.25 | -15.0% | -17.1% | 303.45 / 296.40 | 58.42 / 53.06 | 4.20 / 4.20 |
| 12 | 72.23 / 52.87 | 12.97 / 6.32 | +3.8% | -43.4% | 380.89 / 333.92 | 155.17 / 88.89 | 1.40 / 1.21 |
| 13 | 96.40 / 101.36 | 16.72 / 4.12 | +16.1% | -4.3% | 287.48 / 327.61 | 228.46 / 161.28 | 26.28 / 26.25 |
| 14 | 70.88 / 60.30 | 12.10 / 11.83 | -8.0% | -20.1% | 295.69 / 324.65 | 54.80 / 88.86 | 3.55 / 3.74 |
| 15 | 45.67 / 67.35 | 8.95 / 37.34 | +97.3% | +20.0% | 328.19 / 321.30 | 50.18 / 47.80 | 3.28 / 3.28 |
| 16 | 71.68 / 102.37 | 12.92 / 16.29 | +66.5% | +26.5% | 306.86 / 393.91 | 127.48 / 118.68 | 8.30 / 8.16 |
| 17 | 83.32 / 79.44 | 6.65 / 15.07 | -2.2% | -6.8% | 356.11 / 386.64 | 121.31 / 102.56 | 2.41 / 2.39 |
| 18 | 174.24 / 196.55 | 21.43 / 13.85 | +12.3% | +13.3% | 440.29 / 487.17 | 255.63 / 251.70 | 6.38 / 6.55 |
| 19 | 80.19 / 102.71 | 13.44 / 27.41 | +56.2% | -1.0% | 398.63 / 399.95 | 116.95 / 123.92 | 2.63 / 2.60 |
| 20 | 64.11 / 63.91 | 11.61 / 15.05 | +13.2% | -13.4% | 407.38 / 399.83 | 98.37 / 79.05 | 9.12 / 9.14 |
| 21 | 157.81 / 164.78 | 22.21 / 36.47 | -1.7% | +11.2% | 492.22 / 417.33 | 183.26 / 166.19 | 19.25 / 19.88 |
| 22 | 44.74 / 71.61 | 8.88 / 23.46 | +44.4% | +77.1% | 312.68 / 332.82 | 86.26 / 42.35 | 7.08 / 7.03 |

## Regression checks

Repeat every two-order loss and Q3, Q8, Q9, Q10, Q14 and Q21. Serial uses 16 warm calls and three profiles. Bounded uses 12 and three. Control compares A / AA, Change compares A / B.

In serial, Q3, Q17 and Q21 still lost in both orders. Each had at least one order inside the magnitude of the unchanged-wheel movement. In bounded mode Q3, Q9, Q16 and Q22 lost in both orders. The Q3 and Q9 losses exceeded their controls in both orders, although Q3 was flat in isolation. Q9 moved from 125.00 to 137.04 ms despite lower CPU in the separate profiles. Q16 and Q22 each had at least one order within the control movement. Repeat those queries on quiet cores. The bounded Q21 change split by order. The other short bounded losses did not repeat in both orders. There is no evidence for a suite-wide speedup.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | MAD | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 2 | +2.4% | -4.8% | +1.2% | -1.1% | 16.96 / 16.97 | 0.91 / 1.32 | 252.51 / 179.06 | 16.85 / 16.56 | 6.09 / 6.09 |
| Serial | 3 | +2.1% | -1.3% | +0.3% | +0.5% | 36.91 / 37.07 | 0.74 / 0.88 | 243.73 / 264.82 | 39.40 / 38.60 | 15.15 / 15.15 |
| Serial | 4 | -3.7% | +2.2% | +0.6% | -1.3% | 24.61 / 24.52 | 0.50 / 0.37 | 198.03 / 214.28 | 26.87 / 26.50 | 7.35 / 7.35 |
| Serial | 8 | -3.2% | -0.3% | -2.2% | -0.6% | 52.52 / 51.76 | 0.61 / 0.38 | 248.21 / 256.65 | 54.53 / 54.15 | 5.38 / 5.38 |
| Serial | 9 | -1.8% | +0.9% | -0.8% | +0.5% | 64.32 / 64.21 | 1.02 / 0.80 | 303.17 / 273.70 | 65.14 / 64.69 | 7.61 / 7.61 |
| Serial | 10 | +1.4% | +6.2% | -0.4% | +0.5% | 56.18 / 56.20 | 0.77 / 1.08 | 288.38 / 304.97 | 58.49 / 59.18 | 12.89 / 12.89 |
| Serial | 12 | -1.1% | +1.1% | -1.3% | +1.8% | 43.80 / 43.92 | 1.38 / 1.46 | 228.32 / 269.11 | 42.85 / 44.01 | 1.84 / 1.84 |
| Serial | 14 | -0.3% | +4.8% | -0.4% | -2.7% | 32.21 / 31.71 | 0.92 / 0.55 | 240.50 / 209.72 | 33.52 / 33.46 | 1.67 / 1.67 |
| Serial | 15 | -4.6% | -0.4% | +0.2% | -2.1% | 22.11 / 21.89 | 0.88 / 0.61 | 241.34 / 192.87 | 23.55 / 23.94 | 2.80 / 2.80 |
| Serial | 17 | -3.7% | +3.0% | +2.9% | +1.0% | 53.98 / 55.03 | 1.78 / 2.20 | 257.50 / 225.61 | 54.07 / 54.87 | 18.77 / 18.78 |
| Serial | 18 | +3.2% | +2.6% | +4.2% | -2.5% | 43.19 / 43.56 | 2.71 / 2.53 | 255.25 / 235.53 | 47.77 / 42.10 | 22.95 / 22.95 |
| Serial | 20 | -4.2% | +1.6% | +0.5% | -2.0% | 39.82 / 39.52 | 1.47 / 1.44 | 217.63 / 275.93 | 39.60 / 39.94 | 12.18 / 12.18 |
| Serial | 21 | -2.1% | +3.1% | +0.7% | +3.4% | 61.11 / 62.37 | 2.31 / 2.40 | 291.59 / 273.55 | 61.82 / 62.44 | 29.83 / 29.83 |
| Bounded | 2 | -16.1% | +4.6% | +31.3% | -11.8% | 78.13 / 85.10 | 14.05 / 11.20 | 307.17 / 311.99 | 95.52 / 97.34 | 15.29 / 15.30 |
| Bounded | 3 | -12.8% | +0.3% | +22.7% | +2.7% | 30.02 / 33.68 | 2.48 / 2.60 | 258.94 / 281.19 | 57.46 / 61.83 | 4.12 / 4.12 |
| Bounded | 4 | +33.2% | -1.4% | -10.0% | -2.1% | 25.90 / 24.29 | 3.17 / 2.93 | 239.49 / 248.37 | 48.62 / 51.09 | 1.06 / 1.06 |
| Bounded | 5 | -19.3% | -17.9% | -23.7% | -14.2% | 58.28 / 47.25 | 10.80 / 4.81 | 277.27 / 296.89 | 111.77 / 113.56 | 6.43 / 6.43 |
| Bounded | 7 | +13.7% | -3.0% | -3.6% | +7.5% | 42.03 / 42.66 | 5.36 / 5.45 | 325.52 / 267.70 | 73.99 / 81.00 | 4.90 / 4.91 |
| Bounded | 8 | +13.4% | +2.2% | -12.7% | -4.6% | 45.94 / 41.84 | 5.62 / 2.97 | 356.03 / 302.26 | 78.54 / 74.50 | 4.39 / 4.39 |
| Bounded | 9 | +0.7% | +3.1% | +15.0% | +3.8% | 125.00 / 137.04 | 13.64 / 15.11 | 381.52 / 404.98 | 223.82 / 189.90 | 15.47 / 15.47 |
| Bounded | 10 | -13.5% | +30.2% | +4.0% | -8.7% | 121.24 / 118.85 | 17.98 / 18.88 | 408.29 / 376.27 | 194.47 / 203.53 | 11.23 / 11.24 |
| Bounded | 14 | +2.1% | -2.5% | -17.1% | +8.1% | 47.68 / 45.15 | 6.94 / 4.29 | 222.79 / 224.26 | 50.86 / 47.80 | 3.56 / 3.56 |
| Bounded | 15 | +20.7% | +25.6% | -12.5% | -4.1% | 21.80 / 19.94 | 2.81 / 2.64 | 236.10 / 224.20 | 43.07 / 39.82 | 3.28 / 3.28 |
| Bounded | 16 | +23.9% | -8.4% | +22.1% | +3.0% | 79.40 / 89.40 | 13.94 / 10.23 | 235.27 / 236.74 | 96.55 / 104.69 | 8.15 / 8.16 |
| Bounded | 18 | +32.4% | -32.7% | -4.4% | +2.8% | 173.69 / 172.52 | 33.76 / 26.48 | 357.14 / 318.10 | 322.34 / 220.09 | 6.36 / 6.38 |
| Bounded | 21 | +9.4% | -1.8% | +1.9% | -20.8% | 115.32 / 103.69 | 9.56 / 8.83 | 392.78 / 397.80 | 181.11 / 176.78 | 18.68 / 19.88 |
| Bounded | 22 | -9.3% | -6.3% | +17.0% | +3.0% | 47.51 / 52.26 | 9.45 / 9.98 | 271.95 / 287.47 | 51.44 / 71.95 | 7.03 / 7.03 |

## Verification and reproduction

Passed 118 focused tests, all 4,450 Release .NET tests, the native Iceberg installation check and 2,784 installed-wheel Python tests. The focused run included the new reader, key ranges, filtered and typed distinct, clustered pairs, decoder metrics and Parquet reuse. Use the [reader test class](../../tests/RePark.Tests/ParquetPairReadTests.cs) for the seven new cases. The supervisor recorded at least 92 GiB available RAM, 52 GiB free on tmpfs and 83 GiB effective free on the checkout volume across the overnight run through this checkpoint. The host swap-out counter stayed flat.

Use the [RAM-backed setup and study function](overnight-reader-widths.md#reproduce) with `run_checked`, the [sweep function](early-spill-selection.md#verification-and-reproduction) and distinct installed interpreters P, A, AA and B. Set the supervisor floors to 60 GiB available RAM and 32 GiB free on **each** volume, sampling every 250 ms. Use executable private tmpfs for all build, input, output and spill paths. Choose allowed physical cores on your machine. Use fresh result paths.

```bash
cpus=(20 21 22 23)
study h3smallnoise "$A" "$AA" .1 20 4 21,3 3,21
study h3keyssmall "$A" "$B" .1 20 4 21,3 3,21
study h3singlecontrol "$A" "$AA" .1 32 5 21 21
study h3single "$A" "$B" .1 32 5 21 21
study h3threenoise "$A" "$AA" .1 64 6 3 3
study h3three "$A" "$B" .1 64 6 3 3
cpus=(24 25 26 27)
study h3midnoise "$A" "$AA" .25 12 3 21 21
study h3keysmid "$A" "$B" .25 12 3 21 21
study h3quartercontrol "$A" "$AA" .25 16 4 21 21
study h3quarter "$A" "$B" .25 16 4 21 21
cpus=(14)
sweep h3keysserial serial "$A" "$B" 3 1 all all
cpus=(28 29 30 31)
sweep h3keysbounded bounded "$A" "$B" 3 1 all all
cpus=(14)
sweep h3sctrl serial "$A" "$AA" 16 3 2,3,4,8,9,10,12,14,15,17,18,20,21 21,20,18,17,15,14,12,10,9,8,4,3,2
sweep h3scheck serial "$A" "$B" 16 3 2,3,4,8,9,10,12,14,15,17,18,20,21 21,20,18,17,15,14,12,10,9,8,4,3,2
cpus=(28 29 30 31)
sweep h3bctrl bounded "$A" "$AA" 12 3 2,3,4,5,7,8,9,10,14,15,16,18,21,22 22,21,18,16,15,14,10,9,8,7,5,4,3,2
sweep h3bcheck bounded "$A" "$B" 12 3 2,3,4,5,7,8,9,10,14,15,16,18,21,22 22,21,18,16,15,14,10,9,8,7,5,4,3,2
```

Use this separate driver for the first-action tables. Run the final repeats sequentially after other workloads finish.

```bash
sessions() {
    local tag=$1 left=$2 right=$3 warm=$4 runs=$5 i=0 py
    for py in "$left" "$right" "$right" "$left" "$right" "$left" "$left" "$right"; do
        i=$((i + 1))
        run_checked "$tag-$i" taskset -c 16-19 "$py" -m tools.benchmarks.tpch_cold_actions \
            --query 21 --scale-factor .1 --runs "$runs" --warm-repeats "$warm" \
            --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
            --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
            --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
            --output "$scratch/$tag-$i.json"
    done
}
sessions same8 "$A" "$AA" 8 2
sessions prior8 "$P" "$A" 8 2
sessions same28 "$A" "$AA" 28 1
sessions same52 "$A" "$AA" 52 1
sessions change8 "$A" "$B" 8 2
sessions change28 "$A" "$B" 28 1
sessions change52 "$A" "$B" 52 1
sessions quiet-control "$A" "$AA" 8 2
sessions quiet "$A" "$B" 8 2
sessions quiet52 "$A" "$B" 52 1
```
