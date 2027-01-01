# Ownership when a left membership build overflows

A spill-enabled semi, anti or proven-unique key-only inner join can try to buffer its left input. If that prefix grows too large, the join builds the right side and replays the left prefix before advancing the original cursor. On the previous engine the prefix lost its reservation during the right build. The replay iterator was also the only owner responsible for closing the cursor. If the right build failed or yielded no keys, replay might never start.

The [join](../../src/RePark/Operators/Joins/JoinSpill.cs) now [owns the buffer and cursor](../../src/RePark/Operators/Joins/LeftExistenceJoin.cs) until transfer or cleanup. On fallback it drops the lookup, retains the charge for buffered data and reserves the batch that crossed the threshold. A shared backing buffer counts once and stays charged until the last view transfers. A query that cannot hold the prefix within its byte limit can now fail with `StateLimitException`. The row limits and join order remain unchanged.

## Reproducing the defect

Use the [seven lifetime tests](../../tests/RePark.Tests/LeftExistenceLifetimeTests.cs) against A with only that test file added, then run the same tests against B. Set 4,096 state rows and a 64 MiB budget. Each of four left batches has 512 rows with an Int32 key and 257 bytes of text per row. At 1,024 buffered rows, batch three forces fallback. The tests observe the right build, the number of times each page is disposed, the lifetime of the source iterator, output values, spill files and final resource counters.

| Path | Failure on A | Required behavior |
| --- | --- | --- |
| Empty right, right error or right cancellation | The left cursor stayed open. | Close the cursor once and dispose every pending batch even if replay never starts. |
| Left cancellation on batch three | The page that triggered cancellation was left open. | Take ownership before checking cancellation. |
| Pressure before batch three | No state limit error. | Refuse the pending batch if the remaining space cannot hold it after dropping the key map. |
| Stop after one output or read to completion | Zero bytes held for the prefix during the right build. | Charge at least 394,752 bytes of text and release all tracked state. Preserve duplicate rows. |

All seven failed on A. They passed on B. The synthetic quota test reserves all but 1,024 bytes of the query's remaining allowance before yielding the third batch. The source releases this temporary pressure on disposal.

## Q21 measurements

Keep the ownership correction. Q21 now reports an extra 390,752 bytes at peak at SF 0.1 and 390,040 bytes at SF 0.25. Those pages were already live. Worker allocation stayed at 19.9 and 55.6 MiB respectively. The join order, replay counts, runs, bytes written and peak live spill matched across all profiles.

At SF 0.1, warm time changed from 102.8 to 103.0 ms, with the orders split. The first SF 0.25 comparison was slower in both orders, from 301.1 to 323.3 ms. Forward rose 10.5% against a 3.3% control. Reverse rose 4.3% against a 10.4% control. Profile CPU and join self time rose by 24.6 and 19.5 ms respectively, while the cold action moved from 410.0 to 408.0 ms.

Treat the SF 0.25 warm result as an open regression check. Two longer comparisons failed before all legs finished. The first native crash occurred in DuckDB 2.0.0's `JoinHashTable::InsertHashes`. The retry stopped in the Python reference query. Both used one DuckDB thread and four RePark lanes. Exclude both attempts and their unchanged-wheel control. The [follow-up](#follow-up-at-sf-025) uses the action driver to compute the reference once per leg, then time 32 warm calls on each worker. The ownership fix makes no speed claim.

Use the [same host, dependencies and generated inputs](overnight-reader-widths.md#inputs-and-method). A and AA are two installations of the previous engine, unchanged in `ea2c143`. B includes the ownership fix. All builds, inputs and spills were local and RAM-backed with loopback-only data tests.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `c7890c3` | `1d9625f0a5fc2e0b301b5b33f4536cf9bd2f3d3f1f97ff9f49d2645cd73cf7e1` |
| B | `7778792` | `c570de8799d1fe1bab3d5ac1ae25e7102e72db26c9266550625ea87803b3f739` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| SF 0.25 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| SF 0.25 supplier | 2,500 rows | `20c4c589d098954c095575f225df172acd7955eadac567dba272f99e1af11a0d` |

Run four execution lanes and readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Use SF 0.1 with 32 warm actions and five profiles and SF 0.25 with 16 warm actions and four profiles. All focused and mixed bounded matrices used four reference threads. Compare A / AA for each control and A / B for the change. F and R alternate the installations in opposite orders, left-right-right-left and right-left-left-right. Positive changes are slower on the right.

Cold is the average first action across four sessions per side. Warm is the mean of the session medians. MAD averages the median absolute deviations within each session. Times are milliseconds. First pull includes schema time and Python measures result conversion. CPU, JIT, decoder and wait are separate profiles. Decoder time sums across readers. Join self time and allocation are exclusive to the driving thread. Key rows and probes count compact replay.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h6smallctrl | 21 | 98.6 / 100.3 | 9.3 / 7.5 | +5.8% | -2.2% | 260.7 / 262.8 | 98.3 / 100.0 | 0.1 / 0.1 | 179.9 / 189.1 | 42.6 / 42.7 | 6.9 / 7.1 |
| h6small | 21 | 102.8 / 103.0 | 9.0 / 6.9 | +1.3% | -0.9% | 264.5 / 258.0 | 102.5 / 102.7 | 0.1 / 0.1 | 194.9 / 185.0 | 42.4 / 41.1 | 6.7 / 6.4 |
| h6midctrl | 21 | 293.6 / 313.6 | 33.0 / 37.9 | +3.3% | +10.4% | 411.7 / 416.9 | 293.3 / 313.3 | 0.1 / 0.1 | 587.5 / 595.8 | 109.6 / 110.7 | 15.3 / 16.8 |
| h6mid | 21 | 301.1 / 323.3 | 24.7 / 24.9 | +10.5% | +4.3% | 410.0 / 408.0 | 300.8 / 323.0 | 0.1 / 0.1 | 521.3 / 545.9 | 115.4 / 111.6 | 18.3 / 16.1 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h6smallctrl | 21 | 19.9 / 19.9 | 19.5 / 19.5 | 3.8 / 4.3 | 2.0 / 2.0 | 242.3 / 241.8 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 624 |
| h6small | 21 | 19.9 / 19.9 | 19.5 / 19.5 | 4.2 / 3.9 | 2.0 / 2.0 | 244.3 / 236.5 | 3.1 / 3.4 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 619 |
| h6midctrl | 21 | 55.6 / 55.6 | 54.7 / 54.7 | 19.3 / 18.4 | 6.0 / 6.0 | 266.6 / 258.6 | 4.9 / 4.9 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 769 |
| h6mid | 21 | 55.6 / 55.6 | 54.7 / 54.7 | 20.1 / 18.3 | 7.0 / 6.0 | 264.6 / 254.7 | 4.9 / 5.2 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 768 |

| Pair | Cold schema | Cold pull | Join self | Join alloc MiB | JIT | Tracked peak B | Key rows | Probes | Runs | Written B | Peak spill B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h6smallctrl | 71.28 / 71.22 | 259.81 / 261.95 | 48.58 / 49.26 | 8.53 / 8.53 | 0.00 / 0.00 | 3,221,176 / 3,221,176 | 162,314 | 8,833 | 52 | 10,029,544 | 3,721,504 |
| h6small | 72.55 / 70.26 | 263.65 / 257.09 | 50.81 / 49.54 | 8.53 / 8.53 | 0.00 / 0.00 | 3,221,176 / 3,611,928 | 162,314 | 8,833 | 52 | 10,029,544 | 3,721,504 |
| h6midctrl | 73.71 / 73.64 | 410.78 / 415.96 | 182.00 / 185.61 | 29.47 / 29.48 | 83.00 / 109.98 | 5,102,544 / 5,102,544 | 84,540 | 2,066 | 56 | 25,806,688 | 8,409,400 |
| h6mid | 73.32 / 74.99 | 409.11 / 406.98 | 153.91 / 173.44 | 29.47 / 29.48 | 49.98 / 61.42 | 5,102,544 / 5,492,584 | 84,540 | 2,066 | 56 | 25,806,688 | 8,409,400 |

## Generated membership checks

On B, compare `compact_key_join=False` and `True` across 96 combinations. For each integer width write two Parquet inputs. Use 512-row left groups, 1,024-row right groups, four execution lanes and readers, batches of 512, 4,096 state rows, a 64 MiB memory budget and 1 GiB spill. Use zero-based row numbers and an offset of 0 for Int32 or 2⁴² for Int64.

- The left input has 1,537 rows. Add `(i % 317) - 150` to the offset. Set every 31st key and every 43rd payload to null starting at row zero. Use `i % 97` copies of é for the payload, with 4,097 copies at index 1,024. Include the original index in the output.
- The right input has 14,336 rows. Add `2 * (i % d) - 152` to the offset and null every 41st key. Use 315 for d in the resident case and 6,503 for spill. For the empty case filter the right input to negative row numbers.
- Filter the left input to each length, run semi and anti joins and compare every key and payload by row number with an independent Python set of non-null keys. Require identical schemas, empty spill directories and zero outstanding tracked memory, queued bytes and spill after every profile.

Cells show disabled / enabled maxima over the two widths. The resident build has 315 distinct keys. At 1,024 left rows it can still use the left buffer, and at 1,025 it switches to the right compact set. An empty filtered right input can be pruned before probing. The C# tests force the empty input after fallback.

| Right | Left rows | Join | Output rows | Compact build | Compact probe | Tracked B | Runs | Written B | Peak spill B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none | 1011 | semi | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1011 | anti | 1,011 / 1,011 | 0 / 0 | 0 / 1,011 | 393,592 / 393,592 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1024 | semi | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1024 | anti | 1,024 / 1,024 | 0 / 0 | 0 / 1,024 | 398,056 / 398,056 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1025 | semi | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1025 | anti | 1,025 / 1,025 | 0 / 0 | 0 / 1,025 | 411,368 / 411,368 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1537 | semi | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| none | 1537 | anti | 1,537 / 1,537 | 0 / 0 | 0 / 1,537 | 426,856 / 426,856 | 0 / 0 | 0 / 0 | 0 / 0 |
| resident | 1011 | semi | 490 / 490 | 0 / 0 | 0 / 0 | 967,296 / 122,312 | 16 / 0 | 178,720 / 0 | 178,720 / 0 |
| resident | 1011 | anti | 521 / 521 | 0 / 0 | 0 / 0 | 901,568 / 122,312 | 16 / 0 | 236,896 / 0 | 236,896 / 0 |
| resident | 1024 | semi | 496 / 496 | 0 / 0 | 0 / 0 | 967,296 / 122,312 | 16 / 0 | 179,392 / 0 | 179,392 / 0 |
| resident | 1024 | anti | 528 / 528 | 0 / 0 | 0 / 0 | 901,568 / 122,312 | 16 / 0 | 238,368 / 0 | 238,368 / 0 |
| resident | 1025 | semi | 496 / 496 | 0 / 315 | 0 / 1,025 | 967,296 / 339,400 | 16 / 0 | 179,392 / 0 | 179,392 / 0 |
| resident | 1025 | anti | 529 / 529 | 0 / 315 | 0 / 1,025 | 901,568 / 358,912 | 16 / 0 | 246,848 / 0 | 246,848 / 0 |
| resident | 1537 | semi | 746 / 746 | 0 / 315 | 0 / 1,537 | 967,296 / 386,176 | 16 / 0 | 210,880 / 0 | 210,880 / 0 |
| resident | 1537 | anti | 791 / 791 | 0 / 315 | 0 / 1,537 | 901,568 / 405,688 | 16 / 0 | 308,360 / 0 | 308,360 / 0 |
| spill | 1011 | semi | 490 / 490 | 0 / 0 | 0 / 0 | 1,138,272 / 122,312 | 16 / 0 | 178,784 / 0 | 178,784 / 0 |
| spill | 1011 | anti | 521 / 521 | 0 / 0 | 0 / 0 | 1,138,272 / 122,312 | 16 / 0 | 236,960 / 0 | 236,960 / 0 |
| spill | 1024 | semi | 496 / 496 | 0 / 0 | 0 / 0 | 1,138,272 / 122,312 | 16 / 0 | 179,456 / 0 | 179,456 / 0 |
| spill | 1024 | anti | 528 / 528 | 0 / 0 | 0 / 0 | 1,138,272 / 122,312 | 16 / 0 | 238,432 / 0 | 238,432 / 0 |
| spill | 1025 | semi | 496 / 496 | 0 / 0 | 0 / 0 | 1,138,272 / 1,138,272 | 16 / 16 | 179,456 / 178,624 | 179,456 / 178,624 |
| spill | 1025 | anti | 529 / 529 | 0 / 0 | 0 / 0 | 1,138,272 / 1,138,272 | 16 / 16 | 246,912 / 246,080 | 246,912 / 246,080 |
| spill | 1537 | semi | 746 / 746 | 0 / 0 | 0 / 0 | 1,138,272 / 1,138,272 | 16 / 16 | 210,944 / 210,112 | 210,944 / 210,112 |
| spill | 1537 | anti | 791 / 791 | 0 / 0 | 0 / 0 | 1,138,272 / 1,138,272 | 16 / 16 | 308,424 / 307,592 | 308,424 / 307,592 |

## All 22 queries

Compare A / B in both orders at SF 0.1 with three warm actions and one profile per leg. Serial uses one reader and one execution lane with spill disabled. The bounded limits match the focused study. These short suites ran on separate cores alongside other correctness and build jobs. Treat them as a screen for regressions.

The serial sum of warm times moved from 970.75 to 973.56 ms. Q13, Q14 and Q15 were slower in both orders. The bounded warm sum fell from 1,254.69 to 1,232.85 ms. Q4, Q13, Q15 and Q22 were slower in both orders. Q21 in bounded mode was the only query with a change in peak tracked bytes. Spill and join filter counts matched.

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 71.45 / 65.10 | 0.13 / 0.50 | -14.9% | -1.9% | 221.50 / 194.42 | 67.03 / 65.74 | 0.46 / 0.46 |
| 2 | 19.23 / 18.45 | 0.64 / 0.60 | -8.0% | +0.0% | 187.60 / 181.00 | 19.26 / 20.08 | 6.09 / 6.09 |
| 3 | 40.55 / 39.92 | 0.68 / 0.64 | +1.4% | -4.3% | 258.66 / 215.86 | 41.87 / 40.93 | 15.15 / 15.15 |
| 4 | 26.24 / 26.55 | 0.17 / 0.53 | +2.9% | -0.5% | 187.58 / 178.09 | 28.20 / 28.04 | 7.35 / 7.35 |
| 5 | 42.53 / 43.66 | 3.61 / 2.23 | +10.0% | -5.4% | 214.12 / 200.75 | 40.46 / 39.57 | 3.58 / 3.58 |
| 6 | 28.38 / 31.07 | 0.43 / 2.37 | +26.7% | -6.3% | 171.10 / 160.08 | 28.13 / 27.51 | 0.24 / 0.24 |
| 7 | 46.46 / 46.08 | 0.36 / 1.07 | +3.6% | -5.0% | 238.21 / 225.95 | 46.76 / 45.89 | 12.71 / 12.71 |
| 8 | 56.19 / 56.09 | 1.09 / 1.35 | +0.4% | -0.7% | 229.40 / 288.26 | 56.65 / 56.12 | 5.39 / 5.39 |
| 9 | 68.81 / 67.84 | 2.42 / 1.41 | -4.6% | +1.9% | 264.73 / 261.91 | 69.50 / 70.39 | 7.62 / 7.61 |
| 10 | 61.96 / 61.43 | 1.27 / 1.13 | +0.4% | -2.1% | 253.19 / 238.63 | 62.10 / 61.71 | 12.89 / 12.89 |
| 11 | 27.98 / 30.93 | 2.95 / 3.71 | +25.4% | -3.3% | 183.93 / 182.35 | 22.20 / 21.59 | 3.70 / 3.70 |
| 12 | 46.89 / 45.87 | 0.62 / 0.92 | -1.7% | -2.6% | 203.79 / 204.35 | 46.67 / 46.21 | 1.84 / 1.84 |
| 13 | 46.12 / 53.34 | 0.94 / 5.71 | +27.0% | +4.1% | 149.95 / 145.66 | 46.21 / 46.52 | 8.75 / 8.75 |
| 14 | 34.90 / 35.79 | 0.50 / 0.90 | +3.3% | +1.8% | 191.31 / 189.45 | 34.72 / 34.58 | 1.67 / 1.67 |
| 15 | 24.25 / 28.20 | 0.29 / 2.89 | +29.8% | +2.6% | 168.89 / 174.74 | 25.45 / 26.12 | 2.80 / 2.81 |
| 16 | 13.29 / 13.36 | 1.54 / 0.77 | -1.7% | +2.7% | 175.27 / 175.98 | 12.26 / 12.73 | 2.89 / 2.89 |
| 17 | 59.05 / 55.74 | 1.21 / 1.02 | -7.4% | -3.7% | 214.05 / 225.77 | 61.17 / 59.74 | 18.77 / 18.78 |
| 18 | 49.15 / 46.54 | 1.52 / 1.50 | -6.9% | -3.6% | 211.73 / 214.32 | 44.25 / 45.20 | 22.95 / 22.95 |
| 19 | 64.48 / 64.30 | 0.82 / 0.81 | -1.6% | +1.0% | 204.47 / 208.11 | 65.86 / 65.81 | 2.53 / 2.53 |
| 20 | 44.60 / 43.79 | 1.08 / 1.65 | -7.1% | +3.7% | 200.23 / 215.28 | 44.94 / 44.86 | 12.18 / 12.18 |
| 21 | 64.95 / 66.01 | 0.87 / 2.25 | -2.0% | +5.2% | 254.57 / 266.56 | 63.33 / 64.71 | 29.83 / 29.82 |
| 22 | 33.30 / 33.49 | 0.53 / 0.13 | -2.5% | +3.6% | 174.54 / 185.27 | 34.11 / 34.41 | 6.80 / 6.80 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 60.26 / 51.20 | 5.10 / 1.81 | -19.7% | -10.2% | 229.63 / 181.72 | 121.62 / 103.27 | 0.54 / 0.54 |
| 2 | 67.57 / 66.97 | 6.30 / 5.79 | -6.4% | +6.2% | 260.99 / 214.76 | 76.94 / 79.92 | 15.34 / 15.31 |
| 3 | 39.84 / 29.36 | 8.23 / 1.04 | -39.0% | -5.8% | 245.47 / 197.12 | 54.91 / 54.79 | 4.12 / 4.12 |
| 4 | 22.91 / 27.62 | 1.92 / 3.51 | +9.9% | +32.6% | 207.36 / 178.02 | 48.12 / 51.20 | 1.11 / 1.06 |
| 5 | 57.32 / 47.56 | 11.44 / 5.27 | -26.9% | -4.6% | 207.85 / 198.30 | 85.22 / 74.38 | 6.43 / 6.44 |
| 6 | 23.97 / 24.94 | 3.60 / 0.74 | -1.0% | +10.5% | 169.43 / 154.18 | 39.16 / 41.44 | 0.29 / 0.34 |
| 7 | 39.74 / 37.92 | 3.17 / 1.82 | -0.1% | -8.8% | 212.49 / 206.39 | 70.14 / 64.19 | 5.02 / 5.14 |
| 8 | 43.95 / 41.70 | 2.21 / 4.19 | -15.7% | +10.0% | 241.16 / 220.16 | 65.44 / 67.25 | 4.63 / 4.39 |
| 9 | 96.48 / 93.26 | 11.59 / 9.07 | -15.6% | +9.6% | 266.36 / 246.44 | 153.41 / 207.08 | 12.58 / 12.59 |
| 10 | 89.02 / 83.77 | 5.75 / 4.29 | -3.3% | -8.4% | 242.43 / 233.64 | 141.69 / 133.58 | 11.23 / 11.22 |
| 11 | 53.35 / 45.12 | 5.30 / 3.98 | -16.1% | -14.8% | 184.14 / 188.44 | 56.39 / 56.08 | 4.24 / 4.20 |
| 12 | 44.79 / 45.90 | 3.33 / 4.22 | +13.6% | -7.5% | 203.86 / 198.54 | 85.09 / 72.03 | 1.31 / 1.21 |
| 13 | 68.54 / 76.80 | 3.43 / 16.05 | +13.3% | +10.4% | 177.43 / 184.58 | 114.77 / 96.48 | 26.30 / 26.25 |
| 14 | 48.79 / 46.50 | 6.86 / 5.35 | -9.6% | -0.7% | 187.49 / 200.24 | 45.59 / 39.56 | 3.64 / 3.55 |
| 15 | 19.98 / 27.60 | 0.79 / 4.83 | +51.7% | +22.8% | 163.52 / 169.22 | 37.91 / 40.81 | 3.28 / 3.35 |
| 16 | 57.08 / 63.28 | 3.81 / 7.35 | +21.1% | -1.2% | 201.45 / 201.39 | 70.34 / 62.30 | 8.30 / 8.15 |
| 17 | 52.20 / 53.86 | 3.12 / 4.08 | +24.0% | -14.9% | 198.45 / 185.27 | 96.83 / 89.87 | 2.39 / 2.44 |
| 18 | 123.77 / 126.40 | 19.07 / 7.68 | +15.0% | -12.6% | 243.06 / 241.53 | 172.82 / 243.11 | 6.55 / 6.46 |
| 19 | 58.23 / 54.13 | 3.43 / 0.99 | -12.6% | -1.1% | 197.66 / 200.61 | 112.60 / 104.57 | 2.59 / 2.63 |
| 20 | 49.89 / 44.36 | 4.07 / 4.05 | -0.4% | -20.3% | 201.76 / 216.86 | 64.46 / 73.19 | 9.13 / 9.11 |
| 21 | 99.19 / 97.11 | 7.78 / 8.97 | +0.6% | -4.7% | 269.78 / 279.12 | 145.28 / 163.69 | 19.88 / 19.88 |
| 22 | 37.81 / 47.50 | 4.51 / 2.87 | +10.6% | +44.4% | 183.93 / 180.72 | 39.18 / 40.17 | 7.03 / 7.03 |

## Regression checks

Repeat Q3, Q8, Q9 and Q21 plus every query with a two-order slowdown or a change in peak tracked bytes, spill or compact replay rows. Reverse query and installation order. Use 16 serial and 12 bounded warm actions, followed by three profiles.

None of the slower serial queries lost in both orders on repeat. Bounded Q4, Q15 and Q22 split by order. Bounded Q13 rose from 65.60 to 68.92 ms against a control that varied by +54.9% and −8.5%. Bounded Q9 rose from 108.51 to 121.52 ms. Its profile CPU increased from 159.88 to 216.20 ms. The Q9 forward change exceeded the control and the reverse change did not. Bounded Q21 had −5.5% and −0.1% changes, both smaller than their controls.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | MAD | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 3 | -1.2% | -0.9% | -2.7% | -1.2% | 37.14 / 36.41 | 0.57 / 0.42 | 200.00 / 200.53 | 38.69 / 39.33 | 15.15 / 15.15 |
| Serial | 8 | -1.7% | -2.7% | +0.1% | -0.3% | 52.01 / 51.94 | 0.41 / 0.47 | 213.68 / 208.22 | 54.61 / 53.70 | 5.39 / 5.39 |
| Serial | 9 | -0.4% | -2.1% | +0.4% | -0.5% | 64.20 / 64.17 | 0.81 / 0.53 | 229.87 / 229.57 | 64.53 / 64.60 | 7.61 / 7.61 |
| Serial | 13 | +0.8% | -2.5% | +0.7% | -2.1% | 42.72 / 42.42 | 1.00 / 1.03 | 139.82 / 139.08 | 44.20 / 43.97 | 8.75 / 8.75 |
| Serial | 14 | +0.5% | -2.3% | -0.6% | -1.8% | 31.92 / 31.54 | 0.42 / 0.31 | 180.82 / 181.54 | 33.36 / 33.30 | 1.67 / 1.67 |
| Serial | 15 | +0.1% | +0.1% | +0.6% | -0.4% | 22.04 / 22.06 | 0.36 / 0.43 | 165.03 / 169.78 | 23.76 / 23.58 | 2.80 / 2.80 |
| Serial | 21 | +0.6% | -1.0% | -0.6% | +1.4% | 60.63 / 60.88 | 1.51 / 1.36 | 244.82 / 244.16 | 61.99 / 61.44 | 29.83 / 29.83 |
| Bounded | 3 | -1.2% | -25.4% | -0.7% | -5.7% | 28.46 / 27.53 | 1.61 / 1.89 | 191.08 / 183.95 | 57.16 / 54.74 | 4.12 / 4.12 |
| Bounded | 4 | -3.3% | -24.6% | +10.8% | -9.8% | 23.94 / 23.93 | 2.75 / 2.13 | 174.75 / 177.19 | 49.76 / 55.91 | 1.06 / 1.06 |
| Bounded | 8 | -3.3% | -5.5% | +8.6% | -0.1% | 36.18 / 37.71 | 1.57 / 2.84 | 216.85 / 206.69 | 74.90 / 68.64 | 4.39 / 4.39 |
| Bounded | 9 | +6.0% | +7.5% | +19.9% | +5.1% | 108.51 / 121.52 | 12.59 / 11.57 | 245.14 / 245.22 | 159.88 / 216.20 | 12.58 / 12.58 |
| Bounded | 13 | +54.9% | -8.5% | +2.4% | +8.5% | 65.60 / 68.92 | 6.76 / 10.59 | 179.91 / 183.55 | 104.15 / 107.69 | 26.25 / 26.25 |
| Bounded | 15 | +3.7% | -10.8% | -0.9% | +6.4% | 18.11 / 18.58 | 1.44 / 1.36 | 164.78 / 157.59 | 40.52 / 38.26 | 3.28 / 3.28 |
| Bounded | 21 | -7.8% | -5.1% | -5.5% | -0.1% | 101.48 / 98.58 | 4.19 / 3.59 | 267.32 / 270.27 | 163.65 / 166.94 | 19.88 / 19.88 |
| Bounded | 22 | -30.7% | -3.8% | +37.8% | -6.6% | 40.78 / 46.00 | 3.97 / 8.65 | 180.14 / 177.09 | 51.39 / 51.26 | 7.03 / 7.03 |

### Bounded Q9 and Q13

Both queries were slower in both orders of the longer comparison. The repeat ran after the other jobs finished. Use 32 warm actions and five profiles, with Q9 first and then Q13 first. Neither query used a left membership build. Q9 used payload joins and Q13 used a left outer join.

The quiet repeat split by order for both queries. Q9 went from 115.3 to 119.5 ms, with −3.7% forward and +11.0% reverse. Profile CPU remained elevated at 230.8 versus 203.8 ms despite the same replay counts and worker allocation. Q13 varied by +31.7% and −35.5%. These results leave Q9 CPU open and provide no stable estimate of a change in elapsed time.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h6joinctrl | 9 | 118.1 / 119.1 | 12.8 / 13.1 | -5.0% | +6.5% | 234.6 / 237.4 | 117.4 / 118.3 | 0.5 / 0.5 | 202.0 / 192.8 | 80.5 / 76.3 | 7.3 / 6.2 |
| h6joinctrl | 13 | 83.4 / 81.1 | 7.9 / 9.7 | -9.0% | +5.2% | 176.6 / 176.7 | 83.2 / 80.8 | 0.1 / 0.1 | 122.0 / 102.0 | 32.8 / 31.9 | 6.9 / 8.6 |
| h6join | 9 | 115.3 / 119.5 | 12.3 / 14.1 | -3.7% | +11.0% | 236.3 / 234.7 | 114.6 / 118.8 | 0.5 / 0.5 | 203.8 / 230.8 | 73.2 / 76.7 | 6.9 / 7.9 |
| h6join | 13 | 84.5 / 78.5 | 9.1 / 8.1 | +31.7% | -35.5% | 177.4 / 175.7 | 84.2 / 78.2 | 0.1 / 0.1 | 126.2 / 121.5 | 30.6 / 31.4 | 6.8 / 8.6 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h6joinctrl | 9 | 12.6 / 12.6 | 12.3 / 12.3 | 17.8 / 17.9 | 8.0 / 8.5 | 313.1 / 309.7 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 622 |
| h6joinctrl | 13 | 26.2 / 26.2 | 26.2 / 26.2 | 9.2 / 9.3 | 4.0 / 3.5 | 271.5 / 274.2 | 7.5 / 7.5 | 2.1 / 2.1 | 16.0 / 16.0 | 2509856.0 / 2509856.0 | 622 |
| h6join | 9 | 12.6 / 12.6 | 12.3 / 12.3 | 17.1 / 18.4 | 8.5 / 9.0 | 308.7 / 302.1 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 623 |
| h6join | 13 | 26.2 / 26.2 | 26.2 / 26.2 | 9.6 / 10.0 | 4.0 / 4.0 | 268.1 / 267.4 | 7.5 / 7.5 | 2.1 / 2.1 | 16.0 / 16.0 | 2509856.0 / 2509856.0 | 623 |

## Verification and reproduction

On B, 160 focused cases, 4,462 Release .NET tests and 2,784 installed-wheel Python tests passed, including the seven lifetime cases. The native Iceberg installation check passed. Both 22-query runs matched the reference in both orders with the same typed output. All completed benchmark profiles released tracked memory, queued bytes and spill. Only generated data and disposable local paths were used.

The [matrix runner](run_tpch_matrix.py) now accepts an independent `--duckdb-threads` setting. The default still matches the execution lane count. The option preserves CPU placement and reader counts. It lets a comparison hold the reference at one thread without changing RePark settings. It cannot guarantee that the reference succeeds. All 218 matrix and comparison tests passed, together with Ruff and both mypy checks.

Use the [RAM-backed setup and study function](overnight-reader-widths.md#reproduce) and [sweep function](early-spill-selection.md#verification-and-reproduction) with installed interpreters. Keep 60 GiB available RAM and 32 GiB free on each volume. Use the supervisor and the offline wrapper with a private executable tmpfs. Choose physical CPUs available on the host.

```bash
cpus=(14)
sweep h6fixserial serial "$A" "$B" 3 1 all all
cpus=(28 29 30 31)
sweep h6fixbounded bounded "$A" "$B" 3 1 all all
cpus=(14)
sweep h6sctrl serial "$A" "$AA" 16 3 3,8,9,13,14,15,21 21,15,14,13,9,8,3
sweep h6scheck serial "$A" "$B" 16 3 3,8,9,13,14,15,21 21,15,14,13,9,8,3
cpus=(28 29 30 31)
sweep h6bctrl bounded "$A" "$AA" 12 3 3,4,8,9,13,15,21,22 22,21,15,13,9,8,4,3
sweep h6bcheck bounded "$A" "$B" 12 3 3,4,8,9,13,15,21,22 22,21,15,13,9,8,4,3
cpus=(16 17 18 19)
study h6smallctrl "$A" "$AA" .1 32 5 21 21
study h6small "$A" "$B" .1 32 5 21 21
study h6midctrl "$A" "$AA" .25 16 4 21 21
study h6mid "$A" "$B" .25 16 4 21 21
study h6joinctrl "$A" "$AA" .1 32 5 9,13 13,9
study h6join "$A" "$B" .1 32 5 9,13 13,9
```

## Follow-up at SF 0.25

The first 16 warm calls did not repeat the original 22.2 ms slowdown. Fresh workers moved from 316.4 to 316.3 ms and prestarted workers from 318.5 to 312.6 ms. The first action fell from 414.6 to 409.6 ms on fresh workers and from 395.9 to 382.9 ms on prestarted workers.

A smaller prestarted regression remains over all 32 calls. Elapsed rose from 279.5 to 291.5 ms. Both changes (+8.2% and +0.5%) exceeded the absolute control movement (3.1% and 0.3%). The reverse margin was small. Calls 17–32 cost 20.0 ms more in this mode, but the reverse control moved 16.9%. CPU split by order. In separate instrumented sessions, calls 17–32 ran faster and allocated the same 55.8 MiB per action. Fresh workers moved from 277.3 to 271.5 ms across all 32 warm calls. Keep the accounting correction and track prestarted latency separately.

Use the same generated input hashes and installations A, AA and B as above. The [worker action driver](tpch-cold-actions.md) computes a reference with one DuckDB thread per invocation. It checks each result against that reference. Each invocation contains a fresh, a prestarted and an instrumented prestarted session. A fresh first action includes launch and the prestarted first action follows two parse requests. Each session uses one worker for the first and 32 warm actions. Timings below use means of session medians in milliseconds, with MAD within each window. For the first action, use means and MAD across sessions. The 1–32 row combines both halves. RSS is sampled in MiB. The instrumented mode measures CPU, allocation, collection, pauses and compilation independently.


| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same ×32 | 41.1 / 40.1 | 1.2 / 1.2 | 4 | 748 |
| Change ×32 | 40.9 / 41.5 | 1.3 / 1.2 | 4 | 745 |


| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same ×32 | fresh | First | 412.3 / 414.0 | 0.8 / 2.6 | +0.8% | -0.0% | 409.5 / 411.2 | 535.0 / 537.5 | -1.9% | +2.8% | 154.3 / 151.3 |
| Same ×32 | fresh | 1–16 | 310.3 / 306.9 | 20.1 / 27.8 | +1.6% | -3.8% | 305.7 / 302.0 | 532.5 / 526.2 | +2.4% | -4.6% | 215.9 / 219.7 |
| Same ×32 | fresh | 17–32 | 249.0 / 253.0 | 16.8 / 20.7 | +6.6% | -3.3% | 244.4 / 248.3 | 447.5 / 448.8 | +6.3% | -5.5% | 243.7 / 253.3 |
| Same ×32 | fresh | 1–32 | 278.5 / 277.5 | 30.7 / 30.9 | +1.7% | -2.4% | 274.0 / 272.9 | 492.5 / 492.5 | +2.1% | -2.0% | 235.2 / 240.4 |
| Same ×32 | prestarted | First | 381.6 / 379.9 | 3.2 / 4.9 | -3.2% | +2.4% | 377.2 / 375.6 | 502.5 / 512.5 | -1.0% | +5.0% | 159.6 / 157.6 |
| Same ×32 | prestarted | 1–16 | 312.0 / 298.1 | 17.5 / 22.1 | -7.3% | -1.6% | 307.1 / 293.6 | 523.8 / 526.2 | -3.8% | +4.7% | 225.8 / 220.8 |
| Same ×32 | prestarted | 17–32 | 251.9 / 267.1 | 22.6 / 34.0 | -3.6% | +16.9% | 247.2 / 262.7 | 457.5 / 485.0 | -0.5% | +12.9% | 255.5 / 240.5 |
| Same ×32 | prestarted | 1–32 | 287.9 / 283.9 | 38.8 / 30.8 | -3.1% | +0.3% | 283.2 / 279.5 | 498.8 / 506.2 | -2.5% | +5.5% | 245.6 / 236.2 |
| Change ×32 | fresh | First | 414.6 / 409.6 | 5.4 / 2.2 | -1.9% | -0.5% | 411.9 / 406.6 | 547.5 / 532.5 | -3.6% | -1.9% | 153.0 / 154.8 |
| Change ×32 | fresh | 1–16 | 316.4 / 316.3 | 16.8 / 31.2 | -2.2% | +2.2% | 312.0 / 311.8 | 535.0 / 540.0 | -2.3% | +4.2% | 213.8 / 218.2 |
| Change ×32 | fresh | 17–32 | 245.8 / 252.1 | 15.8 / 23.1 | +3.1% | +2.1% | 241.3 / 247.8 | 451.2 / 457.5 | +4.0% | -1.1% | 250.4 / 247.8 |
| Change ×32 | fresh | 1–32 | 277.3 / 271.5 | 33.9 / 39.8 | -0.9% | -3.2% | 273.0 / 266.9 | 505.0 / 501.2 | -0.5% | -1.0% | 241.4 / 239.5 |
| Change ×32 | prestarted | First | 395.9 / 382.9 | 3.4 / 7.0 | -3.9% | -2.6% | 392.1 / 377.5 | 517.5 / 512.5 | -1.9% | +0.0% | 161.0 / 161.1 |
| Change ×32 | prestarted | 1–16 | 318.5 / 312.6 | 27.9 / 28.7 | +1.8% | -5.2% | 314.1 / 308.3 | 536.2 / 543.8 | +4.9% | -1.8% | 213.0 / 218.4 |
| Change ×32 | prestarted | 17–32 | 254.1 / 274.1 | 29.1 / 25.8 | +12.2% | +3.6% | 249.1 / 269.5 | 465.0 / 478.8 | +6.5% | -0.5% | 243.6 / 247.9 |
| Change ×32 | prestarted | 1–32 | 279.5 / 291.5 | 38.9 / 36.1 | +8.2% | +0.5% | 274.6 / 286.7 | 503.8 / 513.8 | +4.6% | -0.5% | 235.2 / 234.8 |


| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same ×32 | First | 385.6 / 388.5 | 530.0 / 522.5 | 60.0 / 60.0 | 7.0 / 7.0 | 20.1 / 20.2 | 62.1 / 63.4 |
| Same ×32 | 1–16 | 294.8 / 307.9 | 522.5 / 545.0 | 55.8 / 55.8 | 6.9 / 7.0 | 19.0 / 20.0 | 88.2 / 82.1 |
| Same ×32 | 17–32 | 277.1 / 252.5 | 496.2 / 476.2 | 55.8 / 55.8 | 6.0 / 6.0 | 17.7 / 16.8 | 88.9 / 87.4 |
| Same ×32 | 1–32 | 289.8 / 280.2 | 506.2 / 508.8 | 55.8 / 55.8 | 6.2 / 6.5 | 18.2 / 18.5 | 87.2 / 89.4 |
| Change ×32 | First | 387.6 / 392.0 | 520.0 / 537.5 | 60.0 / 60.0 | 7.0 / 7.0 | 17.6 / 19.7 | 62.3 / 65.4 |
| Change ×32 | 1–16 | 310.0 / 308.5 | 533.8 / 536.2 | 55.8 / 55.8 | 7.0 / 6.9 | 20.9 / 19.9 | 82.5 / 84.2 |
| Change ×32 | 17–32 | 266.0 / 256.7 | 476.2 / 455.0 | 55.8 / 55.8 | 6.0 / 6.0 | 16.7 / 18.3 | 80.6 / 88.9 |
| Change ×32 | 1–32 | 282.9 / 272.4 | 505.0 / 495.0 | 55.8 / 55.8 | 6.6 / 6.1 | 19.8 / 19.2 | 81.3 / 85.1 |

Use the [sessions function](parallel-parquet-pairs.md#verification-and-reproduction) with `--scale-factor .25` in place of `.1`. Keep the same bounded limits and the offline resource supervisor. Run the control and the comparison sequentially with one invocation per leg.

```bash
sessions h6workerctrl32 "$A" "$AA" 32 1
sessions h6worker32 "$A" "$B" 32 1
```
