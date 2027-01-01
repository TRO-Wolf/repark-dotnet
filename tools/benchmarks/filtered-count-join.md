# Filtered distinct counts in a bounded join

At SF 0.1 the first three joins in Q21 narrow the left input to 8,590 rows. That is 398 above the [previous left limit](membership-prefix-ownership.md) with a 32,768-row state budget. The next join writes 128,605 unique order keys to spill and reads them back to return 8,295 left rows. Check whether a slightly larger left index removes this pass. At SF 0.25 the input has 20,568 rows. Measure the cost of trying the larger index and falling back. The success criterion is less spill with the same answer and hard limits. Evaluate latency, CPU and retained memory independently.

## Implementation and checks

The [partitioned join](../../src/RePark/Operators/Joins/JoinSpill.cs) can buffer up to half of the state rows when the right input is a projected [filtered count of distinct pairs](../../src/RePark/Operators/Distinct/DistinctCount.Selection.cs) and the planner proves a unique integer key with no other columns. A left row needs at most one distinct lookup entry. The byte limit stays at a quarter of available memory up to 64 MiB, with a ceiling of 262,144 rows. Other membership inputs keep the quarter-row threshold. The [left index](../../src/RePark/Operators/Joins/LeftExistenceJoin.cs) reads the entire grouped input for newly admitted prefixes. It must still propagate a late failure after every key matches or when every left key is null. Index overflow uses the charged fallback.

The [boundary tests](../../tests/RePark.Tests/FilteredCountJoinTests.cs) use 4,096 state rows and 512-row pages. Compare 1,024, 1,025, 2,048 and 2,049 left rows against 6,144 unique keys. Include duplicate left rows, nulls and negative values. Check that an ordinary unique build at 1,025 still spills and a trailing exception propagates on both fully matched and all-null inputs. Confirm that all cases close the spill files and release tracked bytes.

## Measurements

Use the [same environment and generated inputs](overnight-reader-widths.md#inputs-and-method). A and AA are two installations of the previous engine. B adds the larger admission window. All tests used generated local data. Builds, inputs, results and spill ran in RAM with loopback isolation for data tests.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `7778792` | `c570de8799d1fe1bab3d5ac1ae25e7102e72db26c9266550625ea87803b3f739` |
| B | `56d91a8` | `350ce48512680bb9b9e1f07a8ff7cd806a7a5b91b1fad0458686184cbf825fbe` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| SF 0.25 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| SF 0.25 supplier | 2,500 rows | `20c4c589d098954c095575f225df172acd7955eadac567dba272f99e1af11a0d` |

Use four execution lanes and four readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Timings use 32 warm actions at SF 0.1 and 16 at SF 0.25, followed by five and four profiles respectively. Compare A / AA for each control and A / B for the candidate in A B B A and B A A B order. Positive percentages mean a slower right side.

Cold is the average first action across four sessions per side. Warm is the mean of session medians. MAD averages the median absolute deviations within each session. Times are milliseconds. First pull includes schema time and Python measures result conversion. CPU, JIT, decoder and wait are separate profiles. Decoder time sums across readers. Join self time and allocation are exclusive to the driving thread. Groups include both distinct counts before filtering.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h7smallctrl | 21 | 99.7 / 109.2 | 7.5 / 6.9 | +5.3% | +13.9% | 260.7 / 263.2 | 99.4 / 108.9 | 0.1 / 0.1 | 188.5 / 188.1 | 43.4 / 41.5 | 7.2 / 6.2 |
| h7small | 21 | 109.5 / 90.0 | 7.8 / 6.1 | -17.8% | -17.8% | 264.8 / 255.3 | 109.2 / 89.7 | 0.1 / 0.1 | 189.0 / 169.0 | 42.2 / 43.3 | 7.1 / 6.8 |
| h7midctrl | 21 | 311.4 / 325.3 | 23.8 / 28.6 | +3.1% | +5.9% | 409.3 / 413.6 | 311.1 / 325.0 | 0.1 / 0.1 | 551.4 / 589.5 | 111.0 / 114.3 | 16.6 / 15.4 |
| h7mid | 21 | 310.3 / 321.3 | 29.9 / 19.2 | +8.7% | -1.7% | 407.2 / 412.3 | 309.9 / 321.0 | 0.1 / 0.1 | 600.6 / 545.9 | 112.7 / 107.7 | 17.6 / 17.4 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h7smallctrl | 21 | 19.9 / 19.9 | 19.5 / 19.5 | 4.2 / 3.7 | 2.0 / 2.0 | 241.9 / 235.1 | 3.4 / 3.4 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 622 |
| h7small | 21 | 19.9 / 18.0 | 19.5 / 17.7 | 4.5 / 5.4 | 2.0 / 2.0 | 226.7 / 237.3 | 3.4 / 2.8 | 0.8 / 0.8 | 52.0 / 36.0 | 3721504.0 / 2639296.0 | 634 |
| h7midctrl | 21 | 55.6 / 55.6 | 54.7 / 54.7 | 21.1 / 20.8 | 6.0 / 6.5 | 273.9 / 259.3 | 5.2 / 5.2 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 8409400.0 | 772 |
| h7mid | 21 | 55.6 / 55.9 | 54.7 / 55.0 | 18.7 / 20.4 | 6.0 / 6.0 | 252.4 / 263.8 | 5.2 / 5.6 | 0.8 / 0.8 | 56.0 / 56.0 | 8409400.0 / 7415592.0 | 771 |

| Study | Groups | Replay keys | Probes | Tracked B | Runs | Written B | Peak spill B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| h7smallctrl | 287,574 / 287,574 | 162,314 / 162,314 | 8,833 / 8,833 | 3,611,928 / 3,611,928 | 52 / 52 | 10,029,544 / 10,029,544 | 3,721,504 / 3,721,504 |
| h7small | 287,574 / 287,574 | 162,314 / 33,709 | 8,833 / 487 | 3,611,928 / 2,887,576 | 52 / 36 | 10,029,544 / 8,636,832 | 3,721,504 / 2,639,296 |
| h7midctrl | 719,005 / 719,005 | 84,540 / 84,540 | 2,066 / 2,066 | 5,492,584 / 5,492,584 | 56 / 56 | 25,806,688 / 25,806,688 | 8,409,400 / 8,409,400 |
| h7mid | 719,005 / 719,005 | 84,540 / 84,540 | 2,066 / 2,066 | 5,492,584 / 5,893,544 | 56 / 56 | 25,806,688 / 25,806,688 | 8,409,400 / 7,415,592 |

| Study | Cold schema | Cold pull | Join self | Join alloc MiB | Worker alloc MiB | JIT |
| --- | --- | --- | --- | --- | --- | --- |
| h7smallctrl | 71.83 / 72.15 | 259.84 / 262.29 | 50.76 / 48.83 | 8.53 / 8.53 | 19.89 / 19.88 | 0.00 / 0.00 |
| h7small | 72.03 / 71.92 | 263.93 / 254.45 | 49.75 / 38.24 | 8.53 / 6.68 | 19.88 / 18.02 | 0.07 / 0.00 |
| h7midctrl | 73.28 / 73.71 | 408.33 / 412.67 | 167.47 / 177.63 | 29.48 / 29.48 | 55.59 / 55.58 | 53.00 / 96.04 |
| h7mid | 73.44 / 74.17 | 406.25 / 411.33 | 188.51 / 153.70 | 29.47 / 29.74 | 55.60 / 55.87 | 81.73 / 71.44 |

The four-thread DuckDB 2.0.0 reference process terminated during the reverse SF 0.25 comparison. Its stack stopped in `JoinHashTable::InsertHashes`, as in the [SF 0.5 incident](late-session-join-cpu.md#revisions-and-measurements). Discard all SF 0.25 timings from that attempt. Repeat both controls and both comparison orders with one DuckDB thread, and keep that setting for the full suites and longer checks. The [ownership study](membership-prefix-ownership.md#q21-measurements) also had a reference failure with a single thread. Treat this setting as a measurement control. The earlier SF 0.1 focused matrix used four reference threads. The action driver uses one. All bounded RePark runs retain four execution lanes and four readers.

At SF 0.1 the larger prefix cut spill writes by 1,392,712 bytes and runs from 52 to 36. Peak tracked memory dropped by 724,352 bytes. Each worker allocated 18.02 instead of 19.88 MiB per profiled action. Join self time dropped from 49.75 to 38.24 ms. The warm action fell from 109.5 to 90.0 ms. Both orders improved 17.8% against 5.3% and 13.9% movement in the controls. The first action fell by 9.5 ms in this study. Peak worker RSS rose by 10.6 MiB.

At SF 0.25 the larger buffer still fell back. It cost another 400,960 tracked bytes at peak and 0.27 MiB of worker allocation. Peak simultaneous spill fell by 993,808 bytes with the same 56 runs and 25,806,688 bytes written. Warm actions moved from 310.3 to 321.3 ms, with changes of +8.7% and −1.7% by order. Cold increased 5.1 ms. Profile CPU moved from 600.6 to 545.9 ms. Keep this scale as a fallback and memory check. The measurements do not establish a latency improvement here.

## First action and worker lifetimes

In the eight-call comparison the first action fell from 267.7 to 259.7 ms on fresh workers and from 237.8 to 225.1 ms on prestarted workers. Each improved in both orders but exceeded control movement in only one. The 28-call comparison split by order on first action in both modes. Launch plus parse took about 40 ms on both engines.

Prestarted calls 1–8 in the 28-call experiment rose from 91.4 to 96.3 ms. Over calls 9–28 the same sessions fell from 108.3 to 97.9 ms. Both changes for that later window (−6.5% and −12.5%) exceeded the absolute control movement (1.7% and 1.6%). Fresh workers improved in both warm windows, with the 9–28 forward gain slightly smaller than the corresponding control.

In the 52-call study fresh first action fell from 265.6 to 257.7 ms. Both orders exceeded the 1.2% and 2.5% movement of the control. Prestarted first action fell from 228.3 to 224.1 ms, but its reverse change was smaller than the control. With the shorter repeats included, startup gains remain less consistent than the spill reduction.

Prestarted calls 29–52 went from 113.4 to 98.8 ms. Both orders improved beyond control movement. CPU fell from 185.0 to 168.8 ms with a smaller reverse gain than the control. The independent instrumented sessions showed allocation dropping from 20.1 to 18.2 MiB and pause time increasing by 0.6 ms in that window. Fresh calls 29–52 split by order and CPU rose from 195.0 to 196.2 ms. Keep late fresh and prestarted sessions separate.

Use the [action driver](tpch-cold-actions.md) at SF 0.1 with 8, 28 and 52 warm actions in separate runs. Each pair uses four sessions per side per mode. The fresh action includes worker launch. Prestarted workers receive two parse requests before the first action. The third mode instruments prestarted workers to record allocation, collection, pause and compilation deltas separately. Use the mean of the session medians within each window. For a first action, use the mean time and the MAD across the four sessions. RSS samples are in MiB. Every session kept one worker process and left its spill directory empty.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same ×8 | 39.6 / 40.1 | 1.3 / 1.2 | 4 | 612 |
| Same ×28 | 39.6 / 39.9 | 1.2 / 1.3 | 4 | 616 |
| Same ×52 | 40.6 / 39.6 | 1.2 / 1.2 | 4 | 617 |
| Change ×8 | 39.9 / 39.7 | 1.2 / 1.2 | 4 | 611 |
| Change ×28 | 40.0 / 40.2 | 1.2 / 1.2 | 4 | 604 |
| Change ×52 | 40.2 / 40.4 | 1.2 / 1.3 | 4 | 607 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same ×8 | fresh | First | 268.0 / 262.5 | 2.8 / 0.2 | -3.2% | -0.8% | 264.9 / 259.5 | 310.0 / 312.5 | +0.0% | +1.6% | 148.7 / 146.7 |
| Same ×8 | fresh | 1–8 | 100.1 / 99.5 | 3.8 / 3.1 | -1.8% | +0.6% | 95.6 / 95.1 | 156.2 / 158.8 | +6.6% | -3.1% | 181.8 / 185.0 |
| Same ×8 | prestarted | First | 232.9 / 228.3 | 0.8 / 1.4 | -0.4% | -3.6% | 228.9 / 224.1 | 285.0 / 272.5 | -6.9% | -1.8% | 150.4 / 149.3 |
| Same ×8 | prestarted | 1–8 | 94.5 / 98.8 | 4.8 / 5.7 | +6.9% | +2.4% | 90.7 / 94.9 | 153.8 / 153.8 | +5.0% | -4.8% | 183.8 / 184.7 |
| Same ×28 | fresh | First | 265.2 / 265.5 | 2.8 / 2.7 | +1.1% | -0.8% | 262.5 / 262.9 | 312.5 / 307.5 | -3.2% | +0.0% | 146.6 / 146.7 |
| Same ×28 | fresh | 1–8 | 102.7 / 98.9 | 6.2 / 4.4 | +1.2% | -8.6% | 98.4 / 94.9 | 157.5 / 153.8 | +3.2% | -7.9% | 177.8 / 179.6 |
| Same ×28 | fresh | 9–28 | 109.0 / 102.4 | 3.6 / 5.0 | -8.8% | -3.0% | 104.4 / 98.0 | 182.5 / 170.0 | -9.1% | -4.3% | 216.3 / 206.1 |
| Same ×28 | prestarted | First | 229.2 / 226.6 | 5.3 / 2.2 | -4.5% | +2.4% | 225.2 / 222.6 | 277.5 / 277.5 | +1.9% | -1.8% | 146.7 / 153.8 |
| Same ×28 | prestarted | 1–8 | 99.7 / 94.6 | 4.8 / 2.0 | -0.5% | -9.7% | 95.6 / 90.3 | 157.5 / 152.5 | +1.6% | -7.8% | 180.4 / 186.9 |
| Same ×28 | prestarted | 9–28 | 108.6 / 110.4 | 4.3 / 4.7 | +1.7% | +1.6% | 104.1 / 105.9 | 182.5 / 183.8 | +2.7% | -1.4% | 217.6 / 216.3 |
| Same ×52 | fresh | First | 263.5 / 265.1 | 1.3 / 1.8 | -1.2% | +2.5% | 260.8 / 262.2 | 307.5 / 307.5 | +1.6% | -1.6% | 145.3 / 143.7 |
| Same ×52 | fresh | 1–8 | 104.9 / 103.1 | 5.6 / 5.4 | -0.9% | -2.4% | 100.5 / 99.3 | 165.0 / 158.8 | -4.7% | -2.9% | 180.2 / 174.1 |
| Same ×52 | fresh | 9–28 | 106.0 / 104.3 | 4.9 / 5.8 | -3.1% | -0.1% | 101.7 / 100.2 | 175.0 / 173.8 | -1.4% | +0.0% | 207.5 / 204.8 |
| Same ×52 | fresh | 29–52 | 108.7 / 105.2 | 4.2 / 2.2 | -3.8% | -2.7% | 104.5 / 100.8 | 186.2 / 178.8 | -7.7% | +0.0% | 228.6 / 234.9 |
| Same ×52 | prestarted | First | 234.4 / 230.0 | 2.8 / 2.7 | -2.4% | -1.3% | 230.4 / 226.0 | 292.5 / 285.0 | -3.3% | -1.8% | 151.2 / 152.8 |
| Same ×52 | prestarted | 1–8 | 91.5 / 95.8 | 3.3 / 4.1 | +8.7% | +0.8% | 87.7 / 91.5 | 146.2 / 151.2 | +12.3% | -5.0% | 178.8 / 183.7 |
| Same ×52 | prestarted | 9–28 | 110.1 / 107.2 | 5.8 / 6.7 | -1.5% | -3.9% | 105.6 / 102.8 | 182.5 / 183.8 | +2.7% | -1.4% | 205.1 / 212.9 |
| Same ×52 | prestarted | 29–52 | 115.6 / 118.8 | 4.2 / 5.1 | +5.7% | +0.0% | 111.2 / 114.7 | 200.0 / 196.2 | +1.3% | -4.8% | 232.8 / 233.3 |
| Change ×8 | fresh | First | 267.7 / 259.7 | 2.4 / 3.8 | -2.1% | -3.9% | 264.9 / 256.9 | 310.0 / 302.5 | -4.8% | +0.0% | 145.2 / 145.1 |
| Change ×8 | fresh | 1–8 | 97.0 / 89.9 | 3.6 / 3.0 | +1.4% | -14.9% | 92.7 / 85.9 | 153.8 / 147.5 | +8.9% | -14.9% | 174.9 / 179.9 |
| Change ×8 | prestarted | First | 237.8 / 225.1 | 3.4 / 4.3 | -9.4% | -1.2% | 233.6 / 220.9 | 290.0 / 270.0 | -8.6% | -5.2% | 149.8 / 150.2 |
| Change ×8 | prestarted | 1–8 | 95.2 / 89.0 | 3.3 / 2.6 | -5.9% | -7.1% | 91.0 / 85.1 | 152.5 / 145.0 | -3.3% | -6.6% | 181.5 / 181.2 |
| Change ×28 | fresh | First | 263.0 / 257.4 | 3.2 / 2.1 | +0.1% | -4.3% | 260.2 / 254.8 | 307.5 / 307.5 | +0.0% | +0.0% | 146.7 / 144.6 |
| Change ×28 | fresh | 1–8 | 99.6 / 88.2 | 4.0 / 2.5 | -9.0% | -14.0% | 95.3 / 84.1 | 158.8 / 140.0 | -7.9% | -15.6% | 177.6 / 179.5 |
| Change ×28 | fresh | 9–28 | 101.8 / 93.5 | 7.2 / 4.3 | -8.5% | -7.9% | 97.8 / 89.1 | 171.2 / 161.2 | -3.0% | -8.6% | 209.9 / 207.4 |
| Change ×28 | prestarted | First | 229.5 / 224.8 | 2.3 / 3.9 | +0.1% | -4.2% | 225.5 / 220.7 | 280.0 / 277.5 | +1.8% | -3.6% | 148.9 / 149.2 |
| Change ×28 | prestarted | 1–8 | 91.4 / 96.3 | 2.9 / 5.6 | +9.9% | +0.9% | 87.5 / 92.6 | 142.5 / 155.0 | +10.3% | +7.1% | 179.8 / 179.7 |
| Change ×28 | prestarted | 9–28 | 108.3 / 97.9 | 5.1 / 3.5 | -6.5% | -12.5% | 104.0 / 94.0 | 177.5 / 165.0 | -9.7% | -4.3% | 210.5 / 216.0 |
| Change ×52 | fresh | First | 265.6 / 257.7 | 0.9 / 3.3 | -2.2% | -3.7% | 262.9 / 254.9 | 315.0 / 302.5 | -3.2% | -4.8% | 147.6 / 147.2 |
| Change ×52 | fresh | 1–8 | 95.5 / 84.7 | 2.7 / 2.2 | -15.7% | -6.5% | 91.7 / 80.5 | 150.0 / 137.5 | -12.9% | -3.4% | 179.5 / 180.6 |
| Change ×52 | fresh | 9–28 | 104.5 / 98.3 | 6.0 / 7.1 | -5.5% | -6.4% | 100.1 / 94.6 | 173.8 / 167.5 | -4.3% | -2.9% | 210.0 / 203.6 |
| Change ×52 | fresh | 29–52 | 114.4 / 109.7 | 4.1 / 2.4 | +0.7% | -8.6% | 110.1 / 105.4 | 195.0 / 196.2 | +2.6% | -1.2% | 229.2 / 232.7 |
| Change ×52 | prestarted | First | 228.3 / 224.1 | 3.0 / 7.0 | -3.4% | -0.3% | 224.2 / 219.8 | 280.0 / 277.5 | +0.0% | -1.8% | 149.8 / 150.2 |
| Change ×52 | prestarted | 1–8 | 96.6 / 94.1 | 4.8 / 6.3 | +0.3% | -5.3% | 92.4 / 90.0 | 150.0 / 155.0 | +5.1% | +1.6% | 179.3 / 184.8 |
| Change ×52 | prestarted | 9–28 | 110.6 / 96.8 | 3.9 / 3.0 | -14.9% | -10.0% | 106.5 / 92.9 | 185.0 / 162.5 | -12.0% | -12.3% | 209.3 / 211.4 |
| Change ×52 | prestarted | 29–52 | 113.4 / 98.8 | 4.8 / 2.6 | -18.9% | -6.5% | 109.0 / 95.1 | 185.0 / 168.8 | -14.5% | -2.8% | 236.0 / 229.6 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same ×8 | First | 242.2 / 233.0 | 290.0 / 275.0 | 24.3 / 24.3 | 2.0 / 2.0 | 9.2 / 9.0 | 64.4 / 62.6 |
| Same ×8 | 1–8 | 91.2 / 91.2 | 148.8 / 143.8 | 20.2 / 20.2 | 2.4 / 2.4 | 4.3 / 4.4 | 6.6 / 0.0 |
| Same ×28 | First | 235.1 / 237.0 | 285.0 / 290.0 | 24.3 / 24.3 | 2.0 / 2.0 | 8.3 / 8.5 | 63.6 / 63.1 |
| Same ×28 | 1–8 | 92.3 / 95.5 | 141.2 / 148.8 | 20.3 / 20.2 | 2.5 / 2.5 | 4.5 / 4.4 | 1.2 / 3.0 |
| Same ×28 | 9–28 | 101.6 / 110.3 | 172.5 / 190.0 | 20.1 / 20.1 | 2.0 / 2.0 | 3.8 / 3.6 | 19.6 / 28.3 |
| Same ×52 | First | 231.4 / 240.3 | 282.5 / 292.5 | 24.3 / 24.3 | 2.0 / 2.0 | 8.5 / 8.5 | 62.5 / 63.8 |
| Same ×52 | 1–8 | 93.1 / 94.2 | 146.2 / 148.8 | 20.2 / 20.2 | 2.5 / 2.2 | 4.5 / 4.2 | 0.0 / 3.7 |
| Same ×52 | 9–28 | 101.3 / 106.2 | 175.0 / 172.5 | 20.1 / 20.1 | 2.0 / 2.0 | 3.6 / 3.7 | 14.3 / 14.7 |
| Same ×52 | 29–52 | 117.6 / 112.0 | 197.5 / 188.8 | 20.1 / 20.1 | 2.0 / 2.0 | 3.3 / 3.2 | 25.1 / 24.5 |
| Change ×8 | First | 241.5 / 238.5 | 285.0 / 287.5 | 24.3 / 22.1 | 2.0 / 2.0 | 8.5 / 8.5 | 64.1 / 66.0 |
| Change ×8 | 1–8 | 92.0 / 84.6 | 148.8 / 138.8 | 20.1 / 18.3 | 2.4 / 2.4 | 4.5 / 4.3 | 0.5 / 1.7 |
| Change ×28 | First | 232.8 / 228.8 | 280.0 / 277.5 | 24.3 / 22.1 | 2.0 / 2.0 | 8.2 / 8.5 | 62.6 / 63.4 |
| Change ×28 | 1–8 | 98.2 / 90.2 | 152.5 / 143.8 | 20.3 / 18.3 | 2.4 / 2.5 | 4.5 / 4.1 | 5.5 / 4.5 |
| Change ×28 | 9–28 | 102.8 / 96.2 | 173.8 / 161.2 | 20.1 / 18.2 | 2.0 / 2.0 | 3.6 / 4.1 | 16.6 / 21.3 |
| Change ×52 | First | 233.3 / 236.5 | 282.5 / 287.5 | 24.3 / 22.1 | 2.0 / 2.0 | 8.4 / 8.5 | 62.6 / 65.3 |
| Change ×52 | 1–8 | 97.9 / 86.9 | 157.5 / 137.5 | 20.1 / 18.3 | 2.5 / 2.5 | 4.6 / 4.3 | 3.5 / 0.8 |
| Change ×52 | 9–28 | 102.3 / 97.7 | 173.8 / 163.8 | 20.1 / 18.2 | 2.0 / 2.0 | 3.8 / 4.2 | 19.8 / 14.4 |
| Change ×52 | 29–52 | 112.4 / 107.1 | 191.2 / 177.5 | 20.1 / 18.2 | 2.0 / 2.0 | 3.3 / 3.9 | 28.1 / 21.9 |

## Generated inputs

Generate three local Parquet tables. Compare compact key joins disabled / enabled with four execution lanes, four readers, 512-row batches, 4,096 state rows, 64 MiB memory and 1 GiB spill. Use both Int32 and Int64 for the join key. The offset is zero for Int32 and 2⁴² for Int64.

- Left has 3,073 rows in groups of 512. Use zero-based ID i and tag i modulo 32. The key is null every 31 rows starting at zero. Otherwise add 1 to the offset every 11 rows and add (i modulo 317) − 150 elsewhere. Use i modulo 97 copies of é as a payload, with 4,097 copies at row 1,024 and null every 43 rows starting at zero.
- The dimension has tags 0 through 31 and a marker equal to 13 times the tag.
- Right starts with a null key followed by −4,000 through 3,599 plus the offset. Use 1,024-row groups. Include two null suppliers per key. For clustered input add a third supplier of 13 for the null key and each source integer indivisible by five. For late disorder append one more pair with the offset and 13. For the empty result omit all non-null suppliers.

Select left IDs less than each length. Join on tag, then on the keys with more than one distinct pair on the right, counting a null supplier once. Compare all output IDs, keys, markers and payloads with an independent Python set of suppliers per non-null key. Require identical schemas, no leftover files and zero live tracked memory, spill and queued bytes. Report maxima over widths. The last column counts widths whose plan recorded a unique-key join buffering exactly the left length.

| Input | Left rows | Matches | Count groups | Tracked B | Runs | Written B | Peak spill B | Widths buffering left |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| clustered | 1024 | 809 | 7,601 / 7,601 | 1,083,168 / 576,256 | 17 / 1 | 419,368 / 256,104 | 290,984 / 256,104 | 2 |
| clustered | 1025 | 810 | 7,601 / 7,601 | 1,083,168 / 590,080 | 17 / 1 | 427,960 / 256,104 | 290,984 / 256,104 | 2 |
| clustered | 1537 | 1215 | 7,601 / 7,601 | 1,083,168 / 688,432 | 17 / 1 | 484,664 / 256,104 | 290,984 / 256,104 | 2 |
| clustered | 2048 | 1616 | 7,601 / 7,601 | 1,083,168 / 726,880 | 17 / 1 | 539,120 / 256,104 | 290,984 / 256,104 | 2 |
| clustered | 2049 | 1617 | 7,601 / 7,601 | 1,083,168 / 740,704 | 17 / 17 | 539,536 / 539,536 | 290,984 / 290,984 | 0 |
| clustered | 3073 | 2428 | 7,601 / 7,601 | 1,083,168 / 792,904 | 17 / 17 | 650,216 / 650,216 | 394,112 / 394,112 | 0 |
| late | 1024 | 812 | 7,601 / 7,601 | 1,032,960 / 576,256 | 18 / 2 | 430,424 / 266,560 | 301,648 / 266,560 | 2 |
| late | 1025 | 813 | 7,601 / 7,601 | 1,032,960 / 590,080 | 18 / 2 | 439,016 / 266,560 | 301,648 / 266,560 | 2 |
| late | 1537 | 1220 | 7,601 / 7,601 | 1,032,960 / 688,432 | 18 / 2 | 495,976 / 266,560 | 301,648 / 266,560 | 2 |
| late | 2048 | 1622 | 7,601 / 7,601 | 1,032,960 / 726,880 | 18 / 2 | 550,632 / 266,560 | 301,648 / 266,560 | 2 |
| late | 2049 | 1623 | 7,601 / 7,601 | 1,032,960 / 740,704 | 18 / 18 | 551,048 / 550,840 | 301,648 / 301,440 | 0 |
| late | 3073 | 2437 | 7,601 / 7,601 | 1,032,960 / 792,904 | 18 / 18 | 662,080 / 661,872 | 395,520 / 395,312 | 0 |
| empty | 1024 | 0 | 7,601 / 7,601 | 147,520 / 576,256 | 1 / 1 | 153,768 / 153,768 | 153,768 / 153,768 | 2 |
| empty | 1025 | 0 | 7,601 / 7,601 | 147,520 / 590,080 | 1 / 1 | 153,768 / 153,768 | 153,768 / 153,768 | 2 |
| empty | 1537 | 0 | 7,601 / 7,601 | 147,520 / 688,432 | 1 / 1 | 153,768 / 153,768 | 153,768 / 153,768 | 2 |
| empty | 2048 | 0 | 7,601 / 7,601 | 147,520 / 726,880 | 1 / 1 | 153,768 / 153,768 | 153,768 / 153,768 | 2 |
| empty | 2049 | 0 | 7,601 / 7,601 | 147,520 / 740,704 | 1 / 1 | 153,768 / 153,768 | 153,768 / 153,768 | 0 |
| empty | 3073 | 0 | 7,601 / 7,601 | 147,520 / 792,904 | 1 / 1 | 153,768 / 153,768 | 153,768 / 153,768 | 0 |

## All 22 queries

Compare A / B in both orders at SF 0.1 with three warm actions and one profile per leg. Serial uses one reader and one execution lane with spill disabled. The bounded limits match the focused study. These short suites ran on separate cores alongside correctness tests. Use the longer checks for interpreting regressions.

The serial warm sum rose from 967.46 to 989.15 ms. Q2, Q3, Q4, Q5, Q8, Q17 and Q18 were slower in both orders. The bounded sum rose from 1,182.51 to 1,229.56 ms, with Q2, Q4, Q5, Q6 and Q11–Q14 slower in both orders. Only bounded Q21 used the new window. It improved by 1.0% and 10.2% in these short runs. Only that query changed peak tracked bytes, replay rows, filter counts or spill. The 56-run fallback at SF 0.25 was measured separately.

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 64.56 / 64.94 | 0.21 / 0.56 | +2.5% | -1.3% | 198.67 / 205.96 | 66.89 / 66.78 | 0.46 / 0.46 |
| 2 | 18.17 / 19.41 | 0.61 / 2.13 | +13.3% | +0.4% | 178.41 / 189.07 | 19.16 / 19.96 | 6.09 / 6.09 |
| 3 | 39.68 / 41.03 | 0.46 / 1.06 | +6.7% | +0.2% | 206.57 / 225.01 | 41.03 / 41.53 | 15.15 / 15.15 |
| 4 | 26.41 / 28.05 | 0.57 / 0.18 | +10.9% | +1.8% | 173.87 / 193.71 | 27.95 / 28.21 | 7.35 / 7.35 |
| 5 | 38.65 / 44.11 | 0.48 / 2.46 | +27.6% | +1.3% | 201.80 / 212.29 | 39.91 / 39.73 | 3.58 / 3.58 |
| 6 | 26.78 / 29.14 | 0.49 / 2.76 | +20.0% | -1.9% | 154.94 / 163.72 | 29.29 / 28.15 | 0.26 / 0.24 |
| 7 | 46.45 / 48.65 | 0.41 / 1.93 | +14.7% | -4.6% | 222.34 / 232.62 | 46.30 / 47.02 | 12.71 / 12.71 |
| 8 | 56.01 / 56.81 | 1.21 / 1.28 | +0.8% | +2.0% | 225.72 / 247.23 | 56.79 / 56.62 | 5.39 / 5.39 |
| 9 | 68.75 / 73.13 | 0.95 / 5.50 | +16.7% | -3.3% | 244.95 / 265.24 | 71.35 / 70.94 | 7.62 / 7.63 |
| 10 | 70.26 / 64.75 | 8.12 / 2.63 | -9.6% | -5.8% | 248.31 / 273.96 | 66.66 / 63.03 | 12.89 / 12.89 |
| 11 | 28.60 / 30.56 | 2.65 / 1.95 | +17.8% | -3.3% | 188.09 / 186.46 | 22.26 / 22.88 | 3.70 / 3.70 |
| 12 | 47.67 / 47.53 | 0.63 / 0.76 | +1.4% | -2.0% | 209.32 / 209.35 | 46.91 / 47.49 | 1.84 / 1.84 |
| 13 | 47.13 / 49.94 | 0.74 / 1.93 | +14.3% | -2.0% | 151.71 / 145.90 | 48.17 / 45.75 | 8.75 / 8.75 |
| 14 | 36.49 / 37.47 | 0.82 / 3.60 | +10.8% | -5.4% | 194.90 / 193.58 | 35.20 / 34.61 | 1.67 / 1.67 |
| 15 | 24.89 / 24.36 | 1.18 / 0.98 | -2.2% | -2.0% | 174.17 / 174.77 | 25.88 / 25.67 | 2.80 / 2.80 |
| 16 | 13.77 / 13.53 | 1.18 / 1.49 | -2.3% | -1.2% | 175.04 / 187.02 | 12.85 / 12.64 | 2.89 / 2.89 |
| 17 | 56.83 / 57.43 | 1.81 / 2.06 | +1.8% | +0.4% | 220.49 / 234.11 | 60.08 / 62.40 | 18.78 / 18.78 |
| 18 | 46.52 / 48.55 | 2.39 / 1.17 | +5.1% | +3.6% | 219.76 / 238.41 | 48.00 / 50.16 | 22.94 / 22.95 |
| 19 | 67.60 / 68.11 | 3.61 / 2.95 | +2.5% | -1.2% | 210.65 / 215.32 | 66.13 / 65.91 | 2.53 / 2.53 |
| 20 | 42.63 / 44.07 | 0.84 / 4.21 | +12.3% | -5.1% | 219.99 / 213.47 | 43.45 / 44.47 | 12.18 / 12.18 |
| 21 | 65.54 / 64.49 | 2.37 / 4.33 | +1.0% | -4.1% | 257.55 / 256.71 | 65.89 / 66.04 | 29.83 / 29.83 |
| 22 | 34.09 / 33.09 | 1.18 / 0.10 | -2.3% | -3.6% | 204.10 / 183.63 | 34.05 / 34.72 | 6.80 / 6.80 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 52.45 / 46.56 | 1.22 / 0.92 | -17.2% | -4.1% | 180.42 / 200.80 | 112.36 / 112.86 | 0.56 / 0.56 |
| 2 | 59.14 / 70.70 | 10.76 / 8.77 | +30.9% | +7.3% | 219.67 / 228.66 | 73.41 / 77.56 | 15.31 / 15.31 |
| 3 | 31.55 / 35.13 | 2.57 / 4.05 | +34.7% | -9.7% | 196.14 / 206.14 | 54.73 / 56.42 | 4.12 / 4.12 |
| 4 | 22.77 / 27.55 | 1.05 / 0.69 | +15.4% | +26.6% | 178.10 / 193.11 | 48.98 / 61.54 | 1.11 / 1.06 |
| 5 | 41.32 / 45.35 | 2.01 / 4.15 | +18.2% | +1.1% | 202.49 / 221.52 | 73.54 / 95.37 | 6.44 / 6.66 |
| 6 | 23.77 / 24.56 | 1.28 / 2.48 | +5.2% | +1.2% | 160.44 / 165.93 | 41.52 / 42.41 | 0.31 / 0.29 |
| 7 | 37.82 / 41.55 | 2.05 / 3.15 | +27.3% | -6.0% | 216.42 / 233.10 | 65.30 / 68.65 | 4.91 / 4.90 |
| 8 | 45.59 / 36.56 | 5.89 / 1.20 | -23.2% | -15.7% | 220.46 / 230.58 | 71.71 / 70.28 | 4.51 / 4.51 |
| 9 | 105.18 / 95.51 | 6.01 / 8.00 | -13.6% | -4.4% | 250.20 / 253.58 | 170.67 / 149.68 | 12.59 / 12.59 |
| 10 | 98.03 / 88.08 | 27.54 / 15.75 | -22.8% | +13.3% | 238.40 / 282.95 | 135.20 / 144.71 | 11.23 / 11.23 |
| 11 | 39.70 / 45.47 | 2.25 / 3.71 | +24.6% | +6.4% | 187.43 / 188.85 | 38.37 / 53.30 | 4.20 / 4.22 |
| 12 | 37.39 / 43.10 | 2.55 / 4.91 | +4.5% | +25.5% | 204.05 / 240.33 | 68.79 / 72.94 | 1.31 / 1.21 |
| 13 | 64.29 / 69.50 | 1.85 / 6.56 | +15.3% | +0.3% | 180.24 / 213.96 | 88.54 / 96.32 | 26.28 / 26.25 |
| 14 | 43.47 / 54.49 | 6.12 / 9.20 | +44.3% | +7.5% | 200.66 / 195.91 | 37.43 / 51.62 | 3.55 / 3.55 |
| 15 | 23.89 / 22.33 | 3.37 / 3.06 | -8.8% | -3.5% | 168.61 / 197.17 | 34.56 / 38.99 | 3.28 / 3.32 |
| 16 | 51.16 / 62.68 | 1.82 / 7.82 | +45.8% | -0.7% | 203.19 / 215.12 | 64.76 / 86.70 | 8.23 / 8.22 |
| 17 | 50.61 / 63.84 | 5.45 / 2.82 | +62.1% | -7.4% | 207.46 / 213.24 | 91.03 / 92.49 | 2.39 / 2.39 |
| 18 | 108.15 / 121.67 | 7.43 / 7.37 | +36.7% | -9.3% | 250.71 / 260.89 | 224.87 / 204.83 | 6.38 / 6.38 |
| 19 | 55.84 / 56.04 | 1.19 / 2.00 | +8.9% | -8.4% | 200.39 / 221.00 | 111.06 / 103.58 | 2.59 / 2.63 |
| 20 | 46.22 / 44.30 | 3.56 / 3.35 | -11.4% | +5.1% | 206.60 / 229.14 | 88.65 / 72.91 | 9.76 / 9.13 |
| 21 | 100.68 / 94.67 | 5.13 / 1.05 | -1.0% | -10.2% | 293.68 / 287.97 | 153.46 / 170.40 | 19.88 / 18.18 |
| 22 | 43.51 / 39.89 | 4.76 / 4.31 | -6.9% | -9.8% | 182.07 / 182.15 | 54.46 / 41.95 | 7.06 / 7.03 |

## Regression checks

Repeat Q3, Q8, Q9 and Q21 plus every query with a two-order slowdown or a change in peak tracked bytes, spill or compact replay rows. Reverse query and installation order. Use 16 serial and 12 bounded warm actions, followed by three profiles.

Bounded Q21 changed from 96.78 to 87.83 ms warm. The forward change of −3.3% was smaller than the movement between unchanged installations. The reverse change of −14.9% exceeded its control. Cold grew from 266.61 to 269.30 ms. Serial Q21 was slower by 1.3% and 0.7%, both within control movement. Serial Q3, Q4 and Q5 also lost in both orders by less than 0.7 ms each on average. Among bounded queries, Q2, Q6, Q13 and Q14 were slower in both orders. Q13 rose from 68.02 to 91.47 ms. None of these losses exceeded the absolute control movement in both orders. Bounded Q3 warm was nearly flat, and Q8 and Q9 had lower warm times alongside higher cold times.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | MAD | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 2 | +5.8% | -2.9% | +4.9% | -0.7% | 16.60 / 16.94 | 0.98 / 1.04 | 178.11 / 173.24 | 16.39 / 16.50 | 6.09 / 6.09 |
| Serial | 3 | -4.2% | -1.8% | +2.2% | +1.5% | 36.66 / 37.34 | 0.44 / 0.60 | 200.26 / 202.37 | 39.38 / 40.02 | 15.15 / 15.15 |
| Serial | 4 | +0.9% | -2.0% | +2.8% | +1.7% | 24.67 / 25.23 | 0.27 / 0.30 | 175.94 / 174.45 | 26.52 / 27.74 | 7.35 / 7.35 |
| Serial | 5 | -0.7% | +1.0% | +2.1% | +0.8% | 36.28 / 36.80 | 0.52 / 0.50 | 201.55 / 203.52 | 38.52 / 38.97 | 3.58 / 3.58 |
| Serial | 8 | +0.2% | -0.9% | +1.7% | -0.1% | 52.51 / 52.93 | 0.49 / 0.59 | 214.63 / 224.43 | 54.77 / 54.91 | 5.38 / 5.38 |
| Serial | 9 | +1.0% | -1.2% | +0.7% | -0.6% | 65.32 / 65.34 | 0.60 / 0.58 | 227.20 / 236.35 | 65.93 / 65.52 | 7.61 / 7.61 |
| Serial | 17 | +1.6% | +0.5% | -0.3% | -1.9% | 54.90 / 54.31 | 1.76 / 1.56 | 206.98 / 212.96 | 55.86 / 54.81 | 18.77 / 18.78 |
| Serial | 18 | +5.9% | -6.5% | +3.8% | -1.4% | 43.01 / 43.54 | 2.58 / 2.53 | 210.02 / 209.68 | 45.04 / 44.15 | 22.95 / 22.95 |
| Serial | 21 | +1.5% | +1.0% | +1.3% | +0.7% | 61.64 / 62.25 | 1.36 / 2.03 | 249.77 / 248.54 | 65.72 / 62.65 | 29.83 / 29.83 |
| Bounded | 2 | -10.7% | +6.2% | +17.2% | +4.4% | 72.48 / 80.40 | 9.08 / 9.35 | 213.09 / 208.92 | 87.12 / 87.73 | 15.29 / 15.30 |
| Bounded | 3 | +5.8% | +10.7% | -0.8% | +0.7% | 27.48 / 27.47 | 1.45 / 1.82 | 184.01 / 182.87 | 58.58 / 55.35 | 4.12 / 4.12 |
| Bounded | 4 | -10.2% | +0.3% | -8.9% | +13.9% | 21.37 / 21.75 | 1.65 / 2.49 | 169.86 / 181.75 | 47.64 / 50.25 | 1.06 / 1.06 |
| Bounded | 5 | -14.0% | +10.2% | -3.9% | +13.6% | 46.43 / 48.86 | 3.84 / 5.82 | 195.88 / 199.60 | 89.73 / 95.37 | 6.43 / 6.43 |
| Bounded | 6 | +11.6% | -13.3% | +12.8% | +10.6% | 20.97 / 23.42 | 0.91 / 2.09 | 161.59 / 165.84 | 42.72 / 40.67 | 0.28 / 0.28 |
| Bounded | 8 | -0.0% | -2.0% | -3.7% | -2.0% | 36.28 / 35.25 | 2.13 / 1.22 | 225.36 / 231.78 | 69.74 / 69.39 | 4.39 / 4.39 |
| Bounded | 9 | +5.4% | +0.5% | -9.9% | -17.3% | 113.90 / 98.60 | 9.79 / 7.63 | 247.41 / 256.52 | 180.52 / 184.32 | 12.58 / 12.59 |
| Bounded | 11 | +1.4% | -4.1% | -25.8% | +8.2% | 48.10 / 43.54 | 5.40 / 5.29 | 182.70 / 193.93 | 56.33 / 51.41 | 4.19 / 4.20 |
| Bounded | 12 | +13.5% | -14.0% | -11.1% | +6.2% | 42.69 / 41.53 | 3.07 / 3.09 | 199.26 / 202.81 | 89.66 / 86.40 | 1.21 / 1.21 |
| Bounded | 13 | +30.2% | -10.2% | +26.5% | +43.2% | 68.02 / 91.47 | 6.14 / 14.10 | 180.16 / 183.01 | 117.02 / 115.85 | 26.25 / 26.25 |
| Bounded | 14 | -4.5% | +9.3% | +4.2% | +7.0% | 39.47 / 41.67 | 2.77 / 3.30 | 184.47 / 202.20 | 66.05 / 47.48 | 3.56 / 3.56 |
| Bounded | 21 | -8.8% | +3.6% | -3.3% | -14.9% | 96.78 / 87.83 | 5.70 / 3.73 | 266.61 / 269.30 | 172.50 / 158.08 | 19.88 / 18.03 |

### Repeating losses with other jobs idle

Use the same limits and alternate installation and query order. Run 32 serial and 24 bounded warm actions with four profiles. Include Q3 and Q8 as bounded controls. Repeat serial Q3 and Q4 on another physical core and bounded Q3 and Q6 on another set of four cores. Use 48 warm actions and five profiles.

On the first quiet core, serial Q3 and Q4 were slower in both orders beyond same-wheel movement. Warm Q3 rose from 36.2 to 36.9 ms and Q4 from 24.3 to 24.9 ms. Q3's largest scan rose from 25.78 to 26.08 ms in the profiles and join self time from 2.94 to 3.09 ms. Q4 join self time rose from 5.47 to 5.98 ms. Neither query recorded a spill join decision. Both use the resident path in serial mode. Compiled code is shared across modes, and this comparison alone cannot attribute the difference to the new branch. Q5 lost less than the movement in both unchanged-wheel orders.

In the bounded repeat, Q2 improved in both orders, and Q13 and Q14 split. Warm Q3 rose from 28.4 to 29.2 ms (+2.1% and +3.8%) against a control at −0.7% and +2.4%. Q6 also rose, from 20.7 to 22.6 ms. Its reverse loss stayed inside the corresponding control. Q8 split by order and cold fell from 224.5 to 209.1 ms.

On the second core, serial Q3 split by order and averaged 35.9 / 36.0 ms. Serial Q4 again slowed in both orders (+2.1% and +1.9% against −0.1% and 0.0% for the control). Its join self time increased from 5.44 to 5.95 ms. The two scans together stayed close to 18.5 ms, and the median pause stayed near 2.5 ms. The [serial dispatcher](../../src/RePark/Operators/Joins/StatefulJoin.cs) uses the resident existence join when spill is disabled. That path does not run the new prefix logic. Track this regression separately and isolate key lookup and gather costs in Q4.

On the second four-core set, bounded Q3 moved from 29.8 to 29.5 ms (+0.7% and −2.7%). The unchanged installations diverged by +7.5% and +8.3%. Decoder time rose 1.5 ms while reader wait fell 1.3 ms in the candidate comparison. Q6 improved in both orders. The Q3 loss did not repeat on these cores, but the control variation remains larger than the effect being investigated.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h7serialguardctrl | 3 | 36.4 / 36.3 | 0.5 / 0.5 | -0.4% | -0.0% | 194.5 / 197.1 | 36.1 / 36.1 | 0.1 / 0.1 | 38.8 / 38.6 | 27.3 / 27.2 | 0.0 / 0.0 |
| h7serialguardctrl | 4 | 24.3 / 24.2 | 0.3 / 0.3 | -0.2% | -0.5% | 166.8 / 164.6 | 24.2 / 24.1 | 0.0 / 0.0 | 26.8 / 25.9 | 14.8 / 14.2 | 0.0 / 0.0 |
| h7serialguardctrl | 5 | 35.9 / 35.6 | 0.5 / 0.4 | -1.3% | -0.3% | 184.9 / 188.4 | 35.7 / 35.4 | 0.0 / 0.0 | 38.0 / 37.6 | 26.4 / 26.2 | 0.0 / 0.0 |
| h7serialguard | 3 | 36.2 / 36.9 | 0.5 / 0.5 | +1.8% | +2.3% | 197.3 / 197.6 | 36.0 / 36.7 | 0.1 / 0.1 | 38.5 / 39.5 | 27.2 / 27.3 | 0.0 / 0.0 |
| h7serialguard | 4 | 24.3 / 24.9 | 0.3 / 0.2 | +3.7% | +0.8% | 168.7 / 169.8 | 24.2 / 24.7 | 0.0 / 0.0 | 25.9 / 26.6 | 14.2 / 14.5 | 0.0 / 0.0 |
| h7serialguard | 5 | 35.8 / 36.0 | 0.5 / 0.5 | +1.2% | +0.2% | 180.3 / 189.2 | 35.6 / 35.8 | 0.0 / 0.0 | 37.6 / 38.0 | 26.3 / 26.7 | 0.0 / 0.0 |
| h7boundguardctrl | 2 | 71.6 / 72.8 | 12.4 / 12.0 | -4.9% | +8.4% | 213.0 / 209.6 | 71.1 / 72.3 | 0.3 / 0.3 | 80.3 / 96.9 | 8.2 / 8.2 | 3.1 / 3.1 |
| h7boundguardctrl | 3 | 28.4 / 28.6 | 1.9 / 2.4 | -0.7% | +2.4% | 176.9 / 181.7 | 28.0 / 28.3 | 0.1 / 0.1 | 55.3 / 60.5 | 33.9 / 37.8 | 8.4 / 7.4 |
| h7boundguardctrl | 6 | 20.8 / 22.5 | 1.4 / 1.9 | +3.3% | +12.9% | 148.9 / 148.3 | 20.5 / 22.2 | 0.1 / 0.1 | 37.5 / 39.5 | 22.1 / 23.0 | 4.8 / 6.7 |
| h7boundguardctrl | 8 | 36.9 / 35.5 | 2.7 / 1.8 | -2.7% | -4.8% | 216.8 / 205.2 | 36.6 / 35.2 | 0.1 / 0.1 | 69.4 / 71.9 | 25.7 / 24.3 | 11.9 / 14.2 |
| h7boundguardctrl | 13 | 78.8 / 79.4 | 9.3 / 10.5 | +6.1% | -4.1% | 176.7 / 185.7 | 78.6 / 79.1 | 0.1 / 0.1 | 126.0 / 130.0 | 31.8 / 31.7 | 7.7 / 7.0 |
| h7boundguardctrl | 14 | 47.0 / 45.6 | 6.0 / 5.3 | -4.5% | -1.4% | 182.0 / 188.9 | 46.7 / 45.4 | 0.1 / 0.1 | 42.8 / 46.9 | 3.3 / 3.4 | 0.0 / 0.0 |
| h7boundguard | 2 | 79.5 / 65.8 | 9.5 / 10.9 | -0.6% | -30.9% | 205.5 / 207.7 | 79.1 / 65.3 | 0.3 / 0.3 | 92.5 / 76.1 | 7.9 / 8.1 | 3.1 / 2.9 |
| h7boundguard | 3 | 28.4 / 29.2 | 1.6 / 2.0 | +2.1% | +3.8% | 181.0 / 178.4 | 28.0 / 28.9 | 0.1 / 0.1 | 58.3 / 59.1 | 34.8 / 37.3 | 8.1 / 7.5 |
| h7boundguard | 6 | 20.7 / 22.6 | 1.2 / 2.3 | +12.5% | +5.9% | 155.3 / 153.1 | 20.5 / 22.4 | 0.1 / 0.1 | 37.7 / 40.4 | 22.0 / 22.7 | 7.4 / 5.3 |
| h7boundguard | 8 | 35.6 / 34.9 | 2.2 / 1.7 | -3.8% | +0.3% | 224.5 / 209.1 | 35.3 / 34.7 | 0.1 / 0.1 | 68.3 / 68.7 | 24.8 / 23.8 | 13.7 / 13.7 |
| h7boundguard | 13 | 80.2 / 77.6 | 7.5 / 9.5 | +3.0% | -9.3% | 178.4 / 184.9 | 79.9 / 77.3 | 0.1 / 0.1 | 105.1 / 112.1 | 30.6 / 30.6 | 6.8 / 8.3 |
| h7boundguard | 14 | 45.2 / 45.7 | 4.1 / 4.9 | +6.0% | -3.8% | 192.1 / 188.0 | 44.9 / 45.4 | 0.1 / 0.1 | 43.5 / 49.4 | 3.5 / 3.5 | 0.0 / 0.0 |
| h7newcorectrl | 3 | 35.9 / 35.9 | 0.4 / 0.5 | +0.2% | -0.2% | 195.1 / 190.8 | 35.7 / 35.7 | 0.1 / 0.1 | 38.1 / 38.0 | 26.9 / 27.0 | 0.0 / 0.0 |
| h7newcorectrl | 4 | 24.0 / 24.0 | 0.2 / 0.2 | -0.1% | +0.0% | 162.0 / 164.7 | 23.8 / 23.8 | 0.0 / 0.0 | 25.2 / 25.0 | 14.2 / 14.2 | 0.0 / 0.0 |
| h7newcore | 3 | 35.9 / 36.0 | 0.4 / 0.5 | -0.3% | +0.8% | 193.2 / 197.3 | 35.7 / 35.8 | 0.1 / 0.1 | 38.1 / 38.1 | 26.9 / 26.9 | 0.0 / 0.0 |
| h7newcore | 4 | 24.0 / 24.5 | 0.2 / 0.2 | +2.1% | +1.9% | 162.2 / 168.5 | 23.9 / 24.4 | 0.0 / 0.0 | 25.1 / 25.8 | 14.2 / 14.2 | 0.0 / 0.0 |
| h7otherctrl | 3 | 28.3 / 30.6 | 1.5 / 1.5 | +7.5% | +8.3% | 180.8 / 180.6 | 28.0 / 30.3 | 0.1 / 0.1 | 56.6 / 59.1 | 35.3 / 34.8 | 9.2 / 7.2 |
| h7otherctrl | 6 | 20.8 / 20.9 | 1.3 / 1.5 | +1.8% | -1.5% | 156.1 / 154.0 | 20.6 / 20.6 | 0.1 / 0.1 | 40.3 / 38.5 | 23.6 / 22.1 | 3.7 / 5.1 |
| h7other | 3 | 29.8 / 29.5 | 1.7 / 2.3 | +0.7% | -2.7% | 177.3 / 181.1 | 29.5 / 29.1 | 0.1 / 0.1 | 60.5 / 60.1 | 36.6 / 38.1 | 8.5 / 7.2 |
| h7other | 6 | 21.2 / 20.8 | 1.6 / 1.1 | -2.4% | -1.5% | 152.4 / 152.3 | 21.0 / 20.6 | 0.1 / 0.1 | 39.3 / 37.3 | 24.0 / 21.5 | 5.4 / 5.1 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h7serialguardctrl | 3 | 15.1 / 15.1 | 15.1 / 15.1 | 6.9 / 7.0 | 7.0 / 7.0 | 156.9 / 150.7 | 2.9 / 2.9 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 631 |
| h7serialguardctrl | 4 | 7.4 / 7.4 | 7.3 / 7.3 | 2.6 / 2.5 | 3.0 / 3.0 | 119.1 / 118.9 | 1.2 / 1.2 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 631 |
| h7serialguardctrl | 5 | 3.6 / 3.6 | 3.6 / 3.6 | 6.1 / 6.1 | 7.0 / 7.0 | 140.5 / 140.5 | 1.4 / 1.4 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 631 |
| h7serialguard | 3 | 15.1 / 15.1 | 15.1 / 15.1 | 7.0 / 6.9 | 7.0 / 7.0 | 157.1 / 155.0 | 2.9 / 2.9 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h7serialguard | 4 | 7.4 / 7.4 | 7.3 / 7.3 | 2.6 / 2.5 | 3.0 / 3.0 | 115.0 / 118.9 | 1.2 / 1.2 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h7serialguard | 5 | 3.6 / 3.6 | 3.6 / 3.6 | 6.1 / 6.0 | 7.0 / 7.0 | 140.4 / 140.6 | 1.4 / 1.4 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h7boundguardctrl | 2 | 15.3 / 15.3 | 15.3 / 15.3 | 8.3 / 7.6 | 0.5 / 0.5 | 226.8 / 225.4 | 7.1 / 7.1 | 0.8 / 0.8 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h7boundguardctrl | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.0 / 6.3 | 4.0 / 5.0 | 240.8 / 231.2 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h7boundguardctrl | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.3 / 3.4 | 3.5 / 2.5 | 195.4 / 195.8 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h7boundguardctrl | 8 | 4.4 / 4.4 | 3.9 / 3.9 | 4.7 / 4.3 | 2.0 / 2.0 | 238.4 / 245.0 | 3.6 / 3.6 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h7boundguardctrl | 13 | 26.3 / 26.3 | 26.2 / 26.2 | 9.4 / 8.8 | 3.5 / 3.0 | 260.7 / 271.5 | 7.5 / 7.5 | 2.1 / 2.1 | 16.0 / 16.0 | 2509856.0 / 2509856.0 | 623 |
| h7boundguardctrl | 14 | 3.6 / 3.6 | 3.6 / 3.6 | 1.8 / 2.0 | 1.0 / 1.0 | 193.9 / 186.7 | 3.3 / 3.3 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h7boundguard | 2 | 15.3 / 15.3 | 15.2 / 15.2 | 6.9 / 7.2 | 0.5 / 0.5 | 219.1 / 225.9 | 7.1 / 7.1 | 0.8 / 0.8 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h7boundguard | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.2 / 6.9 | 4.0 / 4.0 | 235.5 / 235.7 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h7boundguard | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.4 / 3.6 | 3.0 / 3.0 | 202.7 / 192.6 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h7boundguard | 8 | 4.4 / 4.4 | 3.9 / 3.9 | 4.4 / 4.6 | 2.0 / 2.0 | 237.4 / 237.4 | 3.6 / 3.6 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h7boundguard | 13 | 26.3 / 26.3 | 26.2 / 26.2 | 9.8 / 9.3 | 3.5 / 3.5 | 251.8 / 257.7 | 7.5 / 7.5 | 2.1 / 2.1 | 16.0 / 16.0 | 2509856.0 / 2509856.0 | 626 |
| h7boundguard | 14 | 3.6 / 3.6 | 3.6 / 3.6 | 1.9 / 1.9 | 1.0 / 1.0 | 191.7 / 175.5 | 3.3 / 3.3 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h7newcorectrl | 3 | 15.1 / 15.1 | 15.1 / 15.1 | 6.9 / 6.9 | 7.0 / 7.0 | 152.3 / 153.0 | 2.9 / 2.9 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 642 |
| h7newcorectrl | 4 | 7.4 / 7.4 | 7.3 / 7.3 | 2.5 / 2.5 | 3.0 / 3.0 | 119.5 / 117.4 | 1.2 / 1.2 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 642 |
| h7newcore | 3 | 15.1 / 15.1 | 15.1 / 15.1 | 6.9 / 6.9 | 7.0 / 7.0 | 156.4 / 151.0 | 2.9 / 2.9 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 601 |
| h7newcore | 4 | 7.4 / 7.4 | 7.3 / 7.3 | 2.5 / 2.5 | 3.0 / 3.0 | 115.6 / 117.6 | 1.2 / 1.2 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 601 |
| h7otherctrl | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 5.8 / 6.2 | 4.0 / 4.0 | 259.3 / 268.6 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 625 |
| h7otherctrl | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.4 / 3.6 | 3.0 / 3.0 | 216.8 / 215.6 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 625 |
| h7other | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.3 / 6.8 | 4.0 / 4.0 | 257.0 / 258.9 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 625 |
| h7other | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.6 / 3.5 | 2.5 / 3.0 | 220.2 / 214.7 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 625 |

## Verification and reproduction

The candidate passed 67 focused cases, all 4,469 Release .NET tests and 2,785 installed-wheel Python tests. The native Iceberg installation check passed separately. All 72 generated membership checks passed. Both modes returned matching typed results for all 22 queries in both orders. Every finished profile released tracked state, queued bytes and spill. Tests ran on disposable data without external table access.

Use the [RAM-backed setup and study function](overnight-reader-widths.md#reproduce), [sweep function](early-spill-selection.md#verification-and-reproduction) and [sessions function](parallel-parquet-pairs.md#verification-and-reproduction) with the installed interpreters. Reserve 60 GiB of available RAM and 32 GiB of free space on both volumes. Use the resource supervisor and the offline wrapper with a private executable tmpfs. Choose physical CPUs available on the host. Run the single-query and worker measurements without competing benchmark jobs.

```bash
cpus=(16 17 18 19)
study h7smallctrl "$A" "$AA" .1 32 5 21 21
study h7small "$A" "$B" .1 32 5 21 21
study h7midctrl "$A" "$AA" .25 16 4 21 21 --duckdb-threads 1
study h7mid "$A" "$B" .25 16 4 21 21 --duckdb-threads 1
cpus=(14)
sweep h7sampleserial serial "$A" "$B" 3 1 all all --duckdb-threads 1
cpus=(28 29 30 31)
sweep h7samplebounded bounded "$A" "$B" 3 1 all all --duckdb-threads 1
cpus=(14)
sweep h7sctrl serial "$A" "$AA" 16 3 2,3,4,5,8,9,17,18,21 21,18,17,9,8,5,4,3,2 --duckdb-threads 1
sweep h7scheck serial "$A" "$B" 16 3 2,3,4,5,8,9,17,18,21 21,18,17,9,8,5,4,3,2 --duckdb-threads 1
cpus=(28 29 30 31)
sweep h7bctrl bounded "$A" "$AA" 12 3 2,3,4,5,6,8,9,11,12,13,14,21 21,14,13,12,11,9,8,6,5,4,3,2 --duckdb-threads 1
sweep h7bcheck bounded "$A" "$B" 12 3 2,3,4,5,6,8,9,11,12,13,14,21 21,14,13,12,11,9,8,6,5,4,3,2 --duckdb-threads 1
cpus=(14)
sweep h7serialguardctrl serial "$A" "$AA" 32 4 3,4,5 5,4,3 --duckdb-threads 1
sweep h7serialguard serial "$A" "$B" 32 4 3,4,5 5,4,3 --duckdb-threads 1
cpus=(16 17 18 19)
study h7boundguardctrl "$A" "$AA" .1 24 4 2,3,6,8,13,14 14,13,8,6,3,2 --duckdb-threads 1
study h7boundguard "$A" "$B" .1 24 4 2,3,6,8,13,14 14,13,8,6,3,2 --duckdb-threads 1
for wr in 8 28 52; do
    sessions "h7bootctrl$wr" "$A" "$AA" "$wr" 1
    sessions "h7boot$wr" "$A" "$B" "$wr" 1
done
cpus=(20)
sweep h7newcorectrl serial "$A" "$AA" 48 5 3,4 4,3 --duckdb-threads 1
sweep h7newcore serial "$A" "$B" 48 5 3,4 4,3 --duckdb-threads 1
cpus=(20 21 22 23)
study h7otherctrl "$A" "$AA" .1 48 5 3,6 6,3 --duckdb-threads 1
study h7other "$A" "$B" .1 48 5 3,6 6,3 --duckdb-threads 1
```
