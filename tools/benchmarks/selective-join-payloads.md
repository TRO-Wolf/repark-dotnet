# Reading Parquet payloads after a join key matches

**Keep the selective scan for eligible parallel joins.** In the final isolated SF 0.25 Q8 check, warm latency fell from 83.0 to 75.2 ms and profiled process CPU from 167.3 to 148.2 ms. The two order changes were −9.7% and −9.2% against −0.8% and −4.3% for identical wheels. At SF 0.1, the clearer benefit was lower worker allocation, from 5.88 to 4.38 MiB in the first comparison. The path trades 212 KiB of tracked scratch for smaller queued batches with four readers. First-action latency and dense workloads remain open questions.

## What changed

Q8 filters parts, then uses the part key to decide which line items can reach the result. [The previous change](narrowing-filtered-builds.md) removed unnecessary copies of orders. Line items still went through the full five-column scan. The [standalone decoder](overnight-reader-widths.md#q8-native-payloads) suggested that fewer calls could outweigh reading across small gaps. This experiment includes the cost of making that decision, opening the readers, building the real joins, returning the result to Python and releasing the workers' buffers.

At SF 0.1 the part lookup leads, with 147 matching keys from 20,000 rows. At SF 0.25 supplier leads and the part lookup runs third, with 360 keys from 50,000 rows. Both plans already had a completed integer bitset for part membership. The new [scan](../../src/RePark/Storage/Parquet/ParquetPayloadRead.cs) borrows it from the [join](../../docs/join-planning.md#selecting-parquet-payloads-with-an-inner-join) without changing the join order. Other filters, including the independent order lookup, remain active. The exact join still expands duplicate matches.

The first prototype allocated separate scratch for each column and row group. It took worker allocation from 9.78 to 12.58 MiB at SF 0.25. Sharing typed scratch across consecutive columns and groups on one reader brought the candidate back near baseline. Four readers reserve 217,088 bytes for positions, descriptors and physical scratch. Each returned Arrow batch owns its output independently. The group switches back to ordinary decoding if more than one in eight keys matches in its first batch. Only that initial batch can trigger the switch, before anything from that group is published.

## Conditions

Use the [same host, SDK and Python dependencies](overnight-reader-widths.md#inputs-and-method). A and AA are separate installations of the same Release wheel. The source at `5e55c5d` has the same engine as `911d2ad`. B is the candidate. The measurements use generated inputs and do not represent a production workload.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `911d2ad` | `50bad57bd069b6600d220eb18c9def8a4f92e30f4f8b728b5bcf7d9d73f7f03c` |
| B | `8797020` | `55024638b9f0066786c6b7f9218b6afb2a862660508fd88e920b8c4c4d0a6648` |
| SF 0.1 part | 20,000 rows | `c897b441a5bb73041cb1ac6618ea67f12c523891a8d6d989cc7b0bda1a01faae` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.25 part | 50,000 rows | `0ac20d6b8df11a0da25aef01cf1544f9bc5f3080477397dd8eda89046bd1c9d7` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |

Each comparison runs left, right, right, left and then right, left, left, right. The focused two-query runs also reverse query order. Cells show left / right. Warm is the mean of four session medians. MAD averages the within-session median absolute deviations. Forward and reverse changes are relative to A in each order, positive for slower. Cold averages one first action per session. Pull includes time through the first batch. Python measures result conversion. Times are milliseconds. The machine was shared. Several qualifications ran concurrently on separate CPU sets. Cold outliers and same-wheel differences limit conclusions about small effects.

Bounded checks use four lanes, four Parquet readers, 8,192 rows per batch, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Serial uses one lane and one reader with spill disabled. Separate profiles measure process CPU, driver wait and the sum of concurrent Arrow decoder times. **Decode excludes native payload reads.** Use total CPU and elapsed time to compare the two paths. Driver timing and allocation exclude work on reader threads.

## Query and reader results

At SF 0.25 the first two paired Q8 runs improved in both orders beyond their corresponding controls. The second had a 484.5 ms mean first action on A, well outside the other runs. The first isolated 36-call check was noisy even with identical wheels. The subsequent 40-call check, after the full suites finished, retained a 7.8 ms warm improvement. Worker allocation rose by about 0.12 MiB in the first pair at this scale. The maximum queued payload fell from 1.75 to 0.625 MiB at both scales.

At SF 0.1 the first pair improved by 10.5% and 4.3%. The reverse order in the second pair improved by only 1.6%, inside the 4.9% same-wheel movement. The reverse order in the 64-call check also stayed inside control variation. The last 56-call run improved by 7.3% and 10.0% against +3.2% and +5.6% for the control, with warm time moving from 39.4 to 36.0 ms. Cold time rose in both paired runs. Treat the allocation and physical work reductions separately from warm timing.

Run Q8 with Q6 as the filter control twice per scale. At SF 0.1 use 40 warm actions and six profiles per session. At SF 0.25 use 24 and four. Each noise pair uses A and AA. The other pairs use A and B.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2smallnoise | 8 | 39.4 / 40.5 | 2.5 / 1.9 | +2.1% | +3.7% | 212.6 / 221.6 | 39.1 / 40.3 | 0.1 / 0.1 | 77.0 / 78.0 | 50.8 / 48.8 | 14.7 / 12.8 |
| h2smallnoise | 6 | 21.7 / 21.5 | 1.5 / 1.3 | -3.9% | +1.7% | 162.5 / 158.4 | 21.4 / 21.2 | 0.1 / 0.1 | 39.2 / 38.1 | 22.7 / 22.9 | 4.3 / 7.3 |
| h2guardsmall | 8 | 39.5 / 36.5 | 2.0 / 1.7 | -10.5% | -4.3% | 215.2 / 218.1 | 39.2 / 36.3 | 0.1 / 0.1 | 79.4 / 68.4 | 50.8 / 22.4 | 13.6 / 11.5 |
| h2guardsmall | 6 | 21.6 / 21.8 | 1.3 / 1.1 | +0.1% | +1.7% | 154.5 / 156.5 | 21.3 / 21.5 | 0.1 / 0.1 | 38.9 / 37.2 | 23.2 / 21.2 | 5.6 / 6.7 |
| h2againnoise | 8 | 41.8 / 43.0 | 2.4 / 2.5 | +0.6% | +4.9% | 219.9 / 219.9 | 41.6 / 42.7 | 0.1 / 0.1 | 76.9 / 79.1 | 48.5 / 50.9 | 12.8 / 15.2 |
| h2againnoise | 6 | 22.8 / 22.2 | 1.7 / 1.7 | -4.5% | -1.2% | 171.6 / 162.4 | 22.5 / 21.9 | 0.1 / 0.1 | 38.4 / 40.1 | 21.6 / 22.7 | 5.5 / 6.1 |
| h2again | 8 | 40.7 / 39.0 | 1.7 / 2.3 | -6.6% | -1.6% | 228.1 / 243.1 | 40.4 / 38.7 | 0.1 / 0.1 | 76.7 / 71.9 | 48.9 / 23.9 | 14.4 / 13.1 |
| h2again | 6 | 22.8 / 21.6 | 1.2 / 1.2 | +0.3% | -10.3% | 162.8 / 159.2 | 22.5 / 21.4 | 0.1 / 0.1 | 37.9 / 40.0 | 21.9 / 22.7 | 6.3 / 6.4 |
| h2midnoise | 8 | 81.6 / 78.9 | 4.9 / 3.7 | -4.4% | -2.2% | 270.5 / 254.1 | 81.3 / 78.6 | 0.1 / 0.1 | 167.1 / 172.6 | 107.2 / 113.0 | 33.8 / 33.6 |
| h2midnoise | 6 | 40.4 / 40.6 | 2.0 / 2.1 | +1.5% | -0.5% | 174.4 / 175.6 | 40.1 / 40.3 | 0.1 / 0.1 | 84.4 / 82.6 | 51.1 / 52.2 | 16.1 / 15.3 |
| h2guardmid | 8 | 83.2 / 75.9 | 4.5 / 3.2 | -11.9% | -5.5% | 260.8 / 270.8 | 82.9 / 75.6 | 0.1 / 0.1 | 170.6 / 149.7 | 114.5 / 49.6 | 36.5 / 29.5 |
| h2guardmid | 6 | 40.2 / 43.1 | 2.4 / 2.1 | +7.6% | +6.6% | 180.3 / 173.9 | 40.0 / 42.8 | 0.1 / 0.1 | 95.0 / 87.5 | 53.2 / 52.6 | 8.5 / 16.0 |
| h2largenoise | 8 | 87.4 / 85.4 | 4.4 / 5.9 | -0.3% | -4.4% | 266.7 / 266.0 | 87.1 / 85.1 | 0.1 / 0.1 | 169.7 / 174.0 | 112.7 / 115.6 | 37.0 / 31.4 |
| h2largenoise | 6 | 42.7 / 42.1 | 2.7 / 2.2 | -5.2% | +2.7% | 194.6 / 183.5 | 42.4 / 41.8 | 0.1 / 0.1 | 86.1 / 81.4 | 53.0 / 51.3 | 14.4 / 18.9 |
| h2large | 8 | 89.6 / 77.8 | 7.6 / 4.3 | -8.3% | -17.6% | 484.5 / 279.2 | 89.3 / 77.5 | 0.1 / 0.1 | 167.5 / 158.0 | 111.3 / 57.0 | 38.0 / 32.2 |
| h2large | 6 | 42.5 / 47.3 | 2.7 / 3.7 | +21.0% | +2.4% | 342.5 / 242.1 | 42.2 / 47.0 | 0.1 / 0.1 | 88.7 / 88.5 | 55.0 / 51.9 | 17.9 / 20.0 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2smallnoise | 8 | 5.9 / 5.9 | 5.6 / 5.6 | 8.3 / 7.2 | 4.5 / 4.0 | 272.6 / 265.8 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 640 |
| h2smallnoise | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.7 / 4.1 | 3.0 / 3.5 | 209.7 / 220.7 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 640 |
| h2guardsmall | 8 | 5.9 / 4.4 | 5.6 / 3.9 | 8.3 / 4.0 | 4.0 / 2.0 | 266.3 / 247.3 | 3.3 / 3.6 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h2guardsmall | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.3 / 3.5 | 2.0 / 3.0 | 206.6 / 211.2 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h2againnoise | 8 | 5.9 / 5.9 | 5.6 / 5.6 | 7.8 / 7.4 | 4.0 / 4.0 | 266.0 / 266.4 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h2againnoise | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.4 / 3.9 | 3.0 / 3.5 | 202.5 / 217.6 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h2again | 8 | 5.9 / 4.4 | 5.6 / 3.9 | 7.9 / 4.9 | 4.0 / 2.0 | 258.9 / 259.1 | 3.3 / 3.6 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 622 |
| h2again | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.5 / 3.5 | 2.5 / 2.5 | 213.4 / 221.4 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 622 |
| h2midnoise | 8 | 9.8 / 9.8 | 9.1 / 9.1 | 16.9 / 16.3 | 10.0 / 10.0 | 320.6 / 313.5 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h2midnoise | 6 | 0.6 / 0.6 | 0.2 / 0.2 | 9.0 / 9.4 | 15.0 / 14.0 | 226.6 / 222.6 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h2guardmid | 8 | 9.8 / 9.9 | 9.1 / 8.7 | 16.1 / 7.9 | 10.0 / 5.0 | 314.4 / 311.4 | 6.3 / 6.5 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h2guardmid | 6 | 0.6 / 0.6 | 0.2 / 0.2 | 9.1 / 9.3 | 13.0 / 13.5 | 240.8 / 239.8 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h2largenoise | 8 | 9.8 / 9.8 | 9.1 / 9.1 | 15.9 / 17.3 | 10.5 / 10.0 | 310.2 / 313.3 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |
| h2largenoise | 6 | 0.6 / 0.7 | 0.2 / 0.2 | 9.9 / 9.3 | 14.5 / 14.0 | 227.2 / 231.2 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |
| h2large | 8 | 9.8 / 9.9 | 9.1 / 8.7 | 15.6 / 11.2 | 9.5 / 5.0 | 325.4 / 298.7 | 6.3 / 6.5 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 771 |
| h2large | 6 | 0.6 / 0.7 | 0.2 / 0.2 | 9.4 / 8.6 | 13.0 / 12.0 | 237.8 / 233.0 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 771 |

Run Q8 alone, using 64 actions and six profiles at SF 0.1 and 36 actions and five profiles at SF 0.25. After the suites and initial comparisons finished, repeat in sequence on CPUs 16–19 with 40 actions and five profiles at SF 0.25 (single), then 56 and six at SF 0.1 (resident). Pairs ending in `ctrl` use A and AA.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2isolatedctrl | 8 | 44.6 / 45.0 | 3.0 / 3.3 | +5.7% | -4.0% | 408.0 / 286.8 | 44.3 / 44.7 | 0.1 / 0.1 | 81.9 / 83.4 | 51.4 / 53.1 | 14.1 / 14.7 |
| h2isolated | 8 | 44.9 / 41.9 | 3.8 / 3.4 | -11.3% | -2.0% | 470.8 / 512.3 | 44.6 / 41.6 | 0.1 / 0.1 | 81.3 / 75.7 | 52.1 / 25.3 | 15.4 / 12.4 |
| h2quarterctrl | 8 | 90.7 / 91.3 | 7.4 / 8.7 | +12.6% | -9.7% | 334.9 / 277.4 | 90.3 / 91.0 | 0.1 / 0.1 | 172.9 / 176.8 | 113.0 / 115.4 | 39.6 / 35.5 |
| h2quarter | 8 | 91.9 / 78.2 | 9.7 / 4.8 | -18.8% | -11.0% | 405.8 / 359.3 | 91.6 / 77.9 | 0.1 / 0.1 | 177.9 / 150.4 | 114.6 / 50.3 | 35.8 / 33.0 |
| h2singlectrl | 8 | 84.1 / 82.0 | 4.3 / 6.8 | -0.8% | -4.3% | 260.8 / 255.9 | 83.9 / 81.7 | 0.1 / 0.1 | 168.6 / 165.2 | 110.3 / 106.4 | 36.3 / 34.9 |
| h2single | 8 | 83.0 / 75.2 | 4.3 / 4.0 | -9.7% | -9.2% | 247.1 / 245.4 | 82.8 / 74.9 | 0.1 / 0.1 | 167.3 / 148.2 | 109.8 / 48.9 | 34.5 / 30.9 |
| h2residentctrl | 8 | 38.2 / 39.9 | 2.3 / 2.3 | +3.2% | +5.6% | 207.6 / 195.1 | 37.9 / 39.6 | 0.1 / 0.1 | 76.6 / 72.6 | 49.0 / 44.9 | 13.4 / 13.8 |
| h2resident | 8 | 39.4 / 36.0 | 2.4 / 1.7 | -7.3% | -10.0% | 211.6 / 207.9 | 39.2 / 35.7 | 0.1 / 0.1 | 74.2 / 68.1 | 48.3 / 22.5 | 12.9 / 12.9 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2isolatedctrl | 8 | 5.9 / 5.9 | 5.6 / 5.6 | 7.2 / 7.4 | 3.5 / 4.0 | 279.2 / 276.6 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 616 |
| h2isolated | 8 | 5.9 / 4.4 | 5.6 / 3.9 | 8.3 / 4.6 | 4.0 / 2.0 | 266.3 / 236.8 | 3.3 / 3.6 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h2quarterctrl | 8 | 9.8 / 9.8 | 9.1 / 9.1 | 17.0 / 16.7 | 10.5 / 10.5 | 324.8 / 324.6 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h2quarter | 8 | 9.8 / 9.9 | 9.1 / 8.7 | 16.6 / 7.5 | 10.0 / 5.0 | 327.9 / 300.8 | 6.3 / 6.5 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h2singlectrl | 8 | 9.8 / 9.8 | 9.1 / 9.1 | 15.6 / 14.8 | 11.0 / 10.0 | 343.1 / 337.7 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |
| h2single | 8 | 9.8 / 9.9 | 9.1 / 8.7 | 15.6 / 7.1 | 10.0 / 5.0 | 343.1 / 325.3 | 6.3 / 6.5 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 771 |
| h2residentctrl | 8 | 5.9 / 5.9 | 5.6 / 5.6 | 7.6 / 7.5 | 4.0 / 5.0 | 266.3 / 272.5 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 611 |
| h2resident | 8 | 5.9 / 4.4 | 5.6 / 3.9 | 7.9 / 4.4 | 4.0 / 2.0 | 281.5 / 258.9 | 3.3 / 3.6 | 1.8 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |

## What the counters measure

The first comparison at each scale gives the following profile medians and stable counts. Scan, join and aggregate times are exclusive driver times. The scan counts rows leaving the first fact scan. Chain counts cover later membership checks across the plan, including work on dimensions. They exclude the new key test inside the reader. Joined rows count the output of the entire chain. The second table counts payload positions on B, except for the tracked peak which compares both builds. JIT deltas here are from profiles after warm actions.

| SF | Fact scan rows | Chain tested | Chain rejected | Joined rows | Scan ms | Join ms | Aggregate ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 600,572 / 4,485 | 662,221 / 66,134 | 613,612 / 52,948 | 282 | 14.90 / 12.63 | 10.09 / 8.91 | 0.78 / 0.63 |
| 0.25 | 1,499,579 / 10,856 | 1,664,830 / 176,107 | 1,620,554 / 131,831 | 686 | 34.74 / 29.07 | 22.26 / 22.50 | 4.41 / 1.49 |

| SF | Keys | Materialized | Decoded | Skipped | Read calls | Skip calls | Tracked peak B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 600,572 | 17,940 | 1,360,288 | 1,042,000 | 3,192 | 2,772 | 3,506,066 / 3,723,154 |
| 0.25 | 1,499,579 | 43,424 | 3,359,352 | 2,638,964 | 8,040 | 6,864 | 6,637,440 / 6,854,528 |

| SF | Worker alloc MiB | Gen0 | Gen1 | Gen2 | Pause ms | JIT methods | JIT ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 5.88 / 4.38 | 4.00 / 2.00 | 4.00 / 2.00 | 4.00 / 2.00 | 8.25 / 4.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| 0.25 | 9.77 / 9.89 | 10.00 / 5.00 | 10.00 / 5.00 | 10.00 / 5.00 | 16.13 / 7.88 | 0.00 / 0.00 | 0.00 / 0.00 |

In both plans each key has four payload positions. Decoded plus skipped accounts for all four. Native reads can include positions between matches. Only the selected payload values reach the Arrow output. Unread suffixes count as skipped values but require no skip call. These counts cannot determine physical bytes read or pages decompressed. See [profile definitions](../../docs/operations.md#selective-parquet-reads).

### Decoder controls

Run the [native benchmark](selective_payload_native/README.md#run-locally) on CPUs 0–3 with the same part and lineitem inputs and the [edge case](overnight-reader-widths.md#q8-native-payloads) with 13 matches in 65,714 rows. One process per input runs twelve rotating rounds after warm-up. All 216 timed passes matched the ordered reference including positions, nulls and exact decimals. Gap zero uses ordinary Arrow decoding so the native payload counters are zero. Gaps 32 and 256 trade calls against positions traversed by the physical reader. A gap of 256 reproduced the full-query counts exactly. Scratch excludes Arrow output, the reference, the key set and native memory.

| Input | Readers | Gap | Elapsed | MAD | CPU | Alloc MiB | Scratch B | Reads | Skips | Decoded | Skipped |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 1 | 0 | 40.04 | 1.67 | 41.60 | 0.59 | 33,792 | 0 | 0 | 0 | 0 |
| 0.1 | 1 | 32 | 39.67 | 1.62 | 50.13 | 0.49 | 54,272 | 14,256 | 14,256 | 71,928 | 2,330,360 |
| 0.1 | 1 | 256 | 37.17 | 0.70 | 47.61 | 0.48 | 54,272 | 3,192 | 2,772 | 1,360,288 | 1,042,000 |
| 0.1 | 4 | 0 | 18.54 | 1.27 | 56.78 | 0.70 | 135,168 | 0 | 0 | 0 | 0 |
| 0.1 | 4 | 32 | 20.39 | 2.23 | 59.54 | 0.64 | 217,088 | 14,256 | 14,256 | 71,928 | 2,330,360 |
| 0.1 | 4 | 256 | 18.45 | 2.58 | 54.69 | 0.64 | 217,088 | 3,192 | 2,772 | 1,360,288 | 1,042,000 |
| 0.25 | 1 | 0 | 100.41 | 1.17 | 102.42 | 1.40 | 33,792 | 0 | 0 | 0 | 0 |
| 0.25 | 1 | 32 | 101.60 | 2.54 | 104.08 | 1.11 | 54,272 | 34,424 | 34,424 | 176,904 | 5,821,412 |
| 0.25 | 1 | 256 | 97.66 | 2.25 | 101.89 | 1.11 | 54,272 | 8,040 | 6,864 | 3,359,352 | 2,638,964 |
| 0.25 | 4 | 0 | 41.31 | 4.58 | 124.86 | 1.50 | 135,168 | 0 | 0 | 0 | 0 |
| 0.25 | 4 | 32 | 33.74 | 5.25 | 117.12 | 1.26 | 217,088 | 34,424 | 34,424 | 176,904 | 5,821,412 |
| 0.25 | 4 | 256 | 32.59 | 4.71 | 107.67 | 1.26 | 217,088 | 8,040 | 6,864 | 3,359,352 | 2,638,964 |
| Edges | 1 | 0 | 10.15 | 0.38 | 10.40 | 0.08 | 33,792 | 0 | 0 | 0 | 0 |
| Edges | 1 | 32 | 3.91 | 0.21 | 4.09 | 0.08 | 54,272 | 40 | 24 | 172 | 262,684 |
| Edges | 1 | 256 | 3.92 | 0.15 | 4.02 | 0.08 | 54,272 | 36 | 20 | 876 | 261,980 |
| Edges | 4 | 0 | 5.89 | 0.30 | 15.21 | 0.19 | 135,168 | 0 | 0 | 0 | 0 |
| Edges | 4 | 32 | 2.39 | 0.26 | 6.29 | 0.24 | 217,088 | 40 | 24 | 172 | 262,684 |
| Edges | 4 | 256 | 2.41 | 0.34 | 6.33 | 0.24 | 217,088 | 36 | 20 | 876 | 261,980 |

## Skew and fallback

Sparse key domains do not guarantee few matches. An early prototype without the density check used 11.91 MiB of worker allocation on the first-join all-hit fixture against 6.71 MiB on A. The guard brings B to 6.94 MiB on the longer run. The remaining cost includes opening a key reader and reading the first key batch again in each dense group. A group with few matches at the start and many near the end still uses selection throughout.

Warm times varied widely on dense groups. For example, with part later and every non-null key matching, an eight-call run moved from 61.78 to 69.24 ms and the 40-call run below moved from 45.57 to 57.06 ms. The unchanged wheel moved from 66.01 to 45.10 ms at 40 calls. We repeated the two dense cases in fresh sessions on CPUs 12–15 to include C, the candidate with late materialization disabled. Run A B C C B A, then B C A A C B with the case order reversed. Each session has one initial call, 56 warm calls and a separate profile. Forward and reverse compare B against A and C. The all-hit later-join slowdown reversed in both orders. There is no reliable dense latency win. Budget for roughly 0.2 MiB of extra scratch and check actual hit distributions.

| Key | Hits % | Warm A / B / C | MAD | CPU | Alloc MiB | F vs A / C | R vs A / C |
| --- | --- | --- | --- | --- | --- | --- | --- |
| First | 25 | 30.49 / 20.60 / 23.97 | 6.46 / 4.47 / 7.16 | 55.64 / 33.78 / 33.26 | 1.97 / 2.19 / 1.96 | -42.6% / -21.0% | -20.4% / -7.1% |
| First | 100 | 47.17 / 46.84 / 56.15 | 8.02 / 8.30 / 11.50 | 74.32 / 70.66 / 84.54 | 6.71 / 6.94 / 6.71 | -10.7% / +2.3% | +11.0% / -29.0% |
| Later | 25 | 24.21 / 22.12 / 24.67 | 7.46 / 3.52 / 6.10 | 42.79 / 32.98 / 44.94 | 3.20 / 3.42 / 3.19 | +4.3% / +15.9% | -20.9% / -30.2% |
| Later | 100 | 47.67 / 40.64 / 56.04 | 7.65 / 5.39 / 9.37 | 71.29 / 58.91 / 69.63 | 11.76 / 11.98 / 11.75 | -12.6% / -32.7% | -16.6% / -21.7% |

The table uses two sessions per side and join position, with one initial action, 40 warm actions and a separate profile per session on CPUs 4–7. Run A B B A with part first and B A A B with part later, reversing the order of the hit rates. Warm and MAD average the two session medians and deviations. CPU, worker allocation and peak tracked memory average the two profiles. Memory is in MiB. Hits are target percentages before nulls and duplicate expansion. Tested counts keys in groups that used selective payload reads. The last group has only three rows.

| Key | Hits % | Rows | Tested | Warm | MAD | CPU | Worker alloc | Peak tracked |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| First | 0 | 0 | 131099 | 10.88 / 3.50 | 1.26 / 0.37 | 29.69 / 10.64 | 0.23 / 0.36 | 0.02 / 0.23 |
| First | 1 | 1345 | 131099 | 11.47 / 8.73 | 1.45 / 0.89 | 28.27 / 22.06 | 0.35 / 0.58 | 0.09 / 0.29 |
| First | 5 | 6609 | 131099 | 12.20 / 9.47 | 0.95 / 1.49 | 28.29 / 26.89 | 0.61 / 1.05 | 0.31 / 0.52 |
| First | 25 | 32932 | 3 | 22.96 / 22.23 | 5.96 / 5.77 | 42.28 / 49.76 | 1.97 / 2.19 | 1.51 / 1.71 |
| First | 100 | 131609 | 0 | 47.93 / 45.59 | 7.88 / 5.08 | 62.01 / 74.38 | 6.72 / 6.94 | 3.12 / 3.32 |
| Later | 0 | 0 | 131099 | 12.12 / 3.77 | 0.89 / 0.56 | 23.93 / 8.34 | 0.23 / 0.36 | 0.02 / 0.23 |
| Later | 1 | 1345 | 131099 | 11.18 / 8.01 | 1.52 / 1.05 | 35.55 / 21.73 | 0.41 / 0.59 | 0.09 / 0.29 |
| Later | 5 | 6609 | 131099 | 13.74 / 8.87 | 1.46 / 1.27 | 28.79 / 25.48 | 0.88 / 1.07 | 0.31 / 0.52 |
| Later | 25 | 32932 | 3 | 29.13 / 31.65 | 4.43 / 3.84 | 47.60 / 54.17 | 3.20 / 3.42 | 1.48 / 1.69 |
| Later | 100 | 131609 | 0 | 45.57 / 57.06 | 4.91 / 8.45 | 59.86 / 98.73 | 11.76 / 12.01 | 3.12 / 3.32 |

To regenerate the skew control, write 131,099 facts in groups of 16,387. Use zero-based signed 64-bit IDs `i`, zone `i % 2` and part key `(i % 128) * 128 + int(i * 37 % 100 >= hits)` with nulls at multiples of 257. Amount is decimal(18,3) with unscaled value `i - 11000` and nulls at multiples of seven. Write zones 0 and 1 once each. Use part IDs 0 through 16,382 and append one duplicate zero. Set enabled to zero on multiples of 128 and one otherwise. Use the bounded settings with join reordering off and right builds. Swap the two joins for the second order.

```sql
SELECT count(*), sum(id), sum(amount), sum(zone), sum(enabled)
FROM (SELECT id, part AS item, zone, amount FROM facts) AS f
JOIN (SELECT item, enabled FROM parts WHERE enabled < 1) AS p USING (item)
JOIN zones USING (zone)
```

Check every result against IDs with non-null part keys and `i * 37 % 100 < hits`. Count multiples of 128 twice. Exclude null amounts only from their sum. Empty sums are null. Repeat the 0%, 1% and 100% cases with runtime join filters off. All answers matched, including the disabled path.

## All 22 queries

Run both orders with three warm actions and one profile at SF 0.1. Each leg verified the full reference answer. Serial Q14 already used selective decoding. The bounded run adds Q8 alongside Q14. Other queries returned zero late predicate rows. Both modes preserved spill runs, bytes written and peak spill per query. The totals below sum the per-query measurements. Treat the short runs as regression screens.

### Serial

Warm total moved from 968.88 to 957.30 ms, cold from 4,560.40 to 4,501.94 ms. Tracked memory peaked at 58.46 MiB on both builds. Peak worker RSS was 175.14 / 161.31 MiB and the maximum sampled process tree was 641.18 MiB. No spill or queued bytes.

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 65.15 / 65.36 | 0.63 / 0.68 | +1.7% | -1.0% | 219.56 / 201.03 | 65.42 / 65.26 | 0.46 / 0.46 |
| 2 | 20.22 / 19.02 | 0.79 / 0.46 | -3.5% | -8.3% | 180.77 / 187.42 | 18.19 / 17.93 | 6.09 / 6.09 |
| 3 | 43.46 / 41.46 | 1.03 / 1.05 | +4.0% | -11.5% | 214.07 / 216.03 | 41.54 / 42.20 | 15.15 / 15.15 |
| 4 | 26.01 / 27.03 | 0.33 / 0.30 | +3.4% | +4.5% | 181.06 / 182.26 | 27.31 / 28.41 | 7.35 / 7.35 |
| 5 | 38.26 / 40.09 | 0.67 / 0.78 | +5.1% | +4.5% | 194.74 / 205.69 | 39.33 / 39.50 | 3.58 / 3.58 |
| 6 | 26.76 / 27.05 | 0.90 / 0.78 | -0.0% | +2.1% | 157.40 / 156.48 | 26.57 / 27.53 | 0.24 / 0.24 |
| 7 | 46.17 / 46.35 | 0.92 / 0.47 | -0.4% | +1.2% | 228.49 / 223.57 | 45.71 / 45.74 | 12.71 / 12.71 |
| 8 | 57.04 / 55.13 | 0.47 / 0.98 | -4.5% | -2.2% | 226.67 / 253.72 | 57.29 / 55.81 | 5.39 / 5.39 |
| 9 | 71.18 / 67.94 | 2.51 / 1.10 | -4.6% | -4.5% | 242.30 / 233.94 | 71.18 / 68.74 | 7.62 / 7.61 |
| 10 | 62.43 / 61.09 | 1.60 / 0.77 | -0.1% | -4.1% | 243.52 / 248.85 | 61.73 / 60.10 | 12.89 / 12.89 |
| 11 | 27.81 / 27.77 | 1.80 / 2.02 | -2.7% | +2.4% | 190.24 / 189.78 | 22.40 / 22.67 | 3.70 / 3.70 |
| 12 | 47.51 / 46.77 | 1.08 / 0.79 | +0.3% | -3.4% | 280.98 / 206.38 | 47.48 / 46.37 | 1.84 / 1.83 |
| 13 | 46.65 / 45.66 | 2.41 / 0.56 | -4.4% | +0.1% | 144.08 / 146.09 | 45.19 / 44.80 | 8.75 / 8.75 |
| 14 | 35.72 / 35.60 | 1.74 / 1.45 | -1.6% | +0.8% | 197.23 / 188.24 | 33.84 / 33.34 | 2.10 / 1.67 |
| 15 | 24.70 / 24.48 | 1.40 / 0.43 | -3.6% | +1.8% | 176.74 / 175.74 | 25.45 / 25.54 | 2.80 / 2.80 |
| 16 | 13.51 / 13.43 | 1.07 / 1.35 | -2.0% | +0.7% | 177.70 / 171.53 | 12.36 / 12.22 | 2.89 / 2.89 |
| 17 | 58.03 / 57.98 | 0.63 / 2.28 | -3.4% | +3.3% | 226.46 / 218.74 | 63.09 / 60.60 | 18.78 / 18.77 |
| 18 | 46.80 / 43.35 | 0.97 / 0.76 | -9.9% | -4.9% | 216.84 / 214.77 | 48.18 / 43.39 | 22.95 / 22.95 |
| 19 | 66.03 / 65.58 | 0.47 / 0.88 | -1.0% | -0.3% | 214.78 / 211.48 | 67.50 / 66.78 | 2.53 / 2.53 |
| 20 | 44.86 / 44.06 | 2.02 / 1.09 | -8.0% | +4.9% | 206.82 / 210.97 | 43.46 / 44.30 | 12.18 / 12.18 |
| 21 | 66.62 / 68.79 | 1.52 / 1.55 | +6.6% | -0.1% | 255.90 / 274.40 | 66.30 / 68.41 | 29.82 / 29.83 |
| 22 | 33.97 / 33.33 | 0.92 / 0.62 | -2.6% | -1.2% | 184.03 / 184.83 | 34.78 / 34.08 | 6.80 / 6.80 |

### Bounded

Warm total moved from 1,244.99 to 1,156.10 ms, cold from 4,581.88 to 4,649.83 ms. Both builds peaked at 8.45 MiB tracked, 3.25 MiB queued and 4.93 MiB spill. Peak worker RSS was 231.28 / 239.56 MiB. The largest sampled process tree was 615.33 MiB.

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 50.01 / 46.42 | 1.36 / 1.61 | -24.7% | +17.9% | 180.00 / 182.30 | 90.11 / 102.90 | 0.54 / 0.56 |
| 2 | 56.04 / 55.30 | 1.62 / 2.19 | -23.1% | +26.2% | 216.38 / 222.93 | 70.08 / 72.75 | 15.31 / 15.31 |
| 3 | 31.95 / 31.95 | 0.85 / 3.03 | -6.5% | +6.1% | 192.60 / 190.19 | 56.75 / 56.63 | 4.12 / 4.24 |
| 4 | 28.95 / 22.97 | 2.51 / 1.20 | -17.6% | -23.9% | 186.87 / 187.96 | 47.09 / 43.07 | 1.06 / 1.06 |
| 5 | 45.29 / 41.99 | 2.44 / 2.68 | -9.1% | -5.3% | 203.80 / 204.78 | 77.04 / 86.05 | 6.43 / 6.66 |
| 6 | 21.81 / 23.32 | 0.83 / 0.62 | +10.1% | +4.1% | 163.31 / 167.99 | 41.10 / 41.93 | 0.31 / 0.33 |
| 7 | 40.45 / 39.03 | 3.46 / 0.45 | +8.7% | -14.3% | 210.80 / 222.95 | 67.17 / 66.10 | 4.90 / 4.91 |
| 8 | 49.62 / 36.59 | 6.48 / 0.68 | -21.5% | -30.8% | 220.67 / 229.04 | 73.98 / 68.87 | 5.89 / 4.51 |
| 9 | 114.96 / 107.24 | 14.30 / 4.87 | +4.7% | -16.3% | 280.57 / 265.62 | 173.10 / 183.77 | 15.48 / 15.48 |
| 10 | 78.45 / 77.19 | 5.67 / 4.22 | +4.7% | -7.4% | 245.74 / 246.75 | 139.34 / 170.84 | 11.22 / 11.23 |
| 11 | 44.57 / 46.81 | 2.24 / 2.37 | +11.1% | -1.6% | 188.42 / 205.07 | 48.99 / 44.63 | 4.19 / 4.20 |
| 12 | 39.75 / 37.77 | 4.22 / 2.03 | -8.8% | -1.5% | 199.65 / 208.92 | 77.41 / 63.55 | 1.21 / 1.21 |
| 13 | 74.48 / 74.16 | 8.81 / 8.89 | -4.1% | +3.7% | 183.79 / 188.04 | 105.87 / 108.03 | 26.28 / 26.28 |
| 14 | 48.20 / 40.54 | 9.30 / 2.52 | -21.2% | -10.2% | 189.27 / 207.64 | 37.18 / 39.57 | 3.98 / 3.64 |
| 15 | 23.63 / 20.38 | 0.62 / 0.90 | -12.1% | -15.2% | 162.88 / 168.38 | 38.39 / 37.69 | 3.31 / 3.31 |
| 16 | 56.84 / 51.77 | 4.60 / 1.89 | -3.5% | -13.6% | 206.93 / 208.95 | 78.47 / 61.34 | 8.30 / 8.23 |
| 17 | 47.44 / 46.98 | 1.86 / 2.08 | -1.7% | -0.2% | 189.15 / 198.63 | 82.35 / 82.57 | 2.43 / 2.39 |
| 18 | 147.25 / 109.72 | 32.00 / 4.28 | -19.6% | -31.4% | 245.74 / 249.54 | 293.95 / 170.58 | 6.46 / 6.38 |
| 19 | 56.97 / 54.22 | 2.15 / 2.63 | -11.1% | +1.7% | 203.96 / 202.47 | 105.96 / 99.35 | 2.59 / 2.60 |
| 20 | 50.96 / 42.43 | 10.69 / 2.35 | -4.6% | -25.7% | 240.26 / 209.26 | 70.25 / 71.52 | 9.12 / 9.13 |
| 21 | 99.81 / 112.91 | 5.32 / 5.81 | +8.4% | +18.3% | 285.79 / 294.40 | 173.48 / 169.58 | 18.96 / 18.67 |
| 22 | 37.54 / 36.43 | 1.56 / 4.36 | +8.6% | -12.3% | 185.28 / 188.01 | 40.96 / 42.21 | 7.05 / 7.02 |

## Regression checks

The short sweeps showed two-order losses on serial Q4 and Q5 and bounded Q6 and Q21. At 16 calls the serial losses reversed. Bounded Q6 also rose in both paired Q8 comparisons at SF 0.25, by 7.6% and 6.6% in the first and 21.0% and 2.4% in the second. Q6 took the ordinary path in every run. On its own the two orders split at SF 0.1, then both improved at SF 0.25. Check scheduling and reader wait when Q6 shares the run with Q8.

Q21 moved +8.4% and +18.3% in the short suite. The longer group split by order. On its own, warm Q21 changed −0.1% and −0.7% with a +1.1% and +3.3% control. Its mean cold time rose from 288.1 to 382.1 ms in that run. First-action time varied even on the identical installations. Separate fresh, prestarted and instrumented sessions before attributing that difference to the engine.

Serial Q10 moved +7.8% and +4.1% in the subgroup. In isolation it moved +1.1% and +1.4% with a −1.1% and +1.6% control. Bounded Q10 varied by more than 26% in the control. Keep Q10 on the watch list. Q3 and Q14 split by order in both subgroups. Shared scratch saved about 0.43 MiB of worker allocation on Q14 in both modes.

Repeat serial queries with 16 warm actions and three profiles per session, bounded with 12 and three. F and R separate the two orders. Control compares A to AA. Change compares A to B.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | MAD | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 3 | -3.4% | -2.5% | +2.6% | -0.7% | 38.07 / 38.43 | 0.64 / 1.26 | 218.36 / 245.06 | 41.08 / 40.21 | 15.15 / 15.15 |
| Serial | 4 | -0.7% | +4.9% | -6.1% | -4.5% | 26.15 / 24.76 | 0.75 / 0.38 | 219.98 / 273.22 | 27.52 / 26.80 | 7.35 / 7.35 |
| Serial | 5 | +2.0% | +1.3% | -0.4% | -1.6% | 37.91 / 37.53 | 0.78 / 0.71 | 257.25 / 228.55 | 39.44 / 40.46 | 3.58 / 3.58 |
| Serial | 8 | +1.7% | -0.8% | +0.7% | -2.6% | 55.16 / 54.61 | 1.30 / 1.24 | 277.25 / 251.11 | 56.96 / 56.42 | 5.38 / 5.38 |
| Serial | 10 | -2.2% | +5.2% | +7.8% | +4.1% | 58.13 / 61.58 | 0.81 / 2.19 | 246.99 / 253.76 | 61.01 / 63.29 | 12.89 / 12.89 |
| Serial | 14 | +25.0% | +2.0% | -0.4% | +2.1% | 33.81 / 34.10 | 0.87 / 1.10 | 217.85 / 242.74 | 34.39 / 35.12 | 2.10 / 1.67 |
| Serial | 15 | +5.1% | -3.3% | +1.0% | -1.1% | 23.37 / 23.36 | 0.93 / 0.70 | 227.82 / 227.70 | 24.21 / 24.64 | 2.80 / 2.80 |
| Bounded | 3 | +9.8% | -14.6% | +12.0% | -9.6% | 31.08 / 31.59 | 3.85 / 4.47 | 259.52 / 232.47 | 61.75 / 63.10 | 4.12 / 4.12 |
| Bounded | 5 | +20.9% | +19.7% | -15.3% | -22.1% | 57.14 / 46.24 | 12.13 / 7.93 | 229.94 / 213.58 | 105.95 / 94.88 | 6.43 / 6.44 |
| Bounded | 7 | +6.9% | +0.0% | -7.1% | -7.6% | 43.21 / 40.02 | 7.85 / 4.71 | 210.99 / 212.32 | 81.96 / 85.37 | 4.90 / 4.91 |
| Bounded | 10 | -27.4% | -26.6% | -18.5% | +16.5% | 112.58 / 110.32 | 23.04 / 12.34 | 244.99 / 243.72 | 220.83 / 206.43 | 11.23 / 11.23 |
| Bounded | 14 | +3.6% | +2.7% | +6.8% | -7.5% | 46.66 / 46.59 | 5.54 / 5.96 | 189.19 / 193.42 | 54.18 / 49.10 | 3.99 / 3.56 |
| Bounded | 15 | +0.2% | -16.4% | -25.4% | -2.6% | 24.49 / 20.40 | 3.79 / 1.44 | 191.87 / 250.27 | 41.39 / 36.72 | 3.27 / 3.28 |
| Bounded | 17 | -6.6% | -14.0% | -17.8% | -6.5% | 53.85 / 47.04 | 4.54 / 3.56 | 262.96 / 199.32 | 108.69 / 97.29 | 2.38 / 2.39 |
| Bounded | 21 | -2.7% | +0.9% | -14.5% | +3.0% | 122.57 / 115.41 | 8.25 / 8.28 | 362.53 / 300.16 | 194.31 / 190.21 | 18.68 / 18.73 |

Repeat Q6 alone at SF 0.1 with 64 actions and eight profiles and SF 0.25 with 48 actions and six profiles. Repeat bounded Q21 alone at SF 0.1 with 28 actions and four profiles. Repeat serial Q10 alone at SF 0.1 with 36 actions and five profiles. Noise pairs use A and AA.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2q6noise | 6 | 22.6 / 23.1 | 1.6 / 1.7 | +2.5% | +1.1% | 166.1 / 187.3 | 22.4 / 22.8 | 0.1 / 0.1 | 39.2 / 41.0 | 22.5 / 23.1 | 5.7 / 5.6 |
| h2q6 | 6 | 23.2 / 22.6 | 2.4 / 1.8 | +2.0% | -6.9% | 239.2 / 213.9 | 23.0 / 22.4 | 0.1 / 0.1 | 40.7 / 38.1 | 23.4 / 22.3 | 5.4 / 6.0 |
| h2sixnoise | 6 | 43.9 / 44.3 | 3.4 / 4.4 | -3.5% | +5.2% | 183.9 / 219.9 | 43.7 / 43.9 | 0.1 / 0.1 | 86.9 / 84.6 | 55.2 / 52.2 | 20.1 / 21.1 |
| h2six | 6 | 46.3 / 42.9 | 3.8 / 4.6 | -1.0% | -13.0% | 238.0 / 268.4 | 46.1 / 42.7 | 0.1 / 0.1 | 84.6 / 87.1 | 52.3 / 55.4 | 16.3 / 20.7 |
| h2q21noise | 21 | 126.0 / 128.7 | 9.4 / 10.9 | +1.1% | +3.3% | 375.7 / 293.6 | 125.7 / 128.4 | 0.1 / 0.1 | 206.3 / 211.7 | 56.6 / 58.1 | 10.9 / 10.0 |
| h2q21 | 21 | 121.9 / 121.4 | 10.5 / 11.5 | -0.1% | -0.7% | 288.1 / 382.1 | 121.6 / 121.1 | 0.1 / 0.1 | 216.9 / 201.1 | 58.7 / 45.4 | 9.8 / 7.3 |
| h2tennoise | 10 | 56.1 / 56.2 | 0.8 / 0.8 | -1.1% | +1.6% | 232.4 / 227.3 | 55.8 / 55.9 | 0.1 / 0.1 | 60.0 / 59.4 | 40.7 / 40.7 | 0.0 / 0.0 |
| h2ten | 10 | 55.4 / 56.1 | 0.5 / 0.7 | +1.1% | +1.4% | 224.8 / 238.4 | 55.1 / 55.8 | 0.1 / 0.2 | 59.5 / 58.3 | 40.7 / 40.6 | 0.0 / 0.0 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h2q6noise | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.8 / 3.7 | 3.0 / 3.0 | 235.8 / 221.2 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |
| h2q6 | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.5 / 3.6 | 3.0 / 2.5 | 213.1 / 219.8 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h2sixnoise | 6 | 0.6 / 0.7 | 0.2 / 0.2 | 10.4 / 9.3 | 14.0 / 13.0 | 248.9 / 267.3 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |
| h2six | 6 | 0.6 / 0.7 | 0.2 / 0.2 | 8.8 / 9.2 | 13.0 / 12.0 | 240.7 / 246.6 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |
| h2q21noise | 21 | 18.7 / 18.7 | 18.2 / 18.2 | 14.3 / 12.0 | 10.0 / 9.5 | 223.8 / 243.1 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 633 |
| h2q21 | 21 | 18.7 / 18.8 | 18.2 / 18.2 | 12.0 / 10.0 | 10.0 / 10.0 | 228.2 / 219.0 | 3.1 / 3.1 | 0.8 / 0.8 | 52.0 / 52.0 | 3721504.0 / 3721504.0 | 623 |
| h2tennoise | 10 | 12.9 / 12.9 | 12.9 / 12.9 | 8.3 / 8.5 | 8.0 / 8.0 | 181.2 / 186.9 | 6.3 / 6.3 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 599 |
| h2ten | 10 | 12.9 / 12.9 | 12.9 / 12.9 | 7.8 / 8.3 | 8.0 / 8.0 | 181.2 / 181.5 | 6.3 / 6.3 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |

## Verification and reproduction

Passed 135 focused tests and all 4,443 Release .NET tests, including [join payload cases](../../tests/RePark.Tests/ParquetJoinPayloadTests.cs) for signed keys of both widths, alias remapping, decimal scale, partial groups, duplicate expansion, early disposal, retained output, cancellation, selector faults, memory fallback, incomplete spilled builds and spill quota failure. The installed wheel passed native Iceberg import checks and all 2,784 Python tests. Input hashes, result schema, row counts and full reference results were checked across the matrices. Every profile ended with zero current tracked, queued and spill bytes.

Use private executable tmpfs for snapshots, build output, installations, generated data, reports and spill. The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms around [loopback-only tests](../../scripts/iceberg/offline.sh). Available RAM stayed above 96 GiB, tmpfs free space above 55 GiB and checkout volume headroom above 83 GiB through this checkpoint. The host swap-out counter stayed unchanged. No benchmarks ran on hosted CI. No production data or credentials were used for tests.

Use the [RAM-backed setup and study function](overnight-reader-widths.md#reproduce) and the [sweep function](early-spill-selection.md#verification-and-reproduction). Set A, AA and B to the installed interpreters above. Choose available CPU sets and fresh result paths.

```bash
cpus=(16 17 18 19)
study h2smallnoise "$A" "$AA" .1 40 6 8,6 6,8
study h2guardsmall "$A" "$B" .1 40 6 8,6 6,8
study h2againnoise "$A" "$AA" .1 40 6 8,6 6,8
study h2again "$A" "$B" .1 40 6 8,6 6,8
study h2q6noise "$A" "$AA" .1 64 8 6 6
study h2q6 "$A" "$B" .1 64 8 6 6
study h2q21noise "$A" "$AA" .1 28 4 21 21
study h2q21 "$A" "$B" .1 28 4 21 21
cpus=(24 25 26 27)
study h2midnoise "$A" "$AA" .25 24 4 8,6 6,8
study h2guardmid "$A" "$B" .25 24 4 8,6 6,8
study h2largenoise "$A" "$AA" .25 24 4 8,6 6,8
study h2large "$A" "$B" .25 24 4 8,6 6,8
study h2sixnoise "$A" "$AA" .25 48 6 6 6
study h2six "$A" "$B" .25 48 6 6 6
cpus=(0 1 2 3)
study h2isolatedctrl "$A" "$AA" .1 64 6 8 8
study h2isolated "$A" "$B" .1 64 6 8 8
cpus=(4 5 6 7)
study h2quarterctrl "$A" "$AA" .25 36 5 8 8
study h2quarter "$A" "$B" .25 36 5 8 8
cpus=(16 17 18 19)
study h2singlectrl "$A" "$AA" .25 40 5 8 8
study h2single "$A" "$B" .25 40 5 8 8
study h2residentctrl "$A" "$AA" .1 56 6 8 8
study h2resident "$A" "$B" .1 56 6 8 8
cpus=(28)
sweep h2tennoise serial "$A" "$AA" 36 5 10 10
sweep h2ten serial "$A" "$B" 36 5 10 10
sweep h2guardserial serial "$A" "$B" 3 1 all all
cpus=(20 21 22 23)
sweep h2guardbounded bounded "$A" "$B" 3 1 all all
cpus=(28)
sweep h2sctrl serial "$A" "$AA" 16 3 3,4,5,8,10,14,15 15,14,10,8,5,4,3
sweep h2scheck serial "$A" "$B" 16 3 3,4,5,8,10,14,15 15,14,10,8,5,4,3
cpus=(20 21 22 23)
sweep h2bctrl bounded "$A" "$AA" 12 3 3,5,7,10,14,15,17,21 21,17,15,14,10,7,5,3
sweep h2bcheck bounded "$A" "$B" 12 3 3,5,7,10,14,15,17,21 21,17,15,14,10,7,5,3
```
