# Q9 from startup through call 96

The bounded Q9 regression repeated beside other queries and disappeared in isolation. In 96-call sessions, calls 13–24 consistently used more CPU than calls 49–96. Process memory rose even while CPU fell. Keep the join order and execution defaults. Investigate the cost of repeatedly constructing text and integer group keys and use the join trace to prioritize work within the date lookup.

## Rechecking the bounded suite

The [Q21 study](parallel-parquet-pairs.md#regression-checks) left bounded Q3, Q9, Q16 and Q22 slower in both orders. None used the new pair reader. Repeat these four queries on CPUs 16–19 with other local test jobs stopped. Then run Q9 alone. The host still has other workloads.

- Q3 and Q22 split by order and Q16 improved in both orders. The short suite's losses did not carry over consistently.
- In the four-query comparison Q9 moved from 132.6 to 143.9 ms warm. The two orders were 5.8% and 11.4% slower. The control moved −6.4% and −1.2%. Q9 ran first in the forward order and last in the reverse order.
- In isolation Q9 moved from 131.6 to 131.1 ms warm with 48 actions. Both changes were smaller than 1%. Separate profile CPU increased from 163.2 to 187.4 ms. The answer, plan and spill matched. Managed allocation held at 15.47 MiB. These results leave multi-query sensitivity open. They give little support for attributing the slowdown to Parquet pair decoding.

### Revisions and measurements

Use the [same Linux host and dependencies](overnight-reader-widths.md#inputs-and-method). P precedes the Q21 change. PP is another installation of P. A is the Q21 engine, unchanged at `7314124`. AA is a second installation of A. Data and spill are synthetic and local.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| P and PP | `8797020` | `55024638b9f0066786c6b7f9218b6afb2a862660508fd88e920b8c4c4d0a6648` |
| A and AA | `52ae93b` | `4c8e2cf622ec09dae1627a5aec840a47973a88b9e6f339f2e5007bec13e5034f` |
| SF 0.1 customer | 15,000 rows | `df709df64b5db563e49408b581dd4235f53fca5be0599b0fd4e4cc459e7d40c1` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 part | 20,000 rows | `c897b441a5bb73041cb1ac6618ea67f12c523891a8d6d989cc7b0bda1a01faae` |
| SF 0.1 partsupp | 80,000 rows | `7c818e4d70e200c5597d764610fe519760ac4c6c4d32844561ea6c018db5695b` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.5 lineitem | 2,999,671 rows | `886f1a2bb9cfcc6e312afa2c30cb96f63828970dedabfde8ae46e192a1f2fd62` |
| SF 0.5 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.5 orders | 750,000 rows | `64ebc4afdf93436641f26a4041ea9b5c8755baaf024f0e850a5ab27c71f51c1b` |
| SF 0.5 part | 100,000 rows | `0a9f9dd0da0fcf5305c093d83d8ae8356b49f42947dcefa98f6e1e14e67f4698` |
| SF 0.5 partsupp | 400,000 rows | `3583c0123b696852535133423ea4eff5222fcc68ed20684a28ed4944bdb9c04b` |
| SF 0.5 supplier | 5,000 rows | `2af63f450f188f5b55aa06a75339c059120040ccab43c39d672f31aef966f950` |

Use four execution lanes and Parquet readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Each pair alternates left, right, right, left and then right, left, left, right. F and R denote these two orders, with positive elapsed changes indicating a slowdown on the right. Time is in milliseconds. The focused matrices use one session per leg. Cold is the mean of first actions. Warm is the mean of four session medians. MAD averages their within-session median absolute deviations. First pull includes the time to schema. Python measures result conversion. Process CPU, decoder and channel wait are separate profiles after the timed actions. Decoder time sums across readers and can exceed elapsed time.

The first four pairs use SF 0.1. Noise and solo control compare P / PP. Compare and solo compare P / A. The four-query runs use 24 warm actions and four profiles, reversing query order as well as installation order. The single-query runs use 48 and five. Scale control uses A / AA with SF 0.5, five actions and three profiles.

The first SF 0.5 reference process terminated with SIGSEGV. The native stack was in DuckDB 2.0.0 at `JoinHashTable::InsertHashes`. The four-thread reference succeeded on a separate diagnostic rerun. Exclude both attempts from the comparison. Use one DuckDB reference thread for all SF 0.5 pairs and keep RePark at four lanes and four readers. The generated files and schema matched the successful four-thread diagnostic. The cause of the reference failure is unresolved.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4noise | 9 | 133.4 / 128.4 | 22.7 / 14.3 | -6.4% | -1.2% | 385.9 / 377.7 | 132.7 / 127.7 | 0.5 / 0.5 | 228.5 / 197.8 | 80.7 / 76.1 | 8.4 / 7.7 |
| h4noise | 3 | 30.5 / 29.5 | 2.2 / 2.3 | -7.5% | +1.1% | 348.0 / 252.2 | 30.2 / 29.2 | 0.1 / 0.1 | 56.8 / 61.2 | 35.3 / 35.7 | 7.8 / 6.9 |
| h4noise | 16 | 78.6 / 75.5 | 15.3 / 11.7 | -2.1% | -5.6% | 258.7 / 258.2 | 75.8 / 72.5 | 1.9 / 1.8 | 103.8 / 95.2 | 4.6 / 4.8 | 0.7 / 0.6 |
| h4noise | 22 | 55.3 / 51.3 | 12.9 / 10.0 | -7.8% | -6.4% | 261.5 / 243.3 | 54.9 / 51.0 | 0.1 / 0.1 | 68.2 / 56.0 | 7.4 / 8.4 | 0.8 / 0.9 |
| h4compare | 9 | 132.6 / 143.9 | 10.3 / 16.1 | +5.8% | +11.4% | 398.7 / 440.6 | 131.9 / 143.1 | 0.5 / 0.5 | 232.4 / 263.2 | 79.8 / 83.0 | 7.8 / 8.1 |
| h4compare | 3 | 30.8 / 31.2 | 1.9 / 2.4 | +5.0% | -2.0% | 254.2 / 299.5 | 30.5 / 30.9 | 0.1 / 0.1 | 60.0 / 62.0 | 34.6 / 38.3 | 7.9 / 5.5 |
| h4compare | 16 | 96.6 / 77.7 | 13.2 / 12.9 | -21.1% | -18.1% | 262.7 / 246.3 | 93.8 / 74.8 | 1.8 / 1.9 | 96.0 / 78.2 | 5.5 / 4.5 | 0.7 / 0.6 |
| h4compare | 22 | 49.0 / 49.4 | 10.6 / 9.6 | -2.2% | +3.7% | 268.6 / 260.6 | 48.7 / 49.1 | 0.1 / 0.1 | 56.9 / 59.5 | 7.9 / 7.3 | 0.8 / 0.9 |
| h4soloctrl | 9 | 130.6 / 132.4 | 16.6 / 14.0 | +2.4% | +0.4% | 417.6 / 401.0 | 129.9 / 131.6 | 0.5 / 0.5 | 187.3 / 170.8 | 71.8 / 75.9 | 9.7 / 9.3 |
| h4solo | 9 | 131.6 / 131.1 | 18.5 / 18.8 | -0.2% | -0.5% | 419.8 / 423.2 | 130.9 / 130.4 | 0.5 / 0.5 | 163.2 / 187.4 | 73.9 / 77.8 | 9.4 / 11.4 |
| h4scalecontrol | 9 | 638.1 / 666.1 | 42.7 / 51.2 | +11.0% | -1.6% | 857.7 / 792.0 | 637.4 / 665.4 | 0.5 / 0.5 | 983.5 / 1027.8 | 294.8 / 286.6 | 31.1 / 39.0 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4noise | 9 | 15.5 / 15.5 | 15.2 / 15.2 | 18.5 / 16.2 | 9.0 / 8.5 | 237.4 / 232.9 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 624 |
| h4noise | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 5.9 / 6.6 | 4.0 / 3.5 | 167.4 / 165.2 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h4noise | 16 | 8.2 / 8.2 | 8.1 / 8.1 | 2.1 / 1.8 | 1.0 / 1.0 | 139.1 / 138.6 | 4.5 / 4.5 | 0.4 / 0.4 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h4noise | 22 | 7.0 / 7.0 | 7.0 / 7.0 | 1.6 / 1.6 | 0.5 / 0.5 | 127.1 / 135.9 | 0.9 / 0.9 | 0.2 / 0.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h4compare | 9 | 15.5 / 15.5 | 15.2 / 15.2 | 19.2 / 20.5 | 9.0 / 9.0 | 235.1 / 237.2 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 619 |
| h4compare | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.3 / 6.9 | 4.0 / 4.0 | 169.6 / 168.0 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 619 |
| h4compare | 16 | 8.2 / 8.2 | 8.1 / 8.1 | 1.8 / 2.9 | 1.0 / 1.0 | 141.3 / 138.7 | 4.5 / 4.5 | 0.4 / 0.4 | 0.0 / 0.0 | 0.0 / 0.0 | 619 |
| h4compare | 22 | 7.0 / 7.0 | 7.0 / 7.0 | 1.6 / 1.6 | 0.5 / 0.5 | 132.2 / 136.1 | 0.9 / 0.9 | 0.2 / 0.2 | 0.0 / 0.0 | 0.0 / 0.0 | 619 |
| h4soloctrl | 9 | 15.5 / 15.5 | 15.2 / 15.2 | 15.4 / 14.8 | 7.0 / 6.0 | 240.2 / 239.0 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 624 |
| h4solo | 9 | 15.5 / 15.5 | 15.2 / 15.2 | 13.8 / 15.1 | 6.5 / 6.0 | 242.1 / 250.6 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 615 |
| h4scalecontrol | 9 | 70.3 / 70.2 | 68.4 / 68.4 | 43.9 / 39.1 | 41.5 / 40.0 | 263.9 / 261.2 | 7.6 / 7.6 | 2.2 / 2.2 | 48.0 / 48.0 | 25816000.0 / 25816000.0 | 858 |

## Q9 plan and resources

At SF 0.1 the optimizer uses a filtered part index on both the line items and the two-key partsupp build. It probes partsupp, supplier, nation, part and orders in that physical order. The final order-date lookup writes both inputs to partitions. At SF 0.1 the 150,000-row build exceeds the state-row limit. The engine uses eight partitions, reconstructing the lookup one partition at a time. A single set of replay buffers serves the initial 18,750 rows and the next 131,250 rows across seven partitions. Reuse preserves the need to read every build key. All 32,160 probe rows survive the last join, then the aggregate produces 175 groups.

At SF 0.5 the chain starts with supplier and nation, then probes partsupp, part and orders. The order lookup uses 24 partitions and writes 48 runs. It indexes 750,000 rows and reuses buffers for 718,760 rows. It processes 160,635 probes. The aggregate still produces 175 groups. Driver allocation in that aggregate grows from 3.00 to 14.65 MiB as the number of rows increases. In the bounded path each ordinary two-column grouping lookup builds a string, an integer box and a second-key array even for a group already in memory.

Indexed and reused count build rows. Probe counts rows read during Arrow replay. Resident rows and groups belong to the aggregate. The text counters count compact group lookups. Join and aggregate self time and allocation are exclusive to the driving thread. Worker allocation includes all managed threads. JIT includes compilation on other threads. Tracked memory excludes pooled high-water marks and native allocations.

| Study | Indexed | Reused | Probe | Resident rows | Groups | Text hits | Text misses | Runs | Written B | Peak spill B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4noise | 150,000 | 131,250 | 32,160 | 32,160 | 175 | 0 / 0 | 0 / 0 | 16 | 5,171,232 | 5,171,232 |
| h4compare | 150,000 | 131,250 | 32,160 | 32,160 | 175 | 0 / 0 | 0 / 0 | 16 | 5,171,232 | 5,171,232 |
| h4soloctrl | 150,000 | 131,250 | 32,160 | 32,160 | 175 | 0 / 0 | 0 / 0 | 16 | 5,171,232 | 5,171,232 |
| h4solo | 150,000 | 131,250 | 32,160 | 32,160 | 175 | 0 / 0 | 0 / 0 | 16 | 5,171,232 | 5,171,232 |
| h4scalecontrol | 750,000 | 718,760 | 160,635 | 160,635 | 175 | 0 / 0 | 0 / 0 | 48 | 25,816,000 | 25,816,000 |

| Study | Join self | Join MiB | Aggregate self | Aggregate MiB | Worker MiB | JIT | Tracked peak B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| h4noise | 90.55 / 65.85 | 11.13 / 11.13 | 31.22 / 25.75 | 3.00 / 3.00 | 15.47 / 15.47 | 2.26 / 0.00 | 3,618,816 / 3,618,816 |
| h4compare | 87.36 / 91.30 | 11.13 / 11.13 | 20.88 / 24.65 | 3.00 / 3.00 | 15.47 / 15.48 | 0.19 / 23.11 | 3,618,816 / 3,618,816 |
| h4soloctrl | 60.19 / 52.90 | 11.13 / 11.13 | 21.06 / 22.11 | 3.00 / 3.00 | 15.47 / 15.47 | 0.14 / 0.00 | 3,618,816 / 3,618,816 |
| h4solo | 49.68 / 57.60 | 11.13 / 11.13 | 15.15 / 22.40 | 3.00 / 3.00 | 15.47 / 15.47 | 0.00 / 0.00 | 3,618,816 / 3,618,816 |
| h4scalecontrol | 316.20 / 305.79 | 49.28 / 49.26 | 108.10 / 105.91 | 14.65 / 14.65 | 70.28 / 70.20 | 181.58 / 160.51 | 7,967,285 / 7,967,285 |

| Study | Cold schema | Cold pull | Warm schema | Warm pull |
| --- | --- | --- | --- | --- |
| h4noise | 86.2 / 85.0 | 384.8 / 376.5 | 12.1 / 9.8 | 132.7 / 127.7 |
| h4compare | 87.6 / 91.5 | 397.7 / 439.6 | 9.8 / 10.7 | 131.9 / 143.1 |
| h4soloctrl | 84.8 / 84.3 | 416.5 / 399.9 | 12.0 / 13.5 | 129.9 / 131.6 |
| h4solo | 84.2 / 85.6 | 418.6 / 422.1 | 14.3 / 10.1 | 130.9 / 130.4 |
| h4scalecontrol | 86.8 / 85.7 | 856.6 / 790.8 | 11.0 / 15.6 | 637.4 / 665.4 |

## One worker per session

Warm CPU peaked in calls 13–24. In fresh workers it averaged 234–251 ms there, fell to 188–195 ms in calls 25–48 and reached 149–154 ms in calls 49–96. The prestarted sessions showed the same pattern. The last window was also the fastest by elapsed time on both installations. The outstanding issue is the extent of the mid-session rise and the remaining cost per query later in the session.

In separately instrumented sessions JIT time peaked at 54–60 ms in calls 13–24. Even the final window recorded 22–34 ms. Managed allocation was fairly constant, while pause time fell by about 5 ms. Fresh worker RSS rose from about 125 MiB just after the first action to 243 MiB late in the session. Allocation over a query, process residency and the engine's live state budget measure different things. This run cannot assign all the retained memory to one subsystem.

Run eight legs of A / AA with one fresh, one prestarted and one separately instrumented session per leg. Keep each worker process alive across its first action and 96 warm actions. Verify the PID after each action, every reference result and the empty spill directory after each session. Average the per-session medians for each window. First-action MAD spans sessions and warm MAD averages within-session deviations. Worker CPU uses process counters with 10 ms resolution. RSS samples post-action residency. The instrumented sessions measure JIT and GC separately from the ordinary sessions. Avoid adding overlapping intervals.

| Study | Launch with parse | Repeat parse | Tree peak MiB |
| --- | --- | --- | --- |
| Same | 40.4 / 40.7 | 1.2 / 1.3 | 600 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 437.4 / 425.9 | 55.8 / 32.6 | -10.4% | +5.8% | 434.3 / 422.8 | 697.5 / 675.0 | +6.9% | -12.1% | 125.2 / 124.5 |
| Same | fresh | 1–12 | 132.2 / 130.6 | 17.3 / 13.6 | -5.4% | +3.4% | 127.6 / 125.8 | 215.0 / 197.5 | -12.4% | -3.6% | 162.0 / 164.5 |
| Same | fresh | 13–24 | 147.6 / 148.9 | 10.4 / 8.2 | +8.2% | -5.1% | 143.1 / 144.5 | 233.8 / 251.2 | +15.1% | +1.0% | 198.3 / 199.5 |
| Same | fresh | 25–48 | 112.7 / 113.7 | 15.2 / 13.2 | -4.5% | +6.3% | 108.2 / 109.3 | 195.0 / 187.5 | -12.2% | +5.4% | 225.1 / 226.5 |
| Same | fresh | 49–96 | 79.9 / 85.2 | 6.6 / 7.8 | +2.4% | +11.2% | 76.3 / 81.4 | 148.8 / 153.8 | +0.0% | +6.8% | 242.7 / 242.5 |
| Same | prestarted | First | 369.0 / 352.3 | 22.6 / 32.8 | -0.1% | -9.4% | 364.6 / 347.9 | 600.0 / 452.5 | -30.4% | -16.7% | 125.0 / 123.8 |
| Same | prestarted | 1–12 | 136.4 / 124.2 | 10.1 / 12.5 | -3.6% | -14.0% | 132.0 / 119.6 | 211.2 / 196.2 | -1.2% | -12.4% | 166.1 / 157.1 |
| Same | prestarted | 13–24 | 145.5 / 138.7 | 7.9 / 8.0 | -7.6% | -2.2% | 140.8 / 134.5 | 241.2 / 221.2 | -9.8% | -6.9% | 196.7 / 189.6 |
| Same | prestarted | 25–48 | 119.8 / 137.2 | 13.2 / 12.0 | +5.5% | +24.4% | 115.3 / 132.6 | 197.5 / 218.8 | +0.0% | +23.0% | 227.4 / 219.9 |
| Same | prestarted | 49–96 | 83.1 / 84.5 | 7.3 / 10.4 | +0.8% | +2.8% | 79.0 / 80.8 | 156.2 / 162.5 | +6.3% | +1.6% | 244.1 / 245.6 |

| Study | Action | Instrumented elapsed | CPU | Alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 290.8 / 330.6 | 407.5 / 475.0 | 17.0 / 16.9 | 8.2 / 8.8 | 16.0 / 14.8 | 48.4 / 45.9 |
| Same | 1–12 | 133.8 / 120.7 | 202.5 / 192.5 | 15.8 / 15.8 | 9.5 / 8.9 | 15.2 / 14.0 | 24.1 / 19.1 |
| Same | 13–24 | 154.4 / 146.5 | 261.2 / 242.5 | 15.7 / 15.7 | 10.8 / 10.6 | 16.3 / 15.5 | 59.9 / 53.7 |
| Same | 25–48 | 122.0 / 141.6 | 198.8 / 233.8 | 15.7 / 15.7 | 9.6 / 10.8 | 13.5 / 15.2 | 35.2 / 47.6 |
| Same | 49–96 | 80.6 / 80.2 | 147.5 / 151.2 | 15.7 / 15.7 | 8.2 / 8.0 | 11.3 / 11.4 | 22.2 / 34.3 |

## Driver CPU by stage

At SF 0.1 the five join steps together took 69.34 ms of driver CPU in calls 13–24 and 41.05 ms in calls 49–96. Orders fell from 34.64 to 21.35 ms, while partsupp moved from 10.19 to 9.52 ms. Within orders, complete block selection fell from 8.98 to 1.35 ms. The grouped sum fell from 27.40 to 5.96 ms. At SF 0.5 the first seven warm actions still spent 145.50 ms on orders, 87.40 ms on partsupp and 117.09 ms on the grouped sum. These totals sum exclusive intervals within an action before taking the median.

A useful next change can target the 3.00 and 14.65 MiB of managed allocation in the grouped sum without changing joins. Within the join, output materialization for the partsupp step alone took 31.03 ms at SF 0.5. Measure that copy separately from staging the order lookup. The table shows median CPU per action and the median number of invocations per warm action. Each row excludes its nested intervals.

| Driver CPU ms | Calls | First | 1–12 | 13–24 | 25–48 | 49–96 | SF 0.5 calls | SF 0.5 first | SF 0.5 1–7 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Partsupp remaining work | 75 | 9.25 | 6.50 | 7.64 | 8.18 | 5.32 | 368 | 50.74 | 51.02 |
| Partsupp build hash table | 1 | 0.57 | 0.53 | 0.67 | 0.83 | 0.47 | 1 | 2.67 | 3.91 |
| Partsupp build probe output | 74 | 2.15 | 1.68 | 1.72 | 4.00 | 3.54 | 367 | 19.56 | 31.03 |
| Partsupp buffer prefix | 1 | 2.19 | 0.19 | 0.18 | 0.18 | 0.17 | 1 | 2.96 | 1.26 |
| Supplier remaining work | 75 | 2.40 | 2.07 | 2.33 | 2.53 | 1.47 | 368 | 23.97 | 22.46 |
| Supplier build hash table | 1 | 0.13 | 0.11 | 0.13 | 0.17 | 0.08 | 1 | 0.55 | 0.74 |
| Supplier build probe output | 74 | 0.63 | 0.28 | 0.37 | 0.24 | 0.19 | 367 | 1.81 | 1.50 |
| Supplier buffer prefix | 1 | 1.63 | 0.01 | 0.01 | 0.01 | 0.01 | 1 | 1.81 | 0.02 |
| Nation remaining work | 75 | 5.68 | 11.20 | 11.19 | 4.28 | 3.34 | 368 | 33.07 | 19.46 |
| Nation build hash table | 1 | 0.08 | 0.01 | 0.01 | 0.01 | 0.01 | 1 | 0.07 | 0.01 |
| Nation build probe output | 74 | 0.66 | 0.63 | 0.66 | 1.35 | 1.26 | 367 | 3.66 | 6.57 |
| Nation buffer prefix | 1 | 0.04 | 0.01 | 0.01 | 0.01 | 0.01 | 1 | 0.03 | 0.01 |
| Part remaining work | 75 | 5.42 | 9.42 | 9.85 | 4.20 | 2.65 | 368 | 34.59 | 30.10 |
| Part build hash table | 1 | 0.29 | 0.11 | 0.15 | 0.19 | 0.10 | 1 | 0.71 | 0.78 |
| Part build probe output | 74 | 0.19 | 0.22 | 0.23 | 0.12 | 0.12 | 367 | 1.01 | 1.14 |
| Part buffer prefix | 1 | 0.02 | 0.02 | 0.01 | 0.01 | 0.01 | 1 | 0.05 | 0.05 |
| Orders remaining work | 71 | 4.13 | 1.24 | 1.26 | 1.29 | 1.18 | 337 | 8.24 | 5.95 |
| Orders select complete blocks | 134 | 2.85 | 9.29 | 8.98 | 1.37 | 1.35 | 658 | 38.90 | 7.09 |
| Orders read build IPC | 72 | 1.67 | 1.04 | 0.99 | 0.76 | 0.64 | 336 | 4.15 | 4.30 |
| Orders write fixed pages | 64 | 3.46 | 1.48 | 1.56 | 1.62 | 1.30 | 312 | 12.00 | 7.78 |
| Orders write text pages | 70 | 3.77 | 3.14 | 3.35 | 3.59 | 2.68 | 336 | 15.23 | 16.83 |
| Orders build probe output | 70 | 1.46 | 1.10 | 1.87 | 2.22 | 1.62 | 336 | 7.78 | 9.95 |
| Orders buffer prefix | 1 | 0.57 | 0.02 | 0.02 | 0.02 | 0.01 | 1 | 0.37 | 0.04 |
| Orders read probe IPC | 78 | 3.14 | 3.87 | 3.90 | 3.01 | 2.59 | 360 | 11.12 | 14.95 |
| Orders index payload | 8 | 2.45 | 3.04 | 3.02 | 2.05 | 2.03 | 24 | 8.86 | 17.41 |
| Orders probe replay | 78 | 2.39 | 1.79 | 1.82 | 1.20 | 0.86 | 360 | 5.99 | 6.94 |
| Orders stage build | 1 | 3.60 | 0.19 | 0.19 | 0.20 | 0.19 | 1 | 5.10 | 0.66 |
| Orders scatter general | 74 | 3.99 | 4.09 | 3.91 | 3.43 | 3.09 | 367 | 25.02 | 22.49 |
| Orders scatter integer | 19 | 3.35 | 3.37 | 3.02 | 2.98 | 3.03 | 92 | 18.32 | 16.68 |
| Orders pack probe | 1 | 10.14 | 0.39 | 0.39 | 0.43 | 0.38 | 1 | 10.99 | 2.45 |
| Grouped sum | 3 | 18.59 | 28.98 | 27.40 | 6.40 | 5.96 | 3 | 120.56 | 117.09 |
| Chain setup and remaining work | 72 | 7.59 | 1.38 | 1.40 | 1.25 | 1.06 | 338 | 10.97 | 4.16 |
| Final projection | 3 | 0.06 | 0.01 | 0.01 | 0.01 | 0.01 | 3 | 0.05 | 0.01 |
| Amount and year | 72 | 5.90 | 2.32 | 1.97 | 1.88 | 1.77 | 338 | 16.27 | 25.91 |
| Scan nation | 3 | 0.28 | 0.20 | 0.18 | 0.16 | 0.13 | 3 | 2.00 | 0.32 |
| Scan lineitem | 76 | 4.77 | 3.21 | 3.04 | 3.14 | 2.81 | 369 | 18.49 | 13.14 |
| Scan part | 5 | 14.45 | 4.90 | 3.54 | 2.11 | 1.91 | 15 | 4.87 | 2.03 |
| Scan partsupp | 12 | 0.68 | 0.60 | 0.59 | 0.60 | 0.57 | 51 | 1.70 | 2.07 |
| Scan orders | 21 | 6.43 | 0.81 | 0.82 | 0.83 | 0.76 | 94 | 7.53 | 2.38 |
| Scan supplier | 3 | 0.23 | 0.20 | 0.20 | 0.20 | 0.16 | 3 | 0.38 | 0.29 |
| Final sort | 3 | 0.64 | 0.42 | 0.45 | 0.36 | 0.15 | 3 | 0.79 | 0.31 |

These diagnostic sessions used a separate, temporary Release build of A. Force operator profiling on the ordinary execution requests. Use [operator frames](../../src/RePark/Execution/OperatorProfiler.cs) plus Linux thread CPU from `clock_gettime(CLOCK_THREAD_CPUTIME_ID)`. Charge elapsed thread CPU to the current frame and suspend its parent. Exclude the time between yielding a batch and the next iterator advance.

- Around [each join input](../../src/RePark/Execution/JoinSequence.cs), time advances of the joined relation by original right input number. Count buffered prefix reads and hash construction inside that input. The remaining step includes resident probes and control flow. Scan frames exclude parallel reader CPU.
- For [partitioned joins](../../src/RePark/Operators/Joins/JoinSpill.cs), time build staging and probe staging independently. Separate the integer and general scatter loops and page flushes from the parent. The output of a nested join belongs to that nested step.
- For [payload replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs), time build and probe IPC iterator advances, index construction, complete block selection and [output construction](../../src/RePark/Operators/Joins/JoinProbe.cs) separately. Remaining probe work includes table resets, misses and duplicate handling. These measurements exclude work on other threads and differ from the unmodified wheel. The samples describe where the driver ran. They cannot assign causality to a small change in total process CPU.

## Reproduction

Use the [RAM-backed workflow and study function](overnight-reader-widths.md#reproduce) with fresh installed interpreters and empty result directories. Set the supervisor floors to 60 GiB available memory and 32 GiB free space on each volume, sampled every 250 ms. Use private executable tmpfs and the offline wrapper. Keep hosted benchmarks off. Every matrix leg checked the generated hashes, typed output and full reference answer. Each profile ended with zero tracked memory, queued bytes and spill.

```bash
cpus=(16 17 18 19)
study h4noise "$P" "$PP" .1 24 4 9,3,16,22 22,16,3,9
study h4compare "$P" "$A" .1 24 4 9,3,16,22 22,16,3,9
study h4soloctrl "$P" "$PP" .1 48 5 9 9
study h4solo "$P" "$A" .1 48 5 9 9
q9_sessions() {
    local tag=$1 left=$2 right=$3 py i=0
    for py in "$left" "$right" "$right" "$left" "$right" "$left" "$left" "$right"; do
        i=$((i + 1))
        run_checked "$tag-$i" taskset -c 16-19 "$py" -m tools.benchmarks.tpch_cold_actions \
            --query 9 --scale-factor .1 --runs 1 --warm-repeats 96 \
            --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
            --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
            --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
            --output "$scratch/$tag-$i.json"
    done
}
q9_sessions h4same96 "$A" "$AA"
q9_scale() {
    local tag=$1 left=$2 right=$3 py i=0
    for py in "$left" "$right" "$right" "$left" "$right" "$left" "$left" "$right"; do
        i=$((i + 1))
        run_checked "$tag-$i" taskset -c 16-19 "$py" -X faulthandler -I tools/benchmarks/tpch.py \
            --queries 9 --scale-factor .5 --runs 1 --warm-repeats 5 --profile-repeats 3 \
            --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
            --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
            --duckdb-threads 1 --phase-timings --schema-timings --output "$scratch/$tag-$i.json"
    done
}
q9_scale h4scalecontrol "$A" "$AA"
```

For the separate driver instrumentation use the same limits and `tools.benchmarks.tpch` with `--queries 9 --phase-timings --schema-timings --runs 1 --profile-repeats 3` on CPUs 20–23. Use 96 warm actions at SF 0.1 and seven at SF 0.5. Include only the first and warm actions in the trace table. The private instrumentation changes the runtime and is absent from both comparison wheels.
