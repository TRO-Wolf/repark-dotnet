# Adaptive grouping by text and integer

Keep the allocation reduction in the bounded aggregate. At SF 0.1 Q9’s worker allocated 12.58 MiB per action, down from 15.47 MiB. At SF 0.5 it allocated 55.71 MiB, down from 70.23 MiB. Both scales produced 175 groups with unchanged spill and peak tracked bytes. In isolation, warm actions finished sooner in both orders at both scales. The separate SF 0.5 profiles showed higher process CPU and more time in compilation.

## Change and inputs

The [previous trace](late-session-join-cpu.md#driver-cpu-by-stage) found 3.00 MiB and 14.65 MiB of allocation in a grouped sum with only 175 groups. Q9 groups by nation and year. Repeated rows constructed the same managed string, boxed integer and key array. The success criterion is a repeatable reduction in managed allocation without a new retained index, different admission or additional spill. Assess CPU, elapsed time and memory separately.

An [alternate dictionary lookup](../../src/RePark/Operators/Aggregates/TextIntegerGroups.cs) probes the existing resident table in the [adaptive aggregate](../../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs). It decodes at most 64 UTF-8 bytes into a stack buffer. Equality and hashing must agree with the ordinary string and signed Int32 or Int64 keys. A hit uses the existing accumulator. Before admission freezes, a miss takes the ordinary lookup and admission path. After the first overflow, a miss goes straight to the ordered reducer. Nulls, longer values and invalid UTF-8 take the ordinary path. No input view escapes the probe. The [user guide](../../docs/adaptive-aggregation.md#text-and-integer-keys) explains how to disable the lookup and read the two counters.

A and AA are separate installations of the engine at `3247aff`. B is the new Release wheel. Use the [same environment](overnight-reader-widths.md#inputs-and-method) and [generated input hashes](late-session-join-cpu.md#revisions-and-measurements). Keep four execution lanes, four readers, batches of 8,192, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Serial runs have one lane, one reader and spill disabled. All data came from synthetic local files. No production tables or credentials were used.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `52ae93b` | `4c8e2cf622ec09dae1627a5aec840a47973a88b9e6f339f2e5007bec13e5034f` |
| B | `c7890c3` | `1d9625f0a5fc2e0b301b5b33f4536cf9bd2f3d3f1f97ff9f49d2645cd73cf7e1` |

## Single-query and mixed sessions

The [longer worker study](worker-cpu-at-scale.md) checks the SF 0.5 result through 96 warm calls with the same pair of Release wheels.

In isolation at SF 0.1, warm Q9 fell from 139.9 to 120.7 ms. The 15.1% and 12.3% improvements exceeded same-wheel variation in their respective orders. Aggregate self time fell from 25.39 to 16.06 ms and allocation on the driving thread from 3.00 to 0.11 MiB in that operator. JIT increased by 8.63 ms. Peak worker RSS increased by 3.1 MiB.

At SF 0.5 the two warm changes were −11.9% and −12.2% beside same-wheel changes of +11.0% and −1.6%. The gain beyond the forward control was small. Aggregate self time fell from 112.16 to 66.67 ms and allocation from 14.65 to 0.13 MiB. Profile CPU rose from 910.9 to 1,053.0 ms, JIT from 97.81 to 209.57 ms and GC pause time from 38.5 to 45.3 ms. Join self time rose by 42.56 ms. These profiles follow the timed calls and cannot separate the effect of compilation from a change in execution cost. Recheck CPU across more warm calls before claiming a CPU improvement at this scale.

Beside Q3, Q16 and Q22, Q9 warm time moved from 128.5 to 113.1 ms. It improved by 18.3% in the forward order and 4.6% in reverse. The reverse change was smaller than the 5.8% movement of the control. The [earlier four-query slowdown](late-session-join-cpu.md#rechecking-the-bounded-suite) did not recur with B against A. This comparison uses a later baseline and cannot explain the earlier slowdown. Q3 and Q16 also finished sooner in both orders. Q22 split.

In the next two tables the same-wheel pairs are h4same32, h4scalecontrol and h4mixedctrl. Other pairs compare A with B. F and R use left, right, right, left and then right, left, left, right. Positive changes mean the right side took longer. Each leg uses one session. Cold is the mean first action, warm is the mean of four session medians and MAD is the mean within-session median absolute deviation. Elapsed, first pull, conversion in Python, CPU, decode and reader wait are milliseconds. Pull includes schema time. Profiles are separate from timed actions. Decoder work sums across readers.

- At SF 0.1 run Q9 alone with 32 warm actions and five profiles. At SF 0.5 use five warm actions and three profiles, with a [single reference thread](late-session-join-cpu.md#revisions-and-measurements) in both orders. The RePark configuration is the same at both scales.
- At SF 0.1 repeat Q9 beside Q3, Q16 and Q22 with 24 warm actions and four profiles. Reverse the query order with the wheel order. Q9 goes first and last. Run the focused measurements sequentially on CPUs 16–19 after other local checks finish. The host still has other workloads.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4same32 | 9 | 138.5 / 139.7 | 12.8 / 14.1 | +3.5% | -1.6% | 245.4 / 249.0 | 137.8 / 139.0 | 0.5 / 0.5 | 193.1 / 210.4 | 73.9 / 71.2 | 6.5 / 8.7 |
| h4quiet32 | 9 | 139.9 / 120.7 | 16.6 / 13.6 | -15.1% | -12.3% | 249.9 / 236.1 | 139.2 / 120.0 | 0.5 / 0.5 | 235.4 / 219.5 | 81.1 / 79.8 | 7.9 / 8.2 |
| h4scalecontrol | 9 | 638.1 / 666.1 | 42.7 / 51.2 | +11.0% | -1.6% | 857.7 / 792.0 | 637.4 / 665.4 | 0.5 / 0.5 | 983.5 / 1027.8 | 294.8 / 286.6 | 31.1 / 39.0 |
| h4textlarge | 9 | 632.6 / 556.5 | 18.4 / 22.0 | -11.9% | -12.2% | 614.3 / 551.9 | 631.9 / 555.9 | 0.5 / 0.5 | 910.9 / 1053.0 | 263.7 / 307.9 | 28.9 / 26.9 |
| h4mixedctrl | 9 | 134.6 / 136.2 | 11.6 / 11.6 | -3.4% | +5.8% | 248.0 / 243.0 | 133.9 / 135.5 | 0.5 / 0.5 | 220.3 / 218.4 | 79.5 / 78.8 | 7.7 / 8.9 |
| h4mixedctrl | 3 | 28.4 / 29.5 | 1.4 / 1.7 | +4.7% | +3.1% | 182.4 / 182.8 | 28.1 / 29.2 | 0.1 / 0.1 | 60.7 / 60.7 | 36.8 / 38.1 | 7.8 / 8.3 |
| h4mixedctrl | 16 | 80.3 / 82.8 | 9.1 / 8.2 | +5.8% | +0.1% | 195.9 / 196.9 | 77.4 / 80.0 | 1.8 / 1.8 | 84.8 / 100.7 | 4.6 / 4.4 | 0.6 / 0.6 |
| h4mixedctrl | 22 | 48.5 / 51.9 | 10.8 / 11.2 | +1.1% | +13.7% | 177.9 / 174.0 | 48.2 / 51.6 | 0.1 / 0.1 | 56.8 / 73.9 | 8.5 / 8.0 | 0.9 / 0.8 |
| h4mixed | 9 | 128.5 / 113.1 | 13.9 / 12.1 | -18.3% | -4.6% | 243.8 / 235.3 | 127.8 / 112.4 | 0.5 / 0.5 | 221.8 / 194.2 | 78.7 / 76.9 | 8.5 / 7.0 |
| h4mixed | 3 | 29.0 / 27.7 | 1.7 / 1.8 | -8.3% | -0.6% | 182.0 / 182.2 | 28.7 / 27.4 | 0.1 / 0.1 | 59.0 / 58.6 | 35.8 / 39.1 | 7.8 / 8.0 |
| h4mixed | 16 | 93.2 / 84.5 | 9.8 / 14.9 | -13.1% | -4.8% | 199.0 / 197.3 | 90.2 / 81.8 | 1.8 / 1.8 | 92.8 / 97.9 | 4.0 / 4.6 | 0.6 / 0.6 |
| h4mixed | 22 | 49.4 / 47.5 | 11.6 / 10.4 | -7.2% | +0.5% | 178.2 / 172.9 | 49.0 / 47.2 | 0.1 / 0.1 | 66.4 / 55.3 | 7.7 / 7.4 | 0.8 / 0.8 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4same32 | 9 | 15.5 / 15.5 | 15.2 / 15.2 | 15.4 / 15.3 | 8.0 / 7.5 | 308.1 / 324.8 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 619 |
| h4quiet32 | 9 | 15.5 / 12.6 | 15.2 / 12.3 | 18.4 / 18.4 | 9.0 / 9.0 | 312.1 / 315.2 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 629 |
| h4scalecontrol | 9 | 70.3 / 70.2 | 68.4 / 68.4 | 43.9 / 39.1 | 41.5 / 40.0 | 263.9 / 261.2 | 7.6 / 7.6 | 2.2 / 2.2 | 48.0 / 48.0 | 25816000.0 / 25816000.0 | 858 |
| h4textlarge | 9 | 70.2 / 55.7 | 68.4 / 53.9 | 38.5 / 45.3 | 40.5 / 46.5 | 342.7 / 332.0 | 7.6 / 7.6 | 2.2 / 2.2 | 48.0 / 48.0 | 25816000.0 / 25816000.0 | 854 |
| h4mixedctrl | 9 | 15.5 / 15.5 | 15.2 / 15.2 | 18.8 / 17.8 | 10.0 / 8.0 | 306.9 / 293.6 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 626 |
| h4mixedctrl | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.8 / 6.6 | 4.0 / 4.0 | 233.9 / 240.7 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h4mixedctrl | 16 | 8.2 / 8.2 | 8.1 / 8.1 | 1.9 / 1.9 | 1.0 / 1.0 | 207.1 / 199.1 | 4.5 / 4.5 | 0.4 / 0.4 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h4mixedctrl | 22 | 7.0 / 7.0 | 7.0 / 7.0 | 2.3 / 2.5 | 0.5 / 0.5 | 214.9 / 230.4 | 0.9 / 0.9 | 0.2 / 0.2 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h4mixed | 9 | 15.5 / 12.6 | 15.2 / 12.3 | 17.2 / 17.8 | 9.0 / 8.0 | 296.1 / 294.7 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 636 |
| h4mixed | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.4 / 6.4 | 4.0 / 4.0 | 232.8 / 236.6 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 636 |
| h4mixed | 16 | 8.2 / 8.2 | 8.1 / 8.1 | 1.8 / 2.0 | 1.0 / 1.0 | 186.4 / 189.9 | 4.5 / 4.5 | 0.4 / 0.4 | 0.0 / 0.0 | 0.0 / 0.0 | 636 |
| h4mixed | 22 | 7.0 / 7.0 | 7.0 / 7.0 | 2.4 / 1.6 | 0.5 / 0.5 | 212.2 / 202.2 | 0.9 / 0.9 | 0.2 / 0.2 | 0.0 / 0.0 | 0.0 / 0.0 | 636 |

## Q9 execution

Every profile had the same join order within each pair. Indexed and reused are order build rows. Probe counts Arrow replay rows. Resident rows and groups come from the aggregate. Hits and misses report eligible probes on B. A has no such counters. The tables show exclusive driving-thread time and allocation by operator, whole-worker managed allocation and JIT time and tracked peak bytes. JIT may overlap execution. The final table records time to schema and first pull in milliseconds.

| Study | Indexed | Reused | Probe | Resident rows | Groups | Text hits | Text misses | Runs | Written B | Peak spill B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4same32 | 150,000 | 131,250 | 32,160 | 32,160 | 175 | – | – | 16 | 5,171,232 | 5,171,232 |
| h4quiet32 | 150,000 | 131,250 | 32,160 | 32,160 | 175 | – / 31,985 | – / 175 | 16 | 5,171,232 | 5,171,232 |
| h4scalecontrol | 750,000 | 718,760 | 160,635 | 160,635 | 175 | – | – | 48 | 25,816,000 | 25,816,000 |
| h4textlarge | 750,000 | 718,760 | 160,635 | 160,635 | 175 | – / 160,460 | – / 175 | 48 | 25,816,000 | 25,816,000 |
| h4mixedctrl | 150,000 | 131,250 | 32,160 | 32,160 | 175 | – | – | 16 | 5,171,232 | 5,171,232 |
| h4mixed | 150,000 | 131,250 | 32,160 | 32,160 | 175 | – / 31,985 | – / 175 | 16 | 5,171,232 | 5,171,232 |

| Study | Join self | Join MiB | Aggregate self | Aggregate MiB | Worker MiB | JIT | Tracked peak B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| h4same32 | 60.36 / 63.69 | 11.13 / 11.13 | 25.84 / 27.14 | 3.00 / 3.00 | 15.47 / 15.47 | 0.13 / 3.02 | 3,618,816 / 3,618,816 |
| h4quiet32 | 89.75 / 89.06 | 11.13 / 11.13 | 25.39 / 16.06 | 3.00 / 0.11 | 15.47 / 12.58 | 1.05 / 9.68 | 3,618,816 / 3,618,816 |
| h4scalecontrol | 316.20 / 305.79 | 49.28 / 49.26 | 108.10 / 105.91 | 14.65 / 14.65 | 70.28 / 70.20 | 181.58 / 160.51 | 7,967,285 / 7,967,285 |
| h4textlarge | 303.23 / 345.79 | 49.28 / 49.27 | 112.16 / 66.67 | 14.65 / 0.13 | 70.23 / 55.71 | 97.81 / 209.57 | 7,967,285 / 7,967,285 |
| h4mixedctrl | 89.42 / 78.07 | 11.13 / 11.13 | 21.75 / 30.65 | 3.00 / 3.00 | 15.48 / 15.48 | 0.17 / 0.17 | 3,618,816 / 3,618,816 |
| h4mixed | 82.06 / 78.91 | 11.13 / 11.13 | 30.11 / 13.95 | 3.00 / 0.11 | 15.47 / 12.58 | 0.13 / 0.07 | 3,618,816 / 3,618,816 |

| Study | Cold schema | Cold pull | Warm schema | Warm pull |
| --- | --- | --- | --- | --- |
| h4same32 | 85.2 / 84.9 | 244.3 / 247.9 | 9.8 / 10.6 | 137.8 / 139.0 |
| h4quiet32 | 86.4 / 86.6 | 248.8 / 235.0 | 11.5 / 12.8 | 139.2 / 120.0 |
| h4scalecontrol | 86.8 / 85.7 | 856.6 / 790.8 | 11.0 / 15.6 | 637.4 / 665.4 |
| h4textlarge | 85.9 / 85.7 | 613.2 / 550.7 | 15.7 / 13.4 | 631.9 / 555.9 |
| h4mixedctrl | 85.6 / 85.6 | 247.0 / 241.9 | 12.6 / 9.8 | 133.9 / 135.5 |
| h4mixed | 86.0 / 85.1 | 242.7 / 234.2 | 11.1 / 9.6 | 127.8 / 112.4 |

## Through call 96

The fresh and prestarted workers finished calls 1–24 sooner on B in both orders. In fresh workers, calls 13–24 moved from 140.2 to 124.7 ms and worker CPU from 227.5 to 206.2 ms. Calls 25–48 split by order for elapsed time in both modes.

The late CPU result remains unresolved. At calls 49–96, fresh CPU rose from 145.0 to 148.8 ms and prestarted CPU fell from 152.5 to 146.2 ms. Fresh RSS rose by 10.3 MiB and prestarted RSS fell by 6.5 MiB. The instrumented sessions still saved 2.8 MiB of managed allocation per action at the end of the run.

The two A samples had very different starting conditions. A fresh first action averaged 437.4 ms in the earlier same-wheel study and 252.9 ms in the later comparison. First-action RSS on A rose from 125.2 to 169.3 MiB. The recorded input, configuration, CPU placement and tiering settings matched. Compare only within each set of alternating runs. The cause of the baseline shift is unknown.

Use one fresh, one prestarted and one separately instrumented worker per leg with a first action and 96 warm actions per worker. Same repeats the [A / AA control](late-session-join-cpu.md#one-worker-per-session). Change compares A / B in the same order. Check worker identity and reference results for each action. The first action includes launch in fresh mode. Prestarted actions follow two parse calls. Average the session medians for each window. First-action MAD uses the four sessions. Warm MAD averages within-session deviations. Worker CPU comes from process counters with 10 ms resolution. RSS is sampled after the action. Runtime deltas are from the separate instrumented sessions.

| Study | Launch with parse | Repeat parse | Tree peak MiB |
| --- | --- | --- | --- |
| Same | 40.4 / 40.7 | 1.2 / 1.3 | 600 |
| Change | 40.4 / 40.4 | 1.4 / 1.3 | 611 |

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
| Change | fresh | First | 252.9 / 238.1 | 2.0 / 0.5 | -9.5% | -2.0% | 250.0 / 235.1 | 300.0 / 277.5 | -6.7% | -8.3% | 169.3 / 168.8 |
| Change | fresh | 1–12 | 124.1 / 116.0 | 7.6 / 6.8 | -6.4% | -6.7% | 119.7 / 111.4 | 200.0 / 182.5 | -8.8% | -8.8% | 231.3 / 218.1 |
| Change | fresh | 13–24 | 140.2 / 124.7 | 9.9 / 8.0 | -8.7% | -13.5% | 135.8 / 120.4 | 227.5 / 206.2 | -8.4% | -10.3% | 276.6 / 268.4 |
| Change | fresh | 25–48 | 115.2 / 112.2 | 11.5 / 9.4 | -11.4% | +6.5% | 110.5 / 108.0 | 196.2 / 191.2 | -10.4% | +5.0% | 304.6 / 301.5 |
| Change | fresh | 49–96 | 80.7 / 78.9 | 7.2 / 6.6 | +0.0% | -4.5% | 76.7 / 75.4 | 145.0 / 148.8 | -1.7% | +6.9% | 304.9 / 315.2 |
| Change | prestarted | First | 220.3 / 207.2 | 2.0 / 6.2 | -5.7% | -6.2% | 215.6 / 202.6 | 267.5 / 252.5 | -7.4% | -3.8% | 171.4 / 171.9 |
| Change | prestarted | 1–12 | 135.4 / 115.1 | 9.6 / 8.5 | -7.8% | -22.2% | 130.7 / 110.3 | 218.8 / 178.8 | -14.8% | -21.8% | 229.8 / 228.9 |
| Change | prestarted | 13–24 | 136.4 / 125.3 | 8.7 / 13.3 | -4.7% | -11.6% | 131.8 / 120.7 | 223.8 / 208.8 | -6.7% | -6.7% | 262.8 / 262.7 |
| Change | prestarted | 25–48 | 111.2 / 111.6 | 8.4 / 8.9 | -4.3% | +4.8% | 106.9 / 107.3 | 186.2 / 181.2 | -5.3% | +0.0% | 291.9 / 287.1 |
| Change | prestarted | 49–96 | 83.2 / 80.1 | 7.7 / 6.8 | -0.2% | -7.2% | 79.2 / 76.5 | 152.5 / 146.2 | +0.0% | -8.1% | 304.3 / 297.8 |

| Study | Action | Instrumented elapsed | CPU | Alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 290.8 / 330.6 | 407.5 / 475.0 | 17.0 / 16.9 | 8.2 / 8.8 | 16.0 / 14.8 | 48.4 / 45.9 |
| Same | 1–12 | 133.8 / 120.7 | 202.5 / 192.5 | 15.8 / 15.8 | 9.5 / 8.9 | 15.2 / 14.0 | 24.1 / 19.1 |
| Same | 13–24 | 154.4 / 146.5 | 261.2 / 242.5 | 15.7 / 15.7 | 10.8 / 10.6 | 16.3 / 15.5 | 59.9 / 53.7 |
| Same | 25–48 | 122.0 / 141.6 | 198.8 / 233.8 | 15.7 / 15.7 | 9.6 / 10.8 | 13.5 / 15.2 | 35.2 / 47.6 |
| Same | 49–96 | 80.6 / 80.2 | 147.5 / 151.2 | 15.7 / 15.7 | 8.2 / 8.0 | 11.3 / 11.4 | 22.2 / 34.3 |
| Change | First | 224.2 / 204.9 | 270.0 / 250.0 | 16.9 / 14.1 | 6.0 / 6.5 | 13.8 / 13.7 | 45.5 / 44.4 |
| Change | 1–12 | 117.1 / 109.6 | 178.8 / 162.5 | 15.8 / 12.9 | 9.4 / 10.2 | 14.3 / 14.2 | 16.7 / 15.0 |
| Change | 13–24 | 127.7 / 128.2 | 203.8 / 210.0 | 15.7 / 12.9 | 10.2 / 10.8 | 15.5 / 15.2 | 32.8 / 38.9 |
| Change | 25–48 | 141.4 / 119.9 | 238.8 / 212.5 | 15.7 / 12.9 | 10.8 / 10.4 | 15.8 / 13.9 | 51.7 / 40.9 |
| Change | 49–96 | 82.2 / 78.4 | 152.5 / 141.2 | 15.7 / 12.9 | 9.1 / 8.1 | 11.6 / 11.1 | 24.7 / 23.5 |

## Generated grouping checks

The [C# tests](../../tests/RePark.Tests/TextIntegerGroupTests.cs) compare both integer widths and admission limits. They cover independently sliced Arrow columns, negative and extreme values, nulls, empty and embedded-zero text, non-ASCII labels, malformed bytes, the 64-byte limit, overflow, cancellation and resource release. The existing short-string cache counters stay separate.

For each shape write 65,539 synthetic rows as Parquet with row groups of 8,213 and 8,192-byte data pages. Use batch size 1,537, the bounded limits above and 4,096 state rows except for repeated keys, which use 32,768. Set `compact_string_groups` off, on, on and off on B, using a new worker each time. Check the schema and every count and decimal total against a Python dictionary, including nulls. Check spill cleanup and identical resident groups, overflow rows and tracked and spill peaks on and off.

- Cycle through nine labels in this order. Use A, A with a trailing NUL, the empty string, 中, 32 copies of é, ⚙, 東京, 新 and mixed case. Start the signed key at −2³⁰ or −2⁴⁵ and add the zero-based row number modulo 23. Use the full row number for unique keys and modulo 733 for the spill case.
- For fallback rows replace the label with null every 13 rows starting at zero, otherwise 33 copies of é every 29 rows, otherwise 12,289 copies of z at index 65,528. Set the integer to null every 41 rows. Use a Decimal128(16,2) amount with coefficient `(i % 27) - 13`, null every 19 rows in all cases.
- Run `SELECT label, k, count(*) AS n, sum(v) AS total FROM t GROUP BY label, k` with one first action, three warm actions and one profile. Resident counts groups. Hits and misses are from the enabled profiles. Warm times in this first correctness run overlap other checks.

| Shape | Bits | Groups | Resident | Overflow rows | Tracked B | Runs | Written B | Peak spill B | Hits | Misses | Worker alloc MiB | Warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| repeated | 32 | 207 | 207 | 0 | 85,476 | 0 | 0 | 0 | 65,332 | 207 | 5.78 / 0.25 | 69.45 / 24.85 |
| repeated | 64 | 207 | 207 | 0 | 85,476 | 0 | 0 | 0 | 65,332 | 207 | 5.79 / 0.25 | 48.57 / 27.87 |
| fallback | 32 | 265 | 256 | 855 | 782,412 | 0 | 0 | 0 | 56,505 | 480 | 6.36 / 1.54 | 42.17 / 29.81 |
| fallback | 64 | 265 | 256 | 855 | 782,412 | 0 | 0 | 0 | 56,505 | 480 | 6.37 / 1.56 | 47.90 / 30.29 |
| spill | 32 | 6,597 | 256 | 62,979 | 2,671,428 | 32 | 10,708,272 | 4,259,912 | 2,304 | 63,235 | 97.22 / 91.68 | 487.49 / 800.14 |
| spill | 64 | 6,597 | 256 | 62,979 | 2,671,428 | 32 | 11,942,704 | 4,751,176 | 2,304 | 63,235 | 101.12 / 95.58 | 612.71 / 566.70 |
| unique | 32 | 65,539 | 256 | 65,283 | 3,215,988 | 34 | 10,920,400 | 4,259,208 | 0 | 65,539 | 124.64 / 119.11 | 607.40 / 462.78 |
| unique | 64 | 65,539 | 256 | 65,283 | 3,215,988 | 34 | 12,179,408 | 4,750,472 | 0 | 65,539 | 129.17 / 123.64 | 344.92 / 670.04 |

Repeat the two largest apparent spill losses and the repeated Int32 case in isolation with both option orders, nine warm actions and three profiles per session. CPU and pause come from the separate profiles.

| Shape | Bits | Warm | MAD | F | R | Cold | CPU | Worker alloc MiB | Pause |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| repeated | 32 | 40.99 / 17.90 | 6.82 / 1.17 | -49.1% | -61.6% | 119.06 / 100.13 | 83.61 / 51.48 | 5.78 / 0.25 | 2.55 / 0.00 |
| spill | 32 | 284.34 / 287.38 | 58.75 / 53.25 | +9.5% | -6.6% | 771.38 / 626.53 | 275.00 / 242.77 | 97.22 / 91.68 | 26.50 / 25.64 |
| unique | 64 | 306.96 / 287.41 | 36.34 / 31.48 | -7.8% | -4.8% | 800.04 / 559.75 | 268.81 / 258.17 | 129.17 / 123.63 | 25.06 / 24.38 |

The large initial losses did not repeat. In the Int32 spill case, the two orders moved +9.5% and −6.6%, with a 3 ms increase in mean warm time against within-session deviations above 50 ms. The unique Int64 case finished sooner in both orders. Even with zero hits, skipping allocations for misses after admission froze saved 5.54 MiB. These option comparisons have no separate unchanged-option control. Use them to check allocation and spill behavior.

## All 22 queries

Use SF 0.1 with three warm actions and one profile per leg. Compare A / B in both orders. The serial and bounded suites ran concurrently on disjoint CPU sets alongside correctness checks. The slower results below include queries that never entered the new lookup. The short suite screens for regressions and cannot establish speed.

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 81.85 / 92.64 | 8.69 / 21.65 | +14.2% | +11.8% | 247.48 / 305.60 | 65.36 / 66.69 | 0.46 / 0.46 |
| 2 | 19.71 / 20.69 | 1.61 / 2.72 | +5.0% | +4.9% | 239.87 / 225.41 | 17.64 / 20.05 | 6.09 / 6.09 |
| 3 | 44.65 / 56.55 | 3.11 / 12.36 | +48.4% | +5.4% | 244.09 / 314.32 | 41.19 / 40.44 | 15.15 / 15.15 |
| 4 | 26.53 / 30.17 | 1.30 / 1.77 | +13.1% | +14.3% | 231.79 / 260.30 | 28.37 / 27.74 | 7.35 / 7.35 |
| 5 | 45.54 / 51.91 | 2.97 / 10.43 | +12.5% | +15.3% | 265.84 / 249.53 | 39.15 / 40.70 | 3.58 / 3.58 |
| 6 | 41.14 / 45.58 | 10.74 / 8.89 | +19.0% | +3.4% | 205.53 / 199.77 | 27.83 / 27.29 | 0.24 / 0.24 |
| 7 | 52.94 / 44.97 | 7.10 / 0.76 | -13.6% | -16.5% | 304.47 / 289.39 | 46.50 / 49.30 | 12.71 / 12.71 |
| 8 | 69.71 / 62.51 | 7.89 / 2.33 | -14.6% | -5.6% | 263.44 / 288.89 | 57.01 / 56.73 | 5.39 / 5.39 |
| 9 | 73.47 / 88.61 | 2.83 / 7.08 | +57.4% | -9.5% | 365.01 / 316.08 | 70.21 / 70.73 | 7.62 / 7.62 |
| 10 | 84.02 / 100.23 | 21.20 / 21.16 | +0.8% | +39.4% | 352.49 / 366.02 | 68.70 / 70.66 | 12.89 / 12.89 |
| 11 | 37.24 / 54.72 | 5.04 / 8.62 | +117.0% | -14.2% | 261.68 / 235.68 | 46.55 / 27.06 | 3.70 / 3.70 |
| 12 | 48.31 / 47.44 | 2.02 / 1.89 | +2.2% | -5.6% | 253.85 / 254.56 | 46.28 / 50.40 | 1.84 / 1.84 |
| 13 | 54.80 / 71.46 | 6.19 / 18.49 | +32.9% | +27.7% | 176.52 / 236.18 | 45.58 / 52.21 | 8.75 / 8.75 |
| 14 | 54.66 / 52.41 | 2.08 / 6.56 | +29.2% | -23.5% | 261.16 / 275.74 | 39.95 / 35.28 | 1.67 / 1.67 |
| 15 | 40.46 / 39.31 | 14.07 / 10.49 | +4.8% | -9.7% | 209.43 / 232.40 | 25.50 / 26.82 | 2.80 / 2.80 |
| 16 | 19.56 / 14.97 | 6.97 / 1.24 | -35.1% | -12.1% | 224.40 / 248.95 | 13.23 / 18.09 | 2.89 / 2.89 |
| 17 | 57.62 / 59.25 | 3.32 / 2.73 | +10.2% | -4.4% | 279.78 / 289.17 | 62.38 / 59.84 | 18.78 / 18.78 |
| 18 | 58.09 / 55.52 | 7.88 / 4.74 | -8.2% | -0.1% | 279.73 / 303.70 | 45.32 / 50.60 | 22.96 / 22.95 |
| 19 | 72.27 / 75.51 | 4.65 / 5.79 | +11.2% | -2.8% | 264.54 / 271.85 | 68.47 / 67.65 | 2.53 / 2.53 |
| 20 | 46.11 / 44.90 | 0.82 / 1.46 | -2.5% | -2.7% | 269.74 / 263.59 | 46.21 / 46.79 | 12.18 / 12.18 |
| 21 | 64.67 / 68.41 | 2.88 / 3.55 | +11.5% | +0.1% | 293.81 / 310.43 | 67.73 / 66.93 | 29.83 / 29.83 |
| 22 | 34.74 / 36.07 | 1.63 / 1.55 | +11.3% | -3.6% | 235.25 / 259.49 | 34.25 / 35.35 | 6.80 / 6.80 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 63.36 / 57.39 | 12.26 / 11.27 | -15.8% | -3.1% | 288.90 / 309.37 | 93.75 / 122.64 | 0.56 / 0.54 |
| 2 | 71.51 / 77.28 | 9.19 / 12.32 | -2.5% | +21.0% | 308.87 / 282.69 | 110.13 / 85.10 | 15.39 / 15.35 |
| 3 | 47.31 / 40.53 | 7.37 / 6.69 | -33.8% | +10.3% | 322.89 / 308.65 | 63.02 / 61.21 | 4.24 / 4.24 |
| 4 | 32.83 / 37.20 | 7.45 / 3.15 | -9.8% | +41.8% | 234.86 / 285.06 | 47.39 / 58.26 | 1.06 / 1.06 |
| 5 | 49.97 / 54.04 | 5.87 / 8.88 | -12.0% | +27.3% | 292.30 / 287.20 | 86.11 / 120.03 | 6.43 / 6.55 |
| 6 | 33.97 / 33.65 | 4.68 / 6.20 | -2.6% | +0.7% | 237.91 / 230.94 | 40.43 / 77.43 | 0.29 / 0.29 |
| 7 | 49.55 / 49.89 | 5.25 / 5.80 | +14.4% | -10.7% | 336.26 / 277.04 | 149.88 / 73.36 | 5.03 / 4.91 |
| 8 | 60.80 / 60.78 | 9.05 / 16.03 | -14.1% | +18.3% | 342.59 / 352.38 | 79.85 / 69.08 | 4.63 / 4.39 |
| 9 | 128.15 / 124.56 | 10.31 / 6.38 | +3.8% | -9.8% | 371.30 / 381.18 | 181.85 / 187.39 | 15.48 / 12.59 |
| 10 | 148.07 / 153.63 | 22.37 / 23.37 | +32.3% | -19.1% | 419.52 / 408.19 | 219.31 / 178.73 | 11.23 / 11.23 |
| 11 | 67.71 / 58.74 | 13.12 / 6.96 | -1.2% | -26.2% | 248.01 / 282.31 | 56.25 / 62.25 | 4.20 / 4.20 |
| 12 | 56.00 / 79.79 | 7.92 / 6.89 | +53.0% | +32.8% | 287.39 / 307.65 | 82.70 / 79.72 | 1.21 / 1.21 |
| 13 | 80.48 / 76.33 | 6.48 / 8.52 | +1.3% | -10.7% | 255.21 / 262.25 | 120.34 / 182.04 | 26.26 / 26.30 |
| 14 | 61.26 / 63.76 | 9.34 / 7.74 | -5.2% | +16.9% | 247.39 / 248.08 | 60.05 / 37.18 | 3.74 / 3.55 |
| 15 | 34.63 / 33.65 | 5.97 / 9.56 | +66.5% | -37.5% | 283.33 / 255.40 | 46.27 / 45.57 | 3.32 / 3.31 |
| 16 | 59.53 / 75.17 | 2.30 / 9.07 | +24.9% | +28.0% | 252.09 / 247.69 | 98.07 / 67.84 | 8.15 / 8.15 |
| 17 | 64.63 / 60.38 | 6.68 / 5.98 | -25.6% | +15.3% | 280.96 / 289.80 | 95.78 / 102.56 | 2.39 / 2.39 |
| 18 | 181.13 / 132.70 | 21.77 / 20.21 | -24.0% | -29.5% | 395.29 / 406.98 | 220.31 / 230.78 | 6.55 / 6.55 |
| 19 | 63.01 / 77.07 | 2.99 / 12.75 | -4.0% | +49.0% | 334.75 / 362.61 | 126.98 / 135.77 | 2.59 / 2.63 |
| 20 | 55.35 / 49.54 | 11.62 / 9.22 | -26.0% | +12.0% | 362.26 / 341.65 | 82.52 / 69.52 | 9.12 / 9.11 |
| 21 | 107.61 / 132.96 | 11.13 / 29.37 | +32.5% | +13.5% | 397.54 / 388.10 | 164.34 / 173.61 | 19.88 / 20.14 |
| 22 | 48.41 / 46.48 | 11.11 / 13.12 | -3.4% | -4.6% | 267.87 / 311.26 | 68.45 / 42.22 | 7.08 / 7.03 |

## Regression checks

In serial mode the sum of warm times rose from 1,128.11 to 1,213.83 ms. Cold totals rose from 5,729.88 to 5,997.04 ms. Q1, Q2, Q3, Q4, Q5, Q6, Q10, Q13 and Q21 were slower in both short orders. Q3 warm rose from 44.65 to 56.55 ms while profile CPU fell slightly. No serial query used the new grouping path.
None of these nine lost in both orders on repeat. Q3 warm moved from 37.11 to 36.27 ms and Q3 cold from 208.91 to 263.60 ms. Q8 warm increased by 0.2% and 0.9%, within the two positive control changes.

Bounded warm totals moved from 1,565.26 to 1,575.51 ms and cold totals from 6,767.50 to 6,826.47 ms. Q12, Q16 and Q21 were slower in both short orders. Each split by order on repeat. Q8 slowed by 3.6% and 11.0% on repeat, beside controls of −5.8% and +0.9%. Q8 cold rose from 292.4 to 358.3 ms. Only bounded Q9 used the new lookup. Its allocation fell by 2.89 MiB in the longer repeat. The two warm changes were −17.1% and +3.8%.

Repeat every query that was slower in both orders, every query using the new lookup and Q3, Q8, Q9, Q10, Q14, Q16, Q21 and Q22. Compare A / AA and A / B. Reverse both query order and wheel order. Use 16 serial or 12 bounded warm actions and three separate profiles.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | MAD | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 1 | +0.4% | -0.5% | -0.3% | +0.3% | 61.95 / 61.95 | 0.42 / 0.53 | 236.37 / 222.95 | 64.79 / 64.70 | 0.46 / 0.46 |
| Serial | 2 | -1.2% | +3.9% | +3.3% | -9.1% | 16.52 / 16.03 | 0.63 / 1.00 | 176.58 / 218.33 | 17.43 / 16.90 | 6.09 / 6.09 |
| Serial | 3 | +2.2% | -0.9% | -3.7% | -0.7% | 37.11 / 36.27 | 0.53 / 0.44 | 208.91 / 263.60 | 39.49 / 38.62 | 15.15 / 15.15 |
| Serial | 4 | +0.6% | -0.8% | +1.6% | -0.4% | 24.46 / 24.60 | 0.36 / 0.49 | 171.66 / 203.77 | 26.18 / 26.08 | 7.35 / 7.35 |
| Serial | 5 | +1.4% | -1.5% | -0.5% | -2.1% | 36.56 / 36.07 | 1.01 / 0.70 | 207.62 / 222.22 | 38.35 / 38.22 | 3.58 / 3.58 |
| Serial | 6 | +6.8% | +2.3% | -0.8% | +0.3% | 24.39 / 24.33 | 0.40 / 0.35 | 157.44 / 180.20 | 26.35 / 26.41 | 0.24 / 0.24 |
| Serial | 8 | +0.4% | +2.3% | +0.2% | +0.9% | 52.14 / 52.42 | 0.48 / 0.86 | 220.80 / 255.71 | 54.64 / 54.25 | 5.39 / 5.39 |
| Serial | 9 | -2.4% | -0.5% | -0.7% | +0.2% | 64.29 / 64.13 | 0.76 / 0.71 | 248.34 / 235.95 | 64.93 / 64.80 | 7.61 / 7.61 |
| Serial | 10 | -1.3% | -3.4% | -3.3% | +0.5% | 57.64 / 56.78 | 1.01 / 1.12 | 255.29 / 273.19 | 59.27 / 58.48 | 12.89 / 12.89 |
| Serial | 13 | +2.0% | +2.3% | -2.1% | +0.3% | 43.08 / 42.69 | 0.92 / 1.29 | 172.28 / 166.72 | 44.39 / 44.51 | 8.75 / 8.75 |
| Serial | 14 | -2.7% | +2.7% | -4.3% | -1.3% | 32.54 / 31.62 | 0.81 / 0.46 | 195.46 / 186.85 | 33.81 / 33.73 | 1.67 / 1.67 |
| Serial | 16 | -2.1% | +2.5% | -1.4% | -2.8% | 12.01 / 11.76 | 0.61 / 0.59 | 174.51 / 175.54 | 11.70 / 11.45 | 2.89 / 2.89 |
| Serial | 21 | -0.7% | -3.7% | -1.5% | -1.9% | 62.24 / 61.17 | 1.95 / 1.52 | 252.64 / 269.89 | 60.50 / 62.32 | 29.83 / 29.83 |
| Serial | 22 | -1.1% | +0.6% | -0.8% | -0.7% | 31.54 / 31.31 | 0.34 / 0.33 | 176.01 / 175.36 | 32.20 / 31.94 | 6.80 / 6.80 |
| Bounded | 3 | -4.5% | -7.9% | +4.1% | -1.7% | 29.88 / 30.28 | 1.65 / 2.50 | 244.59 / 299.19 | 59.93 / 61.59 | 4.12 / 4.12 |
| Bounded | 8 | -5.8% | +0.9% | +3.6% | +11.0% | 40.69 / 43.50 | 3.44 / 4.16 | 292.37 / 358.28 | 72.33 / 81.19 | 4.39 / 4.39 |
| Bounded | 9 | -1.8% | +7.6% | -17.1% | +3.8% | 140.03 / 128.33 | 14.55 / 15.40 | 449.92 / 397.86 | 202.47 / 198.68 | 15.47 / 12.58 |
| Bounded | 10 | +31.5% | -19.5% | +18.9% | -22.3% | 123.21 / 118.66 | 16.70 / 12.49 | 425.42 / 407.51 | 214.89 / 202.16 | 11.23 / 11.23 |
| Bounded | 12 | -12.0% | -10.1% | +1.0% | -15.4% | 48.97 / 45.14 | 5.24 / 6.81 | 292.84 / 239.96 | 113.36 / 82.47 | 1.21 / 1.21 |
| Bounded | 14 | -16.0% | -13.7% | -2.6% | +1.9% | 48.22 / 48.05 | 6.65 / 6.99 | 237.16 / 230.22 | 54.26 / 69.11 | 3.56 / 3.56 |
| Bounded | 16 | +12.8% | -23.3% | -17.0% | +7.1% | 86.75 / 81.13 | 11.33 / 15.06 | 260.93 / 247.37 | 85.50 / 86.72 | 8.15 / 8.15 |
| Bounded | 21 | -1.1% | -3.7% | -11.6% | +5.2% | 105.60 / 101.95 | 10.03 / 7.51 | 354.62 / 350.83 | 172.03 / 183.68 | 19.88 / 19.88 |
| Bounded | 22 | -17.9% | -29.6% | -18.5% | -31.4% | 57.43 / 43.30 | 14.15 / 8.75 | 248.70 / 258.21 | 71.68 / 68.23 | 7.03 / 7.03 |

### Q8 in isolation

The slowdown did not repeat in isolation. Warm time moved from 37.5 to 36.1 ms and cold time from 211.3 to 204.9 ms. No Q8 profile used the new lookup. For each run the selective decoder tested 600,572 keys, decoded 1,360,288 payload values, skipped 1,042,000 and materialized 17,940 values across four columns. Keep checking Q8 in multi-query runs.

Use SF 0.1, 48 warm actions and six separate profiles on CPUs 16–19. Compare A / AA, then A / B. This query exercises the [selective decoder](selective-join-payloads.md).

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4eightctrl | 8 | 36.9 / 37.3 | 2.2 / 2.3 | +2.1% | -0.3% | 220.5 / 210.4 | 36.6 / 37.0 | 0.1 / 0.1 | 77.1 / 68.9 | 23.9 / 25.0 | 12.7 / 12.2 |
| h4eight | 8 | 37.5 / 36.1 | 2.3 / 2.0 | -2.2% | -5.3% | 211.3 / 204.9 | 37.2 / 35.8 | 0.1 / 0.1 | 73.7 / 69.3 | 25.9 / 23.5 | 11.6 / 12.1 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h4eightctrl | 8 | 4.4 / 4.4 | 3.9 / 3.9 | 4.4 / 4.3 | 2.0 / 2.0 | 261.8 / 251.6 | 3.6 / 3.6 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 625 |
| h4eight | 8 | 4.4 / 4.4 | 3.9 / 3.9 | 4.6 / 3.9 | 2.0 / 2.0 | 258.5 / 262.4 | 3.6 / 3.6 | 0.6 / 0.6 | 0.0 / 0.0 | 0.0 / 0.0 | 621 |

## Rejected Q9 replay change

After the grouping change, a separate local prototype modified [complete hit blocks](../../src/RePark/Operators/Joins/JoinProbe.cs) in the order lookup. For blocks of 32–256 rows it multiplied the fixed charge by row count. With one non-null string column it tested at most 16 KiB for ASCII before using adjacent Arrow offsets to calculate each rounded string size. Other blocks kept the [ordinary row calculation](../../src/RePark/Arrow/RetainedSize.cs).

This experiment used B and a second installation of B called BB for the control. C was B plus the prototype, with wheel SHA-256 `1848ce4a2109ed5cfb87b329805470f2b83656a872e4b7d06aaec1e5a0f27d48`. All 165 focused tests passed. Run Q9 at SF 0.1 with 32 warm actions and five separate profiles. Both wheels wrote 5,171,232 bytes in 16 spill runs and peaked at 3,618,816 tracked bytes.

Warm time moved from 117.3 to 111.3 ms, but the forward change was smaller than the 9.6% same-wheel movement. Profile CPU increased by 0.7 ms and join self time by 1.36 ms. Managed allocation held at 12.58 MiB. The evidence did not justify another code path. Keep B.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h5control | 9 | 124.2 / 115.8 | 18.7 / 8.5 | -9.6% | -3.7% | 231.5 / 235.6 | 123.5 / 115.1 | 0.5 / 0.5 | 206.5 / 186.5 | 79.2 / 75.1 | 8.3 / 8.1 |
| h5probe | 9 | 117.3 / 111.3 | 13.5 / 12.0 | -3.7% | -6.4% | 238.7 / 237.5 | 116.5 / 110.6 | 0.5 / 0.5 | 194.8 / 195.5 | 77.7 / 85.2 | 7.4 / 7.7 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h5control | 9 | 12.6 / 12.6 | 12.3 / 12.3 | 17.8 / 16.9 | 8.5 / 9.0 | 303.7 / 293.6 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 622 |
| h5probe | 9 | 12.6 / 12.6 | 12.3 / 12.3 | 16.8 / 18.9 | 8.5 / 8.0 | 311.9 / 313.9 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 622 |

## Verification and reproduction

Passed 300 focused tests, all 4,455 Release .NET tests, the native Iceberg installation check and 2,784 installed-wheel Python tests. All 22 queries in both modes and orders matched the reference, including schema and complete rows. The input hashes, join filter counts, runs, spill bytes and peak spill matched across each comparison. Tracked memory, spill and queued bytes returned to zero after each profile.

Use the [RAM-backed setup and study function](overnight-reader-widths.md#reproduce), [sweep function](early-spill-selection.md#verification-and-reproduction) and [Q9 session and scale functions](late-session-join-cpu.md#reproduction). Use separate installed interpreters and empty result paths. Skip the two h5 commands when reproducing only the accepted changes. Keep all generated inputs, builds, results and spill in private executable tmpfs. Use the offline wrapper and set the supervisor floors to 60 GiB available memory and 32 GiB free on each volume with 250 ms sampling. Use allowed physical cores for your host.

```bash
cpus=(14)
sweep h4textserial serial "$A" "$B" 3 1 all all
cpus=(28 29 30 31)
sweep h4textbounded bounded "$A" "$B" 3 1 all all
cpus=(14)
sweep h4sctrl serial "$A" "$AA" 16 3 1,2,3,4,5,6,8,9,10,13,14,16,21,22 22,21,16,14,13,10,9,8,6,5,4,3,2,1
sweep h4scheck serial "$A" "$B" 16 3 1,2,3,4,5,6,8,9,10,13,14,16,21,22 22,21,16,14,13,10,9,8,6,5,4,3,2,1
cpus=(28 29 30 31)
sweep h4bctrl bounded "$A" "$AA" 12 3 3,8,9,10,12,14,16,21,22 22,21,16,14,12,10,9,8,3
sweep h4bcheck bounded "$A" "$B" 12 3 3,8,9,10,12,14,16,21,22 22,21,16,14,12,10,9,8,3
cpus=(16 17 18 19)
study h4same32 "$A" "$AA" .1 32 5 9 9
study h4quiet32 "$A" "$B" .1 32 5 9 9
q9_scale h4scalecontrol "$A" "$AA"
q9_scale h4textlarge "$A" "$B"
q9_sessions h4same96 "$A" "$AA"
q9_sessions h4text96 "$A" "$B"
study h4mixedctrl "$A" "$AA" .1 24 4 9,3,16,22 22,16,3,9
study h4mixed "$A" "$B" .1 24 4 9,3,16,22 22,16,3,9
study h5control "$B" "$BB" .1 32 5 9 9
# To repeat the local experiment, build C as described above.
study h5probe "$B" "$C" .1 32 5 9 9
study h4eightctrl "$A" "$AA" .1 48 6 8 8
study h4eight "$A" "$B" .1 48 6 8 8
```
