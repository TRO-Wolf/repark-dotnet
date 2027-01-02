# Q3 and Q21 on the same engine

Retain the Q21 change for lower spill and the Q3 change for lower allocation in bounded execution. Neither establishes a general startup improvement. At SF 0.1, Q21 ran with 20 spill runs instead of 36 and fresh workers improved on calls 29–52. Q3 allocation fell by about 5.4% with little change to the average warm time in the targeted worker check.

## What changed

- The [second grouped join](unestimated-counts.md) can measure a bounded left input before staging a unique right key, even without row estimates. It drains the complete right input. A shared scan keeps its full mask and narrows only private positions after it stops retaining pages. The final version puts the minimum batch size check in one place and tests when missing estimates must still bypass the buffer.
- The [date grouping check](date-group-runs.md) shares lookups across adjacent equal tuples for one decimal sum. The final version checks eligible key types in one loop. It preserves admission and overflow windows.
- Keep the previous Q8 and Q9 paths. See the [definition level](optional-payload-levels.md) and [decimal output](decimal-join-output.md) trials.

Use the [overnight setup](overnight-reader-widths.md#inputs-and-method). A and AA are separate installations of the same baseline wheel. B contains both C# changes. The measured source matches the listed revisions. Use the same benchmark harness with a single DuckDB reference thread. Test only generated inputs under loopback isolation. All reported times are milliseconds.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `56d91a8` | `350ce48512680bb9b9e1f07a8ff7cd806a7a5b91b1fad0458686184cbf825fbe` |
| B | `fc233f2` | `e73d0cd914d8ef037e781bc71da1d45799c60a6e4092f72e9e3c0551f763a2a1` |
| SF 0.1 customer | 15,000 rows | `df709df64b5db563e49408b581dd4235f53fca5be0599b0fd4e4cc459e7d40c1` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 part | 20,000 rows | `c897b441a5bb73041cb1ac6618ea67f12c523891a8d6d989cc7b0bda1a01faae` |
| SF 0.1 partsupp | 80,000 rows | `7c818e4d70e200c5597d764610fe519760ac4c6c4d32844561ea6c018db5695b` |
| SF 0.1 region | 5 rows | `c0a50f0cce76e1ab00c7535adff70ce3909344b0c25a9c8fda06245eed0cb1df` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |

## Worker sessions

Each comparison used A B B A and B A A B. The control substitutes AA for B. A fresh action includes worker launch. Prestarted workers parse twice first. Instrumented workers report separate runtime deltas. For each later window take the median within a worker, then the mean across workers. MAD averages the median absolute deviations within workers. For first actions report the mean time and MAD across workers. F and R are the two orders. First pull is cumulative. CPU covers the worker. RSS is sampled after each action. Every session checked the process ID, exact rows, schema and spill cleanup.

### Q3

In 16 sessions per side and mode, fresh first actions averaged 263.2 / 265.7 ms. The two orders moved +5.7% and −3.8%, within controls of −9.2% and +14.5%. Prestarted actions rose from 217.1 to 231.3 ms. Both losses stayed below the corresponding control movement. Fresh warm time averaged 32.1 ms on both builds. This check did not reproduce the two-order first-action loss from the first date trial. It also did not establish a speedup.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.7 / 40.1 | 1.4 / 1.3 | 16 | 606 |
| Change | 40.1 / 40.0 | 1.3 / 1.2 | 16 | 604 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 262.0 / 268.4 | 34.3 / 20.5 | -9.2% | +14.5% | 259.1 / 265.3 | 388.1 / 401.2 | -18.6% | +30.7% | 108.0 / 107.8 |
| Same | fresh | 1–8 | 32.7 / 31.5 | 2.5 / 2.3 | -4.9% | -2.3% | 30.0 / 28.8 | 56.9 / 55.9 | -3.3% | +0.0% | 127.1 / 126.1 |
| Same | prestarted | First | 254.0 / 208.5 | 36.5 / 23.5 | -21.3% | -14.2% | 250.9 / 205.4 | 371.9 / 335.0 | -18.0% | -0.7% | 109.0 / 108.1 |
| Same | prestarted | 1–8 | 33.5 / 33.6 | 2.2 / 2.9 | +1.9% | -1.4% | 30.9 / 30.9 | 59.7 / 57.8 | +1.1% | -7.1% | 128.2 / 128.8 |
| Change | fresh | First | 263.2 / 265.7 | 33.2 / 32.5 | +5.7% | -3.8% | 260.4 / 262.9 | 388.1 / 408.8 | +14.6% | -3.4% | 107.6 / 108.0 |
| Change | fresh | 1–8 | 32.1 / 32.1 | 2.3 / 2.4 | +1.3% | -1.2% | 29.5 / 29.5 | 55.9 / 56.2 | +2.3% | -1.1% | 126.9 / 127.0 |
| Change | prestarted | First | 217.1 / 231.3 | 24.8 / 29.9 | +11.6% | +1.4% | 213.9 / 228.3 | 338.8 / 348.1 | +3.2% | +2.3% | 108.0 / 108.7 |
| Change | prestarted | 1–8 | 31.5 / 31.6 | 2.9 / 2.2 | +6.0% | -4.9% | 28.9 / 29.0 | 57.2 / 54.7 | +0.0% | -8.5% | 124.9 / 125.9 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 233.6 / 242.4 | 348.8 / 380.6 | 5.3 / 5.3 | 4.2 / 4.6 | 8.6 / 9.0 | 38.4 / 35.0 |
| Same | 1–8 | 32.9 / 32.8 | 59.7 / 57.2 | 4.4 / 4.4 | 4.4 / 4.3 | 5.7 / 5.6 | 0.3 / 0.0 |
| Change | First | 223.9 / 228.1 | 338.8 / 355.6 | 5.3 / 5.1 | 4.4 / 4.5 | 9.4 / 9.1 | 35.9 / 36.6 |
| Change | 1–8 | 32.4 / 31.7 | 56.9 / 55.6 | 4.4 / 4.2 | 4.3 / 4.2 | 5.5 / 5.3 | 0.0 / 0.0 |

### Q21

Fresh first actions fell from 396.4 to 345.1 ms. Control movement was larger in both orders. Prestarted first actions fell from 302.1 to 275.2 ms, but prestarted CPU rose from 387.5 to 432.5 ms. Only one elapsed comparison exceeded control movement. Worker launch and the initial parse averaged 40.6 / 40.1 ms.

Fresh calls 1–8 slowed by 1.9 ms. On calls 29–52, elapsed time fell from 110.5 to 101.4 ms and CPU from 187.5 to 177.5 ms. Both improved beyond same-wheel movement in both orders. The corresponding prestarted changes split by order. Prestarted calls 1–8 improved from 93.8 to 88.4 ms beyond both controls. Runtime measurements show about 1 MiB less allocation throughout warm execution, with little change in generation 2 collections. The results support retaining the spill reduction. They leave first-action latency open.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.5 / 39.9 | 1.2 / 1.3 | 4 | 616 |
| Change | 40.6 / 40.1 | 1.2 / 1.2 | 4 | 603 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 432.4 / 328.7 | 14.9 / 30.3 | -8.3% | -37.4% | 429.7 / 325.9 | 582.5 / 505.0 | +0.0% | -26.7% | 110.5 / 110.8 |
| Same | fresh | 1–8 | 87.8 / 89.6 | 3.6 / 3.1 | +4.8% | -0.6% | 83.5 / 85.1 | 146.2 / 147.5 | +3.3% | -1.8% | 125.9 / 125.4 |
| Same | fresh | 9–28 | 89.6 / 103.0 | 3.8 / 6.0 | +11.9% | +18.0% | 85.3 / 98.8 | 157.5 / 175.0 | +15.0% | +7.6% | 144.9 / 142.3 |
| Same | fresh | 29–52 | 106.5 / 107.3 | 4.9 / 3.1 | -2.9% | +4.5% | 102.3 / 102.6 | 185.0 / 180.0 | -2.7% | -2.7% | 164.7 / 161.6 |
| Same | prestarted | First | 283.3 / 263.9 | 4.3 / 10.5 | -13.6% | +0.3% | 279.2 / 259.9 | 472.5 / 405.0 | -28.8% | +3.5% | 110.2 / 110.6 |
| Same | prestarted | 1–8 | 87.9 / 90.4 | 4.1 / 5.4 | +2.8% | +2.9% | 83.7 / 86.3 | 146.2 / 150.0 | +0.0% | +5.2% | 123.2 / 124.9 |
| Same | prestarted | 9–28 | 98.4 / 99.7 | 3.2 / 6.3 | +0.2% | +2.6% | 94.3 / 95.4 | 172.5 / 173.8 | -1.4% | +3.0% | 142.4 / 143.1 |
| Same | prestarted | 29–52 | 108.4 / 107.4 | 3.0 / 2.9 | -1.8% | -0.1% | 104.4 / 103.3 | 186.2 / 182.5 | -5.5% | +1.3% | 160.4 / 165.3 |
| Change | fresh | First | 396.4 / 345.1 | 22.9 / 28.6 | -0.8% | -24.7% | 393.6 / 342.4 | 547.5 / 540.0 | +12.9% | -13.6% | 110.7 / 109.4 |
| Change | fresh | 1–8 | 88.8 / 90.7 | 3.2 / 5.0 | +2.1% | +2.3% | 84.5 / 86.8 | 145.0 / 148.8 | +3.4% | +1.7% | 124.0 / 127.0 |
| Change | fresh | 9–28 | 96.9 / 94.0 | 5.0 / 4.3 | -2.2% | -3.7% | 92.8 / 89.7 | 162.5 / 163.8 | +0.0% | +1.5% | 141.5 / 147.0 |
| Change | fresh | 29–52 | 110.5 / 101.4 | 2.5 / 3.5 | -5.9% | -10.4% | 106.1 / 97.5 | 187.5 / 177.5 | -3.9% | -6.8% | 160.4 / 167.6 |
| Change | prestarted | First | 302.1 / 275.2 | 15.7 / 9.4 | -6.3% | -11.1% | 297.7 / 271.1 | 387.5 / 432.5 | +19.7% | +4.8% | 111.7 / 110.5 |
| Change | prestarted | 1–8 | 93.8 / 88.4 | 6.0 / 5.5 | -7.0% | -4.5% | 89.5 / 84.4 | 160.0 / 148.8 | -10.4% | -3.3% | 126.2 / 123.2 |
| Change | prestarted | 9–28 | 98.9 / 96.8 | 4.1 / 5.1 | -3.6% | -0.4% | 94.6 / 92.7 | 170.0 / 167.5 | -4.3% | +1.5% | 142.9 / 148.0 |
| Change | prestarted | 29–52 | 104.6 / 101.8 | 5.4 / 3.6 | +0.3% | -5.6% | 100.3 / 97.5 | 177.5 / 178.8 | +5.6% | -4.2% | 163.9 / 168.8 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 323.8 / 284.2 | 450.0 / 432.5 | 22.1 / 22.1 | 2.0 / 2.0 | 8.3 / 7.4 | 64.0 / 63.5 |
| Same | 1–8 | 91.2 / 95.2 | 155.0 / 157.5 | 18.4 / 18.3 | 2.5 / 2.5 | 4.4 / 4.4 | 7.3 / 1.9 |
| Same | 9–28 | 98.0 / 98.2 | 166.2 / 166.2 | 18.2 / 18.3 | 2.0 / 2.0 | 4.1 / 4.3 | 18.0 / 20.4 |
| Same | 29–52 | 104.4 / 105.1 | 183.8 / 182.5 | 18.2 / 18.2 | 2.0 / 2.0 | 4.0 / 4.2 | 24.5 / 26.9 |
| Change | First | 294.9 / 289.9 | 455.0 / 425.0 | 22.1 / 21.0 | 2.0 / 2.0 | 7.9 / 7.3 | 64.0 / 64.9 |
| Change | 1–8 | 90.6 / 95.5 | 156.2 / 156.2 | 18.3 / 17.3 | 2.5 / 2.0 | 4.2 / 4.4 | 8.6 / 5.1 |
| Change | 9–28 | 98.4 / 96.3 | 162.5 / 167.5 | 18.2 / 17.2 | 2.0 / 2.0 | 4.1 / 4.1 | 15.2 / 18.9 |
| Change | 29–52 | 104.9 / 99.1 | 187.5 / 172.5 | 18.2 / 17.2 | 2.0 / 2.0 | 3.9 / 4.0 | 28.4 / 23.2 |

## All 22 queries

Use SF 0.1, 8,192-row batches and the same generated files in both modes. Serial runs on one lane and reader with 256 MiB of tracked memory, one million state rows and no spill. Bounded uses four lanes and readers with 64 MiB of tracked memory, 32,768 state rows and 1 GiB spill. The two modes ran concurrently on separate physical cores. The shared host can affect the timing of either mode.

Use both orders with three warm actions and a separate profile per session. Warm times average the four session medians on each side. Cold times average the four first actions per query. CPU, allocation, pauses, generation 2 collections and bytes written are medians across profiles. Sums add per-query measurements. They do not estimate the duration of a single process executing a job. Memory, queue and spill peaks are maxima across profiles. Tree is the sampled process-tree peak across both orders of the entire command, shared by both sides. Sizes are MiB.

| Mode | Sum | A | B | Change |
| --- | --- | --- | --- | --- |
| serial | Warm ms | 994.82 | 1051.19 | +5.7% |
| serial | Cold ms | 5040.63 | 5132.99 | +1.8% |
| serial | CPU ms | 935.93 | 937.52 | +0.2% |
| serial | Worker MiB | 186.19 | 186.19 | -0.0% |
| bounded | Warm ms | 1375.79 | 1330.93 | -3.3% |
| bounded | Cold ms | 5825.26 | 6253.91 | +7.4% |
| bounded | CPU ms | 2152.00 | 2143.98 | -0.4% |
| bounded | Worker MiB | 154.31 | 152.49 | -1.2% |

| Run | Side | RSS | Tracked | Queue | Peak spill | Written | Pause ms | Gen2 | Tree |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h18serial | A | 141.17 | 58.46 | 0.00 | 0.00 | 0.00 | 62.92 | 93.50 | 637 |
| h18serial | B | 137.84 | 58.46 | 0.00 | 0.00 | 0.00 | 62.17 | 95.50 | 637 |
| h18bounded | A | 155.49 | 8.45 | 3.25 | 4.93 | 19.81 | 140.73 | 100.00 | 624 |
| h18bounded | B | 155.66 | 8.45 | 3.25 | 4.93 | 19.52 | 145.12 | 101.00 | 624 |

In the short sweep, the serial warm sum rose 5.7% with nearly unchanged profile CPU. Q7, Q8, Q10, Q18 and Q19 were slower in both orders. Q8 rose from 55.1 to 72.7 ms while profile CPU changed from 55.8 to 55.9 ms. There is no date or spill benefit on the serial Q3 plan.

The bounded warm sum fell 3.3% while the first-action sum rose 7.4%. Q6, Q16, Q17, Q19 and Q22 lost warm time in both orders. Q3 saved 0.46 MiB on this set of short profiles. Q21 fell from 36 to 20 spill runs, wrote 298,528 fewer bytes and reduced peak spill by 273,064 bytes. A different query still determined the suite peak. Avoid inferring a speed change from these short runs alone.

### Selecting repeats

Keep Q3, Q4, Q6, Q8, Q9, Q10, Q14 and Q21. Add every query slower in both orders or with changed tracked peaks, spill, membership filter counts, compact replay work, late predicate rows or aggregate overflow. Use same-wheel controls then repeat the comparison with 16 warm actions for serial and 12 for bounded, each followed by three profiles. Reverse the query list as well as the build order for the second half. Compare percentage changes separately in each order. Require both to exceed same-wheel movement in the same direction before attributing a timing change to the engine.

With no competing benchmark job, repeat Q3, Q4, Q6, Q7, Q8, Q9 and Q21 and any other warm loss exceeding both controls. Use 24 warm calls per serial session or 20 per bounded session, with four separate profiles. Run one mode at a time.

On the first core set, the longer checks left serial Q10 and Q19 slower in both orders. Neither exceeded both controls. Serial Q8 split by order. Bounded Q4 lost about 5% in both orders but the reverse control moved 13.5%. Bounded Q10 rose from 107.1 to 133.5 ms beyond controls in both orders. The four session medians ranged from 94.7 to 131.6 ms on A and from 125.0 to 138.6 on B. Median profile CPU rose from 198.4 to 208.1 ms. Median aggregate self time rose from 33.7 to 39.8 ms. Both sides tested 168,978 join-chain rows with no aggregate overflow or spill.

On core 20 with bounded jobs idle, none of the seven serial repeats lost warm time in both orders. Q8 averaged 51.5 / 51.2 ms. Serial Q4 improved beyond controls in both orders here and in the first longer check.

On cores 20–23, bounded Q10 split by order at −22.6% and +27.5%. Profile CPU still rose from 167.5 to 225.4 ms. In the forward order CPU rose from 187.6 to 198.7 ms, less than the 19.2 ms same-wheel movement. In reverse it rose from 167.5 to 234.4 ms, well beyond controls. Keep the CPU risk open. There was no filtered count, shared mask replay or spill in the Q10 profiles. Q4 was the only bounded repeat slower in both orders and its forward loss was within control movement.

Q3 warm time split by order again. Worker allocation was 4.12 / 3.90 MiB in both longer bounded checks. Q21 warm time improved beyond controls in both orders on the second set, from 95.3 to 90.3 ms. The first set split by order. Retain the resource savings and recheck the latency on dedicated hardware.

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 69.21 / 64.52 | 2.26 / 0.26 | -3.6% | -9.7% | 238.13 / 241.68 | 64.29 / 63.77 | 0.46 / 0.46 |
| 2 | 19.83 / 19.09 | 1.24 / 1.60 | -5.8% | -1.6% | 203.51 / 205.51 | 17.68 / 16.51 | 6.09 / 6.09 |
| 3 | 42.47 / 47.41 | 2.24 / 6.64 | -0.3% | +25.4% | 289.71 / 209.50 | 39.38 / 39.56 | 15.15 / 15.15 |
| 4 | 27.09 / 26.17 | 0.36 / 1.65 | -4.6% | -2.1% | 241.92 / 197.74 | 27.14 / 26.72 | 7.35 / 7.35 |
| 5 | 45.64 / 42.43 | 6.66 / 1.39 | -4.1% | -10.0% | 213.27 / 244.32 | 38.59 / 38.71 | 3.59 / 3.59 |
| 6 | 26.96 / 27.77 | 1.51 / 2.85 | -4.0% | +9.7% | 176.53 / 209.36 | 25.88 / 26.89 | 0.24 / 0.24 |
| 7 | 45.73 / 49.15 | 3.02 / 5.14 | +10.4% | +4.6% | 264.16 / 236.78 | 44.42 / 45.28 | 12.71 / 12.71 |
| 8 | 55.11 / 72.66 | 1.42 / 6.09 | +53.1% | +9.9% | 229.41 / 241.62 | 55.76 / 55.89 | 5.39 / 5.39 |
| 9 | 67.25 / 67.74 | 3.14 / 3.61 | -1.5% | +3.0% | 300.21 / 324.78 | 67.19 / 68.74 | 7.62 / 7.61 |
| 10 | 64.91 / 66.55 | 7.04 / 7.29 | +3.3% | +1.8% | 273.99 / 324.33 | 59.74 / 58.39 | 12.89 / 12.89 |
| 11 | 31.55 / 32.37 | 3.31 / 2.59 | +13.9% | -8.8% | 204.45 / 209.37 | 23.97 / 24.80 | 3.70 / 3.70 |
| 12 | 48.15 / 47.09 | 2.97 / 2.23 | -1.7% | -2.7% | 222.91 / 247.72 | 47.63 / 46.72 | 1.84 / 1.84 |
| 13 | 49.81 / 57.49 | 3.30 / 12.17 | +35.1% | -3.6% | 165.49 / 160.86 | 43.12 / 44.64 | 8.75 / 8.75 |
| 14 | 40.34 / 38.44 | 4.65 / 2.89 | -0.5% | -8.5% | 234.46 / 219.24 | 32.73 / 33.13 | 1.67 / 1.67 |
| 15 | 31.79 / 30.56 | 7.48 / 5.49 | -33.1% | +39.8% | 183.86 / 198.60 | 25.38 / 24.59 | 2.80 / 2.80 |
| 16 | 14.98 / 14.05 | 2.42 / 2.23 | -8.6% | -3.4% | 200.19 / 187.82 | 12.11 / 14.71 | 2.89 / 2.89 |
| 17 | 57.97 / 58.48 | 3.05 / 1.56 | -7.0% | +9.3% | 241.19 / 270.24 | 59.42 / 57.74 | 18.78 / 18.78 |
| 18 | 48.51 / 58.69 | 5.99 / 16.17 | +7.4% | +33.7% | 227.13 / 225.21 | 47.33 / 44.04 | 22.95 / 22.95 |
| 19 | 67.23 / 84.05 | 4.75 / 11.38 | +20.8% | +28.9% | 244.30 / 236.96 | 65.69 / 63.91 | 2.53 / 2.53 |
| 20 | 43.42 / 48.35 | 2.02 / 6.49 | -3.8% | +27.3% | 217.15 / 215.21 | 42.07 / 45.86 | 12.18 / 12.18 |
| 21 | 64.79 / 66.63 | 2.14 / 2.55 | +7.6% | -1.6% | 283.78 / 312.63 | 63.18 / 63.41 | 29.83 / 29.83 |
| 22 | 32.11 / 31.50 | 0.41 / 0.56 | -1.7% | -2.1% | 184.89 / 213.51 | 33.25 / 33.51 | 6.80 / 6.80 |

With longer sessions and same-wheel controls

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | -0.6% / +0.4% | -1.3% / +0.2% | 37.44 / 37.24 | 1.14 / 0.82 | 226.80 / 209.03 | 39.94 / 39.49 | 15.15 / 15.15 |
| 4 | -0.9% / -0.0% | -2.1% / -0.4% | 24.97 / 24.67 | 0.40 / 0.46 | 205.95 / 207.15 | 27.00 / 26.72 | 7.35 / 7.35 |
| 6 | +2.6% / +0.8% | -0.6% / +1.0% | 24.31 / 24.37 | 0.33 / 0.36 | 164.76 / 190.68 | 26.38 / 26.65 | 0.24 / 0.24 |
| 7 | -0.8% / -0.2% | -0.9% / -0.0% | 42.61 / 42.41 | 0.56 / 0.39 | 289.08 / 238.12 | 44.33 / 44.41 | 12.71 / 12.71 |
| 8 | +0.7% / +0.5% | -3.3% / +1.2% | 52.92 / 52.33 | 1.16 / 0.40 | 264.55 / 256.42 | 54.27 / 55.05 | 5.39 / 5.39 |
| 9 | +0.9% / +0.4% | -0.1% / +1.4% | 64.45 / 64.85 | 0.80 / 0.87 | 286.37 / 265.92 | 64.52 / 65.28 | 7.61 / 7.62 |
| 10 | +0.5% / -0.8% | +1.8% / +0.3% | 56.67 / 57.27 | 1.04 / 1.31 | 264.96 / 291.07 | 58.77 / 59.80 | 12.89 / 12.89 |
| 14 | +0.8% / -0.2% | -1.0% / +1.3% | 31.92 / 31.96 | 0.67 / 0.63 | 203.25 / 219.15 | 33.97 / 34.06 | 1.67 / 1.67 |
| 18 | +1.4% / -0.6% | +5.1% / -0.9% | 43.48 / 44.39 | 3.39 / 2.79 | 231.24 / 241.58 | 43.83 / 43.83 | 22.95 / 22.95 |
| 19 | +0.8% / -0.4% | +0.1% / +0.1% | 61.00 / 61.07 | 0.95 / 1.01 | 249.89 / 207.66 | 63.56 / 64.14 | 2.53 / 2.53 |
| 21 | -0.5% / -0.1% | -0.5% / -1.8% | 62.94 / 62.23 | 1.91 / 2.63 | 273.73 / 281.62 | 61.53 / 63.51 | 29.83 / 29.82 |

On the second core set with the other mode idle

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | +0.8% / +0.7% | -0.8% / -0.0% | 36.08 / 35.93 | 0.51 / 0.52 | 246.09 / 237.15 | 38.18 / 38.30 | 15.15 / 15.15 |
| 4 | -0.1% / +1.1% | -2.1% / -2.4% | 24.44 / 23.88 | 0.21 / 0.22 | 208.77 / 173.08 | 26.43 / 25.96 | 7.35 / 7.35 |
| 6 | +0.1% / +0.8% | -1.0% / -0.5% | 23.85 / 23.68 | 0.21 / 0.18 | 216.79 / 154.09 | 25.91 / 26.03 | 0.24 / 0.24 |
| 7 | -0.0% / +0.8% | -0.1% / -0.4% | 41.85 / 41.76 | 0.36 / 0.32 | 305.29 / 267.53 | 43.42 / 43.29 | 12.71 / 12.71 |
| 8 | -0.6% / -0.0% | -0.4% / -0.8% | 51.51 / 51.20 | 0.49 / 0.45 | 253.13 / 247.74 | 53.17 / 53.15 | 5.38 / 5.38 |
| 9 | -2.1% / -0.1% | +0.4% / -0.8% | 63.42 / 63.28 | 0.62 / 0.50 | 320.69 / 303.80 | 64.50 / 63.44 | 7.61 / 7.61 |
| 21 | -1.0% / -3.0% | +0.5% / -1.0% | 60.03 / 59.86 | 1.50 / 1.87 | 261.69 / 280.20 | 61.68 / 63.86 | 29.83 / 29.83 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 63.35 / 52.09 | 3.52 / 9.46 | -19.3% | -16.0% | 288.79 / 249.32 | 127.46 / 138.25 | 0.56 / 0.56 |
| 2 | 70.79 / 70.77 | 16.39 / 13.65 | -9.4% | +7.9% | 262.54 / 268.50 | 69.96 / 101.49 | 15.31 / 15.31 |
| 3 | 31.93 / 30.80 | 3.58 / 1.75 | -5.4% | -1.6% | 240.58 / 247.89 | 59.42 / 56.67 | 4.36 / 3.90 |
| 4 | 25.10 / 25.46 | 1.12 / 5.23 | +20.1% | -14.3% | 207.94 / 255.56 | 82.65 / 68.37 | 1.09 / 1.06 |
| 5 | 57.41 / 46.71 | 11.78 / 3.95 | -23.2% | -13.9% | 262.97 / 296.40 | 85.20 / 98.53 | 6.55 / 6.55 |
| 6 | 25.22 / 28.19 | 0.80 / 2.60 | +1.8% | +23.6% | 210.99 / 202.35 | 48.98 / 43.97 | 0.29 / 0.31 |
| 7 | 54.44 / 41.16 | 7.23 / 3.36 | -48.3% | +19.8% | 264.73 / 335.64 | 70.39 / 73.08 | 4.91 / 5.02 |
| 8 | 48.47 / 46.01 | 7.32 / 4.80 | +0.9% | -10.7% | 316.19 / 324.60 | 82.17 / 75.14 | 4.63 / 4.39 |
| 9 | 111.07 / 114.96 | 7.19 / 12.20 | +9.5% | -1.4% | 361.54 / 352.44 | 194.83 / 162.67 | 12.78 / 12.59 |
| 10 | 124.36 / 121.92 | 16.73 / 26.38 | -26.5% | +40.9% | 354.18 / 386.94 | 143.64 / 162.74 | 11.22 / 11.23 |
| 11 | 50.05 / 46.73 | 4.76 / 3.10 | -5.7% | -7.5% | 224.13 / 251.00 | 61.86 / 61.44 | 4.20 / 4.20 |
| 12 | 49.05 / 54.74 | 11.84 / 6.38 | +52.8% | -21.8% | 255.36 / 311.47 | 76.97 / 82.56 | 1.31 / 1.40 |
| 13 | 79.57 / 77.59 | 13.49 / 4.91 | +3.1% | -7.5% | 228.22 / 212.94 | 110.26 / 103.87 | 26.28 / 26.30 |
| 14 | 58.56 / 47.17 | 11.45 / 6.42 | -20.4% | -18.4% | 208.92 / 227.51 | 37.06 / 65.61 | 3.55 / 3.64 |
| 15 | 26.28 / 26.85 | 4.88 / 5.14 | -19.8% | +31.0% | 222.07 / 216.61 | 41.89 / 45.87 | 3.28 / 3.28 |
| 16 | 74.10 / 78.11 | 24.70 / 12.76 | +3.7% | +6.6% | 232.22 / 223.84 | 66.67 / 80.73 | 8.15 / 8.15 |
| 17 | 51.76 / 54.70 | 1.71 / 6.85 | +0.3% | +10.7% | 256.05 / 289.14 | 140.08 / 106.99 | 2.44 / 2.44 |
| 18 | 122.84 / 117.64 | 7.37 / 3.58 | +23.7% | -25.2% | 299.33 / 365.73 | 232.47 / 173.42 | 6.55 / 6.38 |
| 19 | 58.32 / 65.97 | 2.38 / 7.07 | +1.8% | +25.0% | 265.48 / 291.73 | 115.33 / 121.49 | 2.63 / 2.59 |
| 20 | 53.23 / 45.41 | 5.13 / 2.86 | -32.9% | +13.0% | 279.45 / 290.06 | 90.45 / 133.27 | 9.13 / 9.12 |
| 21 | 101.03 / 96.84 | 10.85 / 14.85 | -13.2% | +5.2% | 340.84 / 399.59 | 165.69 / 148.01 | 18.04 / 17.02 |
| 22 | 38.89 / 41.08 | 1.71 / 5.69 | +7.8% | +3.1% | 242.72 / 254.63 | 48.59 / 39.81 | 7.06 / 7.03 |

With longer sessions and same-wheel controls

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | +11.0% / +5.5% | -17.3% / +2.1% | 30.89 / 28.33 | 2.02 / 2.22 | 329.19 / 258.94 | 58.32 / 51.68 | 4.12 / 3.90 |
| 4 | +4.9% / +13.5% | +5.3% / +5.2% | 23.30 / 24.53 | 2.33 / 2.82 | 244.71 / 261.22 | 51.19 / 50.36 | 1.06 / 1.06 |
| 6 | +18.5% / -0.7% | +1.5% / -4.5% | 25.85 / 25.47 | 3.32 / 3.96 | 216.69 / 237.76 | 41.40 / 40.00 | 0.28 / 0.28 |
| 8 | -4.7% / -8.1% | -8.5% / -1.4% | 39.75 / 37.73 | 3.14 / 2.17 | 296.72 / 292.48 | 79.90 / 87.93 | 4.39 / 4.39 |
| 9 | -3.3% / -12.1% | -1.8% / -2.4% | 126.13 / 123.50 | 15.09 / 13.72 | 346.89 / 375.52 | 211.00 / 227.37 | 12.59 / 12.58 |
| 10 | +8.0% / +4.0% | +21.5% / +28.1% | 107.14 / 133.52 | 7.71 / 11.64 | 350.57 / 412.99 | 198.37 / 208.11 | 11.23 / 11.22 |
| 14 | +4.4% / +1.6% | -9.7% / -22.1% | 48.71 / 40.83 | 7.95 / 2.31 | 221.86 / 241.64 | 59.88 / 47.38 | 3.56 / 3.56 |
| 16 | -4.4% / -24.5% | -16.1% / -9.5% | 88.49 / 77.35 | 12.57 / 9.04 | 251.56 / 249.32 | 102.94 / 104.46 | 8.16 / 8.15 |
| 17 | -5.8% / -13.1% | -4.6% / -0.7% | 54.67 / 53.25 | 7.76 / 5.21 | 253.65 / 260.69 | 112.46 / 102.39 | 2.39 / 2.39 |
| 19 | +12.9% / -11.6% | -4.1% / +7.1% | 61.31 / 62.20 | 6.91 / 4.78 | 239.43 / 266.30 | 129.79 / 132.94 | 2.59 / 2.59 |
| 21 | -4.9% / -1.1% | -4.1% / +0.7% | 90.97 / 89.49 | 6.04 / 6.28 | 311.68 / 308.15 | 166.09 / 162.42 | 18.04 / 17.02 |
| 22 | -25.7% / -21.8% | -18.6% / -22.9% | 53.07 / 42.11 | 9.94 / 5.13 | 233.86 / 224.32 | 53.94 / 50.11 | 7.03 / 7.03 |

On the second core set with the other mode idle

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | -8.0% / +11.2% | -7.9% / +0.4% | 30.77 / 29.61 | 2.70 / 2.12 | 237.38 / 256.40 | 62.55 / 56.14 | 4.12 / 3.90 |
| 4 | +3.9% / -3.7% | +0.3% / +6.1% | 24.45 / 25.25 | 2.42 / 2.67 | 230.55 / 216.04 | 48.83 / 50.98 | 1.06 / 1.06 |
| 6 | +1.2% / +8.1% | +1.3% / -4.3% | 24.32 / 23.94 | 3.10 / 2.93 | 234.23 / 219.02 | 40.81 / 41.52 | 0.28 / 0.28 |
| 7 | -10.9% / +2.9% | -2.2% / -5.8% | 43.94 / 42.18 | 3.12 / 3.83 | 284.49 / 275.96 | 84.12 / 74.49 | 4.91 / 4.91 |
| 8 | +5.6% / -6.0% | +4.4% / -5.1% | 39.84 / 39.68 | 3.21 / 3.43 | 346.76 / 369.66 | 74.04 / 75.37 | 4.39 / 4.39 |
| 9 | -3.2% / -12.8% | -2.1% / -1.1% | 122.76 / 120.82 | 13.77 / 17.28 | 356.50 / 360.67 | 210.54 / 208.61 | 12.58 / 12.58 |
| 10 | +17.8% / +20.5% | -22.6% / +27.5% | 122.36 / 121.50 | 12.63 / 10.50 | 396.97 / 402.06 | 167.46 / 225.44 | 11.23 / 11.24 |
| 21 | -0.4% / +4.2% | -6.0% / -4.5% | 95.29 / 90.33 | 8.25 / 5.94 | 395.77 / 321.90 | 177.99 / 160.97 | 18.03 / 17.02 |

## Verification and reproduction

The combined source passed 576 focused cases and all 4,488 Release .NET tests. The installed wheel passed the native Iceberg catalog smoke check and all 2,785 Python tests. Its CLI matched the benchmark and test installations byte for byte. The CLI SHA-256 was `65f14427b0530892fec018813c0e84d4b33bd48b19b58f43e0c444fb6d8bca01`.

The [generated join cases](unestimated-counts.md#equivalence-and-limits) passed all 96 combinations with the compact join enabled and disabled. All 1,728 Q3 and 2,544 Q21 worker actions matched the reference. Both full suites, the longer checks and the separate repeats verified input hashes, reference rows, output schemas and zero outstanding tracked state, queue and spill after each profile. No production table or service credentials were used.

Follow the [RAM-backed procedure](overnight-reader-widths.md#reproduce) and [sweep function](early-spill-selection.md#verification-and-reproduction). Keep generated data, reports, builds, spill and temporary files in a private executable tmpfs. Reserve 60 GiB of available RAM and 32 GiB free per volume. Use the supervisor at 250 ms intervals and the offline wrapper. Replace CPU numbers with available physical cores. For worker sessions use the [action command](worker-cpu-at-scale.md#reproduction) with SF 0.1 and the bounded settings. Set `--query 3 --runs 4 --warm-repeats 8` on 16–19 and `--query 21 --runs 1 --warm-repeats 52` on 24–27. Run the two worker studies separately with no competing benchmark jobs.

```bash
cpus=(14)
sweep h18serial serial "$A" "$B" 3 1 all all --duckdb-threads 1
sweep h18serialctrl serial "$A" "$AA" 16 3 3,4,6,7,8,9,10,14,18,19,21 21,19,18,14,10,9,8,7,6,4,3 --duckdb-threads 1
sweep h18serialcheck serial "$A" "$B" 16 3 3,4,6,7,8,9,10,14,18,19,21 21,19,18,14,10,9,8,7,6,4,3 --duckdb-threads 1
cpus=(20)
sweep h18serialsame serial "$A" "$AA" 24 4 3,4,6,7,8,9,21 21,9,8,7,6,4,3 --duckdb-threads 1
sweep h18serialrepeat serial "$A" "$B" 24 4 3,4,6,7,8,9,21 21,9,8,7,6,4,3 --duckdb-threads 1
cpus=(28 29 30 31)
sweep h18bounded bounded "$A" "$B" 3 1 all all --duckdb-threads 1
sweep h18boundedctrl bounded "$A" "$AA" 12 3 3,4,6,8,9,10,14,16,17,19,21,22 22,21,19,17,16,14,10,9,8,6,4,3 --duckdb-threads 1
sweep h18boundedcheck bounded "$A" "$B" 12 3 3,4,6,8,9,10,14,16,17,19,21,22 22,21,19,17,16,14,10,9,8,6,4,3 --duckdb-threads 1
cpus=(20 21 22 23)
sweep h18boundedsame bounded "$A" "$AA" 20 4 3,4,6,7,8,9,10,21 21,10,9,8,7,6,4,3 --duckdb-threads 1
sweep h18boundedrepeat bounded "$A" "$B" 20 4 3,4,6,7,8,9,10,21 21,10,9,8,7,6,4,3 --duckdb-threads 1
```
