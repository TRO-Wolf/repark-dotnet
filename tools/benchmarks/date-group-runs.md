# Q3 grouped decimal sums across adjacent dates

The first trial saved allocation but lost fresh startup time in both orders on two sets of cores. The revised trial saved about 5.4% of worker allocation at SF 0.1 and 1.5% at SF 0.25 in both orders. Its first-action results still varied. Keep the revised version for lower allocation. The [combined engine check](date-groups-and-count-joins.md#q3) found no consistent first-action gain. The Q3 timing regression remains open.

## Change under test

At SF 0.1, the join emits 3,321 rows for 1,216 aggregate groups. Q3 groups by order, order date and priority. The [adaptive aggregate](../../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs) creates a key for each row even when adjacent lines belong to the same order. Reuse the lookup for consecutive equal tuples if a grouped decimal sum has only integer and Date32 key columns and includes a date. Require a reduction in managed allocation in each order at both scales, stable spill and no repeatable latency loss outside the controls.

Compare every field against the first row. Stop at a null, a difference, the batch boundary or the next multiple of 1,024. Keep input order for decimal addition, check cancellation and use the same overflow windows. Preserve scalar lookup when batched decimal expressions are off. The 70 focused cases included five new checks covering independent Arrow offsets, negative dates, 64-bit IDs, nulls, nonadjacent returns, decimal overflow and spill cleanup. The paired study checked every result, schema and generated file identity. Tracked bytes, queued bytes and live spill returned to zero.

## Setup

Use the [overnight host and methodology](overnight-reader-widths.md#inputs-and-method) with a single reference thread. A and AA install the same Release wheel. B adds the date comparison in isolation. Use 8,192-row batches, four execution lanes and readers, a 64 MiB tracked budget, 32,768 state rows and 1 GiB spill.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `56d91a8` | `350ce48512680bb9b9e1f07a8ff7cd806a7a5b91b1fad0458686184cbf825fbe` |
| B | `Date keys` | `a4ac53dac18d49860734d0134a203e3fc4a51e1d2d073b4135027c46bfad5452` |
| C and CC | `0145df5` | `90efaea0a1b225a9d2501e0cb053bc040b533c9416374feb6d480674f5c750a0` |
| D | `fc233f2` | `e73d0cd914d8ef037e781bc71da1d45799c60a6e4092f72e9e3c0551f763a2a1` |
| SF 0.1 customer | 15,000 rows | `df709df64b5db563e49408b581dd4235f53fca5be0599b0fd4e4cc459e7d40c1` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.25 customer | 37,500 rows | `bc1fafdcefa9ca59d1dac8a08b5f8c8dc017d994287db9279421012b2c4687b1` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |

## Complete actions

For each pair use A B B A and B A A B with AA in place of B in the controls. Warm time averages four session medians per side and MAD averages within-session median absolute deviations. Forward and reverse compare warm times within each order. Cold averages four first actions. Pull includes schema. Python covers conversion. Collect profiles separately after 32 warm actions at SF 0.1 and 16 at SF 0.25, with five and four profiles per session respectively. CPU covers the worker. Decode sums over readers. Times are in milliseconds.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h12smallctrl | 3 | 30.6 / 30.6 | 2.5 / 2.6 | -2.8% | +2.9% | 326.9 / 288.4 | 30.3 / 30.3 | 0.1 / 0.1 | 64.3 / 62.4 | 38.8 / 38.4 | 7.8 / 9.3 |
| h12smallpair | 3 | 29.6 / 29.6 | 2.0 / 2.1 | +0.9% | -1.2% | 258.1 / 333.2 | 29.3 / 29.3 | 0.1 / 0.1 | 60.5 / 57.6 | 35.5 / 36.4 | 7.1 / 7.8 |
| h12midctrl | 3 | 211.2 / 190.8 | 29.4 / 15.2 | -6.8% | -13.2% | 430.1 / 460.9 | 210.9 / 190.4 | 0.1 / 0.1 | 297.0 / 233.6 | 107.7 / 104.2 | 36.6 / 36.0 |
| h12midpair | 3 | 216.0 / 186.1 | 22.8 / 18.0 | -18.2% | -9.6% | 518.1 / 456.3 | 215.6 / 185.8 | 0.1 / 0.1 | 369.4 / 236.3 | 103.3 / 103.1 | 38.4 / 31.0 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h12smallctrl | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 7.3 / 6.4 | 4.0 / 4.0 | 172.7 / 169.5 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 636 |
| h12smallpair | 3 | 4.1 / 3.9 | 3.9 / 3.7 | 6.3 / 6.6 | 4.0 / 4.5 | 181.4 / 185.7 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 626 |
| h12midctrl | 3 | 35.5 / 35.5 | 34.9 / 34.9 | 34.2 / 31.4 | 6.5 / 6.0 | 227.1 / 230.0 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 766 |
| h12midpair | 3 | 35.5 / 35.0 | 34.9 / 34.4 | 37.2 / 30.4 | 8.0 / 6.5 | 240.8 / 233.1 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 771 |

Resident and overflow count input rows. The groups column counts entries admitted to the resident table. Peak is tracked memory. Spill is total bytes written. Aggregate and join self measurements cover the driving thread. CPU F and R compare median worker CPU per order.

| Study | Groups | Resident | Overflow | Peak B | Spill B | Runs | Aggregate self | Aggregate MiB | Join self | Worker MiB | CPU F / R |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h12smallctrl | 1,216 | 3,321 | 0 | 3,376,916 | 0 | 0 | 6.750 / 6.837 | 1.181 / 1.181 | 7.573 / 4.992 | 4.122 / 4.121 | -12.2% / +1.4% |
| h12smallpair | 1,216 | 3,321 | 0 | 3,376,916 | 0 | 0 | 6.292 / 3.955 | 1.181 / 0.956 | 5.584 / 5.885 | 4.122 / 3.897 | -0.7% / -7.3% |
| h12midctrl | 2,048 | 5,573 | 2,243 | 11,186,770 | 1,344,672 | 16 | 15.348 / 14.364 | 2.944 / 2.944 | 111.773 / 67.644 | 35.471 / 35.468 | -7.5% / -25.1% |
| h12midpair | 2,048 | 5,573 | 2,243 | 11,186,770 | 1,344,672 | 16 | 16.047 / 14.431 | 2.944 / 2.423 | 146.419 / 72.322 | 35.477 / 34.951 | -36.1% / -27.2% |

At SF 0.1, median worker allocation went from 4.121 to 3.895 MiB forward and from 4.122 to 3.898 MiB in reverse. At SF 0.25 it went from 35.474 to 34.955 and 35.478 to 34.950 MiB respectively. Aggregate self allocation fell 19.1% and 17.7%. The larger case still spilled the orders join with 37,160 build rows and 10,858 probes. The smaller one stayed resident with 15,224 build rows.

Warm SF 0.1 performance stayed within control movement. First actions rose from 258.1 to 333.2 ms while the control fell from 326.9 to 288.4 ms. The worker peak increased by 4.3 MiB. At SF 0.25 the warm gains of 18.2% and 9.6% overlapped a control gain of 13.2% in reverse. Profile CPU dropped in both orders, but join self time also varied substantially and median worker compilation time changed from 51.01 to 0.37 ms. The control moved from 11.10 to 0.38 ms. Do not attribute that CPU difference to grouping.

## First actions on a second core set

The fresh first-action loss repeated on cores 24–27. Average time increased from 277.1 to 307.1 ms. Both orders lost more than control movement, +9.9% and +11.9% against +1.3% and +6.1%. Fresh CPU increased from 415.0 to 493.8 ms. Prestarted elapsed time and CPU split by order. Startup with a first parse stayed near 40 ms. These results rule out adopting the first trial solely on the strength of its allocation savings.

Use eight sessions per side and mode. Each session ran one first action and eight warm actions. Fresh includes process launch. Prestarted parses twice first. The other prestarted sessions collect runtime deltas. Elapsed time and CPU average session medians. MAD covers workers on first actions and averages within-session deviations on later actions. F and R are the two orders. The driver checked the PID, schema, all rows and absence of leftover spill.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.4 / 40.2 | 1.2 / 1.2 | 8 | 618 |
| Change | 40.5 / 40.2 | 1.2 / 1.2 | 8 | 612 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 258.4 / 267.9 | 30.4 / 20.6 | +1.3% | +6.1% | 255.3 / 264.8 | 401.2 / 372.5 | -15.5% | +2.0% | 110.5 / 108.8 |
| Same | fresh | 1–8 | 33.0 / 33.7 | 2.4 / 1.7 | +2.9% | +0.9% | 30.5 / 31.0 | 58.8 / 60.6 | +8.7% | -2.1% | 129.3 / 127.8 |
| Same | prestarted | First | 244.5 / 210.8 | 18.7 / 23.4 | -26.3% | +1.3% | 241.7 / 208.4 | 381.2 / 350.0 | -19.8% | +5.8% | 110.2 / 110.0 |
| Same | prestarted | 1–8 | 32.6 / 33.1 | 3.1 / 2.4 | +2.5% | +0.5% | 29.8 / 30.3 | 56.9 / 57.5 | +2.2% | +0.0% | 126.2 / 129.3 |
| Change | fresh | First | 277.1 / 307.1 | 29.8 / 45.6 | +9.9% | +11.9% | 274.4 / 304.2 | 415.0 / 493.8 | +12.4% | +26.5% | 110.3 / 109.3 |
| Change | fresh | 1–8 | 34.0 / 32.8 | 2.0 / 1.8 | +6.3% | -12.2% | 30.9 / 30.2 | 61.2 / 56.2 | +2.2% | -17.3% | 129.2 / 130.6 |
| Change | prestarted | First | 217.6 / 226.2 | 14.0 / 37.8 | +15.0% | -6.6% | 214.7 / 223.4 | 310.0 / 345.0 | +24.0% | -0.8% | 109.9 / 110.2 |
| Change | prestarted | 1–8 | 32.7 / 32.3 | 2.1 / 2.7 | -6.6% | +4.8% | 30.2 / 29.8 | 57.5 / 57.5 | -2.1% | +2.2% | 127.9 / 125.7 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 255.6 / 233.2 | 407.5 / 353.8 | 5.3 / 5.3 | 4.4 / 4.2 | 9.0 / 8.9 | 36.5 / 36.3 |
| Same | 1–8 | 32.0 / 32.9 | 56.2 / 56.9 | 4.4 / 4.4 | 4.3 / 4.3 | 5.5 / 5.7 | 0.0 / 0.0 |
| Change | First | 245.7 / 226.5 | 357.5 / 346.2 | 5.3 / 5.1 | 3.2 / 4.6 | 8.2 / 9.4 | 35.0 / 37.2 |
| Change | 1–8 | 32.4 / 31.6 | 58.1 / 57.5 | 4.3 / 4.2 | 4.3 / 4.0 | 5.4 / 5.0 | 0.0 / 0.0 |

## Rechecking the eligibility test

The first trial used two LINQ checks over the key ordinals, one for a date and another for the allowed types. The second checks those conditions in one loop without capturing a predicate. Keep the same date comparisons and row limit. Both sides of this second trial include the [second grouped join change](unestimated-counts.md). C and CC install the same control. D adds the revised date check. Compare C and D only within this trial. The additional tests include a sum that exceeds the signed 128-bit range before cancellation by later negative values in one batch and across batches.

The revised check passed 576 focused cases including the grouped join tests. At SF 0.1 the 32-call study still showed slower first actions, 332.9 to 389.8 ms. The changes were +1.2% and +38.9%, with +3.8% and −5.6% control movement. On the second core set, fresh time moved from 275.2 to 273.6 ms, with +8.2% and −8.2% in opposite orders. Prestarted first actions rose 10.7 ms. Only the forward prestarted loss exceeded control movement. Neither study isolates how much time came from compiling the eligibility check.

Warm SF 0.1 time fell from 30.1 to 28.8 ms. The reverse gain stayed within control movement. SF 0.25 warm results split by order. Aggregate self time in those profiles rose from 16.34 to 27.13 ms. Tracked peaks, spill runs and exact bytes stayed constant at both scales. Worker allocation fell by 0.223 and 0.535 MiB respectively.

Use the same matrix protocol and, on the second core set, double the number of workers to 16 per side and mode.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h16smallctrl | 3 | 31.1 / 30.2 | 1.9 / 2.3 | -4.3% | -1.9% | 303.4 / 301.2 | 30.8 / 29.9 | 0.1 / 0.1 | 61.5 / 67.5 | 37.1 / 40.7 | 7.4 / 7.8 |
| h16smallpair | 3 | 30.1 / 28.8 | 2.6 / 1.6 | -6.8% | -1.4% | 332.9 / 389.8 | 29.8 / 28.5 | 0.1 / 0.1 | 59.9 / 57.8 | 37.6 / 35.2 | 7.3 / 9.7 |
| h16midctrl | 3 | 203.3 / 198.8 | 15.5 / 21.2 | +9.2% | -11.7% | 420.7 / 499.9 | 203.0 / 198.5 | 0.1 / 0.1 | 318.7 / 320.5 | 107.6 / 100.6 | 35.1 / 36.1 |
| h16midpair | 3 | 200.6 / 200.2 | 19.8 / 20.6 | -9.6% | +9.8% | 503.3 / 490.8 | 200.3 / 199.8 | 0.1 / 0.1 | 332.8 / 325.9 | 96.6 / 103.6 | 35.3 / 34.3 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h16smallctrl | 3 | 4.1 / 4.1 | 3.9 / 3.9 | 6.2 / 7.4 | 4.0 / 4.0 | 172.2 / 175.1 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 639 |
| h16smallpair | 3 | 4.1 / 3.9 | 3.9 / 3.7 | 6.4 / 6.2 | 4.0 / 4.0 | 186.4 / 170.6 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h16midctrl | 3 | 35.5 / 35.5 | 34.9 / 34.9 | 35.6 / 35.1 | 8.0 / 8.0 | 221.1 / 218.6 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 770 |
| h16midpair | 3 | 35.5 / 34.9 | 34.9 / 34.4 | 33.2 / 36.3 | 7.0 / 8.0 | 223.6 / 216.3 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 772 |

| Study | Groups | Resident | Overflow | Peak B | Spill B | Runs | Aggregate self | Aggregate MiB | Join self | Worker MiB | CPU F / R |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h16smallctrl | 1,216 | 3,321 | 0 | 3,376,916 | 0 | 0 | 6.445 / 7.291 | 1.181 / 1.181 | 5.609 / 7.148 | 4.120 / 4.121 | +37.0% / -12.1% |
| h16smallpair | 1,216 | 3,321 | 0 | 3,376,916 | 0 | 0 | 6.172 / 4.130 | 1.181 / 0.956 | 5.867 / 6.064 | 4.120 / 3.897 | -7.4% / +3.3% |
| h16midctrl | 2,048 | 5,573 | 2,243 | 11,186,770 | 1,344,672 | 16 | 9.666 / 14.902 | 2.944 / 2.944 | 100.424 / 118.246 | 35.469 / 35.475 | +30.6% / -9.9% |
| h16midpair | 2,048 | 5,573 | 2,243 | 11,186,770 | 1,344,672 | 16 | 16.337 / 27.131 | 2.944 / 2.423 | 131.536 / 128.573 | 35.475 / 34.940 | -12.1% / +2.3% |

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.2 / 40.1 | 1.2 / 1.2 | 16 | 583 |
| Change | 40.0 / 40.2 | 1.2 / 1.3 | 16 | 585 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 248.4 / 285.3 | 21.5 / 30.8 | +14.6% | +15.2% | 245.4 / 282.3 | 380.0 / 451.9 | +21.6% | +16.3% | 108.6 / 108.6 |
| Same | fresh | 1–8 | 31.9 / 31.8 | 2.6 / 1.8 | -3.4% | +3.0% | 29.2 / 29.2 | 56.6 / 55.3 | -1.1% | -3.3% | 126.6 / 126.8 |
| Same | prestarted | First | 223.0 / 225.0 | 18.5 / 32.9 | -6.6% | +9.0% | 219.7 / 221.9 | 346.2 / 345.6 | -10.3% | +11.1% | 109.2 / 108.3 |
| Same | prestarted | 1–8 | 31.8 / 32.8 | 1.9 / 2.1 | +1.1% | +4.9% | 29.2 / 30.2 | 57.2 / 57.5 | +0.0% | +1.1% | 126.1 / 128.5 |
| Change | fresh | First | 275.2 / 273.6 | 37.1 / 30.1 | +8.2% | -8.2% | 272.3 / 270.8 | 393.8 / 398.8 | +14.9% | -10.7% | 108.3 / 107.3 |
| Change | fresh | 1–8 | 32.1 / 31.3 | 2.4 / 2.4 | -3.9% | -0.9% | 29.6 / 28.7 | 56.2 / 55.0 | -7.6% | +3.4% | 127.3 / 126.9 |
| Change | prestarted | First | 214.3 / 225.0 | 17.5 / 22.6 | +8.1% | +2.1% | 211.4 / 222.0 | 335.6 / 323.1 | +0.8% | -7.9% | 108.3 / 108.4 |
| Change | prestarted | 1–8 | 32.8 / 32.0 | 2.6 / 2.4 | -6.0% | +0.8% | 30.2 / 29.4 | 58.1 / 55.9 | -9.5% | +2.2% | 126.7 / 126.6 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 223.8 / 218.5 | 340.6 / 331.9 | 5.3 / 5.3 | 4.1 / 4.4 | 8.5 / 8.8 | 35.6 / 35.5 |
| Same | 1–8 | 32.8 / 32.9 | 57.2 / 57.8 | 4.4 / 4.4 | 4.2 / 4.2 | 5.5 / 5.4 | 0.0 / 0.0 |
| Change | First | 223.5 / 234.4 | 351.2 / 337.5 | 5.3 / 5.1 | 4.3 / 3.9 | 9.5 / 8.7 | 36.6 / 38.4 |
| Change | 1–8 | 32.8 / 31.2 | 58.8 / 54.1 | 4.3 / 4.1 | 4.3 / 4.3 | 5.6 / 5.1 | 0.1 / 0.3 |

## Reproduction

Follow the [RAM-backed instructions and study function](overnight-reader-widths.md#reproduce). Put all wheels, scratch, reports, generated inputs and spill in private executable tmpfs. Wrap every data run in loopback isolation and resource supervision with at least 60 GiB available RAM and 32 GiB free on each volume. Use the benchmark harness at `9c3b7ad` or later.

```bash
cpus=(16 17 18 19)
study h12smallctrl "$A" "$AA" .1 32 5 3 3 --duckdb-threads 1
study h12smallpair "$A" "$B" .1 32 5 3 3 --duckdb-threads 1
study h12midctrl "$A" "$AA" .25 16 4 3 3 --duckdb-threads 1
study h12midpair "$A" "$B" .25 16 4 3 3 --duckdb-threads 1
```

For first actions use the [worker command](worker-cpu-at-scale.md#reproduction) on cores 24–27 with `--query 3 --scale-factor .1 --runs 2 --warm-repeats 8`. Alternate the same orders against AA and B.

Repeat the four studies above with C, CC and D in place of A, AA and B. Use the labels starting with h16 in place of h12 and set `--runs 4` for the [action driver](tpch-cold-actions.md).
