# Compact decimal rows and partial counts

**Q17 wrote about 22% fewer spill bytes at both tested scales.** Peak live spill fell 23.9% at SF 0.25 and 24.7% at SF 0.5. The change also removed two spill files in each of three small memory-bound cases. Q20 kept its previous spill peak. Its prestarted 40-call sessions took 1.8–4.9% longer. We selected the changes for bounded memory and spill, with no general speed claim.

## What changed

- [GroupSum](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) held a 24-byte key, a 32-byte exact total and an 8-byte count. On .NET 11 x64, padding before and after the total brought the stride to 80 bytes. Moving the count between the key and total reduced the measured stride to 64 bytes. The [row cache](../../src/RePark/Operators/Aggregates/DecimalGroupRows.cs) still holds at most 64,512 idle rows per worker process. Their combined payload fell from 4.92 to 3.94 MiB. All active arrays use the runtime row size for accounting, including both arrays during growth. The state row limit is unchanged.
- The reorder alone **broke a no-spill case**. In a 1,024-row buffer, 801 groups spanning 0 through 3,500 left too little space for the original Int32 map. Thirty late keys pushed the next full buffer above the refill threshold. The original build wrote no files and the reorder wrote two. The [refill map](../../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) now stores one-based positions in the unused tail. A low 16-bit value suffices for buffers of at most 65,535 rows. For larger buffers a high byte per slot covers the 1,048,576-row maximum. Zero denotes an empty bucket. The temporary pooled Int32 map still leaves before the next input pull. Both map representations use the same cycle permutation.
- The smaller map kept more groups in memory. At SF 0.25 Q17 wrote one fewer run, yet its peak live spill rose by 50,832 bytes. The [spill writer](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) now tracks a separate upper bound on non-null counts. Where keys and coefficients fit Int32, a bound of at most 255 permits a UInt8 count. A merge adds the input bounds in Int128 before selecting the output schema. The bound can overestimate an individual count when the maxima belong to different keys. Overflow or insufficient evidence keeps the wider representation. Public counts stay Int64. Pair sums have no count column.

The tests cover [memory-limited growth](../../tests/RePark.Tests/DecimalGroupRowBufferTests.cs), [late keys and high position bits](../../tests/RePark.Tests/DecimalGroupRangeSortTests.cs), [255 and 256 in initial runs and carries](../../tests/RePark.Tests/DecimalRunWidthTests.cs) and [private page contents and public output ownership](../../tests/RePark.Tests/DecimalSpillPageTests.cs). The count boundary tests hold keys, sums and row counts fixed while changing the number of non-null zeros.

## Builds and method

All wheels report version 0.100.0. The installed Release builds used SDK 11.0.100, Linux x64, Python 3.12 and DuckDB 2.0.0 with its matching TPC-H extension. The shared host also ran other workloads. We used CPU affinity without exclusive access. All input generation, data tests and spill used temporary RAM storage with loopback isolation. These measurements say nothing about physical SSD performance or endurance.

| Label | Source | Wheel SHA-256 |
| --- | --- | --- |
| P | `bcecb85` before [exact-size reuse](decimal-row-buffers.md) | `c9827944c1112c3eff90f028846daf239417841444c2a0ecba68b726eaed85ea` |
| A | `f93c9cb`, baseline | `7c5aaa7002bd5f66d553c638a02421a97bd7914a203bf8da9988ba66f6b6f2d8` |
| B | A with only the GroupSum field reorder from D | `aada36f8e9ebc5700bc454992343650d179f7b37bac0774f506ea358d8951266` |
| D | `419e80f`, packed rows and retained map | `b57324285fc5e46bcaa9e347a43e969b8a2c59f821d37e82505531d91173fdbd` |
| E | `3f5fd96`, D plus byte counts | `4efa5b0a115ffc8c6e9ba9e314bbff39906f78895257c4889dfc1072445e0604` |

Each comparison ran left, right, right, left. All arrows go from the baseline to the candidate, even for reversed runs. We average the two legs for each build. Pairs compare the first occurrences and then the second. Repeats show the second vs first leg of each build. The same-wheel control used two installations of A. Time is in milliseconds unless specified. Profiles ran separately after timing. Worker allocation, GC pauses and JIT time cover the profiled action. Working set is the worker process high-water mark. The resource supervisor samples the entire child process tree separately.

## Bounded Q17 and Q20

The generated inputs had 1,499,579 and 2,999,671 line items. Each process used four cores, four execution lanes, four Parquet readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB live spill. The table covers the entire query. Q20 writes vary slightly between profiles.

| Scale | Query | Build | Runs | Bytes written | Peak live spill bytes | Peak tracked bytes |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 0.25 | Q17 | A | 54 | 14,935,552 | 4,866,024 | 13,207,792 |
| 0.25 | Q17 | B | 54 | 14,983,456 | 4,833,672 | 13,076,720 |
| 0.25 | Q17 | D | 53 | 14,806,256 | 4,916,856 | 12,877,552 |
| 0.25 | Q17 | E | 53 | 11,559,960 | 3,700,680 | 12,877,552 |
| 0.25 | Q20 | A | 24 | 6,933,776–6,935,000 | 6,511,056 | 5,016,376 |
| 0.25 | Q20 | B | 24 | 6,934,400–6,934,592 | 6,511,056 | 4,885,304 |
| 0.25 | Q20 | D | 24 | 6,934,040–6,934,520 | 6,511,056 | 4,885,304 |
| 0.25 | Q20 | E | 24 | 6,934,016–6,934,592 | 6,511,056 | 4,885,304 |
| 0.5 | Q17 | A | 131 | 48,164,064 | 10,856,720 | 13,207,792 |
| 0.5 | Q17 | E | 131 | 37,367,856 | 8,170,488 | 13,076,720 |
| 0.5 | Q20 | A | 32 | 16,298,152–16,298,608 | 13,029,520 | 5,086,264 |
| 0.5 | Q20 | E | 32 | 16,297,840–16,299,064 | 13,029,520 | 4,885,304 |

### Timed calls

Cold is the first call, warm the median of the remaining calls, and session the sum of all timed calls. CPU is the median of separate profiles per leg. At SF 0.25 the control used 5 calls and 2 profiles, the reorder trial 6 and 2, and the short A → D and A → E comparisons 11 and 4. DE and ED compare D → E on Q17 alone using 13 calls and 4 profiles. The longer comparisons used 24 calls and 3 profiles. SF 0.5 used 5 and 2. The order column names the first two legs. AA compares two installations of A.

| Scale | Order | Query | Cold | Warm | Session | Change | Paired changes | Repeats | Profile CPU |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: |
| 0.25 | AA | 17 | 546.1 → 527.3 | 505.4 → 631.6 | 2535 → 3012 | +18.8% | +40.1%, +2.3% | +29.5%, −5.4% | 1156 → 1439 |
| 0.25 | AA | 20 | 303.3 → 301.4 | 133.4 → 139.2 | 846 → 877 | +3.7% | −9.2%, +17.7% | −8.0%, +19.1% | 208 → 229 |
| 0.25 | AB | 17 | 553.9 → 560.1 | 602.3 → 582.9 | 3473 → 3482 | +0.2% | +22.5%, −17.4% | +26.1%, −15.0% | 1220 → 1199 |
| 0.25 | AB | 20 | 355.4 → 300.7 | 172.4 → 169.3 | 1228 → 1116 | −9.1% | +12.6%, −24.9% | +37.9%, −8.0% | 259 → 269 |
| 0.25 | AD | 17 | 558.3 → 578.1 | 640.7 → 605.8 | 6881 → 6676 | −3.0% | −7.7%, +1.8% | −0.8%, +9.4% | 691 → 805 |
| 0.25 | AD | 20 | 313.4 → 310.6 | 155.6 → 176.4 | 2063 → 2104 | +2.0% | −16.1%, +28.0% | −30.7%, +5.7% | 235 → 335 |
| 0.25 | DA | 20 | 352.7 → 312.8 | 185.6 → 178.6 | 2124 → 2017 | −5.0% | −4.5%, −5.6% | +2.0%, +0.8% | 306 → 238 |
| 0.25 | DA | 17 | 573.1 → 683.2 | 555.7 → 619.1 | 6417 → 6783 | +5.7% | +6.0%, +5.4% | −3.0%, −3.5% | 815 → 724 |
| 0.25 | DE | 17 | 762.8 → 669.3 | 632.1 → 621.7 | 8561 → 8605 | +0.5% | +2.5%, −1.4% | +0.6%, −3.2% | 659 → 669 |
| 0.25 | ED | 17 | 669.1 → 643.0 | 583.7 → 543.8 | 8199 → 7789 | −5.0% | −5.1%, −4.9% | +1.5%, +1.7% | 649 → 616 |
| 0.25 | AE | 17 | 856.1 → 722.5 | 672.7 → 712.2 | 7784 → 7944 | +2.1% | +2.0%, +2.1% | +14.4%, +14.5% | 698 → 752 |
| 0.25 | AE | 20 | 376.5 → 310.8 | 194.0 → 192.3 | 2346 → 2203 | −6.1% | −8.5%, −3.5% | −9.5%, −4.5% | 327 → 299 |
| 0.25 | EA | 20 | 354.3 → 368.1 | 166.6 → 205.2 | 2165 → 2419 | +11.7% | +11.6%, +11.8% | −7.2%, −7.1% | 257 → 388 |
| 0.25 | EA | 17 | 644.4 → 757.4 | 625.3 → 727.6 | 6929 → 7533 | +8.7% | +23.9%, −3.7% | +22.0%, −5.2% | 737 → 711 |
| 0.25 | AE, long | 20 | 415.0 → 352.1 | 237.1 → 215.1 | 6072 → 5406 | −11.0% | −6.3%, −15.9% | −5.4%, −15.1% | 293 → 377 |
| 0.25 | AE, long | 17 | 674.1 → 824.1 | 512.8 → 481.1 | 13355 → 13526 | +1.3% | +6.1%, −3.6% | −0.4%, −9.5% | 691 → 661 |
| 0.25 | EA, long | 17 | 678.1 → 696.3 | 474.1 → 421.8 | 13308 → 12416 | −6.7% | +0.2%, −13.1% | +7.8%, −6.5% | 602 → 602 |
| 0.25 | EA, long | 20 | 352.7 → 398.8 | 219.2 → 245.0 | 5329 → 5964 | +11.9% | +12.1%, +11.8% | +2.0%, +1.7% | 436 → 328 |
| 0.5 | AE | 17 | 1517.0 → 1329.4 | 1523.1 → 1623.2 | 7512 → 7771 | +3.5% | −4.2%, +11.8% | −9.2%, +5.9% | 1658 → 1581 |
| 0.5 | AE | 20 | 664.4 → 613.4 | 682.8 → 688.3 | 3411 → 3361 | −1.5% | −10.7%, +9.6% | −15.8%, +3.4% | 1139 → 973 |
| 0.5 | EA | 20 | 693.8 → 640.1 | 717.8 → 522.5 | 3541 → 2695 | −23.9% | −19.8%, −27.8% | +5.1%, −5.4% | 1098 → 860 |
| 0.5 | EA | 17 | 1621.7 → 1384.8 | 1615.9 → 1450.3 | 7936 → 7263 | −8.5% | −6.0%, −10.9% | +0.7%, −4.5% | 1664 → 1845 |

**Time remains unresolved.** The short A → E Q17 sessions took 2.1% and 8.7% longer at SF 0.25. The longer Q17 sessions changed +1.3% and −6.7%. At SF 0.5 the changes were +3.5% and −8.5%. Isolating only the count change gave +0.5% and −5.0%. Neither comparison shows a consistent time penalty or gain. The Q20 sessions at SF 0.25 moved in opposite directions with order, both in the short runs (−6.1%, +11.7%) and the long runs (−11.0%, +11.9%). At SF 0.5 both Q20 comparisons favored E but the smaller change was within repeat variation.

### Startup and worker costs

Schema is the time to the first Arrow schema. Gap is the additional interval to the first batch, including join construction and any blocking aggregate work. Pull includes both intervals. Python is median warm conversion time. These intervals do not identify individual merge or join substeps.

| Scale | Order | Query | Schema | Gap | Pull | Python | CPU | Alloc MiB | GC pause | Gen 2 | JIT | RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 | DE | 17 | 119.4 → 120.3 | 642.4 → 547.9 | 761.8 → 668.2 | 0.07 → 0.07 | 658.7 → 669.1 | 71.17 → 71.09 | 42.9 → 45.2 | 16.0 → 19.0 | 159.5 → 156.8 | 299.7 → 297.7 |
| 0.25 | ED | 17 | 114.8 → 115.2 | 553.0 → 526.4 | 667.8 → 641.6 | 0.06 → 0.06 | 649.3 → 615.7 | 71.14 → 71.06 | 43.1 → 40.4 | 19.0 → 17.0 | 141.5 → 121.3 | 302.6 → 308.9 |
| 0.25 | AE | 17 | 120.4 → 126.9 | 734.2 → 594.5 | 854.7 → 721.4 | 0.07 → 0.07 | 698.0 → 752.4 | 71.25 → 71.10 | 46.7 → 43.3 | 17.5 → 16.8 | 176.6 → 145.7 | 289.8 → 293.2 |
| 0.25 | AE | 20 | 136.1 → 114.9 | 239.7 → 195.1 | 375.8 → 310.0 | 0.08 → 0.08 | 327.3 → 299.1 | 30.45 → 30.46 | 11.1 → 11.1 | 10.8 → 12.2 | 25.8 → 11.0 | 254.5 → 253.4 |
| 0.25 | EA | 20 | 134.0 → 125.9 | 219.3 → 241.7 | 353.3 → 367.6 | 0.08 → 0.08 | 256.8 → 387.7 | 30.44 → 30.49 | 10.0 → 12.8 | 11.2 → 12.2 | 0.1 → 46.2 | 262.5 → 240.0 |
| 0.25 | EA | 17 | 107.9 → 132.4 | 535.8 → 623.8 | 643.7 → 756.2 | 0.06 → 0.07 | 736.7 → 711.3 | 71.28 → 71.11 | 44.6 → 45.3 | 17.8 → 17.5 | 153.1 → 167.7 | 297.5 → 306.6 |
| 0.25 | AE, long | 20 | 134.6 → 122.3 | 280.0 → 228.6 | 414.6 → 350.9 | 0.08 → 0.08 | 293.1 → 377.1 | 30.46 → 30.48 | 10.3 → 13.6 | 11.0 → 12.0 | 17.4 → 18.6 | 279.0 → 285.5 |
| 0.25 | AE, long | 17 | 113.9 → 132.3 | 559.0 → 691.1 | 672.9 → 823.4 | 0.07 → 0.07 | 691.4 → 660.5 | 71.14 → 71.04 | 46.4 → 46.2 | 16.0 → 15.0 | 184.4 → 155.3 | 330.3 → 336.7 |
| 0.25 | EA, long | 17 | 119.8 → 127.4 | 557.4 → 568.0 | 677.1 → 695.3 | 0.07 → 0.06 | 602.0 → 602.1 | 71.14 → 71.07 | 43.7 → 45.1 | 17.0 → 16.0 | 100.1 → 133.9 | 323.0 → 325.0 |
| 0.25 | EA, long | 20 | 120.8 → 132.7 | 231.2 → 265.1 | 352.0 → 397.7 | 0.08 → 0.08 | 436.0 → 328.4 | 30.46 → 30.46 | 12.5 → 11.8 | 12.0 → 11.5 | 76.9 → 33.5 | 286.1 → 284.0 |
| 0.5 | AE | 17 | 118.1 → 118.1 | 1397.6 → 1210.1 | 1515.7 → 1328.2 | 0.07 → 0.06 | 1657.6 → 1581.2 | 134.16 → 134.14 | 85.8 → 105.1 | 44.0 → 40.0 | 453.8 → 362.7 | 276.1 → 275.1 |
| 0.5 | AE | 20 | 142.7 → 119.8 | 521.2 → 492.6 | 663.9 → 612.4 | 0.11 → 0.12 | 1139.2 → 973.3 | 66.93 → 66.60 | 32.0 → 50.7 | 28.2 → 30.8 | 220.7 → 213.7 | 256.2 → 263.1 |
| 0.5 | EA | 20 | 130.6 → 121.3 | 562.7 → 517.9 | 693.3 → 639.2 | 0.11 → 0.10 | 1098.2 → 860.0 | 66.83 → 66.55 | 29.0 → 53.5 | 29.0 → 31.0 | 270.4 → 129.9 | 265.5 → 252.2 |
| 0.5 | EA | 17 | 142.7 → 123.6 | 1478.3 → 1260.1 | 1621.0 → 1383.7 | 0.07 → 0.07 | 1664.3 → 1844.6 | 134.47 → 133.98 | 88.6 → 95.5 | 43.8 → 41.0 | 444.4 → 486.2 | 283.3 → 272.8 |

### Fresh and prestarted Q20

Each leg used three fresh workers and three workers prestarted by two parses. The order of modes alternated. We timed one first call and one repeat, checking worker identity and residency. Pull measures only the first call. CPU covers both calls. Allocation and GC cover process lifetime through the final observation, including any parses. The PA and AP rows compare P → A. The others compare A → D or A → E.

| Order | Worker | First pull | Change | Pairs | CPU | Alloc MiB | GC pause | Peak RSS MiB |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| PA | fresh | 322.6 → 306.3 | −5.0% | −4.5%, −5.6% | 591.7 → 565.0 | 73.78 → 68.05 | 33.4 → 20.6 | 181.9 → 187.8 |
| PA | prestarted | 275.2 → 271.3 | −1.4% | −1.4%, −1.5% | 541.7 → 528.3 | 73.53 → 68.03 | 34.0 → 20.4 | 180.2 → 185.2 |
| AP | fresh | 301.7 → 298.5 | −1.1% | +3.5%, −5.4% | 566.7 → 565.0 | 73.87 → 68.17 | 32.4 → 20.6 | 184.6 → 190.6 |
| AP | prestarted | 266.0 → 266.3 | +0.1% | −4.6%, +4.8% | 528.3 → 530.0 | 73.73 → 67.83 | 34.2 → 20.7 | 184.5 → 181.7 |
| AD | fresh | 329.4 → 436.9 | +32.6% | +11.7%, +52.6% | 620.0 → 833.3 | 67.97 → 67.14 | 23.1 → 27.2 | 185.9 → 180.5 |
| AD | prestarted | 310.5 → 351.6 | +13.2% | +7.8%, +18.6% | 586.7 → 685.0 | 68.00 → 67.16 | 23.2 → 24.0 | 185.3 → 183.1 |
| DA | fresh | 417.0 → 418.6 | +0.4% | −7.1%, +9.3% | 870.0 → 761.7 | 67.84 → 66.91 | 24.5 → 24.3 | 177.6 → 176.4 |
| DA | prestarted | 337.8 → 345.2 | +2.2% | −12.3%, +16.9% | 771.7 → 766.7 | 67.89 → 67.17 | 23.3 → 23.1 | 177.1 → 178.5 |
| AE | fresh | 294.0 → 311.9 | +6.1% | +3.4%, +8.9% | 575.0 → 580.0 | 68.14 → 67.32 | 21.5 → 21.1 | 186.1 → 188.2 |
| AE | prestarted | 268.2 → 266.7 | −0.5% | −2.2%, +1.2% | 533.3 → 533.3 | 67.90 → 66.86 | 20.3 → 21.5 | 185.7 → 177.8 |
| EA | fresh | 311.8 → 314.9 | +1.0% | +2.1%, −0.1% | 588.3 → 578.3 | 68.04 → 67.01 | 21.6 → 21.3 | 188.3 → 186.2 |
| EA | prestarted | 280.3 → 271.9 | −3.0% | −4.2%, −1.7% | 565.0 → 551.7 | 68.03 → 66.98 | 21.8 → 22.1 | 183.1 → 184.9 |
| EA, repeat | fresh | 323.0 → 316.3 | −2.1% | −0.6%, −3.5% | 627.0 → 635.0 | 68.16 → 67.13 | 21.0 → 22.5 | 186.0 → 186.0 |
| EA, repeat | prestarted | 305.8 → 279.1 | −8.7% | −0.5%, −15.6% | 672.0 → 555.0 | 68.03 → 67.00 | 21.6 → 21.5 | 180.4 → 184.0 |
| AE, repeat | fresh | 314.6 → 343.0 | +9.0% | +10.8%, +7.3% | 613.0 → 667.0 | 68.21 → 67.22 | 22.0 → 22.2 | 191.7 → 184.6 |
| AE, repeat | prestarted | 276.2 → 298.0 | +7.9% | +14.6%, +1.2% | 556.0 → 624.0 | 68.02 → 67.26 | 21.1 → 22.1 | 183.1 → 184.4 |

The [earlier first-batch slowdown](decimal-row-buffers.md#query-and-profile-comparisons) on A did not reproduce consistently against P. The intermediate D build had one large fresh-worker increase (+32.6%) which shrank to +0.4% in reverse order. In the initial E comparison fresh first pulls rose 6.1% and 1.0%. Prestarted pulls fell 0.5% and 3.0%. The five-pair repeats then changed sign with order for both modes.

### Q20 over 40 calls

Each leg ran one fresh and one prestarted worker. We measured the first pull, the sum of 40 calls and their CPU separately. Each warm time is the median of 39 calls per worker.

| Order | Worker | Pull | Warm | Session | Change | Pairs | CPU | Alloc MiB | GC pause | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| AE | fresh | 332.3 → 293.5 | 185.7 → 174.9 | 7669 → 7103 | −7.4% | −7.1%, −7.7% | 13045 → 12355 | 1237.6 → 1237.2 | 424.0 → 416.1 | 268.0 → 298.3 |
| AE | prestarted | 267.7 → 264.4 | 171.3 → 185.9 | 7044 → 7388 | +4.9% | +7.6%, +2.0% | 11885 → 12845 | 1237.8 → 1236.7 | 387.9 → 429.8 | 272.5 → 280.1 |
| EA | fresh | 310.3 → 290.9 | 181.1 → 197.0 | 7301 → 7555 | +3.5% | +5.2%, +1.8% | 12575 → 13055 | 1237.7 → 1237.0 | 410.5 → 441.5 | 280.7 → 294.9 |
| EA | prestarted | 270.7 → 262.3 | 176.0 → 179.9 | 7106 → 7235 | +1.8% | +1.7%, +1.9% | 12130 → 12485 | 1238.1 → 1236.9 | 405.4 → 433.8 | 289.0 → 281.4 |

The first pull improved in both modes in this comparison. Fresh session time changed direction with order. **Prestarted Q20 sessions were 4.9% and 1.8% slower**, with higher CPU and GC pauses in both orders. Fresh workers also recorded higher peak RSS in both orders. The smaller idle payload is an upper bound on one cache and cannot predict the process peak. Prioritize the prestarted repeat and worker residency before expanding reuse.

## Concurrent workers

Two independent sessions ran the same two statements in alternating order with a barrier before every action. One client used a tight byte budget and the other used widely spaced keys. Each leg used fresh workers with reuse enabled. Each process has its own cache. This checks simultaneous sessions and repeated changes of group shape within each worker. It does not measure contention for a single process's cache across threads.

| Client and query | Runs A → E | Written bytes | Tracked peak bytes | Profile allocation KiB |
| --- | ---: | ---: | ---: | ---: |
| Tight, sum and count | 2 → 0 | 57,520 → 0 | 458,784 → 393,280 | 428 → 234 |
| Tight, pair sum | 2 → 0 | 57,504 → 0 | 458,784 → 393,280 | 441 → 246 |
| Wide, sum and count | 2 → 0 | 14,536 → 0 | 98,368 → 81,984 | 263 → 126 |
| Wide, pair sum | 8 → 8 | 22,776 → 22,776 | 122,880 → 120,832 | 619 → 617 |

A preliminary A → D check used ten timed calls per client. The wide pair sum took 4.8% and 43.5% longer. Each leg below ran 50 timed calls per client followed by six separate profiles. All calls overlapped their counterpart. Throughput divides 100 calls by the sum of the outer elapsed intervals of the 50 pairs, omitting validation and barrier waits. RSS sums the two worker high-water marks, which can occur at different times.

| Driver placement | Order | Actions/s | Paired changes | Peak RSS MiB | Wide pair sum, 25 calls |
| --- | --- | ---: | --- | ---: | ---: |
| Shared | AE | 183.1 → 196.3 | +0.1%, +14.4% | 186.4 → 185.3 | 217.4 → 241.5 |
| Shared | EA | 209.3 → 179.2 | −7.8%, −21.1% | 186.5 → 179.7 | 179.1 → 246.8 |
| Separate | AE | 243.7 → 269.8 | +9.8%, +11.6% | 189.4 → 188.7 | 149.1 → 136.8 |
| Separate | EA | 293.7 → 305.3 | +17.1%, −8.3% | 185.6 → 187.1 | 129.9 → 146.7 |

With a shared Python process the wide pair sum slowed in both orders. Pinning one driver and worker to each core changed the sign in one order. Repeating only that query on one core for 90 calls and 10 profiles gave +9.1% then −19.0% in total time, with CPU +14.2% then −16.9%. The shared-driver result still needs investigation. There is no reliable overall throughput gain.

## Resident controls

At SF 0.1, Q10 and Q17 had zero spill runs. We compared the earlier exact-size reuse change against P in both orders and checked two installations of A. Each leg used two eight-call sessions and five separate profiles. Operator figures sum exclusive times of all operators with that name before taking the median.

| Order | Query | Session | CPU | Paired CPU changes | Join chain | Aggregate | Scan pipeline |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| PA | 10 | 1332.6 → 1399.9 | 292.6 → 256.9 | −21.0%, −3.7% | 90.07 → 73.24 | 75.17 → 64.37 | 23.57 → 20.43 |
| PA | 17 | 1024.6 → 1093.7 | 197.0 → 235.0 | −0.8%, +41.9% | 17.96 → 33.67 | 0.05 → 0.05 | 68.04 → 75.67 |
| AP | 10 | 1241.1 → 1413.5 | 267.2 → 264.8 | −20.7%, +26.1% | 80.49 → 85.07 | 72.22 → 67.02 | 23.44 → 22.70 |
| AP | 17 | 1155.1 → 1082.2 | 227.1 → 307.0 | +78.0%, +11.0% | 38.71 → 43.44 | 0.07 → 0.06 | 71.70 → 105.60 |
| AA | 10 | 1437.3 → 1243.6 | 217.0 → 246.3 | −6.9%, +34.5% | 57.72 → 78.99 | 67.97 → 73.27 | 21.17 → 23.32 |
| AA | 17 | 1151.4 → 1203.4 | 206.4 → 236.2 | +87.7%, −43.1% | 19.75 → 33.06 | 0.06 → 0.05 | 75.36 → 73.24 |

The previous Q10 CPU increase did not hold. Q17 CPU rose in both P → A comparisons, but paired CPU changed +87.7% and −43.1% on identical wheels. The increase cannot be isolated from the variation here. No expression-specific CPU claim follows from operator time.

## All 22 queries

A preliminary A → D comparison changed the serial warm total from 1,246.0 to 1,255.2 ms and bounded from 1,503.9 to 1,410.5 ms. The tables below compare A → E.

SF 0.1 had 600,572 line items. Each leg ran one cold call, two warm calls and one separate profile per query. Serial used one core and disabled spill. Bounded used the same controls as SF 0.25. The totals sum the query measurements. These comparisons are regression screens, with only one order per mode.

| Mode | Cold | Warm | CPU | Alloc MiB | GC pause | Paired warm changes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Serial | 5185.7 → 5187.6 | 1088.0 → 1097.8 | 1090.2 → 1108.3 | 189.6 → 189.5 | 81.6 → 83.5 | −0.6%, +2.5% |
| Bounded | 5495.7 → 5846.6 | 1705.6 → 1689.0 | 2493.6 → 2574.6 | 267.3 → 267.3 | 176.2 → 194.8 | +8.5%, −9.1% |

The serial warm total rose 0.9%. The bounded warm total fell 1.0%, with opposite signs across pairs. Bounded cold time rose 6.4% and profile CPU rose 3.2%. Q7, Q14, Q16 and resident Q17 took longer warm in both the short comparison and the first reverse check. None wrote spill. Q10 profile CPU rose in both checks while its reverse session was within 0.1% of A. The serial Q20 first-call increase reversed.

| Query | Serial cold | Serial warm | Serial CPU | Bounded cold | Bounded warm | Bounded CPU |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 202.6 → 209.8 | 73.9 → 74.8 | 85.3 → 77.3 | 208.9 → 207.1 | 67.0 → 53.7 | 95.1 → 111.2 |
| 2 | 238.1 → 223.9 | 22.5 → 21.1 | 22.7 → 20.7 | 261.8 → 267.8 | 65.7 → 67.8 | 62.9 → 60.1 |
| 3 | 251.3 → 250.1 | 45.8 → 45.9 | 47.4 → 46.3 | 237.5 → 266.1 | 52.3 → 48.2 | 73.7 → 78.7 |
| 4 | 202.7 → 204.9 | 30.4 → 29.1 | 31.3 → 30.1 | 209.2 → 227.0 | 30.6 → 29.5 | 49.6 → 49.9 |
| 5 | 241.8 → 240.8 | 42.8 → 42.9 | 43.5 → 44.4 | 277.3 → 263.8 | 70.7 → 70.2 | 91.6 → 98.2 |
| 6 | 196.0 → 168.7 | 38.7 → 34.1 | 38.2 → 34.2 | 183.2 → 187.0 | 31.5 → 35.0 | 51.4 → 55.0 |
| 7 | 260.3 → 268.0 | 49.5 → 50.5 | 47.5 → 50.8 | 251.5 → 289.8 | 50.7 → 63.7 | 99.0 → 89.6 |
| 8 | 268.6 → 279.2 | 60.6 → 64.4 | 60.7 → 64.6 | 250.9 → 302.6 | 53.4 → 59.5 | 83.3 → 99.0 |
| 9 | 284.0 → 287.4 | 78.2 → 80.1 | 78.0 → 82.9 | 338.0 → 372.6 | 213.1 → 184.1 | 323.4 → 294.6 |
| 10 | 285.2 → 289.5 | 71.3 → 72.1 | 70.8 → 72.0 | 304.2 → 314.1 | 131.2 → 139.5 | 171.6 → 245.7 |
| 11 | 217.3 → 229.3 | 29.4 → 30.1 | 26.7 → 28.2 | 212.9 → 238.5 | 38.4 → 43.3 | 46.8 → 51.7 |
| 12 | 229.5 → 235.7 | 49.1 → 53.2 | 51.8 → 59.5 | 225.2 → 242.7 | 63.6 → 48.9 | 79.4 → 103.8 |
| 13 | 187.8 → 196.2 | 72.7 → 76.5 | 69.7 → 69.5 | 229.5 → 241.2 | 79.4 → 90.9 | 110.9 → 115.6 |
| 14 | 211.6 → 205.7 | 39.4 → 40.4 | 39.2 → 39.8 | 224.8 → 250.2 | 47.6 → 61.2 | 49.2 → 56.9 |
| 15 | 205.5 → 197.7 | 28.5 → 26.8 | 29.3 → 28.7 | 215.3 → 221.0 | 36.7 → 34.9 | 49.8 → 47.2 |
| 16 | 198.5 → 195.8 | 15.5 → 15.0 | 15.2 → 14.7 | 228.3 → 231.0 | 52.7 → 68.3 | 56.3 → 78.1 |
| 17 | 265.6 → 248.8 | 62.8 → 60.4 | 61.0 → 59.9 | 330.5 → 334.4 | 126.7 → 141.9 | 212.5 → 265.9 |
| 18 | 254.0 → 251.0 | 47.3 → 48.5 | 46.2 → 50.4 | 269.9 → 269.5 | 142.4 → 103.9 | 312.7 → 156.7 |
| 19 | 254.8 → 245.4 | 70.9 → 71.6 | 71.9 → 72.5 | 223.0 → 245.0 | 71.0 → 65.1 | 119.5 → 120.3 |
| 20 | 224.6 → 254.0 | 51.1 → 54.9 | 47.3 → 57.6 | 261.5 → 280.5 | 72.2 → 67.4 | 98.5 → 98.9 |
| 21 | 291.7 → 291.1 | 71.9 → 69.2 | 69.7 → 68.1 | 344.9 → 379.8 | 169.6 → 171.1 | 203.8 → 237.9 |
| 22 | 214.4 → 214.5 | 35.6 → 36.2 | 36.8 → 36.2 | 207.2 → 214.9 | 39.2 → 41.2 | 52.9 → 59.8 |

### Reverse checks

We repeated the selected queries with E first. EA uses E first. AA repeats with two installations of A and AE uses A first on four queries. The serial check used four sessions of seven calls and four profiles per leg. Bounded used two sessions of six calls and three profiles. The times below are per-session means for the total and medians for the first and warm calls, averaged over the two legs for each build.

| Mode | Query | Cold | Warm | Session | Change | Pairs | Repeats | Profile CPU |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: |
| Serial EA | 20 | 232.5 → 228.2 | 46.5 → 45.5 | 520 → 500 | −3.8% | −12.4%, +7.0% | −20.1%, −2.4% | 47 → 46 |
| Serial EA | 1 | 208.9 → 220.4 | 70.7 → 72.1 | 648 → 663 | +2.3% | +3.1%, +1.5% | −0.6%, −2.1% | 72 → 75 |
| Serial EA | 17 | 253.3 → 237.4 | 59.1 → 57.7 | 612 → 597 | −2.4% | −3.7%, −1.0% | −4.1%, −1.5% | 62 → 60 |
| Bounded EA | 1 | 207.7 → 222.4 | 54.2 → 58.7 | 490 → 527 | +7.5% | −2.9%, +19.6% | −13.8%, +6.1% | 109 → 108 |
| Bounded EA | 3 | 240.6 → 255.5 | 47.9 → 54.4 | 491 → 544 | +10.9% | +3.9%, +19.7% | −20.4%, −8.3% | 86 → 93 |
| Bounded EA | 6 | 194.7 → 192.8 | 42.1 → 38.1 | 424 → 408 | −3.7% | −2.4%, −4.7% | +21.0%, +18.2% | 57 → 59 |
| Bounded EA | 7 | 297.8 → 305.3 | 61.4 → 71.8 | 627 → 763 | +21.8% | −1.0%, +45.0% | −2.0%, +43.6% | 111 → 113 |
| Bounded EA | 10 | 382.9 → 321.1 | 159.1 → 167.8 | 1195 → 1194 | −0.1% | −19.9%, +34.2% | −42.1%, −2.9% | 236 → 308 |
| Bounded EA | 12 | 229.4 → 239.5 | 48.7 → 46.4 | 499 → 477 | −4.4% | −15.6%, +10.0% | −22.7%, +0.7% | 113 → 84 |
| Bounded EA | 13 | 252.7 → 226.5 | 109.6 → 82.9 | 856 → 654 | −23.6% | −28.3%, −18.1% | −13.8%, −1.5% | 157 → 113 |
| Bounded EA | 14 | 224.7 → 247.9 | 46.3 → 54.3 | 464 → 519 | +12.0% | +17.1%, +6.9% | −0.1%, −8.8% | 54 → 59 |
| Bounded EA | 16 | 227.8 → 244.5 | 62.7 → 94.5 | 586 → 736 | +25.5% | +5.8%, +46.6% | −6.3%, +29.8% | 114 → 108 |
| Bounded EA | 17 | 303.8 → 321.7 | 119.8 → 152.4 | 1042 → 1227 | +17.7% | −5.1%, +50.0% | −29.3%, +11.7% | 282 → 201 |
| Bounded EA | 20 | 275.4 → 284.3 | 78.2 → 70.0 | 674 → 650 | −3.6% | −2.7%, −4.6% | −2.4%, −4.2% | 122 → 99 |
| Bounded EA | 21 | 365.4 → 346.5 | 176.6 → 165.8 | 1306 → 1193 | −8.6% | −21.3%, +6.8% | −17.7%, +11.6% | 299 → 259 |
| Bounded AA | 7 | 264.0 → 255.2 | 58.1 → 65.0 | 563 → 576 | +2.4% | −7.3%, +12.6% | −5.9%, +14.4% | 96 → 99 |
| Bounded AA | 14 | 241.9 → 214.4 | 47.6 → 46.8 | 489 → 470 | −3.9% | −5.2%, −2.6% | −7.9%, −5.4% | 51 → 56 |
| Bounded AA | 16 | 229.6 → 245.0 | 62.3 → 57.8 | 581 → 558 | −3.9% | +2.6%, −9.9% | +10.0%, −3.4% | 88 → 84 |
| Bounded AA | 17 | 305.7 → 333.2 | 148.6 → 153.7 | 1125 → 1251 | +11.2% | +11.8%, +10.6% | +0.5%, −0.6% | 300 → 404 |
| Bounded AE | 7 | 272.5 → 249.9 | 57.1 → 56.7 | 585 → 535 | −8.6% | −15.3%, −2.1% | +2.7%, +18.6% | 90 → 97 |
| Bounded AE | 14 | 223.8 → 212.8 | 50.6 → 43.2 | 477 → 434 | −9.1% | −4.4%, −13.4% | +7.2%, −2.9% | 49 → 50 |
| Bounded AE | 16 | 228.5 → 229.2 | 71.8 → 60.1 | 598 → 562 | −5.9% | −0.5%, −11.1% | +5.3%, −5.9% | 77 → 108 |
| Bounded AE | 17 | 295.3 → 263.9 | 138.9 → 133.7 | 1053 → 1013 | −3.8% | −11.9%, +5.7% | −15.4%, +1.5% | 227 → 178 |

The final four-query repeat changed direction on all four warm medians. In particular, Q16 warm time fell 16.3% in the repeat but profile CPU rose 40% from 77 to 108 ms. On identical wheels the Q17 session rose 11.2% and CPU rose 34.6%. Isolate worker scheduling and collection time on quiet cores before deciding whether to retune these paths.

## Verification

The 278 paired query comparisons matched on output hash and schema across 3,744 timed calls and 1,032 separate profiles. The Q20 startup and long-session checks covered another 1,088 timed calls in 240 worker sessions. All matrix profiles released their tracked memory and spill. The worker checks left no spill files. The mixed workloads and isolated pair checks are separate from those totals.

The final wheel passed the native Iceberg installation check and 495 benchmark tests. All 4,265 Release .NET tests passed. The full installed-wheel suite passed all 2,783 Python tests, including local Iceberg tests.

The [resource supervisor](../../scripts/ci/watch_resources.py) enforced a 40 GiB reserve for available memory and 18 GiB free on each filesystem. No resource limit tripped. Observed minima were above 94 GiB available RAM, 56 GiB free on the temporary filesystem and 182 GiB free on the checkout filesystem. The largest sampled child tree used 3.55 GiB RSS. Separate supervisors can overlap. The host swap-out counter was unchanged.

## Reproduction

Use [RAM-backed setup](ram-backed-analytical-checks.md) and the [handoff helpers](../../docs/analytical-execution-handoff.md). Install each wheel in a separate environment. AA uses a second installation of A. Choose available physical cores. Keep CPU placement fixed within each comparison. We used one set of four for the initial controls and startup tests, a second for the final short matrices, a third for larger inputs and longer sessions, and a fourth for D → E. Several sets ran concurrently. The arguments after scale are session count, warm calls per session and separate profiles per leg. Each matrix already runs four legs.

```bash
decimal_matrix() {
    local name=$1 left=$2 right=$3 scale=$4 warm=$5 profiles=$6 queries=$7
    matrix "$name" "$left" "$right" "$scale" 1 "$warm" "$profiles" \
        "${bounded[@]}" --queries "$queries" --schema-timings
}
decimal_matrix baseline "$A" "$A2" .25 4 2 17,20
decimal_matrix trial "$A" "$B" .25 5 2 17,20
decimal_matrix ad "$A" "$D" .25 10 4 17,20
decimal_matrix da "$D" "$A" .25 10 4 20,17
decimal_matrix de "$D" "$E" .25 12 4 17
decimal_matrix ed "$E" "$D" .25 12 4 17
decimal_matrix ae "$A" "$E" .25 10 4 17,20
decimal_matrix ea "$E" "$A" .25 10 4 20,17
decimal_matrix bigAE "$A" "$E" .5 4 2 17,20
decimal_matrix bigEA "$E" "$A" .5 4 2 20,17
decimal_matrix longEA "$E" "$A" .25 23 3 17,20
decimal_matrix longAE "$A" "$E" .25 23 3 20,17
matrix ctrlPA "$P" "$A" .1 2 7 5 "${bounded[@]}" --queries 10,17 --schema-timings
matrix ctrlAP "$A" "$P" .1 2 7 5 "${bounded[@]}" --queries 10,17 --schema-timings
matrix residentAA "$A" "$A2" .1 2 7 5 "${bounded[@]}" --queries 10,17 --schema-timings
matrix serial "$A" "$D" .1 1 2 1 --mode serial
matrix bounded "$A" "$D" .1 1 2 1 "${bounded[@]}"
matrix eSerial "$A" "$E" .1 1 2 1 --mode serial
matrix eBounded "$A" "$E" .1 1 2 1 "${bounded[@]}"
matrix serialFollow "$E" "$A" .1 4 6 4 --mode serial --queries 20,1,17 --schema-timings
matrix boundedFollow "$E" "$A" .1 2 5 3 "${bounded[@]}" \
    --queries 1,3,6,7,10,12,13,14,16,17,20,21 --schema-timings
```

Repeat the bounded check on Q7, Q14, Q16 and Q17 with A against A2 and then A against E. Keep the same session and profile counts. For startup, use the handoff's `q20_sessions` function with `--runs 3 --warm-repeats 1`. Call it with PA, AP, AD, DA, AE and EA interpreter pairs. Repeat EA and AE with `--runs 5`. For the 40-call comparison run AE and EA with the original settings. Keep worker totals and residency enabled.

For the concurrent cases, follow the [alternating example](decimal-row-buffers.md#reproduction) using the same columns and SQL. Set the batch size to 128 and keep the generated keys in their original order. Each dataset has one uncompressed Parquet file, no dictionary encoding, `b = k % 257` and a constant decimal value of one.

- **Tight** uses 4,096 descending keys from 4,095 to zero, 4,096 state rows and 1,152 KiB of tracked memory.
- **Wide** uses 8,192 keys, 1,024 state rows and 4 MiB of tracked memory. For zero-based index `i`, use 3,800 at zero, `4 * (i % 800)` through 1,023, then `4 * (i % 96) + 1` for the remaining rows.

Use one lane and one reader, a 1 GiB live spill limit, adaptive aggregation off, worker reuse on and separate spill directories. Run the two clients as threads sharing two cores, then as processes pinned to one core each. In each setup start new sessions in A, E, E, A then E, A, A, E order. Synchronize before each statement, starting with sum and count. Time through Arrow collection. After each action verify that both intervals overlapped, check worker IDs, record residency and compare ordered results to the sorted key frequencies. The sum and count equal the frequency for each key. Check the second key in the pair output. Check no spill files remain. Repeat the wide pair query alone on one core in the same orders for the isolation check.
