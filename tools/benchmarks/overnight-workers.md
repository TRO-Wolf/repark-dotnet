# One worker through repeated analytical actions

Q21 showed the clearest sustained change. At SF 0.1, 52 warm calls took about 1.2 seconds less after a fresh launch and 1.1 seconds less after prestarting. Fresh first actions still averaged 57 ms longer. Q8 used less CPU over 24 warm calls in both modes at SF 0.25. Q9 used more prestarted CPU on calls 25–48 and showed mixed results on calls 49–96. These are comparisons of the whole set of changes.

## Method

Use the [opening and final wheels](overnight-shift.md) and compare fresh and prestarted actions separately. The six comparisons and their controls covered 12,144 actions across 432 worker sessions. Run one query at a time with no competing benchmark job. Generate the same Parquet files and check every action against the full single-threaded reference result. Each session keeps one worker process. Check its PID, schema, result order where defined and spill directory after use. Use SF 0.1 for all four queries and repeat Q8 and Q21 at SF 0.25 to exercise the other physical join order and the grouped join fallback respectively.

For each case use A B B A and B A A B. Same substitutes AA for B to measure same-wheel movement. Change compares the opening and final wheels. F and R are the changes within the two orders. Require both orders to move in the same direction and each to exceed the absolute same-wheel movement before calling a timing change repeatable here. The host is shared. These are small samples.

Each cell reports A / AA or A / B. Elapsed, CPU, first pull, pause and JIT use milliseconds. First actions average worker measurements with median absolute deviation across workers. Later windows average the medians of individual sessions. MAD then averages the median absolute deviations within sessions. First pull includes the schema. Fresh first actions include launch. Prestarted workers parse twice before the first action. Sample RSS after each action. Tree is the sampled peak over the supervised commands on both sides. CPU covers the worker. Instrumented sessions separately record runtime deltas.

## Total warm time per worker

Sum all warm actions within each session and average those sums across workers. These totals include slow individual calls and exclude the first action. Report seconds and within-order percentage changes. The following query sections return to milliseconds and medians within each window.

| Q | SF | Worker | Calls | Time s | Same F / R | Change F / R | CPU s | Same F / R | Change F / R |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 0.1 | fresh | 8 | 0.341 / 0.294 | -6.0% / +8.8% | -20.9% / -4.3% | 0.544 / 0.491 | +2.2% / +9.9% | -14.9% / -4.0% |
| 3 | 0.1 | prestarted | 8 | 0.316 / 0.298 | -2.2% / +14.5% | -6.7% / -4.9% | 0.537 / 0.488 | -4.3% / +6.5% | -8.7% / -9.7% |
| 8 | 0.1 | fresh | 24 | 1.221 / 1.117 | +13.9% / +16.3% | -1.7% / -15.3% | 2.085 / 1.910 | +12.3% / +11.5% | -2.9% / -13.8% |
| 8 | 0.1 | prestarted | 24 | 1.134 / 1.149 | -10.8% / -9.0% | +2.6% / +0.1% | 2.033 / 1.995 | -11.5% / -5.3% | -1.0% / -2.7% |
| 8 | 0.25 | fresh | 24 | 2.288 / 2.076 | -3.4% / -5.9% | -9.6% / -9.0% | 4.567 / 4.030 | -1.9% / -6.8% | -11.7% / -11.8% |
| 8 | 0.25 | prestarted | 24 | 2.354 / 2.136 | +2.3% / +11.1% | -9.6% / -8.9% | 4.735 / 4.247 | +6.9% / +8.2% | -10.9% / -9.7% |
| 21 | 0.1 | fresh | 52 | 6.421 / 5.219 | -0.9% / -0.9% | -19.7% / -17.8% | 11.095 / 9.197 | -0.3% / -1.8% | -18.3% / -16.0% |
| 21 | 0.1 | prestarted | 52 | 6.390 / 5.264 | +0.4% / +1.1% | -17.1% / -18.1% | 10.970 / 9.385 | +0.8% / +0.3% | -14.6% / -14.3% |
| 21 | 0.25 | fresh | 16 | 5.380 / 5.181 | -0.8% / +3.6% | -4.0% / -3.4% | 9.225 / 8.890 | -1.3% / +4.5% | -3.7% / -3.6% |
| 21 | 0.25 | prestarted | 16 | 5.568 / 5.186 | -2.8% / -6.2% | -5.8% / -8.0% | 9.543 / 8.795 | -3.6% / -4.7% | -6.3% / -9.4% |
| 9 | 0.1 | fresh | 96 | 10.754 / 9.969 | -3.3% / +1.4% | -2.9% / -11.4% | 18.510 / 17.260 | -4.4% / +1.6% | -3.4% / -9.9% |
| 9 | 0.1 | prestarted | 96 | 10.275 / 10.298 | -1.3% / -0.7% | +1.4% / -0.9% | 17.935 / 17.885 | -2.3% / -1.1% | +0.7% / -1.3% |

## Q3 at SF 0.1

Cold Q3 results varied by order. First actions averaged 277.2 / 274.6 ms fresh and 243.2 / 229.6 ms prestarted. Fresh warm medians improved from 33.4 to 31.3 ms beyond both controls. The prestarted change fell just inside the reverse control. Median warm CPU fell by about 5 ms beyond controls in both modes. For the sum of all eight warm actions only prestarted CPU exceeded both controls. Compare the [older resident regression](narrowing-filtered-builds.md#resident-regression) separately because it used an earlier baseline.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.2 / 40.2 | 1.2 / 1.2 | 16 | 607 |
| Change | 40.2 / 40.1 | 1.2 / 1.2 | 16 | 611 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 274.1 / 287.5 | 21.2 / 43.3 | -5.0% | +15.4% | 271.3 / 284.7 | 403.8 / 423.8 | -2.2% | +12.1% | 107.7 / 107.6 |
| Same | fresh | 1–8 | 32.8 / 32.8 | 2.4 / 2.6 | +0.8% | -0.9% | 30.3 / 30.0 | 57.2 / 57.5 | +1.1% | +0.0% | 127.3 / 126.2 |
| Same | prestarted | First | 235.8 / 233.4 | 55.0 / 13.0 | -8.2% | +7.9% | 233.1 / 230.6 | 355.0 / 348.1 | -9.9% | +7.9% | 108.4 / 108.0 |
| Same | prestarted | 1–8 | 34.1 / 34.3 | 2.4 / 2.5 | -4.9% | +7.1% | 31.5 / 31.6 | 59.7 / 60.0 | -3.0% | +4.3% | 127.1 / 128.0 |
| Change | fresh | First | 277.2 / 274.6 | 43.4 / 36.1 | -8.5% | +8.0% | 274.3 / 271.5 | 398.1 / 385.0 | -9.0% | +3.0% | 107.1 / 106.5 |
| Change | fresh | 1–8 | 33.4 / 31.3 | 2.6 / 2.0 | -9.1% | -3.0% | 30.7 / 28.8 | 59.1 / 54.1 | -11.1% | -5.6% | 126.2 / 125.1 |
| Change | prestarted | First | 243.2 / 229.6 | 37.2 / 22.8 | +2.1% | -12.7% | 240.2 / 226.8 | 353.8 / 343.8 | +0.0% | -5.5% | 108.1 / 106.3 |
| Change | prestarted | 1–8 | 33.5 / 30.8 | 2.9 / 2.3 | -10.0% | -6.7% | 30.8 / 28.1 | 59.7 / 54.1 | -9.7% | -9.2% | 126.7 / 124.2 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 236.5 / 241.5 | 354.4 / 369.4 | 6.7 / 6.7 | 4.4 / 4.0 | 9.2 / 8.8 | 36.8 / 35.1 |
| Same | 1–8 | 34.2 / 33.2 | 59.7 / 59.7 | 5.7 / 5.7 | 4.3 / 4.2 | 5.7 / 5.7 | 0.0 / 0.0 |
| Change | First | 246.9 / 255.2 | 385.6 / 363.1 | 6.7 / 5.1 | 4.1 / 3.9 | 8.1 / 8.8 | 36.1 / 37.1 |
| Change | 1–8 | 33.4 / 30.6 | 58.8 / 54.4 | 5.7 / 4.2 | 4.0 / 4.0 | 5.4 / 5.0 | 0.3 / 0.0 |

## Q8 at SF 0.1

Prestarted first actions fell from 280.8 to 242.3 ms, beyond control movement by just 0.5 percentage points in the forward order. Fresh first actions fell in both orders but the reverse change stayed within control movement.

Warm calls 1–8 improved in both modes beyond the elapsed controls. Fresh CPU improved in both windows beyond controls. The 24-call totals were less conclusive. Fresh elapsed time fell from 1.221 to 1.117 seconds within the same-wheel movement. The prestarted total rose from 1.134 to 1.149 seconds despite lower window medians. The increase stayed inside the control in both orders. Instrumented calls 9–24 allocated 7.0 / 4.8 MiB per action.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.5 / 40.3 | 1.2 / 1.2 | 4 | 612 |
| Change | 40.3 / 40.4 | 1.2 / 1.2 | 4 | 616 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 375.7 / 346.5 | 37.7 / 29.1 | +17.3% | -27.9% | 373.0 / 343.9 | 517.5 / 465.0 | -1.0% | -18.7% | 112.8 / 111.8 |
| Same | fresh | 1–8 | 46.0 / 45.9 | 3.2 / 3.0 | -3.7% | +3.3% | 42.7 / 43.3 | 80.0 / 82.5 | +0.0% | +6.2% | 130.1 / 135.8 |
| Same | fresh | 9–24 | 42.9 / 45.1 | 1.9 / 2.3 | +3.5% | +6.9% | 40.3 / 42.3 | 77.5 / 78.8 | +0.0% | +3.3% | 158.4 / 161.9 |
| Same | prestarted | First | 268.9 / 256.3 | 26.1 / 35.4 | -12.4% | +3.9% | 266.0 / 253.2 | 442.5 / 377.5 | -23.3% | -5.7% | 113.2 / 113.1 |
| Same | prestarted | 1–8 | 43.2 / 43.1 | 3.2 / 2.7 | -4.2% | +3.9% | 40.6 / 39.9 | 77.5 / 77.5 | -11.8% | +14.3% | 134.3 / 132.4 |
| Same | prestarted | 9–24 | 43.6 / 41.8 | 2.6 / 2.7 | +0.3% | -8.4% | 40.9 / 39.2 | 77.5 / 76.2 | -6.2% | +3.3% | 164.3 / 159.0 |
| Change | fresh | First | 347.5 / 288.9 | 1.6 / 25.7 | -19.2% | -14.8% | 344.8 / 286.3 | 530.0 / 472.5 | -39.3% | +21.0% | 111.3 / 106.3 |
| Change | fresh | 1–8 | 44.3 / 39.7 | 2.8 / 2.4 | -7.8% | -12.6% | 41.3 / 36.8 | 78.8 / 67.5 | -10.0% | -18.2% | 132.4 / 122.6 |
| Change | fresh | 9–24 | 42.7 / 39.6 | 2.4 / 2.2 | -8.6% | -6.1% | 40.1 / 36.8 | 77.5 / 70.0 | -12.5% | -6.7% | 155.3 / 139.4 |
| Change | prestarted | First | 280.8 / 242.3 | 41.4 / 4.4 | -12.9% | -14.4% | 278.0 / 239.6 | 402.5 / 360.0 | -19.5% | -1.3% | 112.0 / 108.6 |
| Change | prestarted | 1–8 | 44.1 / 41.1 | 3.9 / 2.3 | -6.4% | -7.3% | 41.1 / 38.3 | 77.5 / 71.2 | -6.7% | -9.4% | 130.6 / 125.2 |
| Change | prestarted | 9–24 | 43.6 / 41.6 | 3.6 / 2.9 | -6.2% | -2.6% | 40.5 / 38.8 | 78.8 / 75.0 | -9.4% | +0.0% | 159.1 / 141.5 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 338.5 / 298.2 | 405.0 / 427.5 | 8.3 / 8.3 | 4.8 / 5.5 | 12.1 / 11.9 | 46.3 / 44.0 |
| Same | 1–8 | 45.7 / 42.7 | 80.0 / 76.2 | 7.0 / 7.1 | 4.4 / 4.5 | 6.6 / 6.6 | 5.5 / 4.8 |
| Same | 9–24 | 44.4 / 43.4 | 78.8 / 81.2 | 7.0 / 7.0 | 4.2 / 4.5 | 6.5 / 6.3 | 5.9 / 8.7 |
| Change | First | 265.3 / 300.6 | 400.0 / 375.0 | 8.3 / 6.1 | 4.2 / 2.0 | 10.2 / 8.0 | 50.4 / 61.7 |
| Change | 1–8 | 44.7 / 42.4 | 81.2 / 76.2 | 7.1 / 4.9 | 4.8 / 2.0 | 6.7 / 3.7 | 6.2 / 5.1 |
| Change | 9–24 | 42.1 / 41.8 | 78.8 / 75.0 | 7.0 / 4.8 | 4.5 / 2.0 | 6.3 / 3.2 | 5.9 / 6.6 |

## Q8 at SF 0.25

For 24 warm Q8 actions, fresh CPU fell from 4.567 to 4.030 seconds and prestarted CPU from 4.735 to 4.247 seconds. Both comparisons exceeded controls in both orders. Fresh total elapsed time also cleared both controls. Prestarted time fell in both orders but the same-wheel shift was larger in reverse.

The first eight warm actions improved in elapsed time and CPU in both modes beyond controls. Calls 9–24 still used less CPU beyond both controls. Their elapsed changes were smaller than the reverse controls. Instrumented calls 9–24 allocated 11.9 / 10.3 MiB, with 14.6 / 5.0 generation 2 collections. Fresh first actions averaged 498.0 / 403.1 ms within control movement. Prestarted first actions increased from 313.6 to 335.3 ms with a different direction per order.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.3 / 40.7 | 1.2 / 1.2 | 4 | 745 |
| Change | 40.4 / 40.2 | 1.2 / 1.2 | 4 | 746 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 430.7 / 453.0 | 13.8 / 54.9 | +36.3% | -20.3% | 428.0 / 450.3 | 647.5 / 665.0 | +9.0% | -4.0% | 119.2 / 116.8 |
| Same | fresh | 1–8 | 94.3 / 88.0 | 8.2 / 5.1 | -6.9% | -6.3% | 91.4 / 85.2 | 181.2 / 172.5 | -4.2% | -5.4% | 156.9 / 153.8 |
| Same | fresh | 9–24 | 85.9 / 88.8 | 6.8 / 8.2 | -0.7% | +7.7% | 83.1 / 86.0 | 175.0 / 180.0 | +5.8% | +0.0% | 200.5 / 194.6 |
| Same | prestarted | First | 397.1 / 315.9 | 71.2 / 20.2 | +14.2% | -41.7% | 393.3 / 312.9 | 572.5 / 495.0 | +8.5% | -28.9% | 117.8 / 116.6 |
| Same | prestarted | 1–8 | 91.7 / 89.6 | 7.2 / 7.2 | -5.5% | +0.8% | 89.1 / 87.1 | 178.8 / 177.5 | +0.0% | -1.4% | 154.9 / 156.5 |
| Same | prestarted | 9–24 | 84.2 / 89.4 | 5.0 / 8.0 | +5.6% | +6.7% | 81.4 / 86.6 | 170.0 / 183.8 | +10.3% | +5.9% | 195.6 / 192.2 |
| Change | fresh | First | 498.0 / 403.1 | 81.8 / 9.0 | -23.7% | -11.9% | 495.4 / 400.3 | 672.5 / 622.5 | -10.6% | -3.9% | 118.8 / 113.2 |
| Change | fresh | 1–8 | 89.1 / 78.5 | 7.2 / 3.8 | -13.1% | -10.7% | 86.5 / 75.9 | 171.2 / 152.5 | -12.7% | -9.1% | 153.0 / 135.9 |
| Change | fresh | 9–24 | 84.2 / 77.6 | 5.2 / 4.7 | -11.8% | -3.7% | 81.4 / 74.8 | 170.0 / 155.0 | -10.0% | -7.6% | 189.1 / 168.0 |
| Change | prestarted | First | 313.6 / 335.3 | 36.7 / 25.2 | -6.4% | +22.0% | 309.9 / 332.1 | 472.5 / 470.0 | -4.1% | +3.3% | 117.3 / 114.6 |
| Change | prestarted | 1–8 | 89.6 / 81.3 | 7.2 / 5.4 | -5.9% | -12.6% | 87.1 / 78.5 | 172.5 / 158.8 | -4.4% | -11.4% | 155.3 / 136.5 |
| Change | prestarted | 9–24 | 89.1 / 80.4 | 8.0 / 4.2 | -13.4% | -6.3% | 86.4 / 77.5 | 181.2 / 160.0 | -15.1% | -8.3% | 195.2 / 172.8 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 341.1 / 368.6 | 477.5 / 537.5 | 13.7 / 13.7 | 13.2 / 13.0 | 19.4 / 19.8 | 44.0 / 43.6 |
| Same | 1–8 | 86.7 / 86.7 | 175.0 / 177.5 | 12.0 / 12.0 | 12.9 / 11.5 | 16.0 / 14.9 | 7.7 / 6.7 |
| Same | 9–24 | 84.2 / 85.7 | 176.2 / 172.5 | 11.9 / 11.9 | 13.0 / 14.2 | 15.5 / 16.8 | 18.5 / 15.4 |
| Change | First | 354.1 / 346.9 | 492.5 / 507.5 | 13.7 / 12.0 | 13.0 / 4.8 | 21.9 / 10.9 | 47.4 / 56.1 |
| Change | 1–8 | 90.5 / 79.9 | 175.0 / 157.5 | 12.0 / 10.3 | 14.9 / 5.0 | 17.4 / 8.5 | 8.8 / 6.1 |
| Change | 9–24 | 86.1 / 76.4 | 172.5 / 156.2 | 11.9 / 10.3 | 14.6 / 5.0 | 16.7 / 7.9 | 14.6 / 13.5 |

## Q21 at SF 0.1

The Q21 first-action regression remains open. Fresh first actions averaged 362.8 / 419.8 ms. Elapsed time rose 31.2% in one order and 0.3% in the other, with control movements of 3.1% and 8.4%. The delay was visible by the first pull. Prestarted first actions split by order at 297.4 / 304.4 ms. Launch and the first parse took 40.0 / 40.1 ms on the prestarted workers.

All three warm windows cleared both controls for both elapsed time and CPU in both modes. Across 52 actions, fresh warm time fell from 6.421 to 5.219 seconds and prestarted warm time from 6.390 to 5.264 seconds. The savings persisted through calls 29–52 even though the final engine took longer there than on calls 1–8. In the instrumented sessions, generation 2 collections fell from ten to two per warm action.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.8 / 40.5 | 1.2 / 1.3 | 4 | 618 |
| Change | 40.0 / 40.1 | 1.3 / 1.3 | 4 | 618 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 382.6 / 405.0 | 15.6 / 4.6 | +3.1% | +8.4% | 379.9 / 402.3 | 552.5 / 545.0 | +12.6% | -11.9% | 109.0 / 109.2 |
| Same | fresh | 1–8 | 115.3 / 108.8 | 10.3 / 5.7 | -7.7% | -3.5% | 111.6 / 104.4 | 182.5 / 185.0 | -4.1% | +6.8% | 133.4 / 131.1 |
| Same | fresh | 9–28 | 124.3 / 119.3 | 7.4 / 4.4 | +0.8% | -8.6% | 120.0 / 115.0 | 206.2 / 198.8 | +0.0% | -7.2% | 162.5 / 160.2 |
| Same | fresh | 29–52 | 121.7 / 123.9 | 9.0 / 4.6 | +2.6% | +1.0% | 117.7 / 119.5 | 206.2 / 215.0 | +2.4% | +6.2% | 175.8 / 174.1 |
| Same | prestarted | First | 337.0 / 329.3 | 17.3 / 18.4 | -19.7% | +20.2% | 332.7 / 325.3 | 480.0 / 465.0 | -11.8% | +6.7% | 109.8 / 109.1 |
| Same | prestarted | 1–8 | 108.8 / 108.4 | 3.0 / 4.2 | +3.4% | -3.9% | 104.8 / 104.5 | 176.2 / 175.0 | +2.9% | -4.2% | 134.4 / 132.5 |
| Same | prestarted | 9–28 | 124.2 / 119.9 | 6.8 / 5.5 | -1.0% | -5.9% | 120.2 / 115.7 | 208.8 / 207.5 | +0.0% | -1.2% | 160.1 / 159.8 |
| Same | prestarted | 29–52 | 120.3 / 120.8 | 6.7 / 6.9 | -2.0% | +2.7% | 115.9 / 116.8 | 207.5 / 216.2 | +5.0% | +3.5% | 169.3 / 172.9 |
| Change | fresh | First | 362.8 / 419.8 | 22.2 / 15.5 | +31.2% | +0.3% | 360.0 / 417.0 | 517.5 / 600.0 | -1.8% | +35.7% | 108.5 / 110.1 |
| Change | fresh | 1–8 | 117.1 / 82.2 | 10.8 / 3.9 | -31.5% | -28.0% | 112.9 / 78.1 | 186.2 / 135.0 | -29.9% | -25.0% | 133.9 / 123.0 |
| Change | fresh | 9–28 | 118.3 / 93.6 | 9.5 / 7.0 | -23.6% | -18.2% | 113.8 / 89.6 | 202.5 / 166.2 | -23.2% | -12.5% | 156.2 / 144.1 |
| Change | fresh | 29–52 | 120.0 / 104.1 | 4.6 / 2.8 | -8.8% | -17.4% | 115.9 / 99.5 | 203.8 / 173.8 | -11.7% | -17.4% | 169.5 / 166.0 |
| Change | prestarted | First | 297.4 / 304.4 | 6.0 / 18.7 | -14.2% | +19.3% | 293.2 / 300.2 | 467.5 / 432.5 | -7.5% | -7.4% | 108.5 / 110.8 |
| Change | prestarted | 1–8 | 116.5 / 91.6 | 10.6 / 6.9 | -22.5% | -20.2% | 112.4 / 87.7 | 192.5 / 152.5 | -25.0% | -16.2% | 134.1 / 125.2 |
| Change | prestarted | 9–28 | 123.7 / 91.6 | 6.1 / 3.6 | -27.4% | -24.4% | 119.9 / 87.7 | 208.8 / 165.0 | -22.1% | -19.8% | 161.7 / 152.1 |
| Change | prestarted | 29–52 | 117.1 / 100.4 | 8.3 / 3.2 | -11.7% | -16.6% | 112.7 / 95.8 | 200.0 / 173.8 | -10.3% | -15.9% | 180.8 / 172.7 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 294.6 / 342.3 | 450.0 / 465.0 | 22.0 / 22.0 | 10.0 / 10.0 | 15.6 / 16.6 | 61.9 / 68.7 |
| Same | 1–8 | 122.8 / 115.1 | 192.5 / 190.0 | 19.1 / 19.0 | 10.0 / 10.0 | 14.6 / 13.6 | 11.1 / 11.4 |
| Same | 9–28 | 126.2 / 122.4 | 208.8 / 203.8 | 18.9 / 19.0 | 10.0 / 10.0 | 10.6 / 9.6 | 28.5 / 27.6 |
| Same | 29–52 | 120.0 / 114.9 | 202.5 / 201.2 | 19.0 / 19.0 | 10.0 / 10.0 | 7.3 / 7.4 | 26.3 / 31.1 |
| Change | First | 332.7 / 300.8 | 447.5 / 455.0 | 22.0 / 21.0 | 10.2 / 2.0 | 15.2 / 7.6 | 61.1 / 60.6 |
| Change | 1–8 | 116.3 / 91.0 | 187.5 / 150.0 | 19.0 / 17.3 | 10.0 / 2.0 | 13.7 / 4.4 | 14.3 / 3.0 |
| Change | 9–28 | 123.7 / 95.6 | 207.5 / 168.8 | 18.9 / 17.2 | 10.0 / 2.0 | 12.9 / 3.8 | 26.4 / 17.8 |
| Change | 29–52 | 113.5 / 95.2 | 201.2 / 165.0 | 19.0 / 17.2 | 10.0 / 2.0 | 8.3 / 4.0 | 27.7 / 16.8 |

## Q21 at SF 0.25

At SF 0.25, the [left buffers still fall back](unestimated-counts.md#diagnosing-scan-order). Over 16 warm actions prestarted workers improved beyond both controls, from 5.568 to 5.186 seconds elapsed and from 9.543 to 8.795 seconds of CPU. The first eight warm actions cleared both controls. On calls 9–16 same-wheel movement was larger. Fresh warm totals improved in both orders but stayed within the reverse controls.

Prestarted first actions rose from 480.9 to 527.8 ms, beyond controls in one order. Fresh results split. On calls 9–16 instrumented worker allocation increased from 54.0 to 57.2 MiB while generation 2 collections fell from 24.8 to 6.2 per action. Keep the larger-scale allocation increase visible when evaluating the spill savings at SF 0.1.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.1 / 40.1 | 1.2 / 1.2 | 4 | 747 |
| Change | 40.5 / 40.1 | 1.3 / 1.2 | 4 | 747 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 620.7 / 575.9 | 32.5 / 16.6 | -1.5% | -12.8% | 617.7 / 572.9 | 857.5 / 812.5 | -2.3% | -8.1% | 122.6 / 122.3 |
| Same | fresh | 1–8 | 321.0 / 321.1 | 21.1 / 22.7 | +1.1% | -1.0% | 316.4 / 316.5 | 546.2 / 555.0 | +5.7% | -2.2% | 158.8 / 156.8 |
| Same | fresh | 9–16 | 345.3 / 334.8 | 10.1 / 18.8 | -6.9% | +1.2% | 340.9 / 330.6 | 612.5 / 597.5 | -10.4% | +6.5% | 189.4 / 177.9 |
| Same | prestarted | First | 524.9 / 526.2 | 18.9 / 24.1 | -6.7% | +6.8% | 520.7 / 521.7 | 717.5 / 717.5 | -5.5% | +5.7% | 122.7 / 122.8 |
| Same | prestarted | 1–8 | 319.0 / 318.7 | 17.3 / 14.5 | +4.3% | -4.1% | 314.9 / 314.2 | 536.2 / 535.0 | +3.4% | -3.6% | 152.6 / 152.7 |
| Same | prestarted | 9–16 | 357.0 / 319.1 | 18.8 / 16.8 | -7.3% | -13.9% | 352.6 / 314.3 | 608.8 / 537.5 | -10.3% | -13.1% | 175.6 / 177.1 |
| Change | fresh | First | 567.6 / 555.1 | 47.0 / 72.0 | -8.9% | +4.5% | 564.6 / 552.0 | 795.0 / 802.5 | -14.0% | +18.4% | 120.9 / 119.5 |
| Change | fresh | 1–8 | 327.2 / 307.1 | 10.0 / 18.1 | +0.2% | -12.0% | 323.2 / 303.0 | 542.5 / 515.0 | +1.0% | -10.5% | 153.4 / 153.7 |
| Change | fresh | 9–16 | 343.2 / 336.0 | 16.3 / 11.0 | -7.7% | +3.9% | 338.9 / 332.0 | 595.0 / 580.0 | -4.2% | -0.8% | 179.9 / 173.7 |
| Change | prestarted | First | 480.9 / 527.8 | 6.8 / 56.9 | +2.2% | +17.3% | 476.6 / 523.2 | 687.5 / 702.5 | -6.9% | +12.2% | 123.3 / 120.8 |
| Change | prestarted | 1–8 | 330.2 / 303.9 | 22.1 / 15.0 | -8.5% | -7.5% | 325.9 / 299.7 | 556.2 / 502.5 | -6.4% | -12.8% | 153.2 / 152.9 |
| Change | prestarted | 9–16 | 356.2 / 335.3 | 8.1 / 11.2 | -3.2% | -8.4% | 351.9 / 330.7 | 625.0 / 573.8 | -7.2% | -9.2% | 174.8 / 176.4 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 577.3 / 518.3 | 775.0 / 745.0 | 56.8 / 56.8 | 26.2 / 26.8 | 40.8 / 40.6 | 64.2 / 66.5 |
| Same | 1–8 | 319.0 / 333.4 | 531.2 / 557.5 | 54.1 / 54.1 | 25.4 / 25.5 | 37.3 / 36.7 | 82.4 / 77.2 |
| Same | 9–16 | 343.4 / 345.4 | 582.5 / 602.5 | 54.0 / 53.9 | 24.2 / 25.0 | 25.4 / 24.3 | 82.6 / 111.8 |
| Change | First | 621.4 / 543.0 | 817.5 / 750.0 | 56.8 / 61.4 | 26.0 / 7.0 | 39.1 / 29.2 | 61.0 / 61.7 |
| Change | 1–8 | 341.4 / 322.0 | 565.0 / 537.5 | 54.1 / 57.3 | 25.8 / 7.0 | 36.6 / 21.7 | 70.0 / 70.1 |
| Change | 9–16 | 334.9 / 342.2 | 580.0 / 580.0 | 54.0 / 57.2 | 24.8 / 6.2 | 22.3 / 17.7 | 93.7 / 85.4 |

## Q9 at SF 0.1

Q9 shifted CPU between windows. Prestarted calls 1–12 improved beyond controls in both elapsed time and CPU. On calls 25–48 prestarted CPU rose from 175.0 to 205.0 ms. Both increases exceeded control movement. Elapsed time split by order. Separate instrumented sessions moved in the opposite direction on CPU during this window. They do not establish the cause of the increase.

Calls 49–96 used 151.2 / 145.0 ms of CPU on fresh workers and 152.5 / 158.8 ms on prestarted workers. Neither change cleared both controls. The full 96 warm calls used nearly the same prestarted CPU, 17.935 / 17.885 seconds, with opposite changes by order. Fresh totals fell in both orders but the forward change stayed inside the control. Prestarted first actions were 67.5 ms slower on average, with a larger forward movement in the control.

Measured allocation fell by about 2.9 MiB throughout warm execution. Compare the [larger Q9 grouping study](worker-cpu-at-scale.md) separately. It isolates one change and uses five times the scale.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 40.3 / 40.6 | 1.2 / 1.2 | 4 | 612 |
| Change | 40.9 / 40.0 | 1.2 / 1.2 | 4 | 606 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 436.9 / 363.2 | 64.4 / 23.2 | -20.9% | -12.3% | 434.0 / 360.2 | 592.5 / 640.0 | +6.8% | +9.2% | 121.2 / 121.4 |
| Same | fresh | 1–12 | 132.4 / 144.2 | 11.1 / 11.7 | +8.8% | +8.9% | 127.8 / 140.0 | 207.5 / 227.5 | +8.6% | +10.6% | 161.4 / 162.7 |
| Same | fresh | 13–24 | 152.7 / 145.3 | 8.9 / 14.7 | -7.3% | -2.5% | 148.0 / 140.5 | 243.8 / 233.8 | -2.2% | -5.8% | 204.0 / 200.4 |
| Same | fresh | 25–48 | 118.9 / 114.2 | 10.0 / 10.2 | -10.1% | +3.2% | 114.2 / 109.6 | 200.0 / 190.0 | -10.7% | +1.3% | 227.3 / 228.7 |
| Same | fresh | 49–96 | 81.1 / 82.7 | 6.8 / 7.7 | +0.8% | +3.2% | 77.7 / 78.5 | 150.0 / 151.2 | -8.1% | +10.3% | 248.2 / 240.2 |
| Same | prestarted | First | 391.7 / 331.4 | 12.8 / 29.8 | -28.8% | +4.0% | 387.1 / 327.5 | 537.5 / 525.0 | -20.0% | +27.5% | 120.9 / 122.0 |
| Same | prestarted | 1–12 | 128.4 / 136.7 | 8.4 / 9.4 | +7.7% | +5.4% | 123.9 / 132.6 | 201.2 / 218.8 | +9.1% | +8.3% | 160.3 / 161.0 |
| Same | prestarted | 13–24 | 146.5 / 149.2 | 8.1 / 14.8 | +11.6% | -6.5% | 141.8 / 144.8 | 225.0 / 245.0 | +12.0% | +6.2% | 193.3 / 189.9 |
| Same | prestarted | 25–48 | 131.2 / 127.2 | 15.1 / 9.6 | +1.1% | -7.2% | 126.6 / 122.5 | 206.2 / 203.8 | +0.0% | -2.5% | 226.6 / 217.5 |
| Same | prestarted | 49–96 | 83.9 / 81.7 | 7.7 / 9.1 | -10.0% | +5.8% | 80.1 / 78.2 | 156.2 / 152.5 | -4.7% | +0.0% | 243.9 / 236.3 |
| Change | fresh | First | 356.5 / 352.8 | 18.2 / 37.2 | +8.1% | -8.8% | 353.5 / 350.0 | 540.0 / 637.5 | +36.4% | +5.5% | 121.5 / 120.1 |
| Change | fresh | 1–12 | 127.4 / 115.0 | 12.5 / 16.2 | -21.7% | +3.9% | 122.8 / 110.3 | 197.5 / 188.8 | -14.5% | +6.7% | 160.2 / 159.9 |
| Change | fresh | 13–24 | 141.7 / 133.2 | 8.9 / 8.7 | +2.7% | -14.1% | 137.2 / 128.4 | 223.8 / 230.0 | +10.5% | -4.3% | 189.9 / 192.7 |
| Change | fresh | 25–48 | 130.8 / 109.1 | 10.3 / 12.0 | -3.0% | -27.6% | 126.7 / 104.5 | 208.8 / 183.8 | +6.9% | -26.3% | 216.4 / 219.2 |
| Change | fresh | 49–96 | 81.1 / 78.9 | 7.6 / 8.5 | -6.4% | +1.0% | 77.0 / 75.5 | 151.2 / 145.0 | -3.3% | -4.9% | 239.8 / 239.5 |
| Change | prestarted | First | 313.6 / 381.1 | 19.2 / 51.9 | +3.5% | +38.9% | 309.1 / 377.1 | 500.0 / 530.0 | +3.0% | +9.1% | 122.1 / 119.3 |
| Change | prestarted | 1–12 | 140.0 / 106.7 | 14.7 / 13.2 | -22.1% | -25.4% | 135.3 / 102.2 | 213.8 / 168.8 | -21.6% | -20.5% | 160.2 / 157.9 |
| Change | prestarted | 13–24 | 139.4 / 126.5 | 7.1 / 10.0 | -15.0% | -2.8% | 135.2 / 121.8 | 232.5 / 222.5 | -12.4% | +4.5% | 192.5 / 193.8 |
| Change | prestarted | 25–48 | 108.1 / 121.5 | 11.1 / 9.6 | +27.3% | -0.7% | 103.5 / 116.9 | 175.0 / 205.0 | +27.3% | +8.1% | 220.8 / 226.2 |
| Change | prestarted | 49–96 | 80.3 / 84.8 | 7.2 / 11.2 | +2.0% | +9.3% | 76.5 / 80.9 | 152.5 / 158.8 | +8.5% | +0.0% | 247.0 / 237.3 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 318.1 / 308.0 | 457.5 / 465.0 | 16.9 / 16.9 | 7.2 / 8.8 | 15.6 / 15.5 | 46.2 / 46.4 |
| Same | 1–12 | 138.6 / 128.0 | 221.2 / 212.5 | 15.7 / 15.8 | 10.2 / 9.5 | 16.4 / 15.0 | 24.9 / 17.4 |
| Same | 13–24 | 139.3 / 153.7 | 230.0 / 246.2 | 15.7 / 15.7 | 10.1 / 10.9 | 14.7 / 15.8 | 48.9 / 47.6 |
| Same | 25–48 | 117.6 / 131.7 | 193.8 / 203.8 | 15.7 / 15.7 | 9.9 / 10.2 | 13.3 / 14.7 | 34.1 / 42.5 |
| Same | 49–96 | 84.9 / 80.6 | 152.5 / 147.5 | 15.7 / 15.7 | 9.2 / 7.9 | 12.0 / 11.3 | 32.0 / 29.9 |
| Change | First | 341.4 / 369.7 | 475.0 / 477.5 | 16.9 / 14.1 | 8.2 / 8.8 | 17.0 / 16.7 | 51.3 / 50.7 |
| Change | 1–12 | 137.1 / 123.6 | 218.8 / 196.2 | 15.8 / 12.9 | 10.1 / 9.9 | 15.9 / 15.7 | 29.2 / 19.7 |
| Change | 13–24 | 154.5 / 132.6 | 247.5 / 218.8 | 15.7 / 12.8 | 10.8 / 10.9 | 15.7 / 16.1 | 52.0 / 45.4 |
| Change | 25–48 | 114.3 / 108.9 | 191.2 / 183.8 | 15.7 / 12.8 | 9.2 / 9.9 | 13.1 / 12.8 | 30.1 / 31.7 |
| Change | 49–96 | 78.2 / 85.2 | 143.8 / 146.2 | 15.7 / 12.8 | 7.8 / 8.8 | 11.1 / 11.4 | 30.3 / 24.3 |

## Reproduction

Use the [RAM-backed procedure](overnight-reader-widths.md#reproduce) with the same resource limits and offline wrapper as the [full suite](overnight-shift.md#verification-and-reproduction). The worker benchmark uses one reference thread. The full suite lists hashes at SF 0.1. To reproduce the run order, pause after the Q21 checks at SF 0.1 for the full suites and their repeats. Resume here for Q3 and the larger Q21 check, then run the third-core serial startup study. The additional files below cover SF 0.25.

| Table | Rows | SHA-256 |
| --- | --- | --- |
| customer | 37,500 | `bc1fafdcefa9ca59d1dac8a08b5f8c8dc017d994287db9279421012b2c4687b1` |
| lineitem | 1,499,579 | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| nation | 25 | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| orders | 375,000 | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| part | 50,000 | `0ac20d6b8df11a0da25aef01cf1544f9bc5f3080477397dd8eda89046bd1c9d7` |
| region | 5 | `c0a50f0cce76e1ab00c7535adff70ce3909344b0c25a9c8fda06245eed0cb1df` |
| supplier | 2,500 | `20c4c589d098954c095575f225df172acd7955eadac567dba272f99e1af11a0d` |

```bash
worker_sessions() {
    local tag=$1 cpu=$2 query=$3 sf=$4 runs=$5 warm=$6 other=$7 py i=0
    for py in "$A" "$other" "$other" "$A" "$other" "$A" "$A" "$other"; do
        i=$((i + 1))
        run_checked "$tag-$i" taskset -c "$cpu" "$py" -m tools.benchmarks.tpch_cold_actions \
            --query "$query" --scale-factor "$sf" --runs "$runs" --warm-repeats "$warm" \
            --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
            --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
            --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
            --output "$scratch/$tag-$i.json"
    done
}
worker_sessions finalninectrl 16-19 9 0.1 1 96 "$AA"
worker_sessions finalninepair 16-19 9 0.1 1 96 "$B"
worker_sessions finaleightmidctrl 24-27 8 0.25 1 24 "$AA"
worker_sessions finaleightmidpair 24-27 8 0.25 1 24 "$B"
worker_sessions finaleightctrl 24-27 8 0.1 1 24 "$AA"
worker_sessions finaleightpair 24-27 8 0.1 1 24 "$B"
worker_sessions finaltwentyonectrl 24-27 21 0.1 1 52 "$AA"
worker_sessions finaltwentyonepair 24-27 21 0.1 1 52 "$B"

# Resume after both full suites and their repeats.
worker_sessions finalthreectrl 16-19 3 0.1 4 8 "$AA"
worker_sessions finalthreepair 16-19 3 0.1 4 8 "$B"
worker_sessions finaltwentyonemidctrl 16-19 21 0.25 1 16 "$AA"
worker_sessions finaltwentyonemidpair 16-19 21 0.25 1 16 "$B"
```
