# Q9 worker CPU at SF 0.5

At SF 0.5 the [group lookup change](adaptive-text-integer-groups.md) saved CPU at the start and after call 24. The earlier CPU increase did recur during warm-up. In calls 6–12 fresh workers used 802.5 / 887.5 ms of CPU, and in calls 13–24 prestarted workers used 643.8 / 680.0 ms. Across calls 49–96 fresh CPU fell from 585.0 to 562.5 ms and prestarted CPU from 587.5 to 563.8 ms. The late benefit held in both orders. Keep the allocation improvement and investigate the extra work in calls 6–24 independently of the late session.

In the [initial grouping comparison](adaptive-text-integer-groups.md#single-query-and-mixed-sessions), five warm actions finished sooner but CPU in separate profiles rose from 910.9 to 1,053.0 ms. Compilation rose from 97.81 to 209.57 ms. Check whether higher CPU persists through 96 calls on the same worker. Keep the wheel pair from that comparison so the later membership changes cannot affect this test.

## Conditions

Use the [same host and dependency versions](overnight-reader-widths.md#inputs-and-method). A and AA are two installations of the wheel from `52ae93b`. The source tree at `3247aff` has the same engine. B changes the [text and integer group lookup](../../src/RePark/Operators/Aggregates/TextIntegerGroups.cs). Compare A / AA for the control and A / B for the change, using A B B A and B A A B order. A positive percentage is slower or uses more CPU on the right. All inputs are generated locally. Use 8,192-row Arrow batches, four readers and execution lanes, 64 MiB tracked memory, 32,768 state rows and 1 GiB spill. Compute the reference once per invocation with one DuckDB thread.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `52ae93b` | `4c8e2cf622ec09dae1627a5aec840a47973a88b9e6f339f2e5007bec13e5034f` |
| B | `c7890c3` | `1d9625f0a5fc2e0b301b5b33f4536cf9bd2f3d3f1f97ff9f49d2645cd73cf7e1` |
| SF 0.5 lineitem | 2,999,671 rows | `886f1a2bb9cfcc6e312afa2c30cb96f63828970dedabfde8ae46e192a1f2fd62` |
| SF 0.5 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.5 orders | 750,000 rows | `64ebc4afdf93436641f26a4041ea9b5c8755baaf024f0e850a5ab27c71f51c1b` |
| SF 0.5 part | 100,000 rows | `0a9f9dd0da0fcf5305c093d83d8ae8356b49f42947dcefa98f6e1e14e67f4698` |
| SF 0.5 partsupp | 400,000 rows | `3583c0123b696852535133423ea4eff5222fcc68ed20684a28ed4944bdb9c04b` |
| SF 0.5 supplier | 5,000 rows | `2af63f450f188f5b55aa06a75339c059120040ccab43c39d672f31aef966f950` |

## Action windows

Each side has four sessions per mode. A fresh worker launches as part of the first action. A prestarted worker responds to two parse requests first. Each worker runs the first query and 96 more complete actions. Instrumented prestarted workers collect separate JIT and GC deltas. Use the mean of session medians, with the mean of within-session median absolute deviations (MAD) for warm calls. First action reports the mean and MAD across sessions. First pull is cumulative. Times are in milliseconds. Worker RSS measures residence at action boundaries. The tree peak is sampled by the supervisor. CPU is for the entire worker process. The [driver](tpch-cold-actions.md) checks that the worker PID and Arrow schema stay stable within the session. Each action must match the reference column names and ordered rows. The comparison also checks that the Arrow schema matches across all invocations.

| Study | Launch with parse | Repeat parse | Tree peak MiB |
| --- | --- | --- | --- |
| Same | 40.7 / 40.2 | 1.2 / 1.2 | 849 |
| Change | 40.2 / 39.9 | 1.2 / 1.3 | 851 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 603.0 / 606.6 | 22.5 / 25.8 | +0.3% | +0.9% | 599.9 / 603.5 | 905.0 / 890.0 | -2.2% | -1.1% | 189.5 / 195.0 |
| Same | fresh | 1–12 | 505.4 / 514.1 | 96.7 / 83.5 | +4.5% | -0.9% | 500.9 / 509.6 | 912.5 / 958.8 | +11.5% | -0.8% | 304.0 / 310.6 |
| Same | fresh | 13–24 | 307.5 / 313.8 | 14.5 / 17.1 | +4.9% | -0.8% | 302.6 / 309.0 | 653.8 / 667.5 | +5.8% | -1.5% | 341.3 / 348.4 |
| Same | fresh | 25–48 | 304.7 / 302.8 | 8.9 / 7.8 | -0.5% | -0.8% | 299.6 / 297.7 | 591.2 / 590.0 | -1.7% | +1.3% | 364.2 / 369.9 |
| Same | fresh | 49–96 | 300.6 / 302.4 | 7.7 / 9.0 | +0.8% | +0.4% | 295.8 / 297.2 | 581.2 / 582.5 | +0.0% | +0.4% | 374.2 / 376.7 |
| Same | prestarted | First | 614.5 / 600.4 | 10.0 / 48.4 | -6.7% | +1.8% | 609.9 / 595.5 | 887.5 / 885.0 | -4.0% | +3.3% | 200.4 / 201.0 |
| Same | prestarted | 1–12 | 504.5 / 502.3 | 76.1 / 93.7 | -4.0% | +3.2% | 500.3 / 497.7 | 915.0 / 911.2 | -8.4% | +7.8% | 294.2 / 303.9 |
| Same | prestarted | 13–24 | 310.3 / 315.0 | 15.7 / 16.0 | +4.1% | -0.9% | 306.1 / 310.1 | 645.0 / 652.5 | +2.4% | +0.0% | 349.6 / 345.8 |
| Same | prestarted | 25–48 | 303.7 / 301.1 | 7.9 / 10.5 | -1.5% | -0.2% | 298.9 / 296.3 | 588.8 / 587.5 | -1.3% | +0.9% | 370.1 / 366.5 |
| Same | prestarted | 49–96 | 301.5 / 300.4 | 7.7 / 7.3 | -1.2% | +0.4% | 296.4 / 295.3 | 581.2 / 581.2 | +0.4% | -0.4% | 375.0 / 375.6 |
| Change | fresh | First | 637.4 / 581.7 | 22.3 / 3.9 | -5.1% | -12.2% | 634.1 / 578.7 | 940.0 / 875.0 | -4.3% | -9.4% | 195.0 / 193.1 |
| Change | fresh | 1–12 | 492.9 / 493.2 | 85.2 / 37.5 | +2.9% | -2.7% | 488.7 / 488.5 | 892.5 / 918.8 | +7.0% | -0.8% | 297.0 / 306.0 |
| Change | fresh | 13–24 | 313.9 / 321.6 | 13.5 / 33.6 | -1.6% | +6.6% | 309.5 / 317.0 | 675.0 / 697.5 | -1.1% | +7.9% | 344.7 / 336.3 |
| Change | fresh | 25–48 | 301.9 / 286.1 | 8.5 / 7.2 | -6.5% | -3.9% | 297.3 / 281.1 | 587.5 / 568.8 | -2.6% | -3.8% | 353.8 / 369.2 |
| Change | fresh | 49–96 | 298.9 / 283.9 | 7.4 / 6.5 | -7.4% | -2.5% | 293.9 / 279.1 | 585.0 / 562.5 | -3.4% | -4.3% | 369.2 / 366.1 |
| Change | prestarted | First | 640.6 / 559.5 | 11.8 / 25.0 | -18.1% | -7.0% | 635.9 / 554.7 | 982.5 / 867.5 | -14.9% | -8.3% | 193.5 / 193.5 |
| Change | prestarted | 1–12 | 472.2 / 472.8 | 82.0 / 44.3 | +1.8% | -1.4% | 467.4 / 467.9 | 877.5 / 901.2 | -0.6% | +6.1% | 311.8 / 279.2 |
| Change | prestarted | 13–24 | 309.6 / 315.4 | 14.7 / 22.1 | +1.6% | +2.2% | 304.7 / 311.2 | 643.8 / 680.0 | +5.6% | +5.7% | 354.0 / 343.8 |
| Change | prestarted | 25–48 | 300.6 / 284.3 | 9.0 / 7.2 | -6.8% | -4.1% | 295.7 / 279.4 | 592.5 / 571.2 | -2.6% | -4.5% | 367.1 / 357.4 |
| Change | prestarted | 49–96 | 301.1 / 281.7 | 8.8 / 8.3 | -8.0% | -4.9% | 296.0 / 276.6 | 587.5 / 563.8 | -3.4% | -4.7% | 366.5 / 366.8 |

| Study | Action | Instrumented elapsed | CPU | Alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 596.9 / 645.6 | 907.5 / 927.5 | 71.8 / 71.8 | 47.0 / 48.0 | 64.7 / 66.6 | 60.6 / 60.5 |
| Same | 1–12 | 485.8 / 512.9 | 918.8 / 938.8 | 70.5 / 70.6 | 44.9 / 45.1 | 39.8 / 39.8 | 161.2 / 168.3 |
| Same | 13–24 | 309.7 / 314.3 | 665.0 / 686.2 | 70.5 / 70.5 | 40.0 / 39.6 | 31.0 / 29.2 | 120.3 / 127.4 |
| Same | 25–48 | 298.1 / 299.0 | 583.8 / 586.2 | 70.5 / 70.5 | 38.1 / 38.5 | 29.0 / 28.9 | 16.7 / 16.1 |
| Same | 49–96 | 296.2 / 297.3 | 580.0 / 580.0 | 70.4 / 70.4 | 37.2 / 38.1 | 29.1 / 28.8 | 7.2 / 7.2 |
| Change | First | 603.0 / 545.8 | 907.5 / 845.0 | 71.9 / 57.4 | 45.8 / 47.2 | 64.4 / 60.2 | 56.0 / 51.8 |
| Change | 1–12 | 479.4 / 460.9 | 910.0 / 885.0 | 70.5 / 56.0 | 46.0 / 46.2 | 40.7 / 38.4 | 187.3 / 156.8 |
| Change | 13–24 | 311.3 / 301.4 | 661.2 / 660.0 | 70.5 / 56.0 | 40.2 / 40.0 | 30.1 / 28.5 | 111.5 / 113.7 |
| Change | 25–48 | 299.8 / 280.4 | 588.8 / 565.0 | 70.4 / 55.9 | 36.9 / 37.9 | 28.6 / 28.0 | 15.5 / 15.7 |
| Change | 49–96 | 296.0 / 280.5 | 580.0 / 562.5 | 70.4 / 55.9 | 37.1 / 38.0 | 29.1 / 28.1 | 7.2 / 7.2 |

## Separating the first five warm calls

Split calls 1–12 at the point where the earlier matrix switched to profiling. Switches count involuntary context switches across observed worker threads. They are a lower bound. The host did not expose reliable runnable wait times. Peak RSS is the mean process high-water mark up to the end of the indicated window. Timings in the instrumented sessions include observation overhead. The measurements cannot isolate the CPU cost of a particular generated method.

| Study | Mode | Actions | Elapsed | CPU | Switches | Python | Peak RSS MiB | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | 1–5 | 637.5 / 618.8 | 1102.5 / 1100.0 | 52.0 / 50.8 | 0.4 / 0.4 | 298.9 / 305.0 | – | – |
| Same | fresh | 6–12 | 431.3 / 437.1 | 807.5 / 852.5 | 57.8 / 64.0 | 0.5 / 0.5 | 328.1 / 338.7 | – | – |
| Same | fresh | 13–24 | 307.5 / 313.8 | 653.8 / 667.5 | 44.1 / 49.0 | 0.5 / 0.5 | 359.5 / 363.1 | – | – |
| Same | fresh | 25–48 | 304.7 / 302.8 | 591.2 / 590.0 | 43.4 / 37.9 | 0.5 / 0.5 | 377.0 / 387.6 | – | – |
| Same | fresh | 49–96 | 300.6 / 302.4 | 581.2 / 582.5 | 35.8 / 32.6 | 0.5 / 0.5 | 392.1 / 397.5 | – | – |
| Same | prestarted | 1–5 | 601.4 / 628.6 | 1105.0 / 1137.5 | 44.8 / 47.8 | 0.4 / 0.4 | 287.4 / 295.2 | – | – |
| Same | prestarted | 6–12 | 435.7 / 447.0 | 795.0 / 787.5 | 58.2 / 62.0 | 0.4 / 0.5 | 334.3 / 328.6 | – | – |
| Same | prestarted | 13–24 | 310.3 / 315.0 | 645.0 / 652.5 | 44.0 / 54.9 | 0.5 / 0.5 | 369.5 / 367.8 | – | – |
| Same | prestarted | 25–48 | 303.7 / 301.1 | 588.8 / 587.5 | 39.1 / 34.5 | 0.5 / 0.5 | 385.1 / 376.5 | – | – |
| Same | prestarted | 49–96 | 301.5 / 300.4 | 581.2 / 581.2 | 35.9 / 33.2 | 0.5 / 0.5 | 391.7 / 398.4 | – | – |
| Same | prestarted_runtime | 1–5 | 583.3 / 590.6 | 1085.0 / 1082.5 | 46.2 / 48.0 | 0.5 / 0.5 | 314.0 / 300.3 | 46.7 / 46.4 | 195.8 / 192.3 |
| Same | prestarted_runtime | 6–12 | 418.1 / 431.2 | 810.0 / 855.0 | 49.8 / 66.0 | 0.4 / 0.5 | 337.1 / 337.8 | 35.3 / 35.7 | 123.4 / 148.3 |
| Same | prestarted_runtime | 13–24 | 309.7 / 314.3 | 665.0 / 686.2 | 55.0 / 46.0 | 0.5 / 0.5 | 358.6 / 359.5 | 31.0 / 29.2 | 120.3 / 127.4 |
| Same | prestarted_runtime | 25–48 | 298.1 / 299.0 | 583.8 / 586.2 | 39.2 / 36.6 | 0.5 / 0.5 | 385.7 / 375.6 | 29.0 / 28.9 | 16.7 / 16.1 |
| Same | prestarted_runtime | 49–96 | 296.2 / 297.3 | 580.0 / 580.0 | 32.4 / 33.0 | 0.5 / 0.5 | 395.0 / 390.7 | 29.1 / 28.8 | 7.2 / 7.2 |
| Change | fresh | 1–5 | 611.7 / 519.8 | 1122.5 / 960.0 | 51.8 / 31.2 | 0.5 / 0.4 | 294.5 / 298.8 | – | – |
| Change | fresh | 6–12 | 448.1 / 459.5 | 802.5 / 887.5 | 53.5 / 74.0 | 0.5 / 0.4 | 326.1 / 329.8 | – | – |
| Change | fresh | 13–24 | 313.9 / 321.6 | 675.0 / 697.5 | 47.0 / 58.6 | 0.5 / 0.5 | 359.4 / 349.3 | – | – |
| Change | fresh | 25–48 | 301.9 / 286.1 | 587.5 / 568.8 | 35.5 / 40.6 | 0.5 / 0.5 | 375.6 / 384.3 | – | – |
| Change | fresh | 49–96 | 298.9 / 283.9 | 585.0 / 562.5 | 32.9 / 33.1 | 0.5 / 0.5 | 399.7 / 395.7 | – | – |
| Change | prestarted | 1–5 | 582.1 / 498.3 | 1090.0 / 957.5 | 52.0 / 45.5 | 0.5 / 0.5 | 307.7 / 267.0 | – | – |
| Change | prestarted | 6–12 | 416.2 / 426.2 | 795.0 / 837.5 | 69.5 / 60.5 | 0.5 / 0.5 | 338.2 / 322.0 | – | – |
| Change | prestarted | 13–24 | 309.6 / 315.4 | 643.8 / 680.0 | 41.9 / 63.6 | 0.5 / 0.5 | 375.8 / 360.1 | – | – |
| Change | prestarted | 25–48 | 300.6 / 284.3 | 592.5 / 571.2 | 36.1 / 35.9 | 0.5 / 0.5 | 388.2 / 376.7 | – | – |
| Change | prestarted | 49–96 | 301.1 / 281.7 | 587.5 / 563.8 | 33.4 / 32.2 | 0.5 / 0.5 | 390.3 / 388.8 | – | – |
| Change | prestarted_runtime | 1–5 | 596.5 / 538.5 | 1075.0 / 1005.0 | 58.8 / 38.2 | 0.5 / 0.5 | 319.8 / 316.5 | 46.0 / 48.2 | 206.3 / 185.0 |
| Change | prestarted_runtime | 6–12 | 420.2 / 406.5 | 860.0 / 825.0 | 60.8 / 66.0 | 0.5 / 0.5 | 352.9 / 356.8 | 35.7 / 35.0 | 156.0 / 172.1 |
| Change | prestarted_runtime | 13–24 | 311.3 / 301.4 | 661.2 / 660.0 | 53.1 / 57.6 | 0.5 / 0.5 | 378.4 / 380.7 | 30.1 / 28.5 | 111.5 / 113.7 |
| Change | prestarted_runtime | 25–48 | 299.8 / 280.4 | 588.8 / 565.0 | 37.1 / 36.2 | 0.5 / 0.5 | 389.5 / 380.7 | 28.6 / 28.0 | 15.5 / 15.7 |
| Change | prestarted_runtime | 49–96 | 296.0 / 280.5 | 580.0 / 562.5 | 32.2 / 28.8 | 0.5 / 0.5 | 392.9 / 386.6 | 29.1 / 28.1 | 7.2 / 7.2 |

## What changed with session age

- **First action and calls 1–5.** The first action fell from 637.4 to 581.7 ms fresh and from 640.6 to 559.5 ms prestarted. Launch and initial parse stayed close to 40 ms. In the next five actions fresh elapsed time improved by 16.7% and 13.4% in the two orders. Prestarted gains were 14.8% and 14.0%. Both exceeded the corresponding control movement.
- **Calls 6–12.** Fresh CPU grew by 17.9% and 3.6%, against +8.6% and +2.9% with the same wheel. The reverse margin was small. Prestarted CPU grew by 11.0% in the first order and was flat in reverse. Elapsed time split by order in both modes. The gains and losses nearly cancel across calls 1–12.
- **Calls 13–24.** Prestarted CPU grew by 5.6% and 5.7%, exceeding +2.4% and 0.0% in the control. Elapsed time grew from 309.6 to 315.4 ms but stayed inside control movement in the first order. Fresh CPU split. In separate instrumented sessions CPU was nearly flat, and JIT time remained above 110 ms per action for both versions. The observer changes timing. This comparison alone cannot identify compilation as the cause of the extra CPU.
- **Calls 25–48 and 49–96.** Both modes used less CPU and elapsed time in both orders, beyond the corresponding control changes. In the final window elapsed time fell from 298.9 to 283.9 ms fresh and from 301.1 to 281.7 ms prestarted. The instrumented comparison showed 70.4 / 55.9 MiB allocated per action, with 37.1 / 38.0 generation 2 collections and 7.2 ms of compilation on both sides. The smaller allocation did little to reduce collection counts. Worker RSS still rose across the session, with late prestarted readings near 367 MiB on both sides.

All 4,656 actions across 48 sessions matched 175 ordered reference rows. The worker identity stayed stable within each session and the driver found no remaining spill files. These observations apply to one shared host. At SF 0.1 the [earlier calls 49–96](adaptive-text-integer-groups.md) still showed a small increase in fresh CPU. Compare the costs of gathering supply cost and replaying order dates at both scales before changing worker defaults.

## Reproduction

Use the [private RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with the offline wrapper and supervisor. Reserve at least 60 GiB available RAM and 32 GiB free on both volumes with 250 ms sampling. Build the two Release wheels using the pinned SDK and locked dependencies. Set A, AA and B to installed interpreters. Choose four available physical cores.

```bash
export DOTNET_PROCESSOR_COUNT=4
large_sessions() {
    local tag=$1 left=$2 right=$3 i=0 py
    for py in "$left" "$right" "$right" "$left" "$right" "$left" "$left" "$right"; do
        i=$((i + 1))
        run_checked "$tag-$i" taskset -c 16-19 "$py" -m tools.benchmarks.tpch_cold_actions \
            --query 9 --scale-factor .5 --runs 1 --warm-repeats 96 \
            --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
            --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
            --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
            --output "$scratch/$tag-$i.json"
    done
}
large_sessions h8control96 "$A" "$AA"
large_sessions h8group96 "$A" "$B"
```
