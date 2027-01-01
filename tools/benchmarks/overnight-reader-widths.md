# Q3 regression, Q8 selective reads and worker baselines

This is the first checkpoint of the [overnight plan](../../docs/overnight-performance-plan.md). These controls used the installed `cac82cf` engine. The [subsequent Q3 experiment](early-spill-selection.md) covers the separate spill path. Separate the small resident Q3 regression from the larger spill workload. Q8 warrants a full-query experiment. Leave the Parquet reader count and decoder defaults unchanged.

## Inputs and method

Linux x86-64 on a shared Threadripper 3970X. The pinned .NET 11.0.100 SDK produced Release 0.100.0 wheels. Python 3.12.3 used PyArrow 26.0.1 and DuckDB 2.0.0 with the packaged TPC-H extension. The table shows SHA-256 values. A and AA are separate installations of the identical wheel. P is the reference for the [earlier Q3 regression](compact-page-and-width-checks.md#all-22-queries).

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| P | `aeea12e` | `638fa0643d7c4a5be6d2b80e5e091401e15187a2e36ed6abd7221667e9868606` |
| A and AA | `cac82cf` | `9f1852c74a7177b2c44300b3872b598df1ca287312529682b8b3230692b8db9a` |
| SF 0.1 lineitem | 600,572 in 19 groups | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.25 lineitem | 1,499,579 in 46 groups | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |

Use generated Parquet only. The bounded workload uses 8,192 rows per batch, four execution lanes and four readers unless varied explicitly, 64 MiB tracked memory, 32,768 state rows and 1 GiB spill. All times are milliseconds. Pull is cumulative through the first batch. CPU is process time. Decoder times sum across concurrent readers and can exceed wall time. The Python column measures result conversion. Separate profiles follow the timed calls. Every matrix leg passed its result check. File hashes, output schema and row counts matched, and current tracked memory, queue and spill all returned to zero.

## Q3 regression and reader count

Each comparison runs left, right, right, left and then reverses both the installations and query order. Cells show left / right. Forward and reverse are relative changes in warm time, with positive numbers slower. Report the arithmetic mean of each session's median and median absolute deviation (MAD). Cold includes one initial action per session and is sensitive to other activity on this host.

- Control compares A with AA. Before compares P with A. Both use Q3, Q7 and Q8 at SF 0.1 with 32 warm calls and four profiles per query per session.
- Separate compares P with A on Q3 alone, 48 warm calls and six profiles at SF 0.1.
- Scale compares P with A at SF 0.25 on Q3 and Q8 with 14 warm calls and four profiles.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| control | 3 | 30.8 / 30.4 | 1.9 / 2.2 | -5.3% | +2.8% | 187.5 / 187.5 | 30.5 / 30.0 | 0.1 / 0.1 | 60.3 / 63.5 | 38.9 / 37.9 | 8.5 / 7.9 |
| control | 7 | 38.6 / 37.6 | 3.1 / 2.5 | -14.2% | +9.9% | 201.4 / 201.1 | 38.3 / 37.3 | 0.1 / 0.1 | 76.7 / 71.4 | 41.5 / 39.8 | 6.6 / 6.7 |
| control | 8 | 39.5 / 39.6 | 2.2 / 2.0 | -2.3% | +2.7% | 222.3 / 214.1 | 39.2 / 39.3 | 0.1 / 0.1 | 75.4 / 78.8 | 49.9 / 48.1 | 15.4 / 13.8 |
| before | 3 | 29.5 / 30.1 | 2.2 / 2.3 | -2.5% | +7.1% | 222.8 / 259.5 | 29.2 / 29.8 | 0.1 / 0.1 | 65.6 / 60.0 | 43.8 / 33.5 | 10.7 / 7.4 |
| before | 7 | 41.6 / 39.7 | 4.6 / 3.5 | -3.0% | -6.3% | 204.0 / 257.1 | 41.3 / 39.4 | 0.1 / 0.1 | 83.0 / 87.3 | 46.0 / 45.4 | 6.8 / 7.5 |
| before | 8 | 41.5 / 43.5 | 2.8 / 3.0 | +8.1% | +1.7% | 297.0 / 338.5 | 41.2 / 43.3 | 0.1 / 0.1 | 75.9 / 79.7 | 49.8 / 51.7 | 13.9 / 13.9 |
| separate | 3 | 31.8 / 31.3 | 2.0 / 1.9 | +3.0% | -5.7% | 188.3 / 183.1 | 31.5 / 31.0 | 0.1 / 0.1 | 61.5 / 61.6 | 36.7 / 39.7 | 6.8 / 7.1 |
| scale | 3 | 192.9 / 199.2 | 15.6 / 15.5 | +6.0% | +0.5% | 335.0 / 331.3 | 192.5 / 198.8 | 0.1 / 0.1 | 323.9 / 314.1 | 103.7 / 114.4 | 24.1 / 28.3 |
| scale | 8 | 81.2 / 81.4 | 2.9 / 2.2 | -1.5% | +2.0% | 253.6 / 244.6 | 80.9 / 81.2 | 0.1 / 0.1 | 162.1 / 163.3 | 113.6 / 111.3 | 35.2 / 34.5 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| control | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 5.9 / 6.6 | 3.0 / 4.0 | 262.9 / 250.7 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 603 |
| control | 7 | 4.9 / 4.9 | 4.7 / 4.7 | 7.9 / 7.2 | 4.0 / 4.0 | 250.5 / 226.8 | 2.2 / 2.2 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 603 |
| control | 8 | 6.6 / 6.6 | 6.3 / 6.3 | 7.9 / 7.1 | 4.5 / 3.5 | 255.9 / 251.5 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 603 |
| before | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 7.0 / 6.5 | 4.0 / 5.0 | 229.2 / 258.8 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 642 |
| before | 7 | 4.9 / 4.9 | 4.7 / 4.7 | 7.9 / 8.5 | 4.0 / 5.0 | 255.2 / 244.4 | 2.2 / 2.2 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 642 |
| before | 8 | 6.6 / 6.6 | 6.3 / 6.3 | 7.7 / 7.7 | 4.0 / 4.0 | 246.7 / 245.2 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 642 |
| separate | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 6.9 / 6.7 | 4.0 / 4.0 | 264.2 / 262.5 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 631 |
| scale | 3 | 68.9 / 68.9 | 68.3 / 68.3 | 32.9 / 35.2 | 7.0 / 7.0 | 294.0 / 296.1 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 763 |
| scale | 8 | 11.5 / 11.5 | 10.9 / 10.9 | 16.3 / 16.7 | 10.5 / 10.5 | 296.4 / 289.7 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 763 |

The earlier 10.0% Q3 regression at SF 0.1 did not repeat consistently. Both new comparisons split by order. In isolation the mean warm time fell from 31.8 to 31.3 ms, with higher median decoder time. This leaves the original regression open. Q8 slowed in both orders at SF 0.1 and split at SF 0.25. The host also produced substantial changes with the same wheel, particularly on Q7.

The path changes at SF 0.25. A separate baseline profile found 15,224 build rows at SF 0.1 and no spill. The scan emitted 3,321 rows with resident membership. At SF 0.25 the build held 37,160 rows across eight partitions. The scan emitted 810,212 rows, then the existing spill filter rejected 799,354. Staging received 10,858, with 7,816 exact matches after replay. Median exclusive join time was 98.6 ms and the lineitem scan took 45.2 ms. Test applying the completed filter before gathering scan columns. Keep the exact replay and all staging checks on cached input.

The following reader sweep uses A, four execution lanes and 26 warm calls plus four profiles. Each width has two sessions per query order. Peak sampled process-tree RSS across these runs reached 615 MiB.

| Q | Readers | Forward | Reverse | Warm | MAD | CPU | Decode | Wait | Queue MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 1 | 45.44 | 47.75 | 46.6 | 2.17 | 50.17 | 28.55 | 0.0 | 0.0 |
| 3 | 2 | 44.51 | 43.25 | 43.88 | 5.28 | 83.1 | 47.14 | 14.65 | 1.38 |
| 3 | 3 | 31.57 | 32.28 | 31.93 | 2.78 | 62.12 | 36.95 | 8.76 | 2.06 |
| 3 | 4 | 31.91 | 33.1 | 32.5 | 2.98 | 60.21 | 35.35 | 7.04 | 2.75 |
| 7 | 1 | 58.64 | 58.64 | 58.64 | 4.22 | 65.48 | 30.28 | 0.0 | 0.0 |
| 7 | 2 | 53.36 | 51.11 | 52.23 | 6.3 | 99.46 | 48.95 | 11.74 | 1.62 |
| 7 | 3 | 44.78 | 39.31 | 42.04 | 4.43 | 82.11 | 44.67 | 8.42 | 2.44 |
| 7 | 4 | 39.63 | 45.16 | 42.4 | 5.63 | 76.12 | 42.22 | 7.06 | 3.25 |
| 8 | 1 | 58.45 | 62.24 | 60.34 | 3.87 | 61.62 | 38.69 | 0.0 | 0.0 |
| 8 | 2 | 56.75 | 59.26 | 58.01 | 7.07 | 94.04 | 54.05 | 21.84 | 0.88 |
| 8 | 3 | 46.72 | 39.81 | 43.27 | 4.62 | 78.86 | 51.11 | 16.44 | 1.31 |
| 8 | 4 | 38.92 | 39.6 | 39.26 | 2.15 | 74.21 | 48.97 | 12.54 | 1.75 |

One or two readers cost more elapsed time on all three queries. Three and four were close on Q3, and four was faster on Q8. Changing the default reader count does not address the Q3 regression.

## Q8 native payloads

The [C# decoder experiment](selective_payload_native/README.md) at `3b821c3` compares five full columns with reading the part key then gathering four payload columns. It includes native opens, selection, skips, batch construction, ordered comparison and disposal. Gap 0 is full projection. Higher gaps coalesce nearby matches. Skipped values are logical positions across payload columns. They do not measure avoided physical I/O. Scratch is the sum of peak per-reader reservations and excludes native buffers, output, keys and reference rows.

Run three processes per scale with one untimed pass per mode and twelve timed rounds per process. Rotate and reverse the six modes. Even and odd columns separate rotation directions. Other results average within-process medians or MADs. Peak sampled process-tree RSS reached 149 MiB. The same inputs as above selected 4,485 and 10,856 rows. A seventh process checked 13 selected positions in 65,714 rows with duplicate dimension keys, nulls, a group without matches and partial batches. All 504 timed passes matched ordered reference positions, keys and exact decimals.

| SF | Readers | Gap | Even | Odd | Elapsed | MAD | CPU | Alloc MiB | Scratch B | Skipped |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 1 | 0 | 38.09 | 37.77 | 37.93 | 0.46 | 41.21 | 0.59 | 33792 | 0 |
| 0.1 | 1 | 32 | 37.78 | 37.7 | 37.66 | 0.44 | 40.26 | 1.06 | 109568 | 2330360 |
| 0.1 | 1 | 256 | 35.97 | 35.92 | 36.02 | 0.5 | 41.56 | 1.06 | 109568 | 1042000 |
| 0.1 | 4 | 0 | 22.52 | 20.96 | 22.18 | 1.86 | 65.61 | 0.7 | 135168 | 0 |
| 0.1 | 4 | 32 | 21.48 | 21.28 | 21.38 | 0.37 | 65.09 | 1.17 | 438272 | 2330360 |
| 0.1 | 4 | 256 | 19.46 | 20.33 | 20.16 | 1.25 | 61.34 | 1.17 | 438272 | 1042000 |
| 0.25 | 1 | 0 | 96.15 | 95.84 | 96.09 | 0.56 | 97.55 | 1.4 | 33792 | 0 |
| 0.25 | 1 | 32 | 95.27 | 95.11 | 95.18 | 0.38 | 97.68 | 2.53 | 109568 | 5821412 |
| 0.25 | 1 | 256 | 91.33 | 91.63 | 91.5 | 0.78 | 96.09 | 2.53 | 109568 | 2638964 |
| 0.25 | 4 | 0 | 46.94 | 32.02 | 37.17 | 5.72 | 120.26 | 1.5 | 135168 | 0 |
| 0.25 | 4 | 32 | 38.0 | 31.15 | 34.8 | 5.79 | 113.35 | 2.64 | 438272 | 5821412 |
| 0.25 | 4 | 256 | 27.58 | 29.39 | 27.94 | 1.79 | 101.77 | 2.64 | 438272 | 2638964 |

With four readers, gap 256 beat full projection in all six process medians. Mean elapsed fell 9.1% and 24.8% by scale. Some individual half-round comparisons split or tied, particularly with the large full-projection MAD at SF 0.25. Managed allocation rose by 0.47 and 1.14 MiB, and scratch by 303,104 bytes. Gap 32 skipped more values but took longer. The experiment omits production queueing, building the key set, join multiplicity and aggregation. The next decision requires an end-to-end comparison, including first pull and native memory. No scan policy changed.

## Q21 startup and Q9 session age

Use two installations of A in order A, AA, AA, A. At SF 0.1 each invocation runs two sessions per mode for Q21 and one for Q9. Call 0 is the first action. Later windows are inclusive. Average the per-session medians over each window. RSS is worker residency after the action. Measure runtime counters in separate prestarted workers. All results verified with no remaining spill files. Peak sampled process trees were 599 MiB for Q21 and 601 MiB for Q9.

| Q | Mode | First | Last | Elapsed | Pull | CPU | RSS MiB | JIT | Pause |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 21 | fresh | 0 | 0 | 284.46 | 280.78 | 326.25 | 137.23 | – | – |
| 21 | fresh | 1 | 8 | 111.03 | 106.91 | 173.12 | 178.25 | – | – |
| 21 | prestarted | 0 | 0 | 247.84 | 244.07 | 296.25 | 139.8 | – | – |
| 21 | prestarted | 1 | 8 | 115.7 | 111.8 | 178.12 | 175.2 | – | – |
| 21 | prestarted_runtime | 0 | 0 | 252.79 | 248.67 | 297.5 | 144.44 | 65.71 | 15.48 |
| 21 | prestarted_runtime | 1 | 8 | 110.28 | 106.44 | 170.0 | 182.92 | 6.86 | 13.6 |
| 9 | fresh | 0 | 0 | 254.02 | 250.97 | 292.5 | 168.48 | – | – |
| 9 | fresh | 1 | 12 | 130.28 | 126.1 | 198.75 | 214.45 | – | – |
| 9 | fresh | 13 | 24 | 150.79 | 146.0 | 256.25 | 261.0 | – | – |
| 9 | fresh | 25 | 48 | 115.48 | 111.05 | 187.5 | 285.08 | – | – |
| 9 | fresh | 49 | 96 | 80.32 | 76.57 | 148.75 | 288.02 | – | – |
| 9 | prestarted | 0 | 0 | 224.33 | 220.01 | 272.5 | 167.12 | – | – |
| 9 | prestarted | 1 | 12 | 124.56 | 120.07 | 195.0 | 230.18 | – | – |
| 9 | prestarted | 13 | 24 | 147.59 | 142.76 | 243.75 | 261.94 | – | – |
| 9 | prestarted | 25 | 48 | 121.32 | 117.08 | 198.75 | 285.89 | – | – |
| 9 | prestarted | 49 | 96 | 82.27 | 78.59 | 150.0 | 305.33 | – | – |
| 9 | prestarted_runtime | 0 | 0 | 227.63 | 223.19 | 275.0 | 175.9 | 46.24 | 15.6 |
| 9 | prestarted_runtime | 1 | 12 | 118.75 | 114.15 | 186.25 | 232.85 | 19.52 | 13.75 |
| 9 | prestarted_runtime | 13 | 24 | 146.44 | 139.33 | 233.75 | 266.85 | 48.82 | 15.74 |
| 9 | prestarted_runtime | 25 | 48 | 139.12 | 134.68 | 228.75 | 292.82 | 54.3 | 15.31 |
| 9 | prestarted_runtime | 49 | 96 | 83.56 | 79.89 | 155.0 | 295.27 | 26.26 | 11.73 |

Q21 launch plus first parse averaged 41.57 ms and repeat parse 1.26 ms. Prestarting moved 36.62 ms out of the measured first action. Include initialization when evaluating actual startup. Five independent operator profiles attributed median exclusive times of 37.2 ms to the join and 25.0 and 17.3 ms to the two distinct-count stages. These are warm profiles and cannot assign cold compilation time.

Q9 launch plus parse averaged 41.78 ms and repeat parse 1.22 ms. Fresh-worker CPU peaked in calls 13–24, then fell from 187.50 ms in calls 25–48 to 148.75 ms in calls 49–96. Resident memory stayed elevated. A separate set of five profiles measured median join self time of 66.9 ms and aggregate self time of 36.5 ms. Measure replay and output within the late window before attributing its CPU to one stage. Runtime instrumentation changes the timings.

## Reproduce

Use the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with executable tmpfs, cached dependencies and the offline `run_checked` wrapper. Set the minimum available RAM to 60 GiB and free disk to 32 GiB per volume at 250 ms intervals. Keep scratch in RAM. Restore each revision with `dotnet restore RePark.slnx --locked-mode` and use `python scripts/build_wheel.py --no-isolation`. Set P, A and AA to the installed interpreters. Export `DOTNET_PROCESSOR_COUNT=4` for the benchmarks. Use the [native harness commands](selective_payload_native/README.md#run-locally) on CPUs 20–23 in scale order 0.1, 0.25, 0.25, 0.1, 0.1, 0.25 with unique output paths.

```bash
study() {
    local name=$1 left=$2 right=$3 sf=$4 warm=$5 profiles=$6 query=$7 reverse=$8 suffix
    for suffix in '' r; do
        run_checked "$name$suffix" python3 -m tools.benchmarks.run_tpch_matrix \
            --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
            --scale-factor "$sf" --runs 1 --warm-repeats "$warm" --profile-repeats "$profiles" \
            --schema-timings --output-dir "$scratch/$name$suffix" --mode parallel-spill \
            --spill bounded --queries "$query" "${@:9}"
        left=$3
        right=$2
        query=$reverse
    done
}
cpus=(16 17 18 19)
study control "$A" "$AA" .1 32 4 3,7,8 8,7,3
study before "$P" "$A" .1 32 4 3,7,8 8,7,3
study separate "$P" "$A" .1 48 6 3 3
study scale "$P" "$A" .25 14 4 3,8 8,3

limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4)
diag() {
    local name=$1 sf=$2 q=$3 warm=$4 profiles=$5 readers=$6
    run_checked "$name" taskset -c 24-27 "$A" -m tools.benchmarks.tpch \
        --scale-factor "$sf" --queries "$q" --runs 1 --warm-repeats "$warm" \
        --profile-repeats "$profiles" --phase-timings --schema-timings "${limits[@]}" \
        --parquet-parallelism "$readers" --output "$scratch/$name.json"
}
diag focus .1 3,8,21,9 12 5 4
diag medium .25 3,8 3 3 4
for i in 4a 3a 2a 1a 1b 2b 3b 4b 2c 1c 4c 3c 3d 4d 1d 2d; do
    q=3,7,8
    if [[ ${i:1} =~ [cd] ]]; then q=8,7,3; fi
    diag "lanes$i" .1 "$q" 26 4 "${i:0:1}"
done
for q in 21 9; do
    warm=8
    runs=2
    if [[ $q == 9 ]]; then warm=96; runs=1; fi
    leg=0
    for py in "$A" "$AA" "$AA" "$A"; do
        leg=$((leg+1))
        name="base$q-$leg"
        run_checked "$name" taskset -c 8-11 "$py" -m tools.benchmarks.tpch_cold_actions \
            --query "$q" --scale-factor .1 --runs "$runs" --warm-repeats "$warm" "${limits[@]}" \
            --parquet-parallelism 4 --worker-totals --worker-residency --worker-runtime-deltas \
            --thread-scheduler --output "$scratch/$name.json"
    done
done
```
