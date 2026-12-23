# Concurrent Q17 and Q18 memory qualification

Use the existing [matrix runner](run_tpch_matrix.py) to compare two installed Release wheels in A1, B1, B2, A2 order. The optional `--synchronize-clients` path starts each client's matching cold, warm and profile action at a local file barrier. It records UTC action windows and rejects actions with no common overlap. Startup and result conversion retain the [TPC-H driver's](tpch.md) existing timing scopes. Barrier waiting is outside action timers. These are local independent Python clients and .NET workers.

Keep execution lanes, CPU placement, logical batch size, inputs and limits fixed while changing reader counts. With two clients and four execution lanes each, eight CPUs form two disjoint groups of four. Eight readers per client intentionally share that client's four CPUs. `DOTNET_PROCESSOR_COUNT` stays four. Existing modes retain their defaults when the new options are absent.

## Run the sweep

Set `A` and `B` to distinct absolute Python executable paths in installed wheel environments. Use two installations of the same wheel for an unchanged control. Set `cpus` to eight allowed logical CPUs on separate physical cores, in the same order for every invocation. Keep wheel digests, engine revisions and hardware details with the local evidence. This example uses generated SF 0.25 inputs, 256 MiB of tracked state per client, one million state rows and 1 GiB of allowed spill per client. It requires 18 GiB of available RAM and 20 GiB of free disk. Choose host reserves explicitly before running.

```bash
OUT=$(mktemp -d -t qengine-concurrent-memory-XXXXXX)
export TMPDIR="$OUT/scratch"
mkdir "$TMPDIR"
cpus=(2 7 9 11 13 15 17 19) # Replace with the fixed CPUs chosen for this host.

for readers in 1 4 8; do
  python3 scripts/ci/watch_resources.py --interval 0.1 \
    --disk-path . --disk-path "$TMPDIR" \
    --min-free-ram-bytes 19327352832 --min-free-disk-bytes 21474836480 \
    --report "$OUT/resources-readers-$readers.json" -- scripts/iceberg/offline.sh \
    python3 -m tools.benchmarks.run_tpch_matrix \
    --mode parallel-spill --baseline "$A" --candidate "$B" \
    --output-dir "$OUT/readers-$readers" --cpus "${cpus[@]}" \
    --clients 2 --execution-parallelism 4 --parquet-parallelism "$readers" \
    --spill default --synchronize-clients --synchronize-timeout 120 \
    --queries 17,18 --scale-factor 0.25 --batch-size 8192 \
    --runs 1 --warm-repeats 3 --profile-repeats 2 || break
  python3 -m tools.benchmarks.tpch_memory --matrix \
    "$OUT/readers-$readers" "$OUT/resources-readers-$readers.json" \
    > "$OUT/memory-readers-$readers.json" || break
done
```

Use a fresh output directory and `--scale-factor 1` for SF 1. Repeat the sweep in reverse reader order and alongside the unchanged-wheel control. For a single-client control set `--clients 1` and use that client's same four CPUs. Profile actions are separate from timed actions. No elapsed-time threshold is applied. Very small inputs can finish before a peer executes and are correctly rejected for absent overlap.

To isolate the [native input buffer](../../docs/operations.md#measure-parquet-pulls-and-waits), install the same supporting wheel in two environments. Add `--buffer-parquet-input b` to the matrix command for one pass and `--buffer-parquet-input a` in a fresh directory for the reverse pass. Omit the option for the unchanged control. Each pass records the chosen side and checks the setting on every client. The option requests buffering. Verify actual use in each query's `maxParquetInputBufferBytes` profile field. The standalone `tpch.py` driver takes `--buffer-parquet-input` without a side. Its comparator requires `--allow-control buffer_parquet_input` for a deliberate difference.

Within each reader setting the runner checks typed ordered values, structural Arrow schemas, SQL, generated input hashes and configured limits across all clients and both wheel orders. To compare reader settings with the existing [artifact comparator](compare-tpch.md), allow only `parquet_parallelism` to vary.

```bash
python3 -m tools.benchmarks.compare_tpch \
  "$OUT/readers-1/a1-0.json" "$OUT/readers-4/a1-0.json" \
  --allow-control parquet_parallelism
```

## Read the evidence

Each client has its own interpreter, generated dataset, query sessions, spill directory and report. The driver checks that closed synchronized sessions leave no spill files. Every native profile must finish with zero tracked memory and spill. Barrier markers live in a fresh temporary directory per wheel invocation. A failed client marks the barrier aborted, peers stop at their next barrier, and a missing client cannot wait beyond the configured timeout. Temporary barrier and dataset directories are removed when the invocation exits.

`a1-memory.json` and the corresponding B1, B2 and A2 files record common action intervals and each client's native profile resources. `tpch_memory --matrix` revalidates artifacts and joins those common intervals to the existing supervisor's samples, requiring the same process group, complete timeline coverage, sample counts and recorded global peak. Its `phases` cover the intersection where every client is executing the same action. `outside` retains samples between those intersections, including startup, generation and unmatched query tails. Unsampled intervals have a zero sample count and a null peak. `max_sample_gap_ns` shows sampling gaps.

`sampled_tree_peak_bytes` is observed RSS for the entire supervised matrix tree, including its coordinator, Python clients and workers. The `worker_profiles` entries retain each query/profile's `host_peak_working_set_bytes` and its reported scope. These worker observations are lifetime peaks, can precede the profiled action and need not occur simultaneously. Do not add them together or treat either peak measure as a memory bound. Raw scan and operator counters remain in each original client artifact. The runner does not measure native workspace, retained parent-buffer bytes or actual compressed bytes transferred separately.

## Two-client results on December 23

**Keep reader defaults unchanged.** With four readers at SF 1 Q18 finished warm actions faster in both orders, but the highest sampled tree RSS during overlap rose 73.6 MiB. The increase also appeared in the first pass. Check retained Arrow buffers and native workspace separately before increasing batch sizes. At eight readers the direction of the Q18 memory change reversed. The absolute peak remained higher than with four.

Q17 at eight readers used 36.8% fewer physical batches than the prior wheel and both warm comparisons improved. Its first action averaged 177.5 ms longer. Within the candidate wheel at SF 1, eight readers saved only 15.6 ms warm over one while mean profiled worker CPU rose 27.9%. The four-reader direction changed between pairs. At SF 0.25 the single-reader Q18 control slowed down in both orders with unchanged batch counts. These shared-host measurements need unchanged-wheel controls and a dedicated-host repeat before drawing throughput conclusions.

The earlier [physical batch comparison](pinned-decode-and-counts.md#q17) measured a single client. Here each client generated its own inputs and held a separate worker on four pinned CPUs. The two sets of physical cores were disjoint on one shared Threadripper 3970X. All reported comparisons used the same CPU placement, four execution lanes, four DuckDB threads per client, .NET 11.0.0 with no tiering overrides, Python 3.12.3, PyArrow 26.0.1 and DuckDB/dbgen 2.0.0.

Each pair below reads **prior / candidate**. The installed Linux x64 Release wheels were both 0.90.0.

- Prior `7f3f181`, matching engine `6b02c65`, SHA-256 `3eb724daebeeaed50fa374973f68029cf9b2fceb78451c35fde29653c61891d1`.
- Candidate `bfc8762`, matching engine `d6d68a1`, SHA-256 `6211312ad35d283dc61cb34c0bacd4c4ea01437d220236357017a0da0f0ad67a`.

Use the [sweep command](#run-the-sweep) with the driver at `a6eb0d2`. Each client ran Q17 then Q18, one session per query, three warm actions per session. At SF 0.25 we used 4, 1 and 8 readers in that order with two profile actions per session. At SF 1 use `--scale-factor 1 --profile-repeats 1`. We ran 4, 8, 1 and then 4 readers. The tables use the final four-reader measurement. The initial run coincided with local checkout and migration verification during one candidate pass. Its results are reported separately.

The two inputs contained 1,499,579 and 6,001,215 lineitem rows in 46 and 184 Snappy row groups. Their respective file SHA-256 digests were `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` and `43371cb98a443f06c3dc9eabd5e8167f7421ae2422795440d92f9b218e175017`. At each scale the comparator checked all input digests, SQL, typed ordered results, structural Arrow schemas and limits across clients, wheel orders and reader counts. All corresponding action windows overlapped. Every profile ended with zero tracked memory and spill and each synchronized session left its spill directory empty.

### Latency and CPU

Each time is in milliseconds. First actions include startup. Warm times average the four client-session medians per wheel. Paired changes compare the two clients' mean warm medians first in A1/B1 and then in A2/B2, relative to A in both cases. Worker CPU is the mean across separate profiles.

| SF | Query | Readers | First | Warm | Paired warm changes | CPU |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0.25 | Q17 | 1 | 379.3 / 368.7 | 209.9 / 204.6 | -11.0%, +5.3% | 220.8 / 215.6 |
| 0.25 | Q18 | 1 | 448.6 / 444.0 | 297.5 / 340.4 | +22.0%, +6.5% | 432.5 / 568.4 |
| 0.25 | Q17 | 4 | 383.5 / 371.6 | 231.9 / 224.8 | -6.6%, +2.6% | 319.2 / 380.8 |
| 0.25 | Q18 | 4 | 495.5 / 558.7 | 365.7 / 371.7 | +9.8%, -6.5% | 600.7 / 514.0 |
| 0.25 | Q17 | 8 | 384.6 / 379.3 | 215.9 / 212.0 | -11.0%, +8.7% | 426.3 / 355.4 |
| 0.25 | Q18 | 8 | 515.7 / 446.1 | 404.0 / 320.7 | -21.2%, -20.1% | 668.1 / 647.1 |
| 1 | Q17 | 1 | 1,181.0 / 1,049.8 | 993.5 / 968.4 | -12.1%, +6.9% | 1,062.8 / 1,115.3 |
| 1 | Q18 | 1 | 1,660.9 / 1,581.3 | 1,082.0 / 1,037.9 | -10.6%, +2.9% | 1,235.9 / 1,117.7 |
| 1 | Q17 | 4 | 1,690.3 / 1,945.7 | 1,243.2 / 1,246.6 | -27.8%, +35.4% | 1,594.8 / 1,566.9 |
| 1 | Q18 | 4 | 2,070.0 / 1,546.5 | 1,202.1 / 1,082.8 | -6.3%, -14.1% | 1,740.9 / 1,745.3 |
| 1 | Q17 | 8 | 1,160.8 / 1,338.3 | 1,156.7 / 952.8 | -9.8%, -25.0% | 1,433.8 / 1,426.8 |
| 1 | Q18 | 8 | 1,548.1 / 1,496.8 | 1,270.9 / 1,148.6 | +0.4%, -18.1% | 1,793.0 / 1,831.8 |

### Memory under concurrent load

All figures are MiB. Worker figures are the largest single lifetime peaks seen at profile boundaries. Tree figures use the largest observed sample during the intersection of matching actions. The supervisor also includes the coordinator and Python clients. Differences use the unrounded measurements.

| SF | Query | Readers | Worker | Tree | Worker change | Tree change |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0.25 | Q17 | 1 | 199.2 / 206.4 | 909.5 / 939.8 | +7.2 | +30.3 |
| 0.25 | Q18 | 1 | 199.2 / 194.8 | 922.6 / 916.5 | -4.4 | -6.1 |
| 0.25 | Q17 | 4 | 257.1 / 254.8 | 1,008.1 / 1,016.9 | -2.3 | +8.8 |
| 0.25 | Q18 | 4 | 261.2 / 269.0 | 1,043.6 / 1,047.0 | +7.8 | +3.4 |
| 0.25 | Q17 | 8 | 280.1 / 280.9 | 1,085.3 / 1,066.6 | +0.8 | -18.8 |
| 0.25 | Q18 | 8 | 291.1 / 309.3 | 1,105.7 / 1,142.4 | +18.2 | +36.7 |
| 1 | Q17 | 1 | 208.2 / 208.9 | 856.3 / 851.8 | +0.7 | -4.5 |
| 1 | Q18 | 1 | 234.7 / 234.3 | 898.4 / 892.6 | -0.4 | -5.7 |
| 1 | Q17 | 4 | 294.4 / 312.9 | 1,021.6 / 1,041.0 | +18.5 | +19.4 |
| 1 | Q18 | 4 | 336.4 / 407.1 | 1,114.4 / 1,188.0 | +70.6 | +73.6 |
| 1 | Q17 | 8 | 387.3 / 352.3 | 1,171.9 / 1,139.9 | -35.1 | -32.0 |
| 1 | Q18 | 8 | 456.5 / 405.6 | 1,340.9 / 1,258.5 | -50.9 | -82.4 |

Of 264 common action windows, 264 had at least one RSS sample. The requested sampling period was 100 ms. The largest observed gaps per invocation ranged from 527 to 1006 ms. The highest observed tree RSS including generation and verification was 1,884.2 MiB. Short peaks can go unobserved.

### Decoder and tracked resources

Batch counts are physical. The public batch size stayed at 8,192 rows. Allocation is the mean managed allocation of the worker per profile in MiB. GC is mean worker pause time in ms. State and spill are peak tracked MiB per query and agreed on both wheels.

| SF | Query | Readers | Batches | Allocation | GC | State | Spill |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 | Q17 | 1 | 375 / 375 | 39.0 / 39.0 | 6.8 / 6.2 | 29.9 | 0.0 |
| 0.25 | Q18 | 1 | 315 / 315 | 39.3 / 39.3 | 12.4 / 12.6 | 37.1 | 0.0 |
| 0.25 | Q17 | 4 | 375 / 375 | 39.3 / 39.3 | 7.1 / 7.9 | 29.9 | 0.0 |
| 0.25 | Q18 | 4 | 315 / 177 | 39.5 / 39.5 | 17.1 / 13.1 | 37.1 | 0.0 |
| 0.25 | Q17 | 8 | 375 / 375 | 39.3 / 39.3 | 7.5 / 8.3 | 29.9 | 0.0 |
| 0.25 | Q18 | 8 | 315 / 177 | 39.6 / 39.5 | 17.3 / 15.2 | 37.1 | 0.0 |
| 1 | Q17 | 1 | 1,491 / 1,491 | 72.6 / 72.7 | 33.6 / 44.1 | 35.4 | 0.0 |
| 1 | Q18 | 1 | 1,669 / 1,669 | 60.4 / 60.4 | 64.5 / 61.9 | 51.2 | 34.4 |
| 1 | Q17 | 4 | 1,491 / 942 | 73.8 / 73.7 | 54.9 / 52.1 | 35.4 | 0.0 |
| 1 | Q18 | 4 | 1,669 / 1,120 | 61.6 / 61.4 | 88.9 / 80.9 | 51.2 | 34.4 |
| 1 | Q17 | 8 | 1,491 / 942 | 73.8 / 73.8 | 46.0 / 44.0 | 35.4 | 0.0 |
| 1 | Q18 | 8 | 1,669 / 1,303 | 61.6 / 61.6 | 85.7 / 79.1 | 51.2 | 34.4 |

Q17 decoded 3,049,158 rows at SF 0.25 and 12,202,430 rows at SF 1. Q18 decoded 2,559,690 and 13,652,430. Under the [existing sizing rule](../../docs/operations.md#measure-parquet-pulls-and-waits), the largest SF 1 candidate batch for Q18 was 32,768 rows at four readers and 16,384 at eight. The row limit for a physical pull can fall as more reader slots share the same byte allowance.

The earlier SF 1 four-reader pass averaged 1,076.9 / 1,026.5 ms warm on Q17 and 1,206.2 / 1,131.6 ms on Q18. Its Q18 worker and tree observations rose from 307.0 to 345.5 MiB and 1,061.0 to 1,108.0 MiB. Keep that pass separate because of the local work noted above.
