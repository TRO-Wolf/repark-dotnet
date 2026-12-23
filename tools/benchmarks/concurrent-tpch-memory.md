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
    --mode concurrent --baseline "$A" --candidate "$B" \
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
