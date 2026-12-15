# Native Iceberg MERGE phases

This disposable-table benchmark complements `../iceberg_merge_probes.py`. `--kind merge` times the native eager SQL MERGE, then verifies every current and pinned historical row. `--kind probes` separates source construction from target probing, verifies matched flags and ordered unmatched replay, and checks query memory/spill peaks and complete account/file cleanup. Both use 32,768 source rows by default, composite keys, 1,024-row target windows, and the same four-key repeated or distinct target distribution.

Build and run from the repository root after restoring dependencies:

```bash
dotnet build tools/benchmarks/iceberg_merge_native/iceberg_merge_native.csproj -c Release
scripts/iceberg/offline.sh dotnet tools/benchmarks/iceberg_merge_native/bin/Release/net11.0/QEngine.Tests.dll \
  --kind merge --pattern repeated --profile
```

The benchmark uses the `QEngine.Tests` assembly name to access the existing internal spill counters; it is not part of the test suite. Set `-p:EngineProject=/absolute/checkout/src/QEngine/QEngine.csproj` and a separate `--artifacts-path` to build against another checkout. Use separate output directories for the two builds.

`--profile` attaches a `MeterListener` only for the measured operation. The `QEngine.Iceberg.Merge` meter reports source-index construction, target/output execution, target probe windows, actual matched-transaction commits, and SQLite lookup/mark/commit counts. `QEngine.Iceberg.Write` reports writer phases, including data file sync, promotion, manifest creation, directory sync and catalog publication where the engine supports those phases. Durations are inclusive: probe windows and matched commits are inside target/output; native MERGE phases are inside writer stage; promotion/manifest/directory-sync/publication are inside commit. Subtract inclusive phases only within a trial; sums of separate medians need not reconcile. Timers run at source/window/transaction boundaries, with no per-row clocks.

Run at least six fresh-process, alternating trials under the offline resource supervisor:

```bash
python tools/benchmarks/iceberg_merge_native/compare.py \
  --control /absolute/control/QEngine.Tests.dll \
  --candidate /absolute/candidate/QEngine.Tests.dll \
  --dotnet /absolute/dotnet --output-dir /new/evidence-directory --samples 6 --profile
```

The runner pins each process to CPUs 8–11 by default (`--cpus` changes this), reserves 16 GiB available RAM and 20 GiB disk headroom, and retains per-trial JSON, logs, and resource reports. Omit `--profile` for a timing control. `--kind probes --pattern distinct --candidate-matched` runs the same indexed lookups against initially unmatched control rows and already-matched candidate rows. Comparing `probe_seconds` estimates matched-write overhead while preserving SELECT and payload decoding; it is an intervention on the synthetic input, not an engine speedup. `--matched` sets flags in both probe variants.

Setup, verification and final unmatched replay are excluded from the timers. Local filesystem and OS caches remain active. These measurements do not describe cold remote storage or production datasets.


## Bounded insert-window experiment

The private `MergeSpill.InsertReconciliationRows` constant selects the production default.
`build_windows.py` snapshots the same native and Python sources twice, substitutes W=1 and
W=256 only in that constant, records source hashes, and runs the ordinary wheel packager.
It works from either shipped default. No engine or Python runtime configuration is added.
Use a Python environment with the wheel build dependencies and a locally restored .NET SDK:

```bash
uv run --no-project --python 3.12 --with build==1.6.1 python \
  tools/benchmarks/iceberg_merge_native/build_windows.py --dotnet "$PWD/.tools/dotnet/dotnet" \
  --output-dir "$PWD/.tools/ice83/spill-experiment/snapshots"
uv venv --python 3.12 .tools/ice83/spill-experiment/w1-env
uv venv --python 3.12 .tools/ice83/spill-experiment/w256-env
uv pip install --python .tools/ice83/spill-experiment/w1-env/bin/python \
  .tools/ice83/spill-experiment/snapshots/w1-wheel/*.whl
uv pip install --python .tools/ice83/spill-experiment/w256-env/bin/python \
  .tools/ice83/spill-experiment/snapshots/w256-wheel/*.whl
python tools/benchmarks/iceberg_merge_native/compare_windows.py \
  --control-python "$PWD/.tools/ice83/spill-experiment/w1-env/bin/python" \
  --candidate-python "$PWD/.tools/ice83/spill-experiment/w256-env/bin/python" \
  --output-dir "$PWD/.tools/ice83/spill-experiment/installed-comparison" --samples 6
```

Use new output directories for another run. The runner rejects identical native binaries,
different Python payloads, different package versions or native file sets, and unexpected
INSERT/page-count counts. The qualified comparison uses exactly 32,768 rows: both variants
perform 32,768 INSERTs; W=1 reads `page_count` 32,770 times and W=256 reads it 194 times.
These are accounting query calls, not filesystem read calls or bytes. The count includes DDL
and the insert-transaction commit. The 64 resident rows migrate with per-row reconciliation;
subsequent inserts share windows only during synchronous consumption of each source batch.

Six balanced pairs reverse distribution, variant and engine order. Each pair includes ordinary
spilled SQL, profiled spilled SQL and ordinary resident SQL, in fresh installed Python processes.
Every sample validates all current and historical rows and empty spill scratch. The supervisor
uses CPUs 8–11 and requires 16 GiB available RAM and 20 GiB disk headroom. The predeclared
adoption gate is at least 10% lower median source-index time in **both** distributions, with no
more than 3% higher ordinary spilled SQL median in either distribution. Resident SQL is a
control for variation outside the source spill path. Inclusive profiler intervals are compared
individually; they do not sum to the SQL call duration.

For the direct native probe, `--insert-window 1` or `--insert-window 256` is an internal harness
control available only with `--kind probes`; both use the same implementation. The normal
`--kind merge` path uses the compiled production default. `--mode memory` supplies a native
resident control. The INSERT and page-count counters are also exposed by the existing opt-in
MERGE phase capture, aggregated at spill disposal, without per-row diagnostic callbacks.

### 0.83 installed-wheel decision

The W=256 candidate passed the predeclared gate and became the private production default.
The comparison used two freshly built 0.83.0 wheels from identical source snapshots with only
that constant changed. Native executable bytes differed; Python payloads, interpreter version,
package version and native file sets matched. Six balanced pairs per distribution and variant
produced 72 fresh processes, including the resident controls. All samples verified current rows,
pinned historical rows and empty scratch.

| Median interval, W=1 → W=256 | Repeated keys | Distinct keys |
| --- | ---: | ---: |
| Ordinary installed spilled SQL | 1,097.429 → 963.975 ms (−12.16%) | 1,501.201 → 1,391.887 ms (−7.28%) |
| Profiled source-index construction | 396.306 → 285.500 ms (−27.96%) | 407.010 → 281.100 ms (−30.94%) |
| Profiled installed spilled SQL | 1,045.529 → 956.434 ms (−8.52%) | 1,532.536 → 1,395.580 ms (−8.94%) |
| Ordinary installed resident SQL | 642.417 → 647.998 ms (+0.87%) | 638.166 → 619.732 ms (−2.89%) |

Every profiled source issued 32,768 INSERTs. Page-count queries fell from 32,770 to 194.
The minimum observed available RAM was 86.62 GiB and free disk was 426.63 GiB, above the
16/20 GiB reserves. The raw source manifest, wheel checksums, per-trial logs, phase reports,
resource samples and summary are retained locally under
`.tools/ice83/spill-experiment/{snapshots,installed-comparison}`. These fixture and host timings
qualify this bounded accounting change; the resident variation and inclusive timing boundaries
limit conclusions about other workloads or profiler overhead.

The experimental wheel SHA-256 values were
`d5361652a0801c13af73ef99c85bb8461d45f6d62cf2f743ea063714e668d88d` (W=1) and
`11757dbd83e27c9049eeefe3fd5df0841271b950c3f14b296566520e7285f990` (W=256).
They identify the paired experiment, not the separately reproduced release wheel.

A separate six-pair native comparison used the same source snapshots and CPUs 8–11.
Both the complete eager MERGE and direct source/probe harness passed all verification and
cleanup checks in 48 supervised processes. Its independent interval medians were:

| Native median, W=1 → W=256 | Repeated keys | Distinct keys |
| --- | ---: | ---: |
| Eager MERGE | 1,265.128 → 1,126.314 ms (−10.97%) | 1,853.081 → 1,693.052 ms (−8.64%) |
| MERGE source-index construction | 584.273 → 452.114 ms (−22.62%) | 597.013 → 437.420 ms (−26.73%) |
| Direct source inserts and seal | 441.214 → 314.813 ms (−28.65%) | 449.583 → 320.650 ms (−28.68%) |
| Direct target probes and marks | 83.208 → 83.292 ms (+0.10%) | 553.607 → 578.806 ms (+4.55%) |

Complete MERGE had the same 32,770 → 194 page-count totals as the installed trial. The direct
harness starts spilled, so it has no resident migration: its count fell from 32,770 to 130.
All sources still issued 32,768 INSERTs. Probe phases changed little for repeated keys and
rose for distinct keys; the change concerns source construction. Raw native evidence is in
`.tools/ice83/spill-experiment/native-comparison`.
