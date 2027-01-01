# Native selective payload benchmark

This local executable compares two ways to read the five generated lineitem columns needed for Q8. It calls the C# [selective column reader](../../../src/RePark/Storage/Parquet/ParquetSelectedColumn.cs) directly. It does not modify the engine or register a query option.

Use an immutable, locally generated TPC-H directory containing `part.parquet` and `lineitem.parquet`. This experiment expects the flat schema produced by [the benchmark generator](../tpch.py). It loads the matching part IDs once, before timing. The ordinary engine scan supplies an ordered reference containing every selected row, its physical position, three integer keys and both exact unscaled decimal values.

Each timed pass opens one or four independent native readers over contiguous ranges of row groups. Each reader processes 8,192-row batches. A gap of zero reads all projected columns before gathering. Gaps 32 and 256 read part keys first, then skip to selected ranges of the four remaining columns. Adjacent positions up to the stated distance share a read range. The selection must preserve nulls, values, order and positions for every group, including groups with no matches. All modes run once before sampling, then rotate and reverse through twelve rounds.

The JSON lines contain elapsed time, process CPU, process-wide managed allocation, selected rows, skipped payload values and the sum of the readers' peak scratch reservations. Timing includes opening readers, selecting rows, gathering, verifying output and disposal. Scratch excludes output, the reference, resident key set and native memory. Skipped values count logical positions across four columns. Native decoders may still traverse those pages. This isolates decoding and leaves out production queueing, build cost, join expansion and aggregation.

The payload counters separate successful native `ReadCalls` and `SkipCalls` from `DecodedValues` and `SkippedValues`. The latter count positions across all four payload columns. Decoded values include coalesced gaps and nulls. Skipped values include unread suffixes even when there was no call to skip them. The ordinary Arrow mode emits zeros for all four counters. One reader can reuse a single physical scratch buffer across columns and groups. See the [comparison with full Q8 execution](../selective-join-payloads.md#decoder-controls).

## Run locally

Use the [RAM-backed setup](../ram-backed-analytical-checks.md#reproduce-safely-on-linux) from a private checkout copy in executable tmpfs. Set `A` to the installed benchmark interpreter, adjust the CPU list for the machine and make the cached NuGet packages available inside the loopback-only wrapper. The executable uses the same friend assembly name as the other native benchmark and builds into its own directory. It is outside the release solution.

```bash
project=tools/benchmarks/selective_payload_native
packages="${NUGET_PACKAGES:-$HOME/.nuget/packages}"
run_checked restore env NUGET_PACKAGES="$packages" dotnet restore "$project" --locked-mode
run_checked build env NUGET_PACKAGES="$packages" dotnet build "$project" -c Release --no-restore
run_checked generate "$A" - "$scratch" <<'PY'
from pathlib import Path
import sys
from tools.benchmarks.tpch import generate

for scale in (0.1, 0.25):
    root = Path(sys.argv[1]) / str(scale)
    root.mkdir()
    print(generate(root, scale, ["lineitem", "part"])[0])
PY
for scale in 0.1 0.25; do
    run_checked "payload-$scale" taskset -c 20-23 dotnet \
        "$project/bin/Release/net11.0/RePark.Tests.dll" "$scratch/$scale" \
        > "$scratch/payload-$scale.jsonl"
done
```
