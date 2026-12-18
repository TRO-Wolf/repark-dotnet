# Repeated decimal sums and mixed sort keys

**Decision.** Keep both changes. The [previous study](short-aggregate-windows.md) left two questions open. Could Q15 avoid its second supplier reduction? Could Q16 spend less time sorting distinct pairs and final results? On generated inputs, Q15 eliminated one reduction and Q16 spent less time in the distinct aggregation. The final sort alone did not consistently improve.

## What changed

- **Q15.** Each branch reads the same filtered Parquet file and computes the same exact sum per supplier. The new [query-local reuse path](../../docs/architecture.md#repeated-grouped-decimal-sums) copies completed groups into bounded Arrow pages. Every consumer must agree on the input, projection, keys and metrics. The ordinary reduction handles incomplete scans, mismatches and quota refusal. At SF 0.1 the engine processed 22,830 qualifying rows once instead of twice. It replayed 1,000 supplier totals. At SF 0.25 those counts were 57,077 and 2,500.
- **Q16.** The spill-capable reducer and final sort both compare boxed values. [The comparator](../../src/QEngine/Operators/Sort/StatefulSort.cs) now checks matching Int64, string and Int32 pairs directly. Other types use the general comparator. The existing null placement, UTF-8 scalar ordering, sort direction and tie-breaking rules still apply.

## Paired measurements

M is main. A is the previous draft containing both short windows and adjacent distinct key comparisons. B adds only the comparator to A. C adds the grouped result cache to B. All entries are warm or cold medians in milliseconds. Each pair compares independent invocations in opposite orders. The change column pools all warm observations for each build. A/A uses the same installed wheel on both sides.

| Builds | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Busiest sibling |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A/A | 0.1 | 15 | 48.04 → 47.99 | -0.1% | -2.3% | +3.9% | 218.75 → 223.10 | 24.1% |
| A/A | 0.1 | 16 | 73.67 → 74.33 | +0.9% | +2.0% | +0.7% | 234.01 → 229.05 | 24.1% |
| A/B | 0.1 | 16 | 73.45 → 65.97 | -10.2% | -12.4% | -8.4% | 227.26 → 223.76 | 12.7% |
| A/C | 0.1 | 15 | 47.93 → 44.39 | -7.4% | -7.1% | -9.2% | 219.03 → 213.27 | 14.7% |
| A/C | 0.1 | 16 | 75.92 → 65.11 | -14.2% | -17.0% | -11.4% | 227.07 → 220.33 | 14.7% |
| A/C | 0.25 | 15 | 95.33 → 82.71 | -13.2% | -16.5% | -5.0% | 274.37 → 265.44 | 11.3% |
| A/C | 0.25 | 16 | 193.91 → 157.56 | -18.7% | -21.2% | -16.0% | 340.27 → 320.82 | 11.3% |
| M/C | 0.1 | 15 | 50.47 → 41.32 | -18.1% | -17.3% | -18.1% | 220.77 → 213.59 | 7.2% |
| M/C | 0.1 | 16 | 76.99 → 65.74 | -14.6% | -13.1% | -13.7% | 232.56 → 220.33 | 7.2% |
| M/C | 0.25 | 15 | 99.29 → 83.72 | -15.7% | -13.8% | -10.5% | 285.56 → 260.06 | 9.3% |
| M/C | 0.25 | 16 | 210.08 → 159.40 | -24.1% | -23.2% | -25.4% | 344.41 → 319.16 | 9.3% |

Against main, the full PR reduced Q15 allocations from 5.12 to 3.92 MB at SF 0.1 and from 12.76 to 9.64 MB at SF 0.25. Q16 fell from 13.24 to 10.97 MB and from 32.64 to 26.93 MB. The Q16 worker peak increased by 6.14 and 6.36 MiB respectively. These comparisons include the earlier window and distinct changes. A/C measures the incremental work in this study.

The following profiles ran separately from the timed samples. The first pull and Python conversion columns are phase medians. Allocation and GC pauses cover the worker. Peak working set includes memory outside the query budget. Tracked state and the working set are in MiB. No profiled Q15 or Q16 invocation wrote spill bytes with the spill directory enabled.

| A → C | First pull ms | Python ms | Allocated MB | GC pause ms | Tracked peak | Worker peak |
| --- | --- | --- | --- | --- | --- | --- |
| Q15 SF 0.1 | 47.45 → 43.90 | 0.08 → 0.08 | 4.84 → 3.94 | 7.88 → 6.04 | 18.08 → 18.10 | 166.80 → 174.70 |
| Q15 SF 0.25 | 94.90 → 82.29 | 0.07 → 0.08 | 12.06 → 9.62 | 12.23 → 14.95 | 20.37 → 20.42 | 186.89 → 185.54 |
| Q16 SF 0.1 | 71.88 → 62.72 | 1.59 → 1.20 | 10.97 → 10.95 | 7.19 → 8.12 | 5.00 → 5.00 | 127.91 → 129.63 |
| Q16 SF 0.25 | 187.05 → 151.68 | 3.06 → 2.99 | 26.90 → 26.93 | 15.48 → 20.81 | 11.74 → 11.74 | 153.06 → 165.52 |

The maximum sampled RSS of the entire harness process tree was 566.0 MiB at SF 0.1 and 641.4 MiB at SF 0.25 in the A/C comparisons. This includes the reference engine and data generation. Q15 reduced worker allocation at both scales. Retaining the result added 0.02 and 0.05 MiB to tracked peak state.

The comparator-only test of Q16 reduced median exclusive time in the distinct aggregation from 35.86 to 30.10 ms and in the final sort from 10.99 to 9.81 ms. In A/C at SF 0.1, distinct aggregation fell from 35.98 to 29.87 ms and final sort fell from 11.06 to 9.77 ms for 2,762 output rows. At SF 0.25, distinct aggregation fell from 172.66 to 137.41 ms, while the final sort of 6,451 rows rose from 17.73 to 28.34 ms. The same C wheel recorded 12.68 ms for the larger final sort in M/C. There were only two profiles per build in each comparison and one of the larger A profiles recorded 425 ms of worker CPU. Treat these exclusive times as diagnostics. Isolate row copying and output construction on a dedicated host before drawing conclusions about the larger sort.

## Regression checks

Both builds matched DuckDB on all 22 queries in both modes. These SF 0.1 comparisons used two runs per invocation and overlapped other local checks on separate cores. The table shows pooled warm medians in ms and the change in each order. Enabling spill permits the operator to spill when needed. Disabling spill also changes operator selection.

| Query | Spill enabled A → C | Change | Pairs | Spill disabled A → C | Change | Pairs |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 223.39 → 202.53 | -9.3% | -9.3% / -15.0% | 75.38 → 78.76 | +4.5% | +8.2% / +1.4% |
| 2 | 72.23 → 70.41 | -2.5% | +1.2% / -2.8% | 28.16 → 31.02 | +10.1% | +8.2% / +9.4% |
| 3 | 89.86 → 82.04 | -8.7% | -7.9% / -5.5% | 61.46 → 60.06 | -2.3% | -6.8% / +6.9% |
| 4 | 48.03 → 41.59 | -13.4% | -16.2% / -11.6% | 28.32 → 30.36 | +7.2% | +21.4% / -4.9% |
| 5 | 112.26 → 107.48 | -4.3% | -1.8% / +0.4% | 75.07 → 71.12 | -5.3% | +21.9% / -14.5% |
| 6 | 38.32 → 36.91 | -3.7% | -8.6% / -9.1% | 41.87 → 36.02 | -14.0% | -6.6% / -16.9% |
| 7 | 81.18 → 81.10 | -0.1% | +1.5% / +2.1% | 64.52 → 68.05 | +5.5% | +6.4% / +5.5% |
| 8 | 99.08 → 99.62 | +0.5% | +3.4% / +14.1% | 79.22 → 85.12 | +7.5% | -10.0% / +16.2% |
| 9 | 236.28 → 204.34 | -13.5% | +3.7% / -14.5% | 165.23 → 153.64 | -7.0% | -1.9% / +0.0% |
| 10 | 191.08 → 187.02 | -2.1% | +2.0% / -3.3% | 100.18 → 120.29 | +20.1% | +24.1% / +13.6% |
| 11 | 43.99 → 43.50 | -1.1% | +1.0% / -1.1% | 35.13 → 34.40 | -2.1% | -0.4% / -0.4% |
| 12 | 62.22 → 65.36 | +5.0% | +19.8% / -11.8% | 69.05 → 67.42 | -2.4% | -7.5% / +0.5% |
| 13 | 72.82 → 71.93 | -1.2% | -2.4% / +3.5% | 69.05 → 68.55 | -0.7% | -4.2% / -0.8% |
| 14 | 82.11 → 83.25 | +1.4% | +4.5% / -2.0% | 49.72 → 58.37 | +17.4% | +18.2% / +17.5% |
| 15 | 47.94 → 43.30 | -9.7% | -11.7% / -3.3% | 44.09 → 42.55 | -3.5% | -8.1% / +3.6% |
| 16 | 73.26 → 65.60 | -10.5% | -14.4% / -8.4% | 36.07 → 35.30 | -2.1% | -2.3% / -2.3% |
| 17 | 220.40 → 207.29 | -5.9% | -6.7% / +1.4% | 117.53 → 109.45 | -6.9% | -6.8% / -14.1% |
| 18 | 153.42 → 150.91 | -1.6% | -10.6% / +0.7% | 83.48 → 83.52 | +0.0% | +0.9% / -0.7% |
| 19 | 61.23 → 63.69 | +4.0% | -4.6% / +21.3% | 66.98 → 61.22 | -8.6% | -0.3% / -6.1% |
| 20 | 111.28 → 103.44 | -7.0% | -7.0% / -3.0% | 73.34 → 77.70 | +5.9% | +5.9% / -1.1% |
| 21 | 187.61 → 196.13 | +4.5% | +6.6% / -4.3% | 159.95 → 156.09 | -2.4% | +2.3% / -2.4% |
| 22 | 49.43 → 46.32 | -6.3% | +5.2% / -14.6% | 42.84 → 40.18 | -6.2% | -4.7% / -7.3% |

The sum of warm medians was 2,357.43 → 2,253.78 ms (-4.4%) with spill enabled and 1,566.63 → 1,569.18 ms (+0.2%) with spill disabled. The largest individual increases were Q12 (+5.0%) and Q10 (+20.1%) respectively. The first pass included other verification on the machine. We repeated the following queries after local tests finished, reversing the build order and using five runs per invocation.

| Mode | Query | A → C warm ms | Change | Pairs |
| --- | --- | --- | --- | --- |
| Spill enabled | 8 | 95.25 → 94.95 | -0.3% | -3.9% / +0.1% |
| Spill enabled | 12 | 55.92 → 59.00 | +5.5% | +11.3% / +3.8% |
| Spill enabled | 19 | 59.17 → 59.88 | +1.2% | +4.2% / +1.5% |
| Spill enabled | 21 | 196.09 → 183.47 | -6.4% | -7.7% / -4.6% |
| Spill disabled | 1 | 72.55 → 76.34 | +5.2% | +8.7% / +1.9% |
| Spill disabled | 2 | 28.60 → 29.07 | +1.6% | +5.9% / +0.5% |
| Spill disabled | 7 | 60.20 → 60.24 | +0.1% | +3.7% / -7.0% |
| Spill disabled | 8 | 78.90 → 81.37 | +3.1% | +7.4% / -0.8% |
| Spill disabled | 10 | 99.05 → 98.78 | -0.3% | +9.8% / -9.8% |
| Spill disabled | 14 | 48.15 → 47.70 | -0.9% | +1.9% / -2.1% |
| Spill disabled | 15 | 38.10 → 41.72 | +9.5% | +14.8% / +4.5% |
| Spill disabled | 16 | 35.76 → 35.07 | -1.9% | -2.1% / -1.7% |

The initial Q10 and Q14 increases with spill disabled disappeared on this repeat. Q1 and Q2 were slower in both orders. Q15 used fewer worker allocations (4.10 → 3.35 MB) and less CPU time (58.19 → 53.07 ms) with spill disabled, yet its elapsed time increased in both orders.

### Checking repeatability

We reran Q12 and Q19 separately from the rest of the suite. Neither query replayed grouped sums. Q12 spent under 0.1 ms in its final sort in the first repeat. Scan time varied considerably even on the same build. In a separate memory-only series on a second set of cores, Q15 ran first, followed by Q1 and Q2. Each series began with the same A wheel in both positions.

| Mode | Query | A/A warm ms | Change | Pairs | A/C warm ms | Change | Pairs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Spill enabled | 12 | 56.22 → 57.06 | +1.5% | -7.5% / +5.6% | 58.51 → 56.02 | -4.3% | -6.0% / -1.2% |
| Spill enabled | 19 | 61.78 → 61.45 | -0.5% | +1.3% / -6.7% | 62.49 → 63.08 | +0.9% | -0.1% / +1.1% |
| Spill disabled | 15 | 36.68 → 37.32 | +1.8% | -1.4% / +6.6% | 40.80 → 37.33 | -8.5% | -6.4% / -8.6% |
| Spill disabled | 1 | 69.58 → 69.88 | +0.4% | +3.4% / -1.3% | 67.17 → 67.30 | +0.2% | -4.8% / +11.5% |
| Spill disabled | 2 | 27.94 → 27.70 | -0.8% | +3.7% / -7.0% | 27.17 → 27.84 | +2.5% | +1.6% / +0.6% |

The second spill-enabled check reversed the Q12 slowdown. The Q19 changes were smaller than the differences between unchanged runs. Without spill, Q15 ran faster in both orders on the second set of cores. It replayed all 1,000 sums and allocation fell from 4.05 to 3.30 MB. Keep bounded reuse in both modes. The memory-only elapsed time still depends on the run and core selection. Q1 changed direction across orders. Q2 was slower in both orders across all three memory-only comparisons. The final increase was 0.67 ms and the unchanged control moved more in each order. Keep Q2 on the regression list and check it on a dedicated host before attributing the difference to the change.

## Correctness and reproducibility

Local verification passed 3,015 .NET tests and 2,201 installed Python tests, Ruff, formatting, mypy, the revenue example and ordered merge recovery. The [native tests](../../tests/QEngine.Tests/ParquetAggregateReuseTests.cs) cover cancellation while producing and replaying results, concurrent executions with input replacement, quota refusal, reclamation and decimal overflow. The [SQL tests](../../tests/aggregates/test_parquet_aggregate_reuse.py) compare schemas, nulls, expressions, predicates, input replacement across actions, pruned scans and early limits. The [ordering tests](../../tests/aggregates/test_presorted_runs.py) cover mixed keys, Unicode scalar values, integer extremes, nulls, ties, spill and top-k.

Use the [installed-wheel procedure](filtered-parquet-reads.md#reproduce). An independent rebuild of C gave the same wheel and CycloneDX inventory byte for byte. All four are QEngine 0.88.0 Release wheels for Linux x86-64. The measurements used .NET 11, Python 3.12, PyArrow 26.0.1, DuckDB and duckdb-extension-tpch 2.0.0 on a shared Threadripper 3970X. Each query had a 256 MiB memory limit, 1,000,000 state rows and a 1 GiB spill limit. The guard monitored available RAM and free disk. Tests used generated files in loopback-only network namespaces.

| Build | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| M | `daaad1498d16aa59a38225e0dba3e73a7ce5812f` | `44e9211b09793ecb2e3b322869d0b00470c232d952136aef531f4774cc5f6b11` |
| A | `6b11255d575d519e228c86c03397d7315ea90999` | `980f284a2bee7f4af795bbb4b2a584ad83ad0acfae0bf48a66b55772c321dc62` |
| B | `028344a51eb15f1c6f09f423bbd12c449a80dead` | `7babf4a82b59e37c99fc5533abaad9f0d74189bf56a1e4b5e3edb8e7982be9ef` |
| C | `643dcfdd7a4cd6b4200a3ab39153fda32726c210` | `9d29f437c203a0f567ecc62a79ee68b61a38e4713905ac7311637b9f9e9a69f5` |

At SF 0.1 the line item file had 600,572 rows in 19 row groups and SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. At SF 0.25 it had 1,499,579 rows in 46 groups and SHA-256 `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda`. Compare all input hashes and controls with [the report tool](compare-tpch.md).

Run from C with `M`, `A`, `B` and `C` set to the absolute paths of the installed Python interpreters. Use four distinct physical cores. The example reproduces A/C at SF 0.1. Each sample executes a cold and a warm query in a fresh session.

```bash
set -eu
out=$(mktemp -d)
run_query_pair() {
  local label=$1 py=$2 scale=$3 runs=$4
  shift 4
  DOTNET_PROCESSOR_COUNT=4 python3 scripts/ci/watch_resources.py \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 --report "$out/$label-guard.json" -- \
    scripts/iceberg/offline.sh env DOTNET_ROOT="$DOTNET_ROOT" \
    ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 taskset -c 26,18,21,10 \
    "$py" -I tools/benchmarks/tpch.py --scale-factor "$scale" --runs "$runs" \
    --duckdb-threads 4 --phase-timings --execution-parallelism 4 \
    --parquet-parallelism 4 --output "$out/$label.json" "$@"
}
run_query_pair a1 "$A" 0.1 8 --queries 15,16
run_query_pair c1 "$C" 0.1 8 --queries 15,16
run_query_pair c2 "$C" 0.1 8 --queries 15,16
run_query_pair a2 "$A" 0.1 8 --queries 15,16
for i in 1 2; do
  python3 tools/benchmarks/compare_tpch.py "$out/a$i.json" "$out/c$i.json"
done
```

Each series uses a fresh output directory. In the same order, substitute A for both wheels for the control with five runs, and B for C for Q16 alone with eight runs. Use the reverse build order CAAC with six runs for SF 0.25. For main use CMMC at SF 0.1 and MCCM at SF 0.25 with six runs each. For all 22 queries omit `--queries` and use two runs at SF 0.1 in ACCA order, then CAAC with `--no-spill`. Repeat the spill-enabled cases with `--queries 8,12,19,21` in CAAC order and the memory-only cases with `--queries 1,2,7,8,10,14,15,16 --no-spill` in ACCA order with five runs each.

For the last set of controls run `--queries 12,19 --runs 8` with the spill directory enabled in CAAC order using A for both builds, followed by ACCA with A and C. Switch the affinity to 16,24,22,25 and run `--queries 15,1,2 --runs 7 --no-spill` in ACCA order with the unchanged A wheel, then CAAC with A and C.
