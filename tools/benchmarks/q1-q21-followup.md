# Q1 and Q21 performance follow-up for 0.90

**Keep both C# changes.** On the same generated SF 0.1 files, cold Q1 fell from 309.8 to 245.6 ms and warm Q21 fell from 169.9 to 139.3 ms. Both beat the preceding 0.90 candidate in each execution order. All 22 queries matched the DuckDB reference in all four full runs. The sum of the per-query warm medians fell 4.4% (1,653.6 to 1,580.7 ms). The cold sum fell 0.9% (5,129.0 to 5,084.4 ms).

The [initial session and Q20 study](q20-pair-groups.md) found regressions on cold Q1 and warm Q21. The goal was to recover both without changing the SQL, typed results, state limits or spill policy. The new medians are also below the earlier 0.89 results in that study. This is a local single-thread comparison. Larger data, concurrent queries and spill require separate qualification.

## Isolation

We tested combinations of the Python and .NET components of the two [original builds](q20-pair-groups.md#reproduce-the-measurements) before changing either operator. The two mixed installations used temporary copies of the environments with only the bundled `_bin/QEngine.Cli` exchanged. These were diagnostic runs. The comparisons below use intact wheels.

| Python | .NET | Cold Q1 ms | Warm Q1 ms | Cold Q21 ms | Warm Q21 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 0.89 | 0.89 | 297.77 | 156.28 | 323.28 | 165.18 |
| 0.89 | initial 0.90 | 314.86 | 154.00 | 324.62 | 164.62 |
| initial 0.90 | initial 0.90 | 311.59 | 152.37 | 333.20 | 175.21 |
| initial 0.90 | 0.89 | 295.91 | 156.54 | 319.88 | 162.18 |

The run order followed the table, then reversed. Each run used `--queries 1,21 --runs 5`. Cold Q1 tracked the .NET component. The mixed Q21 results did not identify a single cause. Prior profiling located most of Q1's work inside the scan pipeline and much of Q21's inside two distinct-count operators. We optimized those operations. The measurements cannot attribute the original slowdown to a particular line of code.

## How the work changed

**Q1.** Two expressions calculated the same net amount. The [adjusted product evaluator](../../src/QEngine/Expressions/ScalarExpression.AdjustedProduct.cs) can now read an earlier computed argument at identical selected positions. It binds eligible decimal products without compiling a pair of nullable and non-null delegates for each expression. In both candidate profiles Q1 evaluated 1,183,712 adjusted products and reused 591,856 values. The arrays for both aggregate arguments still exist. The [tests](../../tests/aggregates/test_filtered_decimal_products.py) exercise nulls on both sides, full-width inputs, scale reduction, rejected overflow and selected errors. [Native tests](../../tests/QEngine.Tests/CompactStringGroupingTests.cs) check reversed metric order, slices and counters.

**Q21.** The [resident integer reducer](../../src/QEngine/Operators/Distinct/DistinctCount.ClusteredHash.cs) deduplicates up to 16 adjacent entries at the start of a new group in a null-free batch, reserves their usual budget together when possible and retains the values for later lookups. The link layout now uses 16 bytes per value, down from 24. Each build processed 980,381 rows and counted 978,720 distinct tuples across four range segments. [Tests](../../tests/aggregates/test_resident_groups.py) cover late disorder, signed extremes, duplicate nulls, promotion, reversed keys and quota failures.

Only Q1 used the adjusted product and only Q21 used the resident clustered distinct count in these runs. See the [dispatch and fallback rules](../../docs/architecture.md#filtered-scans). Q20 retained its existing integer pair SUM.

## Measurements

A is the initial 0.90 wheel and B includes the two changes. Each full run recorded three cold and three warm samples per query. Statistics pool six samples per build per query. First pull and Arrow times start with construction of the lazy frame. Python conversion is the additional interval after Arrow assembly. The [harness](tpch.py) profiles separately after timing.

| Metric | Q1 A | Q1 B | Q21 A | Q21 B |
| --- | ---: | ---: | ---: | ---: |
| Warm run medians in pair order, ms | 152.74 / 153.46 | 99.27 / 101.49 | 174.85 / 168.84 | 138.64 / 139.90 |
| Cold run medians in pair order, ms | 310.54 / 308.99 | 240.94 / 246.46 | 340.04 / 331.52 | 311.20 / 314.87 |
| Warm range, ms | 152.04–162.35 | 99.00–108.74 | 162.35–175.08 | 136.70–142.53 |
| Warm sample standard deviation, ms | 3.89 | 3.71 | 4.80 | 2.04 |
| Cold range, ms | 308.50–318.99 | 234.15–254.43 | 326.78–341.00 | 308.47–324.90 |
| Median cold first pull, ms | 308.91 | 244.81 | 333.68 | 312.19 |
| Median warm first pull, ms | 152.76 | 99.49 | 169.54 | 138.94 |
| Median warm through Arrow, ms | 152.99 | 99.76 | 169.79 | 139.21 |
| Median warm Python conversion, ms | 0.134 | 0.130 | 0.075 | 0.070 |
| Root inclusive driving-thread allocation, MB | 20.05 | 20.02 | 83.69–83.70 | 70.85 |
| Managed allocation across the worker, MB | 20.07 | 20.05 | 83.70–83.71 | 70.85–70.86 |
| Managed bytes per input row | 33.42 | 33.38 | 85.38 | 72.27 |
| Peak tracked state, bytes | 37,336 | 37,336 | 88,491,136 | 88,491,136 |
| GC collections per profile, Gen 0 / 1 / 2 | 11 / 11 / 11 | 11 / 11 / 11 | 10–11 / 8 / 3–4 | 7–8 / 5–6 / 2–3 |
| GC pause increment, ms | 5.46–8.09 | 5.70–7.45 | 29.82–34.10 | 19.21–23.73 |
| Large object heap change, MB | 0 | 0 | 0 to +7.49 | −1.19 to +1.83 |

MB uses decimal units. Per-row figures divide the whole action's allocation by 600,572 source rows for Q1 and the combined distinct-count input for Q21. Q1 scan pipeline self time fell from 97.63–105.99 to 50.34–53.80 ms. Q21's two distinct-count stages together took 85.47–93.53 ms on A and 46.19–70.39 ms on B. Process-tree peak RSS across the entire benchmark, including data generation and DuckDB, was 563.2–563.6 MiB on A and 563.4–564.0 MiB on B. Two profiles per build are insufficient to infer steady-state GC or process memory requirements. No query spilled or left outstanding tracked memory.

## All 22 queries

Positive changes indicate slower execution. Percentages use unrounded medians.

| Query | A warm ms | B warm ms | Change | A cold ms | B cold ms | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 153.1 | 99.9 | -34.8% | 309.8 | 245.6 | -20.7% |
| 2 | 26.8 | 28.1 | +4.9% | 181.7 | 188.7 | +3.9% |
| 3 | 60.2 | 60.8 | +1.0% | 229.2 | 233.3 | +1.8% |
| 4 | 28.9 | 29.1 | +0.6% | 180.1 | 176.2 | -2.2% |
| 5 | 64.4 | 64.6 | +0.4% | 231.4 | 234.6 | +1.4% |
| 6 | 34.9 | 34.5 | -1.0% | 170.5 | 174.3 | +2.2% |
| 7 | 59.1 | 58.9 | -0.3% | 230.0 | 229.2 | -0.4% |
| 8 | 74.0 | 73.7 | -0.4% | 243.0 | 245.3 | +1.0% |
| 9 | 150.8 | 152.0 | +0.8% | 293.7 | 302.1 | +2.9% |
| 10 | 115.6 | 113.7 | -1.6% | 281.2 | 279.1 | -0.8% |
| 11 | 31.8 | 31.7 | -0.3% | 195.6 | 194.4 | -0.6% |
| 12 | 70.7 | 72.8 | +2.9% | 229.9 | 229.7 | -0.1% |
| 13 | 106.0 | 107.4 | +1.3% | 242.3 | 238.3 | -1.6% |
| 14 | 47.4 | 46.4 | -2.1% | 201.7 | 203.6 | +1.0% |
| 15 | 40.4 | 40.4 | 0.0% | 206.0 | 211.0 | +2.4% |
| 16 | 44.8 | 45.4 | +1.3% | 197.4 | 201.0 | +1.8% |
| 17 | 99.1 | 100.6 | +1.5% | 251.1 | 257.7 | +2.6% |
| 18 | 78.6 | 84.8 | +7.9% | 245.4 | 250.9 | +2.2% |
| 19 | 82.2 | 81.3 | -1.1% | 243.0 | 239.6 | -1.4% |
| 20 | 73.7 | 74.2 | +0.7% | 246.9 | 247.1 | +0.1% |
| 21 | 169.9 | 139.3 | -18.0% | 334.2 | 313.0 | -6.3% |
| 22 | 41.4 | 41.3 | -0.2% | 185.0 | 189.9 | +2.7% |

## Repeated comparisons

We repeated the same ordering with five cold and warm samples per run on ten selected queries. This covers Q1 and Q21, queries with warm losses in both full pairs and additional queries with cold losses in both full pairs. These medians pool ten samples per build and query.

| Query | A warm ms | B warm ms | A cold ms | B cold ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 152.64 | 100.30 | 309.61 | 246.50 |
| 2 | 27.08 | 27.82 | 182.93 | 186.53 |
| 5 | 64.40 | 64.70 | 229.37 | 238.40 |
| 6 | 35.13 | 35.25 | 174.72 | 174.68 |
| 12 | 69.91 | 71.29 | 224.74 | 226.15 |
| 16 | 45.51 | 49.12 | 204.77 | 211.74 |
| 18 | 79.75 | 85.09 | 243.59 | 255.22 |
| 20 | 73.79 | 77.78 | 243.97 | 256.43 |
| 21 | 173.53 | 137.20 | 336.12 | 311.01 |
| 22 | 41.12 | 40.59 | 192.20 | 187.56 |

Warm Q1 and Q21 improved 34.3% and 20.9% on repeat. Q2 and Q16 warm changes reversed direction between the two follow-up pairs. Cold Q5 and Q16 were slower in each of the four pairs across both studies. Q12, Q18 and Q20 were slower in all four warm pairs. In the targeted comparison Q12 took 2.0% longer, Q18 took 6.7% longer and Q20 took 5.4% longer. Q18 and Q20 both group decimal amounts by integer keys, on a separate path from Q1 and Q21.

### Q18 and Q20 in isolation

We ran one query at a time with fresh output paths. For each query, repeat the first four invocations below with `--queries 18 --runs 8` or `--queries 20 --runs 8`. This gives 16 samples per build per query. Both pairs passed the comparator for each query.

| Query | A warm ms | B warm ms | A cold ms | B cold ms |
| ---: | ---: | ---: | ---: | ---: |
| 18 | 80.57 | 80.22 | 244.69 | 252.68 |
| 20 | 74.48 | 75.29 | 250.31 | 248.70 |

The isolated warm changes were −0.4% and +1.1%. The larger mixed-workload increases did not repeat at the same magnitude. Cold Q18 still rose 3.3%. Its grouping pipeline self times overlapped (34.55–35.47 ms on A and 34.88–35.08 ms on B). Q20 grouping times also overlapped (26.47–28.66 ms and 25.22–27.69 ms). Worker allocations stayed near 57.65 MB on Q18 and 32.76 MB on Q20. The remaining differences need further investigation before generalizing the suite gain. Prioritize cold Q18, Q5 and Q16 and the repeatable small warm Q12 increase. Preserve the mixed-workload comparison when investigating the isolated cases.

## Reproduce the paired wheel runs

Use the [wheel builder](../../scripts/build_wheel.py) in a separate clean directory for each revision. Both development wheels still report 0.88.0. Install each into its own environment with CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. Set `A` and `B` to their absolute Python executable paths and `CPU` to one available logical CPU. Leave `QENGINE_CLI` unset.

| Build | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `0355bb234099cc1601f26974052ec5b806c2c163` | `39c747feceb0a5b50ededceb27991c3c32c13dfb55452700528407632f98849b` |
| B | `6755c426bf175104e3dc8299ad01f3ee74056257` | `dddab8414043effe707c12ef2cb65cb718c43845c2d640da6025c2c3c7f28226` |

These runs used a Linux x86-64 AMD Ryzen Threadripper 3970X, .NET 11.0.0, one logical CPU and a warm OS file cache. QEngine used its default 256 MiB tracked memory and one million state rows with spill disabled. DuckDB used its 512 MB setting. The generated 19-group lineitem Parquet file had SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
export DOTNET_PROCESSOR_COUNT=1
for run in a1 b1 b2 a2 a3 b3 b4 a4; do
  py=$A
  if [[ $run == b* ]]; then py=$B; fi
  args=(--runs 3)
  if [[ $run == *[34] ]]; then
    args=(--runs 5 --queries 1,2,5,6,12,16,18,20,21,22)
  fi
  python3 scripts/ci/watch_resources.py --report "$out/resources-$run.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 taskset -c "$CPU" "$py" -I \
    tools/benchmarks/tpch.py --scale-factor 0.1 "${args[@]}" --parquet-parallelism 1 \
    --execution-parallelism 1 --duckdb-threads 1 --no-spill --phase-timings \
    --output "$out/$run.json" >"$out/$run.log"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2' 'a3 b3' 'a4 b4'; do
  set -- $pair
  python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" \
    --output "$out/$1-$2.json" >/dev/null
done
```
