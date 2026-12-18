# 0.92 ordering, spill and result conversion

**Keep the C# ordering change for eligible two-column inputs.** On 131,072 rows, warm sorts took 78–82% less time, ranking windows took 81–82% less and forced spill took 79–80% less. The direction held in both execution orders on uniform and skewed data. The 22-query Parquet workload barely used this path. Its results appear separately below.

## Why sort first

The slowest generated case on [0.91](decimal-scans.md) was a forced external sort. The first uniform baseline profile attributed 357 ms of driving-thread time to the sort itself, compared with 1.4 ms for its scan. The ranking projection also spent 275 ms including its internal ordering. Join, aggregate and distinct-count operators each took under 32 ms in that profile.

The hypothesis was that storing typed pairs without an extra ordinal would reduce comparisons through row references, allocation and spill traffic. The [new path](../../docs/architecture.md#ordering-two-integer-columns) applies only when every column participates in the key. A ranking projection can discard unused columns before sorting. The acceptance criteria were a repeatable reduction in end-to-end warm time and managed allocation on both distributions, lower spill traffic and identical results under the original limits.

One development build failed a 1 MiB resident sort at 16,385 rows. Growing the array required both the old and new buffers at once. The [regression test](../../tests/aggregates/test_integer_pair_order.py) now requires the reference sorter for that case. The same suite covers mixed integer widths, extrema, null order, duplicate ties with payload, parallel merge, early disposal and quota failures.

## Six generated queries

The [driver](operator_profiles.py) creates a four-column Arrow fact table and a 4,096-row dimension. Each uniform block of 8,192 rows visits every key twice. The skewed variant maps four out of every five rows to key zero. The six queries are a right-build inner join, a decimal sum grouped by two keys, a count of distinct pairs per key, a two-key mixed-direction sort, a partitioned row number and the same sort with an 8,192-row cap and a private spill directory. Other cases use a million-row cap with spill disabled. All use a 256 MiB tracked memory limit.

Each invocation starts a session per case, registers the data, builds the frame, times its first full Arrow result and then times three warm results. The pilot, checks and separate profiles are outside these samples. An independent Python calculation checks names, types, values, duplicate counts and any required ordering after every timing. It checks the row number for each input ID without assuming window output order.

A is the 0.91 wheel and B the 0.92 candidate. The first column of timings gives the median of two first actions per wheel. Warm columns pool six observations per wheel. The last two columns compare the three-sample medians in each pair, always B relative to A. All times are milliseconds.

| Keys | Case | First A → B | Warm A | Warm B | Change | A1 then B1 | B2 then A2 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| uniform | join | 134.8 → 134.0 | 10.83 | 10.77 | -0.6% | -1.3% | +0.7% |
| uniform | group | 135.2 → 134.5 | 37.38 | 37.00 | -1.0% | +1.3% | -1.5% |
| uniform | distinct | 109.3 → 108.9 | 10.65 | 10.08 | -5.3% | -0.1% | -7.2% |
| uniform | sort | 303.0 → 136.8 | 204.18 | 45.55 | -77.7% | -76.6% | -78.6% |
| uniform | window | 377.8 → 150.9 | 279.22 | 52.97 | -81.0% | -80.5% | -81.7% |
| uniform | spill | 471.2 → 191.3 | 365.88 | 77.11 | -78.9% | -78.5% | -79.2% |
| skewed | join | 108.4 → 107.7 | 11.73 | 11.44 | -2.5% | +0.4% | -4.6% |
| skewed | group | 124.2 → 122.8 | 21.33 | 21.47 | +0.7% | +1.3% | -0.3% |
| skewed | distinct | 107.1 → 107.5 | 6.32 | 6.36 | +0.6% | -3.2% | +4.4% |
| skewed | sort | 338.1 → 141.9 | 242.12 | 42.97 | -82.3% | -82.4% | -81.7% |
| skewed | window | 390.8 → 150.2 | 293.32 | 53.60 | -81.7% | -82.4% | -81.8% |
| skewed | spill | 473.3 → 179.2 | 369.66 | 72.34 | -80.4% | -80.4% | -80.4% |

The join, grouped sum and distinct count serve as controls. None used the new sorter. Small movements in these cases varied by order or magnitude. Both B profiles for each sort, ranking and forced-spill case recorded 131,072 rows through the typed sorter. A recorded zero.

## Managed memory and temporary files

Each cell shows A → B using the median of two separate profiles. Managed bytes cover the whole .NET worker during the profiled action, divided by fact rows plus dimension rows for the join and fact rows alone otherwise. GC pauses cover the same action. Tracked state is the engine's peak query charge. The driver checks that memory and spill charges return to zero and the scratch directory empties.

| Keys | Case | Managed bytes/input row | GC pause ms | Peak state MiB | Spill bytes written |
| --- | --- | ---: | ---: | ---: | ---: |
| uniform | join | 18.6 → 18.6 | 0.79 → 0.76 | 1.53 → 1.53 | 0 → 0 |
| uniform | group | 98.5 → 98.5 | 1.33 → 1.08 | 20.00 → 20.00 | 0 → 0 |
| uniform | distinct | 15.3 → 15.3 | 0.88 → 0.70 | 5.44 → 5.44 | 0 → 0 |
| uniform | sort | 97.6 → 72.9 | 3.33 → 0.53 | 7.52 → 6.00 | 0 → 0 |
| uniform | window | 198.7 → 77.3 | 6.72 → 1.12 | 7.52 → 6.00 | 0 → 0 |
| uniform | spill | 604.5 → 92.7 | 37.84 → 2.61 | 3.50 → 2.51 | 4,235,440 → 2,106,320 |
| skewed | join | 18.6 → 18.6 | 0.79 → 0.91 | 1.53 → 1.53 | 0 → 0 |
| skewed | group | 44.3 → 44.3 | 1.00 → 1.03 | 8.00 → 8.00 | 0 → 0 |
| skewed | distinct | 10.6 → 10.6 | 0.78 → 0.69 | 2.44 → 2.44 | 0 → 0 |
| skewed | sort | 97.6 → 72.9 | 3.42 → 0.58 | 7.52 → 6.00 | 0 → 0 |
| skewed | window | 198.7 → 77.3 | 6.07 → 0.67 | 7.52 → 6.00 | 0 → 0 |
| skewed | spill | 604.5 → 92.7 | 30.51 → 2.45 | 3.50 → 2.51 | 4,235,440 → 2,106,320 |

Spill runs fell from 30 to 18. In both uniform spill profiles the worker recorded 11, 7 and 3 collections across generations 0, 1 and 2 on A and 3, 3 and 3 on B. Peak live spill barely moved, from 1,585,696 to 1,579,152 bytes. Write volume measures cumulative temporary file bytes. Physical disk transfers and read volume were unmeasured. Sampled peak process-tree RSS for the entire driver, including the Python oracle, **rose** from 262.2–263.7 MiB to 267.0–267.6 MiB. Sampling can miss short peaks.

## Collect once and convert

The driver collects the original four columns, including a Decimal128 column. After each collection it alternates converter order on the same Arrow table and checks each round trip. Times are pooled warm medians in milliseconds. The Arrow interval includes the native action and transport. The other rows cover conversion alone with Polars rechunking disabled and the default pandas conversion. The [Python methods](../../docs/spark-batch.md#explicit-session-profiles) each trigger a fresh collection if called on a lazy frame.

| Keys | Step | A | B |
| --- | --- | ---: | ---: |
| uniform | query_to_arrow | 6.562 | 6.513 |
| uniform | arrow_to_polars | 0.606 | 0.604 |
| uniform | arrow_to_pandas | 38.649 | 39.355 |
| skewed | query_to_arrow | 6.568 | 6.527 |
| skewed | arrow_to_polars | 0.577 | 0.595 |
| skewed | arrow_to_pandas | 38.006 | 39.381 |

## Parquet controls

The [22-query comparison](tpch.md#separating-startup-scanning-and-materialization) used DuckDB-generated SF 0.1 data with 600,572 lineitem rows in 19 Parquet groups. Its lineitem SHA-256 was `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. Each wheel matched DuckDB on every query. All paired input and control checks passed. One logical CPU, the default 256 MiB tracked budget, a million state rows, disabled spill and a shared OS file cache applied throughout. Cold starts a worker and warm reuses it. First pull includes the first Arrow batch. Complete timings include collecting every batch and converting to Python rows.

The sum of the 22 warm medians moved from 1,662.76 to 1,639.19 ms and cold from 5,468.76 to 5,409.62 ms. The two baseline sums alone differed by 55.21 ms warm and 212.25 ms cold. Only Q13 used the new path, on **37 rows**. Its sort took under 0.07 ms in every full profile. The much larger Q13 movement and changes in the summed times cannot establish a general speedup. Sampled peak RSS ranged from 558.5 to 569.1 MiB for A and 561.5 to 569.4 MiB for B in the full runs.

These are pooled medians of six samples in milliseconds. Ratios above one indicate a slowdown. Deltas use unrounded values.

| Query | Warm A | Warm B | Δ ms | B/A | Warm first pull A → B | Cold A | Cold B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 104.01 | 106.21 | +2.21 | 1.021 | 103.63 → 105.81 | 265.52 | 263.89 | -1.64 | 0.994 |
| 2 | 26.94 | 25.98 | -0.96 | 0.964 | 26.47 → 25.52 | 198.91 | 202.68 | +3.77 | 1.019 |
| 3 | 63.66 | 64.90 | +1.24 | 1.020 | 63.34 → 64.56 | 244.20 | 250.47 | +6.27 | 1.026 |
| 4 | 30.06 | 30.50 | +0.44 | 1.015 | 29.84 → 30.21 | 191.91 | 196.05 | +4.14 | 1.022 |
| 5 | 67.59 | 69.64 | +2.05 | 1.030 | 67.32 → 69.37 | 251.30 | 249.94 | -1.37 | 0.995 |
| 6 | 36.14 | 36.97 | +0.83 | 1.023 | 35.81 → 36.73 | 189.05 | 191.41 | +2.36 | 1.012 |
| 7 | 60.75 | 63.48 | +2.73 | 1.045 | 60.46 → 63.17 | 241.95 | 245.42 | +3.47 | 1.014 |
| 8 | 80.19 | 76.15 | -4.05 | 0.950 | 79.92 → 75.89 | 267.62 | 266.53 | -1.09 | 0.996 |
| 9 | 154.33 | 153.09 | -1.24 | 0.992 | 153.79 → 152.42 | 315.46 | 314.62 | -0.84 | 0.997 |
| 10 | 124.97 | 121.81 | -3.15 | 0.975 | 124.60 → 121.39 | 303.51 | 297.25 | -6.26 | 0.979 |
| 11 | 33.06 | 31.97 | -1.09 | 0.967 | 29.99 → 28.88 | 206.67 | 207.98 | +1.32 | 1.006 |
| 12 | 70.51 | 71.06 | +0.54 | 1.008 | 70.23 → 70.18 | 240.92 | 237.52 | -3.39 | 0.986 |
| 13 | 128.89 | 116.45 | -12.45 | 0.903 | 128.58 → 116.15 | 288.54 | 264.29 | -24.25 | 0.916 |
| 14 | 49.82 | 48.18 | -1.64 | 0.967 | 49.56 → 47.93 | 226.95 | 214.16 | -12.79 | 0.944 |
| 15 | 42.60 | 41.52 | -1.08 | 0.975 | 42.30 → 41.17 | 221.25 | 217.44 | -3.81 | 0.983 |
| 16 | 47.84 | 47.51 | -0.32 | 0.993 | 46.37 → 45.96 | 217.56 | 212.16 | -5.40 | 0.975 |
| 17 | 104.21 | 101.02 | -3.19 | 0.969 | 103.91 → 100.75 | 275.34 | 267.56 | -7.78 | 0.972 |
| 18 | 72.39 | 72.21 | -0.18 | 0.998 | 72.05 → 71.85 | 256.58 | 257.68 | +1.10 | 1.004 |
| 19 | 84.77 | 84.80 | +0.02 | 1.000 | 84.52 → 84.53 | 257.67 | 255.06 | -2.61 | 0.990 |
| 20 | 85.19 | 83.41 | -1.78 | 0.979 | 84.94 → 83.17 | 269.51 | 262.78 | -6.73 | 0.975 |
| 21 | 151.70 | 149.21 | -2.49 | 0.984 | 151.41 → 148.87 | 334.64 | 331.57 | -3.07 | 0.991 |
| 22 | 43.15 | 43.14 | -0.01 | 1.000 | 42.87 → 42.84 | 203.70 | 203.17 | -0.52 | 0.997 |

### Rechecks

Q7 had the largest warm slowdown at 2.73 ms (+4.5%). Cold Q3 increased by 6.27 ms (+2.6%), with opposite directions in the two pairs. Warm Q4–Q7 slowed in both pairs. We repeated those four plus Q8, Q13, Q20 and Q21 in the same alternating order, using five samples per run and pooling ten per wheel. The columns use the same units as above.

| Query | Warm A | Warm B | Δ ms | B/A | Warm first pull A → B | Cold A | Cold B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 30.18 | 30.49 | +0.31 | 1.010 | 29.87 → 30.19 | 189.89 | 186.42 | -3.47 | 0.982 |
| 5 | 67.19 | 68.06 | +0.87 | 1.013 | 66.89 → 67.76 | 244.14 | 255.62 | +11.48 | 1.047 |
| 6 | 38.06 | 36.26 | -1.80 | 0.953 | 37.81 → 35.98 | 193.99 | 188.31 | -5.68 | 0.971 |
| 7 | 64.47 | 63.94 | -0.53 | 0.992 | 64.18 → 63.65 | 246.07 | 254.07 | +8.00 | 1.032 |
| 8 | 75.18 | 78.38 | +3.19 | 1.042 | 74.92 → 78.09 | 253.52 | 263.06 | +9.54 | 1.038 |
| 13 | 112.65 | 125.39 | +12.74 | 1.113 | 112.31 → 125.07 | 256.77 | 288.56 | +31.79 | 1.124 |
| 20 | 80.11 | 89.74 | +9.63 | 1.120 | 79.85 → 89.47 | 262.91 | 279.93 | +17.02 | 1.065 |
| 21 | 148.79 | 151.90 | +3.11 | 1.021 | 148.48 → 151.58 | 328.41 | 339.40 | +10.99 | 1.033 |

The warm Q7 difference changed direction. Q8, Q13, Q20 and Q21 slowed in both recheck pairs even though their pooled warm times had fallen in the full comparison. On Q20 the follow-up worker profiles showed 7.2–9.2 ms of GC pauses on B versus 3.2–3.7 ms on A, with roughly 25.2 MB allocated by both. These are separate profiles. They cannot explain a specific timed observation.

### Starting with the candidate

We ran those four queries again, starting with B and reversing order for the second pair. These are ten more samples per wheel. The host was shared throughout. CPU affinity restricts the query process and its children but does not reserve that CPU against other jobs.

| Query | Warm A | Warm B | Δ ms | B/A | Warm first pull A → B | Cold A | Cold B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 74.82 | 78.97 | +4.15 | 1.056 | 74.54 → 78.66 | 245.61 | 266.87 | +21.26 | 1.087 |
| 13 | 111.55 | 115.50 | +3.95 | 1.035 | 111.23 → 115.16 | 257.96 | 266.58 | +8.61 | 1.033 |
| 20 | 80.15 | 81.19 | +1.04 | 1.013 | 79.89 → 80.92 | 257.40 | 259.64 | +2.24 | 1.009 |
| 21 | 148.88 | 142.93 | -5.95 | 0.960 | 148.60 → 142.61 | 333.14 | 314.48 | -18.66 | 0.944 |

In this last set Q8 was 5.6% slower warm and 8.7% slower cold. Warm Q13 and Q20 still increased, by 3.5% and 1.3%. Q21 changed direction again. Retain the narrower sort on its own measured benefit. Treat Q8, Q13 and Q20 as unresolved regressions for further profiling, starting with the Q8 join and scan on an idle host. Q8 and Q20 did not enter the typed sorter. These small single-core runs cannot establish the effect on larger datasets, concurrent queries or production workloads.

## Verification scope

Both builds ran against generated inputs with loopback-only networking. Across the operator and Parquet benchmarks the resource supervisor observed at least 82 GiB of effective available RAM and 470 GiB of free space. The configured floors were 16 GiB and 20 GiB respectively. No production tables were used.

The candidate passed 2,874 native tests and 1,937 Python tests from the installed wheel. The Classic Spark checks and exclusions are in the [API audit](../../docs/query-api-audit.md). Two independent Release builds produced identical wheel bytes. The profile example ran with the Python 3.10 extra and the standard library on 3.12. The separate [minimal install check](../../scripts/check_minimal_install.py) used Python 3.10.20 with PyArrow 18.0.0 alone. The [Iceberg profile test](../../tests/iceberg/test_native_iceberg.py) reads a historical snapshot from a disposable Java-created catalog. Live catalog credentials and production infrastructure were outside the test scope.

## Reproduce

Build each source revision with the [wheel builder](../../scripts/build_wheel.py) in a clean directory. Both development wheels carry 0.88.0 package metadata. Install them in separate CPython 3.12.3 environments with PyArrow 26.0.1, pandas 3.1.1, Polars 2.2.0, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. The machine ran Linux x86-64 on an AMD Ryzen Threadripper 3970X with .NET 11. Set `A` and `B` to absolute interpreter paths and `CPU` to one available logical CPU. Use the candidate's benchmark driver for both wheels.

| Build | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `3b61e27d0258c6e3a418a7c6dc719b5cac11a72f` | `f88d50c38b91c477526e52d4c0971de8d444bebf7d3887d6864278c10234b55c` |
| B | `d03ddfa2826f686a6a33afcf76d1257e0fddc825` | `4e49212656206ca7e7ed4bc6ab5424cb61b72138c9d672c6db2c985b6ee4ab3f` |

```bash
set -eu
out=$(mktemp -d)
echo "$out"
export DOTNET_PROCESSOR_COUNT=1 POLARS_MAX_THREADS=1
for run in a1 b1 b2 a2; do
  py=$A
  if [[ $run == b* ]]; then py=$B; fi
  python3 scripts/ci/watch_resources.py --report "$out/guard-$run.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
    taskset -c "$CPU" "$py" -I tools/benchmarks/operator_profiles.py \
    --rows 131072 --runs 3 --output "$out/op-$run.json"
done
```

For the Parquet controls use the [paired wheel commands](q1-q21-followup.md#reproduce-the-paired-wheel-runs) in a fresh shell with these same interpreters and CPU. Replace the five-run query list with `--queries 4,5,6,7,8,13,20,21`. For the final four-query set, run `b5 a5 a6 b6` in that order with `--runs 5 --queries 8,13,20,21` on each invocation and compare `a5 b5` and `a6 b6`.
