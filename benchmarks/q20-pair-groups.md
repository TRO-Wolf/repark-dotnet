# Q20 decimal groups and Python session startup

**0.90 decision.** Keep the in-memory integer pair reducer and defer loading the Iceberg package for ordinary local reads. The Q20 warm median fell from 142.5 to 76.8 ms on generated SF 0.1 input. From Python import to first batch on a two-row query, the median fell from 174.3 to 154.2 ms. The [session guide](../docs/spark-batch.md#repark-style-sql) covers which session is used and how to close it.

## What the timings cover

The [0.89 comparison](q1-filtered-groups.md) flagged inconsistent Q20 latency. On a fresh profile the scan filtered 600,572 lineitem rows to 92,040. The pipeline grouped these rows into 54,539 part and supplier pairs. Hashing boxed keys and maintaining generic group state were expensive. The goal was to beat variation between baseline runs in both orders, with equal typed results and no increase in the tracked state budget.

The [new C# reducer](../src/QEngine/Operators/IntegerPairDecimalGroups.cs) keeps both nullable integer keys inline. It updates a decimal accumulator at a stable group index and writes typed Arrow columns in first-seen order. The [dispatch rules](../docs/architecture.md#integer-pair-decimal-sums) leave mixed aggregates and spill-enabled queries on their existing paths. The [native tests](../tests/QEngine.Tests/PairDecimalGroupTests.cs) exercise nulls, both integer widths, sliced input, overflow, state limits and cancellation.

The two benchmarks answer different questions.

* [Session startup](session_startup.py) creates a fresh isolated Python interpreter per sample. It times the core import including PyArrow, the additional Spark API import, session creation and staging of two rows, and a sorted read with one repeat. It excludes interpreter launch. The first read uses `session.sql` on both builds. The repeat uses `session.sql` on A and `qengine.sql` on B. It checks the session, native plan, results, staging counters and post-timing profiles for worker identity and plan reuse. The [request-count test](../tests/test_repark_session.py) checks lazy construction and one execution for one Arrow result.
* [Analytical SQL](tpch.py) uses the native Python Session. Each sample gets a new session and executes its query twice. Times start after view registration and include Python row conversion. The additional first-parse probe starts a separate .NET worker. It includes protocol and parse time. Operator and GC profiles run outside the latency samples. Profile allocation and GC counters cover different scopes, as described in [operations](../docs/operations.md#find-expensive-aggregate-stages).

The order was A, B, B, A with six fresh Python processes per startup run and three cold/warm pairs per analytical query per run. Results below pool 12 startup samples and six analytical samples per build per query. The suite statistic sums the 22 per-query medians. It does not time one application running the queries back to back.

## Local session startup

| Median time in ms | A | B |
| --- | ---: | ---: |
| Core import | 60.25 | 60.01 |
| Additional Spark API import | 27.09 | 9.90 |
| Both imports together | 87.36 | 69.92 |
| Session and staged input | 1.65 | 1.76 |
| First action to first batch | 83.59 | 82.38 |
| First action through Arrow assembly | 84.46 | 82.97 |
| First conversion to Python rows | 0.071 | 0.071 |
| From start of imports to first batch | 174.31 | 154.22 |
| Repeat to first batch | 0.818 | 0.828 |
| Repeat through Arrow assembly | 0.923 | 0.940 |
| Repeat conversion to Python rows | 0.017 | 0.017 |

Each total is the median of the corresponding sample totals. The Spark API import medians were 26.68 and 27.56 ms on A, 9.92 and 9.85 ms on B. All 12 B samples left `qengine.iceberg` unloaded. Configuring or using an Iceberg catalog still pays its import cost. For ordinary reads the primary saving was Python import time. The warm repeat through the module-level spelling took 0.017 ms longer through Arrow in this sample.

## Q20 results

Warm medians fell from 138.43 to 77.35 ms with A first, and from 155.90 to 76.22 ms with B first. Both changes exceeded the 17.47 ms difference between baseline medians. Only Q20 selected the reducer in the full suite. Each B profile recorded 92,040 `pairDecimalGroupRows`. A separate five-sample control using B with batch decimal expressions disabled returned to 154.06 ms warm, 38.37 MB allocated and zero typed pair rows. That switch also disables other decimal optimizations.

| Measure | A | B |
| --- | ---: | ---: |
| Warm total range, ms | 134.78–157.77 | 74.77–84.26 |
| Warm sample standard deviation, ms | 9.85 | 3.51 |
| Warm first pull, ms | 142.21 | 76.54 |
| Warm through Arrow, ms | 142.42 | 76.74 |
| Warm Python conversion, ms | 0.053 | 0.051 |
| Cold total range, ms | 321.61–339.76 | 249.63–279.56 |
| Cold first pull, ms | 326.59 | 254.98 |
| Grouping scan pipeline self time, ms | 90.14–96.55 | 21.87–22.95 |
| Grouping pipeline driving-thread allocations, decimal MB | 25.44–25.45 | 19.83 |
| Whole-worker managed allocation, decimal MB | 38.37 | 32.76 |
| GC collections per profile, Gen 0 / 1 / 2 | 5 / 4 / 2 | 3 / 2–3 / 2 |
| GC pause increment, ms | 31.06–32.09 | 2.15–2.22 |
| Large object heap change, decimal MB | −8.37 to −0.06 | −3.62 to +3.57 |
| Peak tracked state, bytes | 34,915,904 | 34,915,904 |
| Full benchmark process tree peak RSS, MiB | 560.4–561.2 | 558.4–562.4 |

Peak RSS covers the entire benchmark process tree including generation and DuckDB. Managed allocation fell about 14.6% in Q20. The two profiles per wheel do not establish a change in process memory requirements or steady-state GC behavior. All four full runs finished with zero spill and released tracked state. The 132 independent first-parse samples per wheel across the 22 queries had medians of 49.63 ms on A and 48.40 ms on B. Repeat parse medians were 0.59 and 0.54 ms.

## All 22 queries

The [report comparator](compare-tpch.md) verified the run pairs in both orders and the repeat runs within each build. All four runs matched the generated DuckDB reference for every query. The sum of warm medians fell 4.2% from 1,754.3 to 1,681.2 ms. The cold sum fell 2.8% from 5,406.4 to 5,253.7 ms. Positive percentages mean slower execution. Values are rounded after computing the change.

| Query | A warm ms | B warm ms | Change | A cold ms | B cold ms | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 160.2 | 154.3 | -3.7% | 302.6 | 315.2 | +4.1% |
| 2 | 27.8 | 27.9 | +0.3% | 184.8 | 185.7 | +0.5% |
| 3 | 62.5 | 60.5 | -3.2% | 233.5 | 232.7 | -0.3% |
| 4 | 29.2 | 29.3 | +0.6% | 179.2 | 181.1 | +1.1% |
| 5 | 64.5 | 65.2 | +1.1% | 236.7 | 239.0 | +1.0% |
| 6 | 35.5 | 35.3 | -0.7% | 181.2 | 177.0 | -2.3% |
| 7 | 60.8 | 60.1 | -1.2% | 242.8 | 233.0 | -4.1% |
| 8 | 76.1 | 74.9 | -1.6% | 254.4 | 250.6 | -1.5% |
| 9 | 150.1 | 150.7 | +0.4% | 303.9 | 302.2 | -0.6% |
| 10 | 119.0 | 114.8 | -3.5% | 298.4 | 283.3 | -5.1% |
| 11 | 32.8 | 32.1 | -2.1% | 208.1 | 199.7 | -4.0% |
| 12 | 73.7 | 71.0 | -3.6% | 248.5 | 232.1 | -6.6% |
| 13 | 110.8 | 106.2 | -4.2% | 255.5 | 248.1 | -2.9% |
| 14 | 48.6 | 47.1 | -3.1% | 211.0 | 206.6 | -2.1% |
| 15 | 40.9 | 40.4 | -1.4% | 219.6 | 211.9 | -3.5% |
| 16 | 46.1 | 45.4 | -1.5% | 215.6 | 205.1 | -4.8% |
| 17 | 102.1 | 99.4 | -2.6% | 265.6 | 258.3 | -2.7% |
| 18 | 82.5 | 90.1 | +9.3% | 256.1 | 254.0 | -0.8% |
| 19 | 84.0 | 82.9 | -1.4% | 249.2 | 245.3 | -1.6% |
| 20 | 142.5 | 76.8 | -46.1% | 327.3 | 255.5 | -21.9% |
| 21 | 162.5 | 175.1 | +7.7% | 333.9 | 343.4 | +2.8% |
| 22 | 42.0 | 41.7 | -0.9% | 198.7 | 194.1 | -2.3% |

## Regression checks

Q18 changed direction between full pairs. Q21 was slower in both. We repeated the four runs with `--queries 1,3,18,20,21 --runs 5` and fresh output paths. This checks Q1 and Q3 from the previous investigation alongside the two largest warm increases and Q20. The medians use ten samples per build per query.

| Query | A warm ms | B warm ms | A cold ms | B cold ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 157.56 | 153.16 | 299.97 | 315.13 |
| 3 | 60.96 | 61.96 | 230.98 | 229.38 |
| 18 | 81.42 | 81.82 | 251.57 | 251.16 |
| 20 | 151.19 | 73.25 | 316.55 | 248.46 |
| 21 | 164.98 | 177.96 | 328.47 | 336.58 |

The Q20 gain repeated in both orders. Q18 moved within 0.5%. Q3 changed direction relative to the full runs. Cold Q1 rose 5.1% in this repeat even though warm Q1 improved. Q21 warm latency rose 7.9%. Neither Q1 nor Q21 invoked the new integer pair reducer. Q21 contains two distinct-count stages. Across the two builds those stages processed 980,381 rows with 978,720 distinct entries and four range segments.

We then ran Q21 alone in the same four-run order with `--queries 21 --runs 6`, first at the defaults and again with `--no-range-distinct-count`. With 12 samples per build per setting, warm medians were 167.86 and 174.23 ms at the defaults (+3.8%). Disabling range segmentation gave 183.94 and 191.33 ms (+4.0%). Tracked state rose from 88,491,136 to 120,295,440 bytes on each build. Keep segmentation enabled. The regression persisted with both settings.

The causes of the Q21 and cold Q1 regressions remain open. Before promotion, isolate the Python-only and C# changes in separate builds, compare the distinct-count and join stages on Q21, and separate first-execution code loading from scanning on Q1. These runs do not establish performance at larger scales, under concurrency or with spill.

## Reproduce the measurements

Both development wheels report 0.88.0. Build with the [wheel builder](../scripts/build_wheel.py) at each revision, verify the digests and install in two clean environments with CPython 3.12.3, PyArrow 26.0.1, DuckDB and duckdb-extension-tpch 2.0.0. Use the benchmark scripts from this checkout for both.

| Wheel | Source revision | SHA-256 |
| --- | --- | --- |
| A, 0.89 work | `c1ddde69476d98469b7625cd3421f9550e810471` | `be22e4f1d8d213841a9a8f79e79e4eaee95b05b8e85b56a986bdbf7955d56a25` |
| B, 0.90 work | `0355bb234099cc1601f26974052ec5b806c2c163` | `39c747feceb0a5b50ededceb27991c3c32c13dfb55452700528407632f98849b` |

The host was a Linux x86-64 AMD Ryzen Threadripper 3970X running .NET 11.0.0. Each invocation used a single logical CPU. QEngine allowed 256 MiB of tracked state and one million state rows. Spill was disabled. DuckDB used its 512 MB setting. We left the OS file cache warm. The SF 0.1 lineitem Parquet file contained 19 row groups with SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`.

Set `A` and `B` to absolute interpreter paths and `CPU` to an available logical CPU. Run from the repository root without an external CLI override.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
export DOTNET_PROCESSOR_COUNT=1
run_isolated() {
  name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/resources-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 taskset -c "$CPU" "$py" -I \
    "$@" >"$out/$name.log" 2>&1
}
for run in a1 b1 b2 a2; do
  py=$A
  if [[ $run == b* ]]; then py=$B; fi
  run_isolated "startup-$run" benchmarks/session_startup.py --runs 6
  run_isolated "$run" benchmarks/tpch.py --scale-factor 0.1 --runs 3 \
    --parquet-parallelism 1 --execution-parallelism 1 --duckdb-threads 1 \
    --no-spill --phase-timings --output "$out/$run.json"
done
for i in 1 2; do
  python3 scripts/compare_tpch.py "$out/a$i.json" "$out/b$i.json" \
    --output "$out/pair-$i.json" >/dev/null
done
py=$B
run_isolated control benchmarks/tpch.py --scale-factor 0.1 --runs 5 --queries 20 \
  --parquet-parallelism 1 --execution-parallelism 1 --duckdb-threads 1 \
  --no-spill --phase-timings --no-batch-decimal-expressions --output "$out/control.json"
```
