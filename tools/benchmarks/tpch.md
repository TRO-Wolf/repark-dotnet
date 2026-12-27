# TPC-H-derived Parquet correctness and timing

[`tpch.py`](tpch.py) measures all 22 TPC-H-derived queries and checks their results against DuckDB. Use the report for engineering comparisons of RePark .NET releases and configurations. It uses fixed parameters and custom SQL rewrites. It omits refresh streams, concurrent throughput and audited TPC-H scoring.

Use the [report comparison guide](compare-tpch.md) to compare two runs and set an optional regression threshold.

For JIT diagnostics, set `DOTNET_TieredCompilation=0` or `DOTNET_TieredPGO=0` inside the isolated runner for the relevant invocations. Use a separate run for each switch. The driver records explicit overrides for both settings under the `DOTNET_` and `COMPlus_` prefixes, accepting only `0` and `1`. The record describes the worker's launch environment. It leaves runtime defaults and the installed wheel unchanged. See [comparing overrides](compare-tpch.md) before mixing runs.

## Setup

Run from the repository root with a published or locally built RePark .NET wheel. The local comparison environment used DuckDB and its packaged TPC-H extension 2.0.0 and PyArrow 26.0.1. The extension package allows offline data generation after installation.

```bash
uv venv --python 3.12 .tools/tpch-env
uv pip install --python .tools/tpch-env/bin/python \
  duckdb==2.0.0 duckdb-extension-tpch==2.0.0 pyarrow==26.0.1 \
  dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
```

Start with a small correctness check, then increase the scale factor or the Parquet reader limit.

```bash
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.01 --runs 1 --no-spill --output /tmp/tpch-smoke.json

.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --no-spill --parquet-parallelism 2 \
  --output /tmp/tpch-sf01.json
```

Use `--queries 3,5,10,12` to select the original multi-table joins, `--queries 4,7,19` for the existence, repeated-table and disjunctive-filter joins, `--queries 11,15,18` for nested aggregation, maximum revenue and large-order qualification, or `--queries 2,21` for regional minimum-cost suppliers and distinct-supplier existence conditions. Both engines default to one reader or execution thread. Set `--duckdb-threads` independently to compare other DuckDB configurations. For scale factor 1, allow spill with the default mode and adjust `--max-memory-bytes`, `--max-state-rows` and `--max-spill-bytes` for the machine's resource envelope. The generator and reference DuckDB connections have a 512 MB memory limit. RePark .NET defaults to 256 MiB of accounted state memory, one million state rows and a 1 GiB spill allowance. Large-scale runs are manual verification work and are not part of CI.

Both [the driver](tpch.py) and [the paired runner](run_tpch_matrix.py) accept `--batch-size`. This sets RePark .NET's logical Arrow batch size in rows, recorded as `batch_size` in the JSON. It defaults to 8,192. It leaves the 32,768-row Parquet groups, worker limits and DuckDB configuration unchanged. To compare sizes, run the same installed wheel at each size and allow only [the batch size control](compare-tpch.md). A larger batch makes some parallel probes eligible. Check `parallelJoinProbeRows` in the separate profile to see whether the query actually used them.

The [paired runner](run_tpch_matrix.py) also accepts `--scale-factor` and an ordered `--queries` list. It defaults to SF 0.1 and all 22 queries. Install each wheel in its own environment with the packages above. Set `A` and `B` to their Python executables. Select quiet cores from the current affinity and use a new output directory. For example, on a machine with cores 4 through 7 available, run this under the [resource supervisor](../../scripts/ci/watch_resources.py).

```bash
scripts/iceberg/offline.sh python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$B" --mode parallel-spill --cpus 4 5 6 7 \
  --scale-factor 1 --queries 17,9 --runs 1 --warm-repeats 3 \
  --output-dir .tools/scale-one-q17-q9
```

This runs A, B, B, A with four execution workers and four readers allowed per query. Each report must match the requested scale, query order and limits. All clients must agree on inputs and results. For two simultaneous single-core processes use `--mode concurrent` with two CPUs and a scale that fits without spill. Client overlap includes generation, validation and profiling.

To compare the in-memory join planner with its fixed-right baseline on QEngine 0.13 or later, run both configurations with `--no-spill` and identical inputs, query order, reader limits and resource limits. The default `--join-strategy auto` also works with earlier QEngine wheels, using their default join behavior. `--join-strategy build_right` requires the newer session option.

```bash
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 3,5,10,12 --no-spill \
  --join-strategy auto --output /tmp/tpch-auto.json
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 3,5,10,12 --no-spill \
  --join-strategy build_right --output /tmp/tpch-right.json
```

`--no-spill` omits the RePark .NET spill directory, which selects the in-memory execution path. The harness confirms zero spill bytes in the resulting profile. The default spill-enabled mode uses a disposable scratch directory for RePark .NET spill files.

On QEngine 0.15 or later, use `--preserve-join-order` to disable join reordering and `--no-runtime-join-filters` to disable runtime join filters. Each flag passes its session option as `False` only when requested (`reorder_joins=False` or `runtime_join_filters=False`). Ordinary runs omit these options and remain compatible with earlier wheels. The JSON records the requested `preserve_join_order` and `no_runtime_join_filters` booleans. These controls are independent of `--join-strategy`, which controls eligible inner join build sides. Since 0.16 this also applies with spill enabled.

For an A/B comparison of the default join optimizations with both disabled, keep the same inputs, query order, spill mode and resource limits. Add only one opt-out flag to isolate its effect. Runtime filters require a spilled build. Check `joinFilterProbeRows` to see whether a filter ran.

```bash
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 3,5,7,10,11,12,15,18,19 --max-state-rows 32768 \
  --output /tmp/tpch-join-defaults.json
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 3,5,7,10,11,12,15,18,19 --max-state-rows 32768 \
  --preserve-join-order --no-runtime-join-filters \
  --output /tmp/tpch-join-baseline.json
```

On QEngine 0.14 or later, compare Q1's default adaptive spill aggregation with the ordered aggregation baseline using `--ordered-aggregation`. Keep spill enabled in both runs and use identical inputs and resource limits. The flag passes `adaptive_aggregation=False` to the session only when requested. Ordinary runs remain compatible with earlier wheels. The JSON records the requested `ordered_aggregation` boolean. It does not change in-memory aggregation when `--no-spill` is used.

```bash
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 1 --output /tmp/tpch-q1-adaptive.json
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 1 --ordered-aggregation \
  --output /tmp/tpch-q1-ordered.json
```

On QEngine 0.16 or later, use `--no-arrow-join-spill` and `--no-partial-aggregation` as independent controls for join spill encoding and partial aggregation. Each passes its session option as `False` only when requested (`arrow_join_spill=False` or `partial_aggregation=False`). Ordinary runs omit both options so that older wheels still run. The JSON records the requested `no_arrow_join_spill` and `no_partial_aggregation` booleans.

For paired Q18 comparisons, keep spill enabled and use the same scale, reader limits and resource limits. A lower state-row limit makes the grouped order quantities exercise spill. Compare the default report separately with each control, including the existing `--join-strategy build_right` baseline. Check the native profile's spill counters and join decisions to confirm the path actually exercised; permitting spill does not guarantee every operator writes spill files.

```bash
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 18 --max-state-rows 32768 \
  --output /tmp/tpch-q18-default.json
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 18 --max-state-rows 32768 \
  --no-arrow-join-spill --output /tmp/tpch-q18-row-spill.json
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 18 --max-state-rows 32768 \
  --no-partial-aggregation --output /tmp/tpch-q18-no-partial.json
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --queries 18 --max-state-rows 32768 \
  --join-strategy build_right --output /tmp/tpch-q18-build-right.json
```

For resource supervision at larger scales, run the existing watcher around the benchmark. Its default reserves are 4 GiB of available RAM and 10 GiB of free disk. Choose explicit reserves appropriate for your machine. The watcher writes a resource-sampling timeline alongside its report and exits on a reserve violation.

```bash
python3 scripts/ci/watch_resources.py --report /tmp/tpch-resources.json \
  --disk-path /tmp -- .tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --scale-factor 1 --runs 1 --parquet-parallelism 2 --output /tmp/tpch-sf1.json
```

The benchmark generates data under the Python temporary directory (`TMPDIR` can select a different filesystem). It deletes the generator database before running queries and removes the exported Parquet files and spill workspace when finished. Allow disk space for the database, Parquet exports and any spill files concurrently during generation and execution.

### Worker residency

Use `python -m tools.benchmarks.tpch_worker_memory` on an installed Linux wheel with the [RAM-backed guard](ram-backed-analytical-checks.md#reproduce-safely-on-linux). Select a TPC-H query with `--query` (default 18). To reproduce the bounded four-reader Q7 settings, pass `--query 7 --scale-factor 0.1 --max-memory-bytes 67108864 --max-state-rows 32768 --warm-repeats 12 --memory-mappings --track-warm-memory --output "$scratch/q7.json"`. The default limits remain 256 MiB and one million rows.

The driver checks each action against DuckDB, checks the Arrow schema across sessions and records the selected query and limits. Use the [mapping procedure](worker-mappings-and-threads.md) for paired clients. Give both clients the same query and settings and a fresh synchronization directory. The memory reads and optional pool release run in disposable workers and can affect timing. Use the ordinary matrix to measure latency.

### Memory by phase

Whole-process peaks can occur during input generation. The [Q13 run](isolated-left-replay.md#q13-memory-by-phase) reached about 734 MiB in the generator and 370 MiB during the QEngine phase. For Linux observations, run one driver per supervisor and enable `--memory-phases` on both wheels. Keep the same sampling interval and CPU placement. Use separate fresh directories and avoid using these diagnostic runs as latency gates.

```bash
out=$(mktemp -d)
python3 scripts/ci/watch_resources.py --interval 0.1 \
  --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
  --disk-path . --report "$out/resources.json" -- \
  scripts/iceberg/offline.sh .tools/tpch-env/bin/python -I tools/benchmarks/tpch.py \
  --queries 9,13 --scale-factor 0.01 --runs 1 --profile-repeats 2 \
  --phase-timings --memory-phases --max-memory-bytes 67108864 \
  --max-state-rows 32768 --output "$out/tpch.json"
python3 -m tools.benchmarks.tpch_memory "$out/tpch.json" "$out/resources.json"
```

Keep both reports and the adjacent `resources.samples.jsonl` timeline. The [summary](tpch_memory.py) checks process group, successful exit, sample order, time coverage, count and overall peak. The [comparator](compare-tpch.md) requires the same measurement mode and query order across instrumented reports. Use the original host and one run per process group. These consistency checks cannot authenticate modified evidence.

- `sampled_tree_peak_bytes` includes the driver and live descendants. Each sample belongs to a whole generation or query call from start inclusive to end exclusive, or to `outside` for startup, gaps and teardown. A query call includes setup, cold and warm actions and profiling. A phase with no samples has a null peak. Check `max_sample_gap_ns` since the supervisor can miss short spikes.
- `driver_peak_to_date_bytes` is the Linux driver high-water mark after each call. It includes in-process DuckDB work and excludes the native worker. It never resets between queries.
- `profile_worker_peak_bytes` is the largest lifetime working set reported by the profiled .NET worker across the final session's profiles. It includes earlier work by that process. Neither cumulative peak measures the memory allocated by a single action.

## Separating startup, scanning and materialization

The [0.91 paired study](decimal-scans.md) applies this method to the string filter in Q12 and decimal groups in Q18 and Q20. It includes the other nineteen queries as regression checks.

Use `--phase-timings` on both installations. This mode measures each action through the Arrow iterator, consumes the entire stream including the terminal response, and validates the resulting Python rows. Each query also runs a separate worker probe after its timed sessions. The raw arrays in `repark_dotnet.phase_seconds` use seconds and follow sample order.

| Measurement | Boundary |
| --- | --- |
| `worker_first_parse` and `worker_repeat_parse` | Send the same trivial SQL parse to a new native worker and then to the live worker. The first request includes process startup, runtime initialization, transport and parsing. The probe reads no tables. |
| `cold_schema` and `warm_schema` | Add `--schema-timings` to measure from immediately before `session.sql` until the iterator has opened the Arrow schema. The cold interval includes worker launch, request handling, planning and schema transfer. |
| `cold_first_pull` and `warm_first_pull` | From immediately before `session.sql` through receipt of the first Arrow batch, or EOF for an empty stream. A blocking operator may perform most of its work here. |
| `cold_arrow` and `warm_arrow` | Same start through exhaustion of the stream and Arrow table construction. This interval includes the first pull. |
| `cold_python` and `warm_python` | Conversion of the complete Arrow table with `to_pylist()`. Arrow time plus conversion time equals the end-to-end sample. |

To separate startup and planning from the wait for the first batch, use `--phase-timings --schema-timings` on both wheels. The paired runner always enables phase timings. Pass `--schema-timings` once to record schema arrival for all four legs. It rejects reports that disagree with the requested timing mode. The [framed worker](../../src/RePark.Cli/RequestDispatch.cs) flushes the schema before enumerating the output. The [Python stream](../../python/repark_dotnet/_transport.py) opens the schema before returning the iterator. This times what the caller observes. Read-ahead and scheduling can overlap these intervals with execution.

The [comparator](compare-tpch.md) subtracts each schema time from the same action's first pull, then reports `cold_schema_to_first_pull` and `warm_schema_to_first_pull` under `phase_median_seconds`. A blocking join or sort can dominate this interval. For an empty result it ends at EOF. The schema and first-pull measurements overlap, so adding them overcounts elapsed time.

Setup measures session and view registration. The first execution starts its own worker. The warm execution reuses it. Keep the probe separate from both. The harness retains the original `toArrow()` path when phase timing is off.

QEngine 0.87 profiles report executed aggregate inputs as `scanSource`, `scanFilter` and `aggregateArguments` where those stages exist. Use self time to avoid counting nested pulls twice. The remaining `scanPipeline` self cost includes reduction, result construction and any fused work. A specialized reader can bypass a stage. Distinct counts now attribute range reads to the original scan operators. For cross-version comparisons use end-to-end samples, since 0.86 included more work in the parent operator.

To repeat the 0.87 comparison, install each wheel in a separate environment using the versions above. On Linux, set `CPU` to an available logical CPU and `PREVIOUS` and `CANDIDATE` to the two Python executables. Keep other test suites idle. Run this block twice from the checkout root with different output directories.

```bash
set -e
out=$(mktemp -d)
echo "$out"
n=0
for py in "$PREVIOUS" "$CANDIDATE" "$CANDIDATE" "$PREVIOUS"; do
  n=$((n + 1))
  DOTNET_PROCESSOR_COUNT=1 OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 \
    taskset -c "$CPU" "$py" tools/benchmarks/tpch.py --scale-factor 0.1 --runs 3 \
      --parquet-parallelism 1 --execution-parallelism 1 --duckdb-threads 1 \
      --no-spill --phase-timings --output "$out/$n.json" >/dev/null
done
for pair in '1 2' '4 3' '1 4' '2 3'; do
  read -r left right <<< "$pair"
  python3 tools/benchmarks/compare_tpch.py "$out/$left.json" \
    "$out/$right.json" --allow-version-change \
    --output "$out/$left-$right.json" >/dev/null
done
```

Reverse the second pair's execution order to help expose machine drift. For each query, pool the twelve observed warm times per wheel across the two blocks, then calculate the median and population variance. Compare the first baseline and candidate reports across blocks to check that the two blocks share the same inputs and controls. Keep all four per-pair comparisons and the individual DuckDB samples. Report the largest separate profile peaks and check current memory and spill accounts return to zero.

## Profile a reused worker

Use `--profile-repeats N` to execute the native profile action 1–128 times in the final session, after all its timed query actions. The default remains one. The first execution supplies `repark_dotnet.profile`. Subsequent observations appear in order in `repark_dotnet.additional_profiles`. These diagnostic actions can warm caches and incur profiling overhead. They do not contribute samples to cold or warm latency.

For a long-session investigation, run one query at a time under the [supervised loopback setup](indexed-left-replay.md#reproduce). Use the following arguments with an installed Release wheel.

```bash
.tools/tpch-env/bin/python -I tools/benchmarks/tpch.py \
  --scale-factor 0.1 --queries 9 --runs 1 --warm-repeats 1 --profile-repeats 48 \
  --max-memory-bytes 67108864 --max-state-rows 32768 --phase-timings \
  --execution-parallelism 1 --parquet-parallelism 1 --duckdb-threads 1 \
  --output "$out/q9-profiles.json"
```

Read the observations with `[engine["profile"], *engine.get("additional_profiles", [])]`, where `engine` is `report["queries"]["9"]["repark_dotnet"]`. The [comparator](compare-tpch.md) checks the profile count and validates resource limits, output counts, cleanup and optional [worker JIT counters](../../docs/operations.md#inspect-worker-compilation) for every execution. Its resource summary still describes the first profile. For an example of why the distinction matters, see the [Q9 session investigation](q9-runtime.md).

## 0.88 baseline for optimization planning

Two local runs of the **same** installed 0.88.0 wheel agreed with DuckDB on all 22 queries under the [correctness rules](#queries-and-correctness). The [comparator](compare-tpch.md) verified matching inputs, controls and typed outputs across runs. The following three queries contributed 33.3% and 34.1% of the summed warm median time difference across the suite. Each cell is a median of three complete warm results in milliseconds.

| Query | QEngine run 1 | DuckDB run 1 | QEngine run 2 | DuckDB run 2 |
| --- | ---: | ---: | ---: | ---: |
| Q1 · Pricing summary | 212.5 | 31.1 | 205.8 | 30.3 |
| Q20 · Supplier selection | 136.0 | 23.9 | 133.3 | 23.5 |
| Q21 · Late suppliers | 160.4 | 51.1 | 163.7 | 50.3 |

Q1 had the largest gap in both runs. Of 600,572 input rows, 591,856 reached the aggregate. Separate profiles attributed about 42 MiB of allocations to `scanFilter` and 18 MiB to `aggregateArguments` on the driving thread in each run. Investigate whether a highly selective filter and a filter that passes nearly every row should use different materialization strategies. Measure decimal argument evaluation independently. Allocation counts alone cannot establish how much time was spent in GC.

These short runs establish investigation priorities. A speedup claim requires a separate candidate and the [paired protocol](#separating-startup-scanning-and-materialization). The fixture uses scale factor 0.1, one logical CPU on an AMD Ryzen Threadripper 3970X, Linux x86-64, Python 3.12, .NET 11.0.0 and the [setup versions](#setup). Spill was disabled with the default state limits. The filesystem cache was left in its natural state between runs. Source revision `26815752565ee7bbc7517e89d2c8c379104cf591`, wheel SHA-256 `df1a10b6fccb90b30cdb30f07220721ef2e5c5bfb79eb9e6c9bac5f2ad72ede3`. Local report SHA-256 prefixes were `0b8919d7854e` and `bded4922afe4`.

To repeat the baseline after [setup](#setup), set `CPU` to an available logical CPU. Run from the repository root.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
for pass in 1 2; do
  DOTNET_PROCESSOR_COUNT=1 python3 scripts/ci/watch_resources.py \
    --report "$out/resources-$pass.json" --disk-path . --disk-path /tmp \
    --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
    -- scripts/iceberg/offline.sh env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$CPU" .tools/tpch-env/bin/python -I tools/benchmarks/tpch.py \
    --scale-factor 0.1 --runs 3 --parquet-parallelism 1 --execution-parallelism 1 \
    --duckdb-threads 1 --no-spill --phase-timings --output "$out/baseline-$pass.json" >/dev/null
done
python3 tools/benchmarks/compare_tpch.py "$out/baseline-1.json" "$out/baseline-2.json" \
  --output "$out/noise.json" >/dev/null
```

## Queries and correctness

Each query records `repark_dotnet.output_schema` after timing the action. Every cold and warm result in the report must agree on field order, names, nullability and scalar Arrow types, including integer width and decimal precision and scale. The check ignores schema and field metadata. It also runs for empty results. The [report comparator](compare-tpch.md) checks this contract between RePark .NET builds independently of the normalized value comparison against DuckDB.

The DuckDB reference executes the SQL returned by `tpch_queries()` in the installed TPC-H extension against views of the exact same Parquet files used by RePark .NET. RePark .NET uses equivalent projected and renamed columns for `JOIN ... USING` and explicit date literals, filters and decimal literals supported by its dialect. All input tables are generated by the extension's deterministic dbgen seeds. The report records the scale factor, generator and native engine identities, per-table row and row-group counts, sizes and SHA-256 digests.

| Query | Workload | Adaptation |
| --- | --- | --- |
| 1 | Line-item pricing summary | Exact decimal sums and averages, explicit ship-date cutoff |
| 2 | Minimum-cost supplier | Thirty explicit generated brass types replace the suffix pattern; a grouped regional minimum replaces the correlated subquery and preserves tied suppliers |
| 3 | Shipping priority | Three-table inner join with fixed-date inputs and deterministic order-key tie-breaker for the top ten |
| 4 | Order priority checking | Correlated `EXISTS` expressed as `LEFT SEMI JOIN`, preserving one count per qualifying order even when several line items qualify |
| 5 | Local supplier revenue | Six-table inner join, including the customer/supplier nation equality as a composite join key, and nation-name tie-breaker |
| 6 | Forecast revenue | Fixed dates, exact `BD` decimal literals, and expanded discount range |
| 7 | Volume shipping | Six-way inner join with two aliases of nation, `YEAR` for year extraction, and an explicit inclusive ship-date range |
| 8 | National market share | Join the two nation roles separately and divide Brazilian volume by total volume per year |
| 9 | Product profit | Match green parts, join supplier and part on both keys, and sum exact profit by nation and year |
| 10 | Returned item revenue | Four-table inner join with customer-key tie-breaker for the top twenty |
| 11 | Important stock identification | Grouped supply value joined to an independently aggregated global threshold through a constant key, with part-key tie-breaker |
| 12 | Shipping mode and order priority | Two-table join, explicit ship-mode alternatives and grouped conditional sums |
| 13 | Customer order distribution | Filter the right side of a left join before counting non-null orders, retaining customers with zero matches |
| 14 | Promotion effect | Conditional revenue divided by total revenue over the same September rows |
| 15 | Top supplier | Repeated grouped revenue subqueries joined to their global maximum, retaining every supplier tied for the maximum |
| 16 | Parts and suppliers | Filter part attributes, exclude complaint suppliers and count distinct suppliers per group |
| 17 | Small-quantity-order revenue | Join per-part counts and totals. Compare five times quantity times count with the total to avoid rounding an intermediate average |
| 18 | Large-volume customer | Grouped quantity filter and semi join replace `HAVING` and `IN`. Full line-item aggregation and order-key tie-breaker retain the canonical top hundred |
| 19 | Discounted revenue | Two-table inner join, factored common shipping predicates, and `IN`/`BETWEEN` expanded into equality alternatives and inclusive comparisons |
| 20 | Potential part promotion | Match shipment totals by both part and supplier, then use a semi join to return each eligible supplier once |
| 21 | Suppliers who kept orders waiting | Distinct supplier/order pairs and grouped supplier counts replace correlated existence conditions while preserving every qualifying late line item |
| 22 | Potential customers | Select phone prefixes, exclude existing customers with an anti join and compare balances to the positive-balance average |

For Q8, Q14 and Q17 the RePark .NET projection casts the final quotient to DECIMAL(30,6). DuckDB returns a double for these ratios, so the checker rounds the reference to six places with ties away from zero before exact comparison. A null quotient stays null. This is the only normalization for the new queries. The pre-existing Q1 decimal AVG check uses the same scale. These checks do not establish equivalence beyond six decimal places.

Q4's right side deliberately retains duplicate order keys: semi-join existence semantics prevent them from multiplying the order count. Q7 reads the same nation Parquet file through both aliases and retains the canonical supplier-nation/customer-nation/year output ordering. Q19 retains all three brand/container/quantity/size branches and the canonical exact revenue sum. Its quantity upper bounds are the constant results of the canonical additions (`1 + 10`, `10 + 10`, `20 + 10`). No query parameters or matching rows are sampled or reduced.

Q11 computes the German suppliers' global inventory value from the same unfiltered qualifying rows as the canonical scalar subquery, multiplies it by the exact decimal `0.0001BD`, and applies the strict threshold after grouping by part. Q15 repeats the same date-filtered revenue aggregation in place of the canonical CTE and scalar maximum subquery; it uses equality to the maximum rather than a top-one limit, preserving ties. Q18 first identifies orders whose total quantity is strictly greater than 300, then joins all their line items to compute the canonical output sum. These rewrites use derived tables and supported equality joins without adding engine functionality or changing the canonical DuckDB reference queries.

Q2's generated `p_type` vocabulary has six first words (`STANDARD`, `SMALL`, `MEDIUM`, `LARGE`, `ECONOMY`, `PROMO`), five finishes (`ANODIZED`, `BURNISHED`, `PLATED`, `POLISHED`, `BRUSHED`) and five materials. The thirty explicit brass values cover the canonical `%BRASS` suffix predicate for this generated domain. The regional minimum considers every European supplier for each part before equality-joining on both part and cost, retaining all minimum-cost ties. The canonical DuckDB query still uses its original `LIKE` predicate and correlated minimum.

Q21 first finds orders with more than one distinct supplier and exactly one distinct late supplier. Every retained late line item therefore has another supplier on its order and has no other late supplier, matching both canonical correlated predicates. Duplicate line items from the same supplier count once when testing these conditions and retain their original multiplicity in the final `numwait` count. The final ordering and top-hundred limit match the canonical query.

Q16 replaces the canonical `NOT IN` subquery with an anti join on the generated non-null supplier keys. Q22 avoids rounding a decimal average by comparing the balance times the count with the exact sum. With no positive balances, the sum is null and no customer qualifies. Both queries are checked against DuckDB's original SQL.

### Filtered join keys

In a costed join chain, a small Parquet input containing only a filtered join key can eliminate work before later joins widen the rows. The planner can preserve that first step ahead of a cheaper unfiltered input when the fact row count is exact, the unfiltered key input is at most one eighth of that count and the estimated build fits one eighth of the memory limit. [When spill is enabled](q9-q18-q10-2026-12-21.md#why-these-changes), the unfiltered row bound must also fit `MaxStateRows`. Cardinality bounds stay conservative and later joins remain costed. Inspect `joinOrders[].steps[].preservedFilteredKeys` and `outputRows` to see the decision and its effect. Compare Q9 with an earlier wheel using the same benchmark driver. The `--preserve-join-order` control disables all reordering, including changes to subsequent joins.

Use both a tiny run and SF0.1 when checking the additional queries, with and without `--no-spill`. At SF0.001 with the packaged extension's default data, Q2, Q7, Q11, Q18 and Q21 have no output groups and Q19 correctly returns a null sum. SF0.1 exercises nonempty results for all 22 queries, including both shipping directions in both Q7 years, a non-null Q19 revenue, the Q11 global threshold, Q18 large-order matches, Q2 regional minima and Q21 supplier multiplicity conditions.

Each report retains both its canonical and executed reference SQL, and the RePark .NET SQL. The ranking tie-breakers for Q3, Q5, Q10, Q11 and Q18 are applied to both engines so that tied results have deterministic output order. Every timed result is compared in column and row order. The report records exact decimal and date values with explicit type markers, and exact integers, strings and nulls. Column names and ordering must match. DuckDB produces binary floating-point `AVG` for Q1 decimal columns, so the oracle rounds the averages to the six decimal places of RePark .NET's decimal average type, with half-away-from-zero rounding. The RePark .NET averages are checked at that exact value. Sums and revenue comparisons preserve full decimal values. The driver reports each selected query's status and returns a nonzero exit code if any query fails.

## Timing and evidence

Use `--runs N` for N independent sessions per engine and query. Each session opens a fresh RePark .NET worker or DuckDB connection and registers the Parquet views once. The first timed action includes any lazy worker start. By default the driver runs one more complete action on those views. Set `--warm-repeats K` on the driver or matrix runner to measure K warm actions in each session. Every action includes materialization of Python results. Connection and view setup are recorded separately, and file generation is outside the query timings. Linux's filesystem caches are left in their natural state. DuckDB runs first for each query to establish the oracle.

For a 31-action session study, pass `--runs 2 --warm-repeats 30 --phase-timings` to both installations. Each engine returns two cold timings and 60 warm timings in session order. Warm samples 1–30 belong to the first session and 31–60 to the second. The warm median pools all 60 actions. Use the first sample of each block to check first-repeat latency separately. Worker parse probes and setup still have two samples each.

The [comparison script](compare_tpch.py) reports `session_action_seconds` for each engine and build. Each entry adds one cold action and that session's warm actions. Setup, parse probes and profiling are excluded. The median of these totals is `session_action_median_seconds`. Use `session_action_ratio` to compare the candidate median with the baseline median. A ratio above one means a slower session. When the repeat counts differ under an explicit override, the ratio is `null`. The optional regression gate still uses RePark .NET's pooled warm median. A run can pass that gate while its total time grows.

The JSON contains all individual times, cold/warm medians, normalized verified output, configuration and resource limits, and an untimed separate execution profile from each engine. RePark .NET's profile contains native scan, memory and spill counters and, in supported releases, join decisions. DuckDB's profile contains native execution metrics and operator details. The setup intervals and profile execution are separate from the timed query samples. Capture independent reports for candidate and baseline builds and confirm identical input SHA-256 values, query SQL, scales, limits and reader settings before comparing timings.

## Profiling the 0.17 execution paths

Use Q1 for repeated string keys and decimal expressions, Q11 for dependent dimension joins, Q15 for decimal arithmetic and Q21 for grouped counts over distinct tuples. Keep the input hashes, reader count and limits identical. A three-run comparison uses the median warm time and checks all rows against DuckDB on every run.

```bash
.tools/tpch-env/bin/python tools/benchmarks/tpch.py \
  --queries 1,11,15,21 --scale-factor 1 --parquet-parallelism 2 --runs 3 \
  --output /tmp/repark-017.json
```

Add one control at a time to isolate a path. Each control defaults to the installed engine's behavior when omitted.

| Option | Profile evidence |
| --- | --- |
| `--no-batch-decimal-expressions` | `batchDecimalRows` counts expression rows |
| `--no-compact-string-groups` | `compactStringGroupHits` and `compactStringGroupMisses` count lookups |
| `--no-fuse-distinct-count` | `distinctCountInputRows`, `distinctCountUniqueRows` and `integerPairSortRows` |
| `--no-runtime-join-filters` | `joinChainFilterRejectedRows` and `joinFilterRejectedRows` |
| `--preserve-join-order` | `joinOrders` records input order and intermediate row counts |

The first three controls require QEngine 0.17 or later. The effective scope of the last two includes the new join-chain behavior in 0.17. Use a separate installed 0.16 wheel to measure a release-to-release change.

## Comparing execution settings in 0.18

Run the same inputs in sequence. Hold the Parquet reader count fixed and vary one execution option at a time.

```bash
bench() {
  .tools/tpch-env/bin/python tools/benchmarks/tpch.py --scale-factor 1 \
    --runs 3 --queries 6,15,19,21 --parquet-parallelism 2 "$@"
}
bench --no-batch-predicates --output /tmp/repark-control.json
bench --output /tmp/repark-masks.json
bench --execution-parallelism 4 --output /tmp/repark-parallel.json
```

Check the input fingerprints, verified rows, warm medians and spill bytes. For a release comparison, run the same harness in separate installed environments. Omit the two new switches with older wheels. A comparison changing both version and worker count measures their combined effect.

The default enables 64-row masks for Date32 and Decimal128 comparisons to supported literals, UTF-8 equality and inequality, and OR lists of equalities on one string column. A filter that needs scalar evaluation to preserve checked errors keeps that path. `batchPredicateRows` counts rows entering filters that use these masks, once per filter evaluation. It includes scalar tails and can exceed the table size when a query scans a relation twice.

Q6 exercises date and decimal ranges. Q15 also exercises [parallel grouping](../../docs/adaptive-aggregation.md#parallel-grouping-and-sorting). Q19 combines string membership and decimal ranges. Q21 can use parallel integer-pair run sorting. Look for `parallelAggregateRows` and `parallelSortRows` in the profiles. The default compute limit is one and the maximum is eight.

## Profiling joins and spill merging in 0.19

Use the same four compute workers and two Parquet readers for the 0.18 and 0.19 wheels. Verify matching input hashes and output rows before comparing warm medians.

```bash
bench() {
  .tools/tpch-env/bin/python tools/benchmarks/tpch.py --scale-factor 1 --runs 3 \
    --queries 1,4,6,12,15,19,21 --parquet-parallelism 2 --execution-parallelism 4 "$@"
}
bench --output /tmp/repark-enabled.json
bench --no-join-predicate-pushdown --output /tmp/repark-no-pushdown.json
bench --no-batch-join-probe --output /tmp/repark-no-batch-probe.json
```

The two opt-outs require 0.19. Inspect Q19's `preJoinFilterRejectedRows` and `spillBytesWritten` together. For Q21, compare `parallelMergeRows` with `parallelSortRows`. The former counts work across spill merge passes and can count the same input more than once. Set `--execution-parallelism 1` to disable parallel grouping, sorting and merging together.

For an unfiltered aggregate over many small Parquet row groups, compare `parquetDecodeRuns` with `parquetDecodeGroups`. These count only native readers that started more than one row group and the groups they started. Parallel scans combine up to eight adjacent groups per run when the consumer must scan all rows. A filtered or limited scan retains separate readers per group to preserve pruning and early termination. `parquetRowGroupsRead` continues to count all attempted groups.

Q21 can have disjoint sorted runs. To exercise overlapping runs directly, run the following benchmark with the installed 0.19 wheel.

```bash
python tools/benchmarks/spill_merge.py --workers 4 --runs 5
```

The benchmark uses the same 524,288 integer pairs in two orders, alternating one and four workers. A limit of 32,768 state rows keeps run generation serial. Each run verifies all 4,096 grouped counts, and the separate profiles check merge activity and resource cleanup. Compare the warm medians for each layout separately.

## Profiling filtered scans in 0.20

Keep reader and worker settings fixed across releases. The first command works with both the 0.19 and 0.20 wheels. The optional switches below require 0.20.

```bash
bench() {
  .tools/tpch-env/bin/python tools/benchmarks/tpch.py --scale-factor 1 --runs 3 \
    --queries 6,12,15,19,21 --parquet-parallelism 2 --execution-parallelism 4 "$@"
}
bench --output /tmp/repark-default.json
bench --no-fuse-filtered-aggregate --output /tmp/repark-unfused.json
bench --no-narrow-filter-output --output /tmp/repark-wide.json
bench --no-vectorized-join-probe --output /tmp/repark-scalar-probe.json
```

Check Q6's `fusedAggregateSelectedRows` against the number of rows that satisfy its date, discount and quantity predicates. Q12 and Q21 exercise comparisons of two Date32 columns. Compare `batchPredicateRows` and `filterValuesSkipped` against the controls. An input that never enters the SIMD join path can report zero `vectorJoinProbeRows`. Use [the dedicated probe benchmark](join_probe.py) to exercise out-of-range keys.

## Profiling distinct pairs in 0.21

Use the installed wheel and the same inputs and memory limits for both runs. Each command validates Q21 against the canonical DuckDB query. The second command disables just the four new paths.

```bash
bench21() {
  python tools/benchmarks/tpch.py --scale-factor 1 --queries 21 --runs 3 \
    --parquet-parallelism 2 --execution-parallelism 4 "$@"
}
bench21 --output /tmp/repark-021.json
bench21 --no-typed-distinct-count --no-clustered-pair-sort \
  --no-narrow-pair-spill --no-compact-key-join --output /tmp/repark-021-control.json
```

Compare `rows` and `distinctCountUniqueRows` first, then `warm_median_seconds`, `peakMemoryBytes` and `spillBytesWritten`. Check the [distinct-pair counters](../../docs/architecture.md#distinct-integer-pairs) and [compact join counters](../../docs/join-planning.md#unique-integer-keys) to see which paths ran. Ordered inputs can have zero `parallelSortRows` even with four execution workers.

## Profiling range reduction in 0.22

Run the installed 0.22 wheel against the same scale factor and worker counts. The control keeps 0.21's sort, spill and compact join optimizations enabled.

```bash
bench22() {
  python tools/benchmarks/tpch.py --scale-factor 1 --queries 21 --runs 3 \
    --parquet-parallelism 2 --execution-parallelism 4 "$@"
}
bench22 --output /tmp/repark-022.json
bench22 --no-range-distinct-count --no-direct-pair-reduction --no-unique-join-bounds \
  --output /tmp/repark-022-control.json
```

Verify the full result and the same `distinctCountUniqueRows` first. Compare `rangeDistinctSegments`, `rangeDistinctRows` and `directPairReductionRows` with `peakSpillBytes` and `spillBytesWritten`. The latter includes join partitions and every temporary run written. A low peak can coexist with substantial cumulative disk traffic. Use the [range eligibility rules](../../docs/architecture.md#parquet-ranges-and-direct-reduction) to interpret a zero count.

## Profiling repeated filters and joins in 0.23

Q21 reads the same line-item date predicate twice and probes a selective supplier index. One of its proven unique key sets spills at scale factor 1. Run the default plan and a control on the same installed wheel.

```bash
bench23() {
  python tools/benchmarks/tpch.py --scale-factor 1 --queries 21 --runs 3 \
    --parquet-parallelism 2 --execution-parallelism 4 "$@"
}
bench23 --output /tmp/repark-023.json
bench23 --no-reuse-parquet-filters --no-sparse-join-probe --no-compact-join-replay \
  --output /tmp/repark-023-control.json
```

Check the input hashes, verified result and warm median. Compare `parquetFilterReuseRows` and `parquetColumnChunksRead` for scan work, `sparseJoinProbeRows` and `sparseJoinProbeMisses` for the supplier lookup, and `compactReplayBuildRows` for spill replay. Use one disable switch at a time to measure an individual change. The control retains range splitting and direct distinct reduction.

## Adaptive page retention and clustered counts

Use the same installed wheel in all three runs. Keep the offline data generator and DuckDB thread count fixed.

```bash
compare25() {
  python tools/benchmarks/tpch.py --queries 1,15,21 --scale-factor 1 --runs 3 \
    --parquet-parallelism 2 --execution-parallelism 4 "$@"
}
compare25 --output /tmp/repark-025.json
compare25 --no-adaptive-parquet-pages --output /tmp/repark-025-fixed.json
compare25 --no-clustered-distinct-count --output /tmp/repark-025-sort.json
```

Compare input hashes and verified rows before looking at warm medians. Q15 can retain its entire selected projection. For Q21, inspect `parquetPageCacheBypasses`, `parquetFilterReuseRows`, `peakMemoryBytes`, `clusteredDistinctCountRows` and `peakSpillBytes`. The two controls isolate prefix admission and count reduction respectively.
